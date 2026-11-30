//! Milestone 0 loopback integration tests. Each test starts a real daemon
//! in-process (same wiring as the binary), streams synthetic OSC into it over
//! 127.0.0.1, and captures the Art-Net and sACN UDP it emits.

mod common;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use common::*;
use show_core::{ShowConfig, ShowSnapshot};
use show_daemon::{Daemon, InstallError};

/// Build a snapshot: OSC on an ephemeral port, Art-Net + sACN unicast to the
/// given capture sockets, plus the caller's nodes/routes.
fn show(artnet: SocketAddr, sacn: SocketAddr, body: &str) -> ShowSnapshot {
    let text = format!(
        r#"
        [show]
        name = "loopback test"
        [input.osc]
        bind = "127.0.0.1:0"
        [[output.artnet]]
        target = "{artnet}"
        [[output.sacn]]
        target = "{sacn}"
        priority = 150
        source_name = "loopback"
        [web]
        bind = "127.0.0.1:0"
        {body}
        "#
    );
    ShowConfig::parse_and_compile(&text).unwrap()
}

fn is_non_increasing(v: &[u8]) -> bool {
    v.windows(2).all(|w| w[1] <= w[0])
}

fn is_non_decreasing(v: &[u8]) -> bool {
    v.windows(2).all(|w| w[1] >= w[0])
}

fn distinct_between(v: &[u8], lo: u8, hi: u8) -> usize {
    let mut seen = [false; 256];
    v.iter()
        .filter(|&&x| x > lo && x < hi)
        .for_each(|&x| seen[x as usize] = true);
    seen.iter().filter(|&&b| b).count()
}

// ---------------------------------------------------------------------------
// Test 1: OSC → EMA → Art-Net/sACN, universe translation + smoothed values
// ---------------------------------------------------------------------------

#[test]
fn osc_to_artnet_and_sacn_translates_universes_and_smooths() {
    let art = Capture::bind();
    let sac = Capture::bind();
    let snap = show(
        art.addr,
        sac.addr,
        r#"
        [[node]]
        id = "dist"
        protocol = "osc"
        address = "/sensor/dist"
        ttl_ms = 2000
        smoothing = 0.3
        fallback = 0.0
        [[node]]
        id = "lux"
        protocol = "osc"
        address = "/sensor/lux"
        ttl_ms = 2000
        smoothing = 0.3
        fallback = 0.0
        [[route]]
        node = "dist"
        universe = 1
        channels = [1, 3]
        [[route]]
        node = "dist"
        universe = 300          # Art-Net wire 299 = Net 1 / SubUni 0x2B
        channels = [10, 10]
        range = [255, 0]
        [[route]]
        node = "lux"
        universe = 2
        channels = [5, 6]
        range = [10, 200]
        "#,
    );
    let daemon = Daemon::start(snap).unwrap();
    let osc = OscSender::new(daemon.osc_addr().unwrap());

    std::thread::sleep(ms(150)); // capture some boot (fallback) frames first
    osc.stream(ms(1200), ms(10), |o| {
        o.send("/sensor/dist", 0.75);
        o.send_bundle(&[("/sensor/lux", 0.5)]); // bundles are unpacked too
    });

    let artnet = artnet_packets(&art.finish());
    let sacn_raw = sac.finish();
    let sacn = sacn_packets(&sacn_raw);
    let stats = daemon.stats();
    daemon.shutdown();

    // --- universe translation: internal 1-indexed → Art-Net 0-indexed, sACN identity
    let mut art_u: Vec<u16> = artnet.iter().map(|p| p.wire_universe).collect();
    art_u.sort_unstable();
    art_u.dedup();
    assert_eq!(art_u, vec![0, 1, 299], "Art-Net wire universes");
    let mut sacn_u: Vec<u16> = sacn.iter().map(|p| p.wire_universe).collect();
    sacn_u.sort_unstable();
    sacn_u.dedup();
    assert_eq!(sacn_u, vec![1, 2, 300], "sACN wire universes");

    // --- converged, smoothed DMX values (identical on both protocols)
    for (proto, pkts, u1, u2, u300) in [("artnet", &artnet, 0, 1, 299), ("sacn", &sacn, 1, 2, 300)]
    {
        let f1 = last_frame(pkts, u1);
        assert_eq!(
            &f1[..4],
            &[191, 191, 191, 0],
            "{proto} U1: 0.75 → 191 on ch 1-3"
        );
        let f2 = last_frame(pkts, u2);
        assert_eq!(
            &f2[3..7],
            &[0, 105, 105, 0],
            "{proto} U2: 0.5 in [10,200] → 105 on ch 5-6"
        );
        let f300 = last_frame(pkts, u300);
        assert_eq!(f300[9], 64, "{proto} U300: inverted 0.75 → 64 on ch 10");
        assert_eq!(f1.len(), 512);
    }

    // --- smoothing: ramps up from the boot fallback through intermediate values
    let ramp: Vec<u8> = channel_series(&artnet, 0, 1)
        .into_iter()
        .map(|(_, v)| v)
        .collect();
    assert_eq!(ramp[0], 0, "boot frames carry the fallback value");
    assert!(
        is_non_decreasing(&ramp),
        "EMA toward a constant is monotonic: {ramp:?}"
    );
    assert!(
        distinct_between(&ramp, 0, 191) >= 3,
        "expected a smoothed ramp, got a step: {ramp:?}"
    );

    for p in &sacn_raw {
        let d = show_core::protocol::sacn::parse_data_packet(&p.bytes).unwrap();
        assert_eq!(
            (d.priority, d.source_name, d.start_code),
            (150, "loopback", 0)
        );
    }
    // Every OSC datagram became an event (dist + bundled lux per datagram).
    // The sender's own pacing varies by host, so don't assume a count.
    assert!(stats.osc_packets >= 20, "{stats:?}");
    assert_eq!(stats.events_sent, stats.osc_packets, "{stats:?}");
    assert_eq!(stats.events_dropped, 0, "{stats:?}");
    assert_eq!(stats.send_errors, 0, "{stats:?}");
}

// ---------------------------------------------------------------------------
// Test 2: watchdog failover crossfade (and recovery)
// ---------------------------------------------------------------------------

const TTL: u64 = 300;
const FADE: u64 = 600;

#[test]
fn watchdog_crossfades_to_fallback_when_osc_stops() {
    let art = Capture::bind();
    let sac = Capture::bind();
    let snap = show(
        art.addr,
        sac.addr,
        &format!(
            r#"
            [[node]]
            id = "dist"
            protocol = "osc"
            address = "/sensor/dist"
            ttl_ms = {TTL}
            smoothing = 0.5
            fallback = 0.2          # → DMX 51
            fade_ms = {FADE}
            [[route]]
            node = "dist"
            universe = 1
            channels = [1, 1]
            "#
        ),
    );
    let daemon = Daemon::start(snap).unwrap();
    let osc = OscSender::new(daemon.osc_addr().unwrap());

    // Live at 1.0, then silence for TTL + FADE + margin, then recover.
    let t_stop = osc.stream(ms(800), ms(10), |o| o.send("/sensor/dist", 1.0));
    std::thread::sleep((t_stop + ms(TTL + FADE + 400)).saturating_duration_since(Instant::now()));
    let t_resume = Instant::now();
    osc.stream(ms(600), ms(10), |o| o.send("/sensor/dist", 1.0));

    let artnet = artnet_packets(&art.finish());
    let sacn = sacn_packets(&sac.finish());
    let stats = daemon.stats();
    daemon.shutdown();
    assert_eq!(stats.failovers, 1, "{stats:?}");

    for (proto, pkts, wire_u1) in [("artnet", &artnet, 0u16), ("sacn", &sacn, 1u16)] {
        let series = channel_series(pkts, wire_u1, 1);
        let rel = |t: Instant| t.saturating_duration_since(t_stop);
        let before_stop = |t: Instant| t < t_stop;

        // (a) Holds the live value until the TTL expires — no premature failover.
        for &(t, v) in &series {
            if !before_stop(t) && rel(t) < ms(TTL - 60) || before_stop(t) && t_stop - t < ms(200) {
                assert_eq!(v, 255, "{proto}: dropped early at +{:?}", rel(t));
            }
        }

        // (b) The fade starts at TTL expiry.
        let fade: Vec<(Instant, u8)> = series
            .iter()
            .copied()
            .filter(|&(t, _)| !before_stop(t) && t < t_resume)
            .collect();
        let start = fade
            .iter()
            .position(|&(_, v)| v < 255)
            .expect("never failed over");
        let t_depart = rel(fade[start].0);
        assert!(
            t_depart >= ms(TTL - 60) && t_depart <= ms(TTL + 120),
            "{proto}: fade began at +{t_depart:?}, expected ≈ +{TTL} ms"
        );

        // (c) It reaches the fallback after ≈ FADE, not instantly.
        let end = fade
            .iter()
            .position(|&(_, v)| v == 51)
            .expect("never reached fallback");
        let t_done = rel(fade[end].0);
        assert!(
            t_done >= ms(TTL + FADE - 80) && t_done <= ms(TTL + FADE + 150),
            "{proto}: reached fallback at +{t_done:?}, expected ≈ +{} ms",
            TTL + FADE
        );

        // (d) Smooth and monotonic in between.
        let values: Vec<u8> = fade[start..=end].iter().map(|&(_, v)| v).collect();
        assert!(
            is_non_increasing(&values),
            "{proto}: fade not monotonic: {values:?}"
        );
        assert!(
            distinct_between(&values, 51, 255) >= 10,
            "{proto}: fade too coarse: {values:?}"
        );
        let max_step = values.windows(2).map(|w| w[0] - w[1]).max().unwrap();
        assert!(
            max_step <= 20,
            "{proto}: fade step of {max_step}: {values:?}"
        );

        // (e) Holds the fallback until data returns.
        assert!(
            fade[end..].iter().all(|&(_, v)| v == 51),
            "{proto}: fallback not held"
        );

        // (f) Recovery glides back up via the EMA.
        let rec: Vec<u8> = series
            .iter()
            .filter(|&&(t, _)| t >= t_resume)
            .map(|&(_, v)| v)
            .collect();
        assert!(
            is_non_decreasing(&rec),
            "{proto}: recovery not monotonic: {rec:?}"
        );
        assert!(
            distinct_between(&rec, 51, 255) >= 2,
            "{proto}: recovery jumped: {rec:?}"
        );
        assert_eq!(*rec.last().unwrap(), 255, "{proto}: did not recover");
    }
}

// ---------------------------------------------------------------------------
// Test 3: lighting output is hard-capped at 44 Hz
// ---------------------------------------------------------------------------

#[test]
fn lighting_emission_is_capped_at_44hz() {
    let art = Capture::bind();
    let sac = Capture::bind();
    let snap = show(
        art.addr,
        sac.addr,
        r#"
        [engine]
        lighting_hz = 44
        [[node]]
        id = "n"
        protocol = "osc"
        address = "/n"
        ttl_ms = 1000
        [[route]]
        node = "n"
        universe = 1
        channels = [1, 1]
        [[route]]
        node = "n"
        universe = 2
        channels = [1, 1]
        "#,
    );
    let daemon = Daemon::start(snap).unwrap();

    // Send-side: count frames over a measured window. Fires are spaced
    // >= 1/44 s, so any window of length L holds at most floor(L*44) + 1.
    std::thread::sleep(ms(300));
    let t0 = Instant::now();
    let f0 = daemon.stats().lighting_frames;
    std::thread::sleep(ms(2500));
    let f1 = daemon.stats().lighting_frames;
    let window = t0.elapsed().as_secs_f64();
    let frames = f1 - f0;
    let cap = (window * 44.0).floor() as u64 + 1;
    assert!(
        frames <= cap,
        "{frames} frames in {window:.3}s exceeds 44 Hz cap ({cap})"
    );
    assert!(
        frames as f64 / window >= 40.0,
        "pacer too slow: {frames} in {window:.3}s"
    );

    let artnet = artnet_packets(&art.finish());
    let sacn = sacn_packets(&sac.finish());
    daemon.shutdown();

    // Receive-side, per protocol and universe.
    for (proto, pkts, universes) in [("artnet", &artnet, [0u16, 1]), ("sacn", &sacn, [1, 2])] {
        for u in universes {
            let times: Vec<Instant> = pkts
                .iter()
                .filter(|p| p.wire_universe == u)
                .map(|p| p.at)
                .collect();
            let span = (*times.last().unwrap() - times[0]).as_secs_f64();
            let rate = (times.len() - 1) as f64 / span;
            assert!(
                (40.0..=44.5).contains(&rate),
                "{proto} U{u}: mean rate {rate:.2} Hz over {span:.2}s"
            );
            // Sliding 1 s window. The pacer guarantees <= 45 fires per second
            // (see show_core::pacing tests); allow +1 for receive-side jitter.
            let mut j = 0;
            let mut max_in_window = 0;
            for i in 0..times.len() {
                while times[j] + Duration::from_secs(1) <= times[i] {
                    j += 1;
                }
                max_in_window = max_in_window.max(i - j + 1);
            }
            // Receive timestamps come from an ordinary (unpromoted) capture
            // thread. On GitHub's macOS VMs such threads wake 30-73 ms late,
            // so queued packets get stamped in a burst (49 observed). The cap
            // itself is enforced by the exact send-side count above and the
            // Pacer unit tests; this check only guards against gross bursts.
            let receive_slack = if cfg!(target_os = "macos") { 4 } else { 0 };
            assert!(
                max_in_window <= 46 + receive_slack,
                "{proto} U{u}: {max_in_window} packets in 1 s"
            );

            let seqs: Vec<u8> = pkts
                .iter()
                .filter(|p| p.wire_universe == u)
                .map(|p| p.sequence)
                .collect();
            assert!(
                seqs.windows(2).all(|w| w[0] != w[1]),
                "{proto} U{u}: duplicate frame"
            );
            if proto == "artnet" {
                assert!(
                    seqs.iter().all(|&s| s != 0),
                    "Art-Net sequence 0 means disabled"
                );
            }
        }
        // One packet per universe per frame.
        let a = pkts
            .iter()
            .filter(|p| p.wire_universe == universes[0])
            .count();
        let b = pkts
            .iter()
            .filter(|p| p.wire_universe == universes[1])
            .count();
        assert!(
            a.abs_diff(b) <= 1,
            "{proto}: universe counts differ ({a} vs {b})"
        );
    }
}

// ---------------------------------------------------------------------------
// Snapshot swap: atomic install at a frame boundary, state carried by id
// ---------------------------------------------------------------------------

#[test]
fn snapshot_install_swaps_routes_without_glitching() {
    let art = Capture::bind();
    let sac = Capture::bind();
    let node = r#"
        [[node]]
        id = "dist"
        protocol = "osc"
        address = "/sensor/dist"
        ttl_ms = 1000
        smoothing = 0.3
    "#;
    let route = |u: u16, ch: u16| {
        format!("[[route]]\nnode = \"dist\"\nuniverse = {u}\nchannels = [{ch}, {ch}]\n")
    };
    let daemon =
        Daemon::start(show(art.addr, sac.addr, &format!("{node}{}", route(1, 1)))).unwrap();
    let osc = OscSender::new(daemon.osc_addr().unwrap());

    osc.stream(ms(500), ms(10), |o| o.send("/sensor/dist", 1.0));

    // I/O changes are rejected; nodes/routes hot-swap.
    let other = Capture::bind();
    let incompatible = show(other.addr, sac.addr, &format!("{node}{}", route(1, 1)));
    assert!(matches!(
        daemon.install(incompatible),
        Err(InstallError::RequiresRestart)
    ));
    let _ = other.finish();

    let swapped = show(
        art.addr,
        sac.addr,
        &format!("{node}{}{}", route(1, 5), route(4, 1)),
    );
    let t_swap = Instant::now();
    assert_eq!(daemon.install(swapped).unwrap(), 2);
    osc.stream(ms(500), ms(10), |o| o.send("/sensor/dist", 1.0));

    let artnet = artnet_packets(&art.finish());
    let _ = sac.finish();
    let stats = daemon.stats();
    daemon.shutdown();
    assert_eq!(stats.snapshots_installed, 1);

    let f1 = last_frame(&artnet, 0);
    assert_eq!((f1[0], f1[4]), (0, 255), "U1 route moved from ch1 to ch5");
    assert_eq!(
        last_frame(&artnet, 3)[0],
        255,
        "new universe U4 (wire 3) appears"
    );

    // Node state carried over by id: ch5 comes up at full level, not from 0.
    let first_ch5 = artnet
        .iter()
        .filter(|p| p.wire_universe == 0 && p.at >= t_swap && p.data[4] != 0)
        .map(|p| p.data[4])
        .next()
        .expect("ch5 never lit");
    assert!(
        first_ch5 >= 250,
        "swap restarted smoothing from scratch ({first_ch5})"
    );
    // Every frame after the swap is either entirely old layout or entirely new.
    for p in artnet.iter().filter(|p| p.wire_universe == 0) {
        assert!(
            p.data[0] == 0 || p.data[4] == 0,
            "frame mixed old and new routes"
        );
    }
}
