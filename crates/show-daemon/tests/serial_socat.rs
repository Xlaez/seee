//! Serial ingestion over a virtual null-modem cable.
//!
//! `socat -d -d pty,raw,echo=0 pty,raw,echo=0` creates two linked PTYs:
//! showrunner opens PTY A as if it were an ESP32 on `/dev/ttyUSB0`, and the
//! test writes synthetic sensor frames into PTY B. `link=` gives each PTY a
//! stable symlink so the test doesn't have to scrape socat's stderr.
//!
//! Skips (passes with a message) when `socat` is not installed.
#![cfg(unix)]

mod common;

use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::*;
use show_core::ShowConfig;
use show_daemon::{Daemon, DaemonHandle};

fn socat_available() -> bool {
    let ok = Command::new("socat")
        .arg("-V")
        .output()
        .is_ok_and(|o| o.status.success());
    if !ok {
        eprintln!("SKIPPED: `socat` not found on PATH (apt install socat / brew install socat)");
    }
    ok
}

/// A running `socat` virtual cable between `a` (daemon side) and `b` (test side).
struct Cable {
    child: Child,
    a: PathBuf,
    b: PathBuf,
}

impl Cable {
    fn new_dir() -> PathBuf {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "showrunner-serial-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn plug(dir: &Path) -> Self {
        let (a, b) = (dir.join("esp32"), dir.join("sensor"));
        let _ = std::fs::remove_file(&a);
        let _ = std::fs::remove_file(&b);
        let child = Command::new("socat")
            .arg("-d")
            .arg("-d")
            .arg(format!("pty,raw,echo=0,link={}", a.display()))
            .arg(format!("pty,raw,echo=0,link={}", b.display()))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn socat");
        let deadline = Instant::now() + Duration::from_secs(5);
        while !(a.exists() && b.exists()) {
            assert!(Instant::now() < deadline, "socat did not create PTYs");
            std::thread::sleep(ms(10));
        }
        Self { child, a, b }
    }

    /// Simulate yanking the USB cable.
    fn yank(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn writer(&self) -> std::fs::File {
        OpenOptions::new()
            .write(true)
            .open(&self.b)
            .expect("open PTY B")
    }
}

impl Drop for Cable {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Write `n` scripted frames into PTY B, ~10 ms apart. Returns the instant
/// of the last write (not of the trailing sleep, which can overshoot a lot).
fn stream_n(port: &mut std::fs::File, n: u32, mut lines: impl FnMut(u32) -> Vec<u8>) -> Instant {
    let mut last = Instant::now();
    for i in 0..n {
        if i > 0 {
            std::thread::sleep(ms(10));
        }
        port.write_all(&lines(i)).expect("write PTY B");
        port.flush().unwrap();
        last = Instant::now();
    }
    last
}

const FRAMES: u32 = 60;

/// Stream lines into PTY B for `dur`, ignoring write errors (cable may be gone).
fn stream(port: &mut std::fs::File, dur: Duration, mut lines: impl FnMut(u32) -> Vec<u8>) {
    let end = Instant::now() + dur;
    let mut i = 0;
    while Instant::now() < end {
        let _ = port.write_all(&lines(i));
        let _ = port.flush();
        i += 1;
        std::thread::sleep(ms(10));
    }
}

fn start(serial_path: &Path, artnet: std::net::SocketAddr, ttl: u64, fade: u64) -> DaemonHandle {
    // Surface daemon logs (e.g. serial open errors) in failing test output.
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_env_filter("show_daemon=debug")
        .try_init();
    let text = format!(
        r#"
        [[input.serial]]
        path = "{}"
        baud_rate = 115200
        [[output.artnet]]
        target = "{artnet}"
        [web]
        bind = "127.0.0.1:0"
        [[node]]
        id = "sonar"
        protocol = "serial"
        ttl_ms = {ttl}
        smoothing = 0.4
        fallback = 0.2
        fade_ms = {fade}
        [[route]]
        node = "sonar"
        universe = 1
        channels = [1, 2]
        "#,
        serial_path.display()
    );
    Daemon::start(ShowConfig::parse_and_compile(&text).unwrap()).unwrap()
}

/// Wait for the daemon's first serial connect (and a few boot frames). On
/// timeout, try opening the PTY directly so the failure says *why*.
fn wait_connected(daemon: &DaemonHandle, path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let s = daemon.stats();
        if s.serial_connects == 1 && s.lighting_frames >= 3 {
            return;
        }
        if Instant::now() > deadline {
            let direct = tokio_serial::new(path.to_string_lossy(), 115_200)
                .open()
                .map(|_| "ok");
            panic!(
                "daemon never opened {}: {s:?}; direct open: {direct:?}",
                path.display()
            );
        }
        std::thread::sleep(ms(20));
    }
}

fn wait_until(what: &str, timeout: Duration, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(ms(20));
    }
}

#[test]
fn serial_frames_drive_dmx_and_stopping_triggers_failover() {
    if !socat_available() {
        return;
    }
    const TTL: u64 = 300;
    const FADE: u64 = 400;
    let dir = Cable::new_dir();
    let cable = Cable::plug(&dir);
    let art = Capture::bind();
    let daemon = start(&cable.a, art.addr, TTL, FADE);
    wait_connected(&daemon, &cable.a);

    // ESP32-style stream with junk mixed in; split writes exercise reframing.
    let mut port = cable.writer();
    let junk: [&[u8]; 5] = [
        b"garbage\n",
        b"sonar:abc\n",
        b"ghost:0.5\n",
        b"\r\n",
        b":1\n",
    ];
    let long = [b'x'; 300];
    // A fixed script (not a fixed duration): host sleep precision varies
    // (macOS CI oversleeps), and exact counts make the assertions sharper.
    let t_stop = stream_n(&mut port, FRAMES, |i| {
        let mut l = b"sonar:0.75\r\n".to_vec();
        if i % 5 == 0 {
            l.extend_from_slice(junk[(i as usize / 5) % junk.len()]);
        }
        if i == 7 {
            l.extend_from_slice(&long);
            l.push(b'\n');
        }
        l
    });
    std::thread::sleep(ms(TTL + FADE + 400));

    let artnet = artnet_packets(&art.finish());
    let stats = daemon.stats();
    daemon.shutdown();

    // 1. Smoothed DMX output follows the serial stream.
    let series = channel_series(&artnet, 0, 1);
    let live: Vec<u8> = series
        .iter()
        .filter(|(t, _)| *t < t_stop)
        .map(|&(_, v)| v)
        .collect();
    assert_eq!(
        live[0],
        51,
        "boot frames carry the fallback: {:?}",
        &live[..live.len().min(12)]
    );
    assert_eq!(*live.last().unwrap(), 191, "0.75 → 191 after smoothing");
    let ramp_end = live.iter().position(|&v| v == 191).unwrap();
    assert!(
        live[..=ramp_end].windows(2).all(|w| w[1] >= w[0]),
        "ramp not monotonic: {live:?}"
    );
    assert!(
        live.iter().filter(|&&v| v > 51 && v < 191).count() >= 2,
        "no smoothing: {live:?}"
    );
    assert_eq!(
        last_frame(&artnet, 0)[1],
        series.last().unwrap().1,
        "ch 2 mirrors ch 1"
    );

    // Malformed lines were counted and skipped without disturbing the stream.
    // 60 valid + 12 junk + 1 over-long line. Junk cycles garbage, `sonar:abc`,
    // `ghost:0.5` (unknown id), `\r` and `:1`, which is 3,3,2,2,2 of each.
    assert_eq!(stats.serial_lines, FRAMES as u64 + 12 + 1, "{stats:?}");
    assert_eq!(stats.serial_malformed, 3 + 3 + 2 + 2 + 1, "{stats:?}");
    assert_eq!(stats.serial_unmapped, 2, "{stats:?}");
    assert_eq!(stats.events_sent, FRAMES as u64, "{stats:?}");
    assert_eq!(stats.serial_disconnects, 0, "{stats:?}");

    // 2. Stopping the stream triggers the watchdog crossfade to the fallback.
    assert_eq!(stats.failovers, 1, "{stats:?}");
    let after: Vec<(Duration, u8)> = series
        .iter()
        .filter(|(t, _)| *t >= t_stop)
        .map(|&(t, v)| (t - t_stop, v))
        .collect();
    let depart = after.iter().find(|(_, v)| *v < 191).expect("no failover").0;
    assert!(
        depart >= ms(TTL - 60),
        "failover started early at +{depart:?}"
    );
    let done = after
        .iter()
        .find(|(_, v)| *v == 51)
        .expect("never reached fallback")
        .0;
    assert!(
        done <= ms(TTL + FADE + 200),
        "fallback reached late at +{done:?}"
    );
    let fade: Vec<u8> = after.iter().map(|&(_, v)| v).collect();
    assert!(
        fade.windows(2).all(|w| w[1] <= w[0]),
        "fade not monotonic: {fade:?}"
    );
    assert!(
        fade.iter().filter(|&&v| v > 51 && v < 191).count() >= 5,
        "fade too coarse: {fade:?}"
    );
    assert_eq!(*fade.last().unwrap(), 51);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn yanking_the_cable_fails_over_then_reconnects() {
    if !socat_available() {
        return;
    }
    const TTL: u64 = 250;
    const FADE: u64 = 250;
    let dir = Cable::new_dir();
    let cable = Cable::plug(&dir);
    let art = Capture::bind();
    let daemon = start(&cable.a, art.addr, TTL, FADE);
    wait_connected(&daemon, &cable.a);

    let mut port = cable.writer();
    stream(&mut port, ms(500), |_| b"sonar:1.0\n".to_vec());
    let t_yank = Instant::now();
    cable.yank();
    wait_until("disconnect detected", Duration::from_secs(2), || {
        daemon.stats().serial_disconnects == 1
    });
    std::thread::sleep((t_yank + ms(TTL + FADE + 300)).saturating_duration_since(Instant::now()));

    // Plug back in at the same path; the daemon's backoff loop must find it.
    let t_replug = Instant::now();
    let cable = Cable::plug(&dir);
    wait_until("reconnect", Duration::from_secs(5), || {
        daemon.stats().serial_connects == 2
    });
    let mut port = cable.writer();
    stream(&mut port, ms(700), |_| b"sonar:1.0\n".to_vec());

    let artnet = artnet_packets(&art.finish());
    let stats = daemon.stats();
    daemon.shutdown();

    let series = channel_series(&artnet, 0, 1);
    let at = |t0: Instant, t1: Instant| -> Vec<u8> {
        series
            .iter()
            .filter(|(t, _)| *t >= t0 && *t < t1)
            .map(|&(_, v)| v)
            .collect()
    };
    let before = at(t_yank - ms(100), t_yank);
    assert!(
        before.iter().all(|&v| v == 255),
        "not live before yank: {before:?}"
    );
    let unplugged = at(t_yank, t_replug);
    assert_eq!(
        *unplugged.last().unwrap(),
        51,
        "watchdog did not fail over: {unplugged:?}"
    );
    assert!(
        unplugged.windows(2).all(|w| w[1] <= w[0]),
        "fade not monotonic: {unplugged:?}"
    );
    assert_eq!(
        series.last().unwrap().1,
        255,
        "did not recover after reconnect"
    );
    assert_eq!(
        (stats.serial_connects, stats.serial_disconnects),
        (2, 1),
        "{stats:?}"
    );
    assert_eq!(stats.failovers, 1, "{stats:?}");

    let _ = std::fs::remove_dir_all(&dir);
}
