//! Browser control plane integration tests: embedded SPA, WebSocket
//! telemetry, and `POST /api/show` hot-swap / rejection. Everything binds
//! port 0 on 127.0.0.1.

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use common::*;
use futures_util::StreamExt;
use serde_json::Value;
use show_core::ShowConfig;
use show_daemon::{Daemon, DaemonHandle, DaemonOptions, audio::NullAudio};

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

struct Http {
    status: u16,
    headers: String,
    body: String,
}

/// Minimal HTTP/1.1 client (Connection: close) so tests need no HTTP crate.
fn http(addr: SocketAddr, method: &str, path: &str, body: Option<&str>) -> Http {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let body = body.unwrap_or("");
    write!(
        s,
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\
         Content-Type: text/plain\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).unwrap();
    let raw = String::from_utf8(raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    Http {
        status,
        headers: head.to_ascii_lowercase(),
        body: body.to_owned(),
    }
}

fn json(r: &Http) -> Value {
    serde_json::from_str(&r.body).unwrap_or_else(|e| panic!("bad JSON ({e}): {}", r.body))
}

fn show_text(artnet: SocketAddr, routes: &str) -> String {
    format!(
        r#"
[show]
name = "web test"

[input.osc]
bind = "127.0.0.1:0"

[[output.artnet]]
target = "{artnet}"

[web]
bind = "127.0.0.1:0"
telemetry_hz = 20

[[node]]
id = "dist"
protocol = "osc"
address = "/sensor/dist"
ttl_ms = 1000
smoothing = 0.3
fallback = 0.0
{routes}
"#
    )
}

fn route(u: u16, ch: u16) -> String {
    format!("\n[[route]]\nnode = \"dist\"\nuniverse = {u}\nchannels = [{ch}, {ch}]\n")
}

fn start(text: &str) -> DaemonHandle {
    let snap = ShowConfig::parse_and_compile(text).unwrap();
    let opts = DaemonOptions {
        source: Some(text.to_owned()),
        ..Default::default()
    };
    Daemon::start_with(snap, opts, Box::new(NullAudio)).unwrap()
}

/// Streams a constant OSC value in the background until stopped.
struct Feeder {
    stop: Arc<AtomicBool>,
    thread: JoinHandle<()>,
}

impl Feeder {
    fn start(target: SocketAddr, value: f32) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let thread = std::thread::spawn(move || {
            let osc = OscSender::new(target);
            while !flag.load(Ordering::Relaxed) {
                osc.send("/sensor/dist", value);
                std::thread::sleep(ms(10));
            }
        });
        Self { stop, thread }
    }

    fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.join().unwrap();
    }
}

fn telemetry(addr: SocketAddr) -> Value {
    let r = http(addr, "GET", "/api/telemetry", None);
    assert_eq!(r.status, 200);
    json(&r)
}

// ---------------------------------------------------------------------------
// GET /
// ---------------------------------------------------------------------------

#[test]
fn serves_embedded_dashboard_and_show_source() {
    let text = show_text("127.0.0.1:9".parse().unwrap(), &route(1, 1));
    let daemon = start(&text);
    let web = daemon.web_addr().unwrap();

    let index = http(web, "GET", "/", None);
    assert_eq!(index.status, 200);
    assert!(
        index.headers.contains("content-type: text/html"),
        "{}",
        index.headers
    );
    for needle in [
        "<title>showrunner</title>",
        "id=\"editor\"",
        "/ws",
        "/api/show",
        "id=\"dmx\"",
    ] {
        assert!(index.body.contains(needle), "dashboard missing {needle}");
    }
    assert_eq!(http(web, "GET", "/index.html", None).body, index.body);
    assert_eq!(http(web, "GET", "/no-such-file.js", None).status, 404);

    let src = http(web, "GET", "/api/show", None);
    assert_eq!(src.status, 200);
    assert_eq!(src.body, text, "editor gets the exact show source");
    daemon.shutdown();
}

// ---------------------------------------------------------------------------
// WebSocket telemetry
// ---------------------------------------------------------------------------

#[test]
fn websocket_streams_telemetry_without_backpressuring_the_core() {
    // 8 universes → ~20 KB per message, so a client that never reads fills
    // its socket buffers within a second.
    let art = Capture::bind();
    let routes: String = (1..=8).map(|u| route(u, 1)).collect();
    let daemon = start(&show_text(art.addr, &routes));
    let web = daemon.web_addr().unwrap();
    let feeder = Feeder::start(daemon.osc_addr().unwrap(), 0.75);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let url = format!("ws://{web}/ws");
    let (msgs, window, frames_in_window) = rt.block_on(async {
        // A stalled client: connects, then never reads.
        let (_stalled, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        let (mut live, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        tokio::time::sleep(ms(500)).await; // let smoothing settle, buffers fill
        // Drain what queued up while we slept so the window measures the live rate.
        while let Ok(Some(_)) = tokio::time::timeout(ms(5), live.next()).await {}

        let f0 = daemon.stats().lighting_frames;
        let t0 = Instant::now();
        let mut msgs = Vec::new();
        while t0.elapsed() < Duration::from_secs(2) {
            match tokio::time::timeout(ms(500), live.next()).await {
                Ok(Some(Ok(m))) if m.is_text() => msgs.push(m.into_text().unwrap().to_string()),
                Ok(Some(Ok(_))) => {}
                other => panic!("websocket ended: {other:?}"),
            }
        }
        let window = t0.elapsed().as_secs_f64();
        (msgs, window, daemon.stats().lighting_frames - f0)
    });
    feeder.stop();
    let _ = art.finish();

    // ~15–20 Hz to the live client despite the stalled one.
    let rate = msgs.len() as f64 / window;
    assert!(
        (12.0..=22.0).contains(&rate),
        "telemetry rate {rate:.1} Hz ({} msgs)",
        msgs.len()
    );
    // The 44 Hz lighting path is unaffected.
    let lighting = frames_in_window as f64 / window;
    assert!(
        lighting >= 40.0,
        "lighting slowed to {lighting:.1} Hz by a stalled client"
    );
    let stats = daemon.stats();
    assert_eq!(stats.events_dropped, 0, "{stats:?}");

    let t: Value = serde_json::from_str(msgs.last().unwrap()).unwrap();
    assert_eq!(t["type"], "telemetry");
    assert_eq!(t["show"], "web test");
    assert_eq!(t["generation"], 1);
    let node = &t["nodes"][0];
    assert_eq!(node["id"], "dist");
    assert_eq!(node["protocol"], "osc");
    assert_eq!(node["status"], "online");
    assert!(
        (node["value"].as_f64().unwrap() - 0.75).abs() < 0.01,
        "{node}"
    );
    assert!(node["since_last_ms"].as_u64().unwrap() < 250, "{node}");
    let universes = t["universes"].as_array().unwrap();
    assert_eq!(universes.len(), 8);
    assert_eq!(universes[0]["universe"], 1);
    let ch = universes[0]["channels"].as_array().unwrap();
    assert_eq!(ch.len(), 512);
    assert_eq!((ch[0].as_u64(), ch[1].as_u64()), (Some(191), Some(0)));
    daemon.shutdown();
}

#[test]
fn telemetry_reports_failover_status() {
    let text = show_text("127.0.0.1:9".parse().unwrap(), &route(1, 1))
        .replace("ttl_ms = 1000", "ttl_ms = 150")
        .replace("fallback = 0.0", "fallback = 0.0\nfade_ms = 100");
    let daemon = start(&text);
    let web = daemon.web_addr().unwrap();
    assert_eq!(telemetry(web)["nodes"][0]["status"], "waiting");

    let feeder = Feeder::start(daemon.osc_addr().unwrap(), 1.0);
    std::thread::sleep(ms(300));
    assert_eq!(telemetry(web)["nodes"][0]["status"], "online");
    feeder.stop();
    std::thread::sleep(ms(500));
    let node = &telemetry(web)["nodes"][0];
    assert_eq!(node["status"], "failover", "{node}");
    assert_eq!(node["health"], "fallback", "{node}");
    assert!(node["since_last_ms"].as_u64().unwrap() >= 400, "{node}");
    daemon.shutdown();
}

// ---------------------------------------------------------------------------
// POST /api/show
// ---------------------------------------------------------------------------

#[test]
fn post_valid_show_hot_swaps_mapping_and_keeps_sensor_state() {
    let art = Capture::bind();
    let daemon = start(&show_text(art.addr, &route(1, 1)));
    let web = daemon.web_addr().unwrap();
    let feeder = Feeder::start(daemon.osc_addr().unwrap(), 1.0);
    std::thread::sleep(ms(600));

    let new_text = show_text(art.addr, &format!("{}{}", route(1, 5), route(2, 3)));
    let t_swap = Instant::now();
    let r = http(web, "POST", "/api/show", Some(&new_text));
    assert_eq!(r.status, 200, "{}", r.body);
    let body = json(&r);
    assert_eq!(
        (body["ok"].as_bool(), body["generation"].as_u64()),
        (Some(true), Some(2))
    );
    assert_eq!(body["show"], "web test");

    std::thread::sleep(ms(500));
    let t = telemetry(web);
    feeder.stop();
    let artnet = artnet_packets(&art.finish());
    let stats = daemon.stats();
    daemon.shutdown();

    assert_eq!(stats.snapshots_installed, 1);
    assert!(
        http_unavailable_after_shutdown(web),
        "web plane still listening after shutdown"
    );

    // New mapping is live on the wire.
    let u1 = last_frame(&artnet, 0);
    assert_eq!((u1[0], u1[4]), (0, 255), "U1 route moved ch1 → ch5");
    assert_eq!(last_frame(&artnet, 1)[2], 255, "new route U2 ch3");
    // Sensor state survived: ch5 lights at full level, not ramping from 0.
    let first_ch5 = artnet
        .iter()
        .filter(|p| p.wire_universe == 0 && p.at >= t_swap && p.data[4] != 0)
        .map(|p| p.data[4])
        .next()
        .expect("ch5 never lit");
    assert!(
        first_ch5 >= 250,
        "smoothing restarted on swap ({first_ch5})"
    );

    // Telemetry and the editor source follow the new generation.
    assert_eq!(t["generation"], 2);
    assert_eq!(t["nodes"][0]["status"], "online");
    assert!(t["nodes"][0]["value"].as_f64().unwrap() > 0.99);
    assert_eq!(t["universes"].as_array().unwrap().len(), 2);
}

fn http_unavailable_after_shutdown(addr: SocketAddr) -> bool {
    TcpStream::connect_timeout(&addr, ms(200)).is_err()
}

#[test]
fn post_invalid_show_is_rejected_and_live_show_continues() {
    let art = Capture::bind();
    let text = show_text(art.addr, &route(1, 1));
    let daemon = start(&text);
    let web = daemon.web_addr().unwrap();
    let feeder = Feeder::start(daemon.osc_addr().unwrap(), 1.0);
    std::thread::sleep(ms(500));

    let other = Capture::bind();
    let cases = [
        ("parse", "this is = = not toml".to_owned(), "expected"),
        ("validation", show_text(art.addr, &route(0, 1)), "1-indexed"),
        (
            "validation",
            text.replace("node = \"dist\"", "node = \"ghost\""),
            "unknown node `ghost`",
        ),
        (
            "validation",
            text.replace(
                "telemetry_hz = 20",
                "telemetry_hz = 20\n[engine]\nlighting_hz = 60",
            ),
            "lighting_hz",
        ),
        (
            "requires_restart",
            show_text(other.addr, &route(1, 1)),
            "restart",
        ),
    ];
    let t0 = Instant::now();
    for (kind, body, needle) in &cases {
        let r = http(web, "POST", "/api/show", Some(body));
        assert_eq!(r.status, 400, "{kind}: {}", r.body);
        let j = json(&r);
        assert_eq!(j["ok"], false);
        assert_eq!(j["kind"], *kind, "{}", r.body);
        let errors: Vec<&str> = j["errors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e.as_str().unwrap())
            .collect();
        assert!(
            errors.iter().any(|e| e.contains(needle)),
            "{kind}: no `{needle}` in {errors:?}"
        );
    }
    let t1 = Instant::now();
    std::thread::sleep(ms(300));

    let t = telemetry(web);
    let src = http(web, "GET", "/api/show", None).body;
    feeder.stop();
    let artnet = artnet_packets(&art.finish());
    let _ = other.finish();
    let stats = daemon.stats();
    daemon.shutdown();

    // Nothing was installed and the original show kept running untouched.
    assert_eq!(stats.snapshots_installed, 0);
    assert_eq!(t["generation"], 1);
    assert_eq!(t["nodes"][0]["status"], "online");
    assert_eq!(src, text, "rejected text must not replace the live source");
    let series = channel_series(&artnet, 0, 1);
    let during: Vec<&(Instant, u8)> = series
        .iter()
        .filter(|(at, _)| *at >= t0 - ms(100) && *at <= t1 + ms(300))
        .collect();
    assert!(
        during.iter().all(|(_, v)| *v == 255),
        "output disturbed by rejected POSTs"
    );
    let max_gap = during.windows(2).map(|w| w[1].0 - w[0].0).max().unwrap();
    assert!(
        max_gap < ms(100),
        "lighting stalled for {max_gap:?} while handling POSTs"
    );
    assert!(
        artnet.iter().all(|p| p.wire_universe == 0),
        "unexpected universe on the wire"
    );
}
