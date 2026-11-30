//! Art-Net 4 discovery end to end on loopback: a mock node answers ArtPoll
//! with an ArtPollReply for universe 2, and showrunner must start unicasting
//! exactly that universe to it, then stop once the node goes silent.

mod common;

use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use common::*;
use show_core::ShowConfig;
use show_core::protocol::artnet::{NodeAdvert, encode_art_poll_reply, is_art_poll, parse_art_dmx};
use show_daemon::Daemon;

/// A fake WLED-style node: replies to ArtPoll, records ArtDmx it receives.
struct MockNode {
    addr: SocketAddr,
    replying: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    polls: Arc<Mutex<u32>>,
    /// (arrival, wire port-address, ch1)
    dmx: Arc<Mutex<Vec<(Instant, u16, u8)>>>,
    thread: Option<JoinHandle<()>>,
}

impl MockNode {
    fn spawn() -> Self {
        let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        sock.set_read_timeout(Some(Duration::from_millis(10)))
            .unwrap();
        let addr = sock.local_addr().unwrap();
        let (replying, stop) = (
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(false)),
        );
        let (polls, dmx) = (Arc::new(Mutex::new(0)), Arc::new(Mutex::new(Vec::new())));
        let (r, s, p, d) = (replying.clone(), stop.clone(), polls.clone(), dmx.clone());
        let thread = std::thread::spawn(move || {
            let reply = encode_art_poll_reply(&NodeAdvert {
                ip: [127, 0, 0, 1],
                port: addr.port(), // loopback test: advertise our ephemeral port
                short_name: "MockNode",
                long_name: "Mock WLED strip on universe 2",
                net_switch: 0,
                sub_switch: 0,
                outputs: &[1], // Port-Address 1 = internal universe 2
                bind_index: 0,
            });
            let mut buf = [0u8; 1024];
            while !s.load(Ordering::Relaxed) {
                let Ok((n, src)) = sock.recv_from(&mut buf) else {
                    continue;
                };
                if is_art_poll(&buf[..n]) {
                    *p.lock().unwrap() += 1;
                    if r.load(Ordering::Relaxed) {
                        sock.send_to(&reply, src).unwrap();
                    }
                } else if let Some(a) = parse_art_dmx(&buf[..n]) {
                    d.lock()
                        .unwrap()
                        .push((Instant::now(), a.port_address, a.data[0]));
                }
            }
        });
        Self {
            addr,
            replying,
            stop,
            polls,
            dmx,
            thread: Some(thread),
        }
    }
}

impl Drop for MockNode {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

const INTERVAL: u64 = 150;
const NODE_TIMEOUT: u64 = 600;

#[test]
fn discovered_node_gets_unicast_artdmx_for_its_universe_only() {
    let node = MockNode::spawn();
    let static_target = Capture::bind();
    let text = format!(
        r#"
[input.osc]
bind = "127.0.0.1:0"
[web]
bind = "127.0.0.1:0"
[[output.artnet]]
target = "{static_target}"
[output.artnet_discovery]
poll_target = "{poll}"
listen = "127.0.0.1:0"
interval_ms = {INTERVAL}
node_timeout_ms = {NODE_TIMEOUT}
[[node]]
id = "n"
protocol = "osc"
address = "/n"
ttl_ms = 5000
[[route]]
node = "n"
universe = 1
channels = [1, 1]
range = [0, 100]
[[route]]
node = "n"
universe = 2
channels = [1, 1]
"#,
        static_target = static_target.addr,
        poll = node.addr,
    );
    let daemon = Daemon::start(ShowConfig::parse_and_compile(&text).unwrap()).unwrap();
    let osc = OscSender::new(daemon.osc_addr().unwrap());
    let web = daemon.web_addr().unwrap();

    osc.stream(ms(800), ms(10), |o| o.send("/n", 1.0));

    // The node shows up in telemetry with its universe and names.
    let (status, body) = http_get(web, "/api/telemetry");
    assert_eq!(status, 200);
    let t: serde_json::Value = serde_json::from_str(&body).unwrap();
    let nodes = t["artnet_nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 1, "{body}");
    assert_eq!(nodes[0]["short_name"], "MockNode");
    assert_eq!(nodes[0]["ip"], "127.0.0.1");
    assert_eq!(nodes[0]["port"], node.addr.port());
    assert_eq!(nodes[0]["universes"], serde_json::json!([2]));
    assert!(nodes[0]["last_seen_ms"].as_u64().unwrap() < 2 * INTERVAL + 100);
    assert_eq!(nodes[0]["online"], true);

    // GET /api/nodes serves the same registry directly.
    let (status, body) = http_get(web, "/api/nodes");
    assert_eq!(status, 200);
    let api: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(api.as_array().unwrap().len(), 1, "{body}");
    assert_eq!(api[0]["short_name"], "MockNode");
    assert_eq!(api[0]["online"], true);
    // /api/state is the full live frame (including artnet_nodes).
    let (status, body) = http_get(web, "/api/state");
    assert_eq!(status, 200);
    assert!(body.contains("\"artnet_nodes\""), "{body}");

    // Unicast ArtDmx reached the node: only its universe (wire 1), live data.
    let got = node.dmx.lock().unwrap().clone();
    assert!(
        got.len() >= 10,
        "node received only {} ArtDmx frames",
        got.len()
    );
    assert!(
        got.iter().all(|&(_, pa, _)| pa == 1),
        "node got a universe it did not announce"
    );
    assert_eq!(
        got.last().unwrap().2,
        255,
        "unicast frames carry live channel data"
    );
    assert!(*node.polls.lock().unwrap() >= 3, "polls are periodic");

    // Node goes silent → after node_timeout it is dropped and unicast stops.
    node.replying.store(false, Ordering::Relaxed);
    let t_mute = Instant::now();
    std::thread::sleep(ms(NODE_TIMEOUT + 2 * INTERVAL + 300));
    let late: Vec<Instant> = node
        .dmx
        .lock()
        .unwrap()
        .iter()
        .map(|&(at, _, _)| at)
        .filter(|&at| at > t_mute + ms(NODE_TIMEOUT + 2 * INTERVAL))
        .collect();
    assert!(
        late.is_empty(),
        "{} frames still unicast after the node timed out",
        late.len()
    );
    // Still listed, but marked offline (and, above, no longer unicast to).
    let (_, body) = http_get(web, "/api/nodes");
    let api: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(api.as_array().unwrap().len(), 1, "{body}");
    assert_eq!(api[0]["online"], false, "{body}");

    let stats = daemon.stats();
    daemon.shutdown();
    // The static target kept receiving every routed universe throughout.
    let statics = artnet_packets(&static_target.finish());
    let mut seen: Vec<u16> = statics.iter().map(|p| p.wire_universe).collect();
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen, vec![0, 1]);
    assert!(
        stats.artnet_replies >= 3 && stats.artnet_polls_sent >= 5,
        "{stats:?}"
    );
    assert_eq!(stats.artnet_nodes, 0, "{stats:?}");
}
