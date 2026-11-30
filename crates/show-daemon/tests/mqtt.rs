//! MQTT ingestion end to end against an in-process mock broker on loopback:
//! PUBLISH → smoothing → DMX, broker outage → watchdog failover, recovery.

mod common;

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use show_core::ShowConfig;
use show_daemon::Daemon;

/// Connected clients and the topics each subscribed to.
type Clients = Arc<Mutex<Vec<(TcpStream, Vec<String>)>>>;

/// Minimal MQTT 3.1.1 broker: CONNECT/CONNACK, SUBSCRIBE/SUBACK,
/// PINGREQ/PINGRESP and QoS-0 PUBLISH fan-out. In "down" mode it drops
/// every connection (existing and new), like a crashed broker.
struct MockBroker {
    addr: SocketAddr,
    up: Arc<AtomicBool>,
    clients: Clients,
}

fn read_remaining_len(s: &mut TcpStream) -> std::io::Result<usize> {
    let (mut mult, mut len) = (1usize, 0usize);
    loop {
        let mut b = [0u8; 1];
        s.read_exact(&mut b)?;
        len += usize::from(b[0] & 0x7F) * mult;
        if b[0] & 0x80 == 0 {
            return Ok(len);
        }
        mult *= 128;
    }
}

fn encode_len(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut b = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            break;
        }
    }
}

impl MockBroker {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let up = Arc::new(AtomicBool::new(true));
        let clients: Clients = Arc::default();
        let (u, c) = (up.clone(), clients.clone());
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(mut conn) = conn else { continue };
                if !u.load(Ordering::Relaxed) {
                    let _ = conn.shutdown(Shutdown::Both); // broker "down"
                    continue;
                }
                let c = c.clone();
                std::thread::spawn(move || {
                    let idx = {
                        let mut g = c.lock().unwrap();
                        g.push((conn.try_clone().unwrap(), Vec::new()));
                        g.len() - 1
                    };
                    loop {
                        let mut h = [0u8; 1];
                        if conn.read_exact(&mut h).is_err() {
                            return;
                        }
                        let Ok(len) = read_remaining_len(&mut conn) else {
                            return;
                        };
                        let mut body = vec![0u8; len];
                        if conn.read_exact(&mut body).is_err() {
                            return;
                        }
                        let reply: Vec<u8> = match h[0] & 0xF0 {
                            0x10 => vec![0x20, 0x02, 0x00, 0x00], // CONNACK accepted
                            0x80 => {
                                // SUBSCRIBE: pid, then (len, topic, qos)*
                                let mut i = 2;
                                let mut granted = Vec::new();
                                while i + 2 <= body.len() {
                                    let tl =
                                        usize::from(u16::from_be_bytes([body[i], body[i + 1]]));
                                    let topic = String::from_utf8_lossy(&body[i + 2..i + 2 + tl])
                                        .into_owned();
                                    c.lock().unwrap()[idx].1.push(topic);
                                    granted.push(0u8);
                                    i += 2 + tl + 1;
                                }
                                let mut r = vec![0x90, (2 + granted.len()) as u8, body[0], body[1]];
                                r.extend(granted);
                                r
                            }
                            0xC0 => vec![0xD0, 0x00], // PINGRESP
                            0xE0 => return,           // DISCONNECT
                            _ => continue,
                        };
                        if conn.write_all(&reply).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Self { addr, up, clients }
    }

    fn subscribed(&self, topic: &str) -> bool {
        self.clients
            .lock()
            .unwrap()
            .iter()
            .any(|(_, t)| t.iter().any(|x| x == topic))
    }

    fn publish(&self, topic: &str, payload: &[u8]) {
        let mut pkt = vec![0x30];
        encode_len(2 + topic.len() + payload.len(), &mut pkt);
        pkt.extend_from_slice(&(topic.len() as u16).to_be_bytes());
        pkt.extend_from_slice(topic.as_bytes());
        pkt.extend_from_slice(payload);
        for (s, topics) in self.clients.lock().unwrap().iter_mut() {
            if topics.iter().any(|t| t == topic) {
                let _ = s.write_all(&pkt);
            }
        }
    }

    /// Crash: drop all connections and refuse new ones until `recover`.
    fn crash(&self) {
        self.up.store(false, Ordering::Relaxed);
        for (s, _) in self.clients.lock().unwrap().drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    fn recover(&self) {
        self.up.store(true, Ordering::Relaxed);
    }
}

fn wait_until(what: &str, timeout: Duration, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(ms(20));
    }
}

/// Publish `value` on `topic` `n` times, ~10 ms apart; returns the last send.
fn publish_n(b: &MockBroker, topic: &str, payload: &[u8], n: u32) -> Instant {
    let mut last = Instant::now();
    for i in 0..n {
        if i > 0 {
            std::thread::sleep(ms(10));
        }
        b.publish(topic, payload);
        last = Instant::now();
    }
    last
}

const TTL: u64 = 300;
const FADE: u64 = 300;

#[test]
fn mqtt_publishes_drive_dmx_and_broker_outage_triggers_failover() {
    let broker = MockBroker::start();
    let art = Capture::bind();
    let text = format!(
        r#"
[web]
bind = "127.0.0.1:0"
[[input.mqtt]]
host = "{host}"
port = {port}
keep_alive_s = 2
[[output.artnet]]
target = "{art}"
[[node]]
id = "temp"
protocol = "mqtt"
address = "venue/hall/temp"
ttl_ms = {TTL}
smoothing = 0.5
fallback = 0.2
fade_ms = {FADE}
[[route]]
node = "temp"
universe = 1
channels = [1, 1]
"#,
        host = broker.addr.ip(),
        port = broker.addr.port(),
        art = art.addr,
    );
    let daemon = Daemon::start(ShowConfig::parse_and_compile(&text).unwrap()).unwrap();
    wait_until("MQTT subscribe", Duration::from_secs(5), || {
        broker.subscribed("venue/hall/temp")
    });

    // 1. PUBLISH → smoothed DMX (plus junk payloads that must be skipped).
    publish_n(&broker, "venue/hall/temp", b"oops", 3);
    let t_stop = publish_n(&broker, "venue/hall/temp", b"0.75", 40);

    // 2. Broker crashes: no data → watchdog failover to fallback (0.2 → 51).
    broker.crash();
    wait_until("disconnect detected", Duration::from_secs(3), || {
        daemon.stats().mqtt_disconnects >= 1
    });
    std::thread::sleep((t_stop + ms(TTL + FADE + 300)).saturating_duration_since(Instant::now()));

    // 3. Broker returns: client reconnects (backoff) and re-subscribes.
    let t_recover = Instant::now();
    broker.recover();
    wait_until("MQTT reconnect", Duration::from_secs(8), || {
        broker.subscribed("venue/hall/temp")
    });
    publish_n(&broker, "venue/hall/temp", b"1.0", 40);
    std::thread::sleep(ms(100));

    let artnet = artnet_packets(&art.finish());
    let stats = daemon.stats();
    daemon.shutdown();

    let series = channel_series(&artnet, 0, 1);
    let live: Vec<u8> = series
        .iter()
        .filter(|(t, _)| *t <= t_stop)
        .map(|&(_, v)| v)
        .collect();
    assert_eq!(live[0], 51, "boot frames carry the fallback");
    assert_eq!(
        *live.last().unwrap(),
        191,
        "0.75 → 191 after smoothing: {live:?}"
    );
    assert!(
        live.windows(2).all(|w| w[1] >= w[0]),
        "ramp not monotonic: {live:?}"
    );
    assert!(
        live.iter().any(|&v| v > 51 && v < 191),
        "no smoothing: {live:?}"
    );

    let outage: Vec<(Duration, u8)> = series
        .iter()
        .filter(|(t, _)| *t > t_stop && *t < t_recover)
        .map(|&(t, v)| (t - t_stop, v))
        .collect();
    let depart = outage
        .iter()
        .find(|(_, v)| *v < 191)
        .expect("no failover")
        .0;
    assert!(
        depart >= ms(TTL - 60),
        "failover started early at +{depart:?}"
    );
    assert_eq!(
        outage.last().unwrap().1,
        51,
        "did not reach fallback during outage"
    );
    assert!(
        outage.windows(2).all(|w| w[1].1 <= w[0].1),
        "fade not monotonic"
    );

    assert_eq!(
        series.last().unwrap().1,
        255,
        "did not recover after reconnect"
    );
    assert!(
        stats.mqtt_connects >= 2 && stats.mqtt_disconnects >= 1,
        "{stats:?}"
    );
    assert_eq!(stats.mqtt_malformed, 3, "{stats:?}");
    assert_eq!(stats.failovers, 1, "{stats:?}");
}
