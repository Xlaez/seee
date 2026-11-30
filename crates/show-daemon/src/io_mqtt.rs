//! I/O plane: MQTT sensor input (`rumqttc`, MQTT 3.1.1, QoS 0).
//!
//! Each `[[input.mqtt]]` broker gets one client that subscribes to every
//! `protocol = "mqtt"` node's topic and turns numeric payloads into
//! `ControlEvent`s. If the broker drops or is unreachable, the loop retries
//! with 200 ms → 5 s exponential backoff and re-subscribes on every
//! CONNACK. Meanwhile no events flow, so the core's watchdog fails the
//! affected nodes over. No special case is needed.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use crossbeam_channel::Sender;
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use show_core::ControlEvent;
use show_core::config::MqttInputConfig;
use show_core::protocol::mqtt::parse_payload;
use tokio::sync::watch;

use crate::Installed;
use crate::stats::{self, Stats};

const MIN_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

fn client_id(cfg: &MqttInputConfig) -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    cfg.client_id.clone().unwrap_or_else(|| {
        format!(
            "showrunner-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        )
    })
}

pub(crate) async fn run(
    cfg: MqttInputConfig,
    view: watch::Receiver<Installed>,
    events: Sender<ControlEvent>,
    stats: Arc<Stats>,
    mut shutdown: watch::Receiver<bool>,
) {
    let broker = format!("{}:{}", cfg.host, cfg.port);
    let mut opts = MqttOptions::new(client_id(&cfg), cfg.host.clone(), cfg.port);
    opts.set_keep_alive(Duration::from_secs(cfg.keep_alive_s));
    opts.set_clean_session(true);
    let (client, mut eventloop) = AsyncClient::new(opts, 256);
    let mut backoff = MIN_BACKOFF;
    let mut connected = false;
    let mut warned = false;
    loop {
        let polled = tokio::select! {
            r = eventloop.poll() => r,
            _ = shutdown.changed() => return,
        };
        match polled {
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                connected = true;
                warned = false;
                backoff = MIN_BACKOFF;
                stats::add(&stats.mqtt_connects, 1);
                // Subscribe to the topics of the *current* snapshot.
                let topics: Vec<String> =
                    view.borrow().snapshot.mqtt_topics.keys().cloned().collect();
                for t in &topics {
                    if let Err(e) = client.try_subscribe(t.clone(), QoS::AtMostOnce) {
                        tracing::warn!("mqtt {broker}: subscribe {t} failed: {e}");
                    }
                }
                tracing::info!(
                    "mqtt {broker} connected; subscribed to {} topic(s)",
                    topics.len()
                );
            }
            Ok(Event::Incoming(Packet::Publish(p))) => {
                let at = Instant::now();
                stats::add(&stats.mqtt_messages, 1);
                let installed = view.borrow().clone();
                let Some(&node) = installed.snapshot.mqtt_topics.get(&p.topic) else {
                    stats::add(&stats.mqtt_unmapped, 1);
                    continue;
                };
                let Some(value) = parse_payload(&p.payload) else {
                    stats::add(&stats.mqtt_malformed, 1);
                    continue;
                };
                let ev = ControlEvent::Sensor {
                    generation: installed.generation,
                    node,
                    value,
                    at,
                };
                crate::emit(&events, &stats, ev);
            }
            Ok(_) => {}
            Err(e) => {
                if connected {
                    connected = false;
                    stats::add(&stats.mqtt_disconnects, 1);
                    tracing::warn!("mqtt {broker} disconnected ({e}); reconnecting");
                } else if !warned {
                    warned = true;
                    tracing::warn!("mqtt {broker} unavailable ({e}); retrying with backoff");
                }
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = shutdown.changed() => return,
                }
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
    }
}
