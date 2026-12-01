//! I/O plane: MIDI input.
//!
//! Every `[[input.midi]]` gets one parse task fed raw byte chunks through a
//! bounded channel, from either of two producers:
//!
//! - **hardware** (`--features midi`): midir's callback `try_send`s each
//!   message (never blocking midir's thread). A watcher thread keeps the
//!   named port open, notices when it disappears, and re-scans every 2 s.
//!   Builds without the feature log one warning and never open hardware, so
//!   headless CI can't panic on missing devices.
//! - **virtual** ([`MidiInjector`], via `DaemonHandle::midi_input`): raw
//!   bytes go through the exact same parser path (tests, bridges).

use std::sync::Arc;
use std::time::Instant;

use crossbeam_channel::Sender;
use show_core::ControlEvent;
use show_core::protocol::midi::MidiParser;
use tokio::sync::{mpsc, watch};

use crate::Installed;
use crate::stats::{self, Stats};

/// Buffered byte chunks per MIDI input before new ones are dropped.
const CHUNK_CAPACITY: usize = 1024;

pub(crate) struct MidiChunk {
    at: Instant,
    bytes: Vec<u8>,
}

/// Feeds raw MIDI bytes into a `[[input.midi]]` as if they came from its port.
#[derive(Clone)]
pub struct MidiInjector {
    tx: mpsc::Sender<MidiChunk>,
    stats: Arc<Stats>,
}

impl MidiInjector {
    /// Queue raw bytes (any framing: running status, partial messages and
    /// interleaved real-time bytes are all fine). Returns `false` if dropped.
    pub fn send(&self, bytes: &[u8]) -> bool {
        let ok = self
            .tx
            .try_send(MidiChunk {
                at: Instant::now(),
                bytes: bytes.to_vec(),
            })
            .is_ok();
        if !ok {
            stats::add(&self.stats.midi_dropped, 1);
        }
        ok
    }
}

pub(crate) fn channel(stats: Arc<Stats>) -> (MidiInjector, mpsc::Receiver<MidiChunk>) {
    let (tx, rx) = mpsc::channel(CHUNK_CAPACITY);
    (MidiInjector { tx, stats }, rx)
}

pub(crate) async fn run(
    mut rx: mpsc::Receiver<MidiChunk>,
    view: watch::Receiver<Installed>,
    events: Sender<ControlEvent>,
    stats: Arc<Stats>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut parser = MidiParser::new();
    loop {
        let chunk = tokio::select! {
            c = rx.recv() => match c { Some(c) => c, None => return },
            _ = shutdown.changed() => return,
        };
        let installed = view.borrow().clone();
        let before = parser.malformed;
        for &b in &chunk.bytes {
            let Some(msg) = parser.push(b) else { continue };
            stats::add(&stats.midi_messages, 1);
            let (key, value) = msg.to_sensor();
            let Some(&node) = installed.snapshot.midi_map.get(&key) else {
                stats::add(&stats.midi_unmapped, 1);
                continue;
            };
            let ev = ControlEvent::Sensor {
                generation: installed.generation,
                node,
                value,
                at: chunk.at,
            };
            crate::emit(&events, &stats, ev);
        }
        stats::add(&stats.midi_malformed, parser.malformed - before);
    }
}

/// Names of the MIDI input ports the OS currently offers.
#[cfg(feature = "midi")]
pub fn list_ports() -> Result<Vec<String>, String> {
    let input = midir::MidiInput::new("showrunner-list").map_err(|e| e.to_string())?;
    Ok(input
        .ports()
        .iter()
        .filter_map(|p| input.port_name(p).ok())
        .collect())
}

#[cfg(feature = "midi")]
pub(crate) mod hardware {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    use std::thread::JoinHandle;
    use std::time::{Duration, Instant};

    use midir::{MidiInput, MidiInputConnection};

    use super::{MidiChunk, MidiInjector};
    use crate::stats::{self, Stats};

    const RESCAN: Duration = Duration::from_secs(2);

    fn find_port(want: &str) -> Option<(MidiInput, midir::MidiInputPort, String)> {
        let input = MidiInput::new("showrunner").ok()?;
        let want = want.to_ascii_lowercase();
        let port = input.ports().into_iter().find(|p| {
            input
                .port_name(p)
                .is_ok_and(|n| n.to_ascii_lowercase().contains(&want))
        })?;
        let name = input.port_name(&port).ok()?;
        Some((input, port, name))
    }

    fn still_present(name: &str) -> bool {
        MidiInput::new("showrunner-probe")
            .map(|i| {
                i.ports()
                    .iter()
                    .any(|p| i.port_name(p).is_ok_and(|n| n == name))
            })
            .unwrap_or(false)
    }

    /// Keep `port` (a name substring) connected while `running`.
    pub(crate) fn spawn(
        port: String,
        injector: MidiInjector,
        running: Arc<AtomicBool>,
        stats: Arc<Stats>,
    ) -> std::io::Result<JoinHandle<()>> {
        std::thread::Builder::new()
            .name("showrunner-midi".into())
            .spawn(move || {
                let mut warned = false;
                let nap = |d: Duration| {
                    let end = Instant::now() + d;
                    while running.load(Relaxed) && Instant::now() < end {
                        std::thread::sleep(Duration::from_millis(100));
                    }
                };
                while running.load(Relaxed) {
                    let Some((input, p, name)) = find_port(&port) else {
                        if !warned {
                            tracing::warn!(
                                "MIDI port matching `{port}` not found; rescanning every {RESCAN:?}"
                            );
                            warned = true;
                        }
                        nap(RESCAN);
                        continue;
                    };
                    let tx = injector.tx.clone();
                    let drops = injector.stats.clone();
                    let conn: Result<MidiInputConnection<()>, _> = input.connect(
                        &p,
                        "showrunner-in",
                        move |_ts, bytes, _| {
                            let chunk = MidiChunk {
                                at: Instant::now(),
                                bytes: bytes.to_vec(),
                            };
                            if tx.try_send(chunk).is_err() {
                                stats::add(&drops.midi_dropped, 1);
                            }
                        },
                        (),
                    );
                    match conn {
                        Ok(conn) => {
                            tracing::info!("MIDI input `{name}` connected");
                            stats::add(&stats.midi_connects, 1);
                            warned = false;
                            while running.load(Relaxed) && still_present(&name) {
                                nap(Duration::from_secs(1));
                            }
                            drop(conn);
                            if running.load(Relaxed) {
                                stats::add(&stats.midi_disconnects, 1);
                                tracing::warn!("MIDI input `{name}` disappeared; rescanning");
                            }
                        }
                        Err(e) => {
                            tracing::warn!("MIDI input `{name}`: connect failed: {e}");
                            nap(RESCAN);
                        }
                    }
                }
            })
    }
}
