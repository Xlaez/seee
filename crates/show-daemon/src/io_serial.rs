//! I/O plane: newline-delimited serial sensor frames (`<sensor_id>:<value>\n`)
//! from ESP32/Arduino boards → `ControlEvent`s.
//!
//! A port that disappears (cable yanked, board reset) is reopened with
//! exponential backoff. While it is gone no events flow, so the core's
//! heartbeat watchdog fails the affected nodes over on its own. This task
//! never needs to tell the core anything.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crossbeam_channel::Sender;
use show_core::ControlEvent;
use show_core::config::SerialInputConfig;
use show_core::protocol::serial::{LineFramer, parse_frame};
use tokio::io::AsyncReadExt;
use tokio::sync::watch;
use tokio_serial::SerialPortBuilderExt;

use crate::Installed;
use crate::stats::{self, Stats};

const MIN_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(2);

enum Ended {
    Shutdown,
    Disconnected(String),
}

pub(crate) async fn run(
    cfg: SerialInputConfig,
    view: watch::Receiver<Installed>,
    events: Sender<ControlEvent>,
    stats: Arc<Stats>,
    mut shutdown: watch::Receiver<bool>,
) {
    let path = cfg.path.as_str();
    let mut backoff = MIN_BACKOFF;
    let mut warned = false;
    loop {
        // Baud is meaningless on a pseudo-terminal, and macOS rejects setting
        // it there (IOSSIOSPEED → ENOTTY), so virtual ports open with 0.
        let baud = if is_pty(path) { 0 } else { cfg.baud_rate };
        match tokio_serial::new(path, baud).open_native_async() {
            Ok(port) => {
                tracing::info!("serial {path} connected at {} baud", cfg.baud_rate);
                stats::add(&stats.serial_connects, 1);
                backoff = MIN_BACKOFF;
                warned = false;
                match read_port(port, &view, &events, &stats, &mut shutdown).await {
                    Ended::Shutdown => return,
                    Ended::Disconnected(why) => {
                        stats::add(&stats.serial_disconnects, 1);
                        tracing::warn!("serial {path} disconnected ({why}); reconnecting");
                    }
                }
            }
            Err(e) if !warned => {
                tracing::warn!("serial {path} unavailable ({e}); retrying with backoff");
                warned = true;
            }
            Err(e) => tracing::debug!("serial {path} still unavailable: {e}"),
        }
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = shutdown.changed() => return,
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// `true` if `path` resolves to a pseudo-terminal (e.g. a `socat` virtual
/// cable): `/dev/pts/N` on Linux, `/dev/ttysNNN` on macOS.
fn is_pty(path: &str) -> bool {
    let Ok(real) = std::fs::canonicalize(path) else {
        return false;
    };
    let real = real.to_string_lossy();
    real.starts_with("/dev/pts/")
        || (real.starts_with("/dev/ttys") && real[9..].bytes().all(|b| b.is_ascii_digit()))
}

async fn read_port(
    mut port: tokio_serial::SerialStream,
    view: &watch::Receiver<Installed>,
    events: &Sender<ControlEvent>,
    stats: &Stats,
    shutdown: &mut watch::Receiver<bool>,
) -> Ended {
    let mut framer = LineFramer::new();
    let mut buf = [0u8; 1024];
    loop {
        let n = tokio::select! {
            r = port.read(&mut buf) => match r {
                Ok(0) => return Ended::Disconnected("end of stream".into()),
                Ok(n) => n,
                Err(e) => return Ended::Disconnected(e.to_string()),
            },
            _ = shutdown.changed() => return Ended::Shutdown,
        };
        let at = Instant::now();
        let installed = view.borrow().clone();
        framer.push(&buf[..n], |line| {
            stats::add(&stats.serial_lines, 1);
            let Ok((id, value)) = line.and_then(parse_frame) else {
                stats::add(&stats.serial_malformed, 1);
                return;
            };
            let Some(&node) = installed.snapshot.serial_addresses.get(id) else {
                stats::add(&stats.serial_unmapped, 1);
                return;
            };
            let ev = ControlEvent::Sensor {
                generation: installed.generation,
                node,
                value,
                at,
            };
            crate::emit(events, stats, ev);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::is_pty;

    #[test]
    fn real_devices_and_missing_paths_are_not_ptys() {
        assert!(!is_pty("/definitely/not/a/device"));
        assert!(!is_pty("/dev/null"));
    }
}
