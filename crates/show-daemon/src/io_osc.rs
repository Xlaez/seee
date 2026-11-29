//! I/O plane: OSC over UDP → `ControlEvent`s on a bounded channel.
//!
//! Runs on tokio. It may allocate, but it never blocks the core: when the
//! channel is full the event is dropped and counted.

use std::sync::Arc;
use std::time::Instant;

use crossbeam_channel::{Sender, TrySendError};
use rosc::{OscPacket, OscType};
use show_core::ControlEvent;
use tokio::net::UdpSocket;
use tokio::sync::watch;

use crate::Installed;
use crate::stats::{self, Stats};

pub(crate) async fn run(
    socket: UdpSocket,
    view: watch::Receiver<Installed>,
    events: Sender<ControlEvent>,
    stats: Arc<Stats>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut buf = vec![0u8; 65_536];
    loop {
        tokio::select! {
            r = socket.recv_from(&mut buf) => match r {
                Ok((n, _peer)) => {
                    let at = Instant::now();
                    stats::add(&stats.osc_packets, 1);
                    match rosc::decoder::decode_udp(&buf[..n]) {
                        Ok((_, packet)) => {
                            let installed = view.borrow().clone();
                            dispatch(&packet, at, &installed, &events, &stats);
                        }
                        Err(_) => stats::add(&stats.osc_decode_errors, 1),
                    }
                }
                // e.g. WSAECONNRESET on Windows after an ICMP unreachable; keep going.
                Err(e) => tracing::debug!("osc recv error: {e}"),
            },
            _ = shutdown.changed() => break,
        }
    }
}

fn dispatch(
    packet: &OscPacket,
    at: Instant,
    installed: &Installed,
    events: &Sender<ControlEvent>,
    stats: &Stats,
) {
    match packet {
        OscPacket::Bundle(b) => {
            for p in &b.content {
                dispatch(p, at, installed, events, stats);
            }
        }
        OscPacket::Message(m) => {
            let node = installed.snapshot.osc_addresses.get(&m.addr).copied();
            let value = m.args.first().and_then(osc_value);
            let (Some(node), Some(value)) = (node, value) else {
                stats::add(&stats.osc_unmapped, 1);
                return;
            };
            let ev = ControlEvent::Sensor {
                generation: installed.generation,
                node,
                value,
                at,
            };
            match events.try_send(ev) {
                Ok(()) => stats::add(&stats.events_sent, 1),
                Err(TrySendError::Full(_)) => stats::add(&stats.events_dropped, 1),
                Err(TrySendError::Disconnected(_)) => {}
            }
        }
    }
}

/// Extract a finite reading from the first OSC argument.
fn osc_value(arg: &OscType) -> Option<f32> {
    let v = match *arg {
        OscType::Float(f) => f,
        OscType::Double(d) => d as f32,
        OscType::Int(i) => i as f32,
        OscType::Long(l) => l as f32,
        OscType::Bool(b) => f32::from(u8::from(b)),
        _ => return None,
    };
    v.is_finite().then_some(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_numeric_args() {
        assert_eq!(osc_value(&OscType::Float(0.5)), Some(0.5));
        assert_eq!(osc_value(&OscType::Double(0.25)), Some(0.25));
        assert_eq!(osc_value(&OscType::Int(1)), Some(1.0));
        assert_eq!(osc_value(&OscType::Bool(true)), Some(1.0));
        assert_eq!(osc_value(&OscType::Float(f32::NAN)), None);
        assert_eq!(osc_value(&OscType::String("x".into())), None);
    }
}
