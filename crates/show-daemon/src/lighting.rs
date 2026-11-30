//! Lighting pacer: a dedicated OS thread that reads the latest core frame
//! and emits Art-Net / sACN with a hard `<= lighting_hz` (max 44 Hz) cap.
//! Blocking std UDP sockets, fixed-size packet buffers, no allocation, no
//! logging in the loop (failures are counted in `Stats`).

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::JoinHandle;
use std::time::Instant;

use show_core::config::ShowSnapshot;
use show_core::protocol::artnet::ArtDmxEncoder;
use show_core::protocol::sacn::{self, SacnEncoder};
use show_core::{DmxFrame, Pacer, Universe};

use crate::io_artnet::Routes;
use crate::stats::{self, Stats};

struct SacnTarget {
    target: Option<SocketAddr>,
    encoder: SacnEncoder,
}

pub(crate) struct LightingThread {
    frames: triple_buffer::Output<DmxFrame>,
    artnet: Vec<SocketAddr>,
    /// Unicast routes from Art-Net discovery (sorted by universe), if enabled.
    discovered: Option<triple_buffer::Output<Routes>>,
    sacn: Vec<SacnTarget>,
    v4: UdpSocket,
    v6: Option<UdpSocket>,
    pacer: Pacer,
    stats: Arc<Stats>,
    running: Arc<AtomicBool>,
    epoch: Instant,
}

impl LightingThread {
    pub fn new(
        snapshot: &ShowSnapshot,
        frames: triple_buffer::Output<DmxFrame>,
        discovered: Option<triple_buffer::Output<Routes>>,
        stats: Arc<Stats>,
        running: Arc<AtomicBool>,
        epoch: Instant,
    ) -> std::io::Result<Self> {
        let v4 = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
        v4.set_multicast_ttl_v4(8)?;
        let wants_v6 = snapshot.artnet.iter().any(|a| a.target.is_ipv6())
            || snapshot
                .sacn
                .iter()
                .any(|s| s.target.is_some_and(|t| t.is_ipv6()));
        let v6 = if wants_v6 {
            Some(UdpSocket::bind((Ipv6Addr::UNSPECIFIED, 0))?)
        } else {
            None
        };
        Ok(Self {
            frames,
            artnet: snapshot.artnet.iter().map(|a| a.target).collect(),
            discovered,
            sacn: snapshot
                .sacn
                .iter()
                .map(|s| SacnTarget {
                    target: s.target,
                    encoder: SacnEncoder::new(s.cid, &s.source_name, s.priority),
                })
                .collect(),
            v4,
            v6,
            pacer: Pacer::new(snapshot.lighting_hz),
            stats,
            running,
            epoch,
        })
    }

    pub fn spawn(self) -> std::io::Result<JoinHandle<()>> {
        std::thread::Builder::new()
            .name("showrunner-lighting".into())
            .spawn(move || self.run())
    }

    fn run(mut self) {
        let how = crate::rt_priority::promote_current_thread(self.pacer.period());
        tracing::debug!("lighting thread scheduling: {how:?}");
        let mut artnet = ArtDmxEncoder::new();
        let mut sequence: u8 = 0;
        while self.running.load(Relaxed) {
            let now = self.epoch.elapsed();
            let due = self.pacer.next_due(now);
            if due > now {
                std::thread::sleep(due - now);
                continue;
            }
            if !self.pacer.try_fire(now) {
                continue;
            }
            // Art-Net reserves sequence 0 for "disabled"; share one counter.
            sequence = if sequence == u8::MAX { 1 } else { sequence + 1 };

            let frame = self.frames.read();
            let routes: &[(Universe, SocketAddr)] = match &mut self.discovered {
                Some(d) => &d.read().targets,
                None => &[],
            };
            let (mut sent, mut failed) = (0u64, 0u64);
            for u in &frame.universes {
                if (!self.artnet.is_empty() || !routes.is_empty())
                    && let Some(pkt) = artnet.encode(u.universe, sequence, &u.data)
                {
                    for &target in &self.artnet {
                        tally(
                            send(&self.v4, self.v6.as_ref(), pkt, target),
                            &mut sent,
                            &mut failed,
                        );
                    }
                    // Discovered nodes get only the universes they announced.
                    let first = routes.partition_point(|(r, _)| *r < u.universe);
                    for &(r, target) in &routes[first..] {
                        if r != u.universe {
                            break;
                        }
                        if self.artnet.contains(&target) {
                            continue; // already sent as a static target
                        }
                        tally(
                            send(&self.v4, self.v6.as_ref(), pkt, target),
                            &mut sent,
                            &mut failed,
                        );
                    }
                }
                for s in &mut self.sacn {
                    if let Some(pkt) = s.encoder.encode(u.universe, sequence, &u.data) {
                        let target = s
                            .target
                            .unwrap_or_else(|| SocketAddr::V4(sacn::multicast_addr(u.universe)));
                        tally(
                            send(&self.v4, self.v6.as_ref(), pkt, target),
                            &mut sent,
                            &mut failed,
                        );
                    }
                }
            }
            stats::add(&self.stats.packets_sent, sent);
            stats::add(&self.stats.send_errors, failed);
            stats::add(&self.stats.lighting_frames, 1);
        }
    }
}

fn send(v4: &UdpSocket, v6: Option<&UdpSocket>, pkt: &[u8], target: SocketAddr) -> bool {
    let sock = match target {
        SocketAddr::V4(_) => v4,
        SocketAddr::V6(_) => match v6 {
            Some(s) => s,
            None => return false,
        },
    };
    sock.send_to(pkt, target).is_ok()
}

fn tally(ok: bool, sent: &mut u64, failed: &mut u64) {
    if ok {
        *sent += 1;
    } else {
        *failed += 1;
    }
}
