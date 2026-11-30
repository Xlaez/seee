//! Lighting pacer: a dedicated OS thread that reads the latest core frame
//! and emits Art-Net / sACN with a hard `<= lighting_hz` (max 44 Hz) cap.
//! Blocking std UDP sockets, fixed-size packet buffers, no allocation, no
//! logging in the loop (failures are counted in `Stats` and the raw errno of
//! the latest one is published with `Stats::record_send_failures`, for
//! `send_errors.rs` to log from a non-real-time task).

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
use crate::stats::{self, NO_OS_ERRNO, Stats};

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
            let mut tally = Tally::default();
            for u in &frame.universes {
                if (!self.artnet.is_empty() || !routes.is_empty())
                    && let Some(pkt) = artnet.encode(u.universe, sequence, &u.data)
                {
                    for &target in &self.artnet {
                        tally.record(send(&self.v4, self.v6.as_ref(), pkt, target));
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
                        tally.record(send(&self.v4, self.v6.as_ref(), pkt, target));
                    }
                }
                for s in &mut self.sacn {
                    if let Some(pkt) = s.encoder.encode(u.universe, sequence, &u.data) {
                        let target = s
                            .target
                            .unwrap_or_else(|| SocketAddr::V4(sacn::multicast_addr(u.universe)));
                        tally.record(send(&self.v4, self.v6.as_ref(), pkt, target));
                    }
                }
            }
            tally.publish(&self.stats);
            stats::add(&self.stats.lighting_frames, 1);
        }
    }
}

/// Send one datagram. On failure returns the raw OS errno (or
/// [`NO_OS_ERRNO`]); `io::Error` for an OS error is a plain integer
/// internally, so this path does not allocate.
fn send(v4: &UdpSocket, v6: Option<&UdpSocket>, pkt: &[u8], target: SocketAddr) -> Result<(), i32> {
    let sock = match target {
        SocketAddr::V4(_) => v4,
        SocketAddr::V6(_) => match v6 {
            Some(s) => s,
            None => return Err(NO_OS_ERRNO),
        },
    };
    match sock.send_to(pkt, target) {
        Ok(_) => Ok(()),
        Err(e) => Err(e.raw_os_error().unwrap_or(NO_OS_ERRNO)),
    }
}

/// Per-frame send accounting, flushed to [`Stats`] once per frame.
#[derive(Debug, Default)]
struct Tally {
    sent: u64,
    failed: u64,
    /// Errno of the last failure in this frame (`0` if none).
    errno: i32,
}

impl Tally {
    fn record(&mut self, result: Result<(), i32>) {
        match result {
            Ok(()) => self.sent += 1,
            Err(code) => {
                // Last failure wins. With several outputs failing for
                // different reasons only one errno surfaces per frame; target
                // order is fixed, so it is at least stable.
                self.failed += 1;
                self.errno = code;
            }
        }
    }

    fn publish(&self, stats: &Stats) {
        stats::add(&stats.packets_sent, self.sent);
        // Errno before count (see `record_send_failures`). Nothing ever clears
        // `last_send_errno`; "failing now" is the watcher's call.
        stats.record_send_failures(self.failed, self.errno);
    }
}

#[cfg(test)]
mod tests {
    //! The failing-send path runs inside the 44 Hz loop, so it is held to the
    //! same zero-allocation rule as `show-core/tests/zero_alloc.rs`.
    #![allow(unsafe_code)] // GlobalAlloc impl requires `unsafe`.

    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;
    use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
    use std::sync::atomic::Ordering::Relaxed;

    use super::{Tally, send};
    use crate::stats::{NO_OS_ERRNO, Stats};

    struct Counting;

    // Tracking is per thread and off by default, so the other unit tests in
    // this binary are unaffected by the global allocator below.
    thread_local! {
        static TRACKING: Cell<bool> = const { Cell::new(false) };
        static ALLOCS: Cell<usize> = const { Cell::new(0) };
    }

    fn note() {
        let _ = TRACKING.try_with(|t| {
            if t.get() {
                let _ = ALLOCS.try_with(|a| a.set(a.get() + 1));
            }
        });
    }

    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            note();
            unsafe { System.alloc(l) }
        }
        unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
            note();
            unsafe { System.alloc_zeroed(l) }
        }
        unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
            note();
            unsafe { System.realloc(p, l, n) }
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            note();
            unsafe { System.dealloc(p, l) }
        }
    }

    #[global_allocator]
    static GLOBAL: Counting = Counting;

    fn count_allocs(f: impl FnOnce()) -> usize {
        ALLOCS.with(|a| a.set(0));
        TRACKING.with(|t| t.set(true));
        f();
        TRACKING.with(|t| t.set(false));
        ALLOCS.with(|a| a.get())
    }

    fn v4_socket() -> (UdpSocket, SocketAddr) {
        let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = sock.local_addr().unwrap();
        (sock, addr)
    }

    #[test]
    fn should_detect_allocations_in_the_counter_itself() {
        let n = count_allocs(|| drop(std::hint::black_box(vec![1u8; 8])));
        assert!(n > 0, "counting allocator is not active");
    }

    #[test]
    fn should_record_os_errno_for_failed_send_without_allocating() {
        let (sock, target) = v4_socket();
        // Larger than any UDP datagram: the kernel rejects it (EMSGSIZE).
        let oversized = vec![0u8; 70_000];
        let small = [0u8; 18];
        let stats = Stats::default();
        let mut tally = Tally::default();

        let allocs = count_allocs(|| {
            tally.record(send(&sock, None, &oversized, target));
            tally.record(send(&sock, None, &small, target));
            tally.publish(&stats);
        });

        assert_eq!(allocs, 0, "failing send path allocated");
        assert_eq!((tally.sent, tally.failed), (1, 1));
        let errno = stats.last_send_errno.load(Relaxed);
        assert!(errno > 0, "expected a raw OS errno, got {errno}");
        assert_eq!(stats.send_errors.load(Relaxed), 1);
        assert_eq!(stats.packets_sent.load(Relaxed), 1);
    }

    #[test]
    fn should_store_sentinel_when_target_family_has_no_socket() {
        let (sock, _) = v4_socket();
        let v6_target: SocketAddr = "[::1]:6454".parse().unwrap();
        let mut tally = Tally::default();
        let allocs = count_allocs(|| tally.record(send(&sock, None, &[0u8; 18], v6_target)));
        assert_eq!(allocs, 0);
        assert_eq!((tally.failed, tally.errno), (1, NO_OS_ERRNO));
    }

    #[test]
    fn should_keep_errno_on_a_frame_with_no_failures() {
        let stats = Stats::default();
        stats.record_send_failures(1, 65);
        let mut tally = Tally::default();
        tally.record(Ok(()));
        tally.publish(&stats);
        // A healthy frame touches neither the errno nor the count.
        assert_eq!(stats.sample_send_failures(), (1, 65));
    }
}
