//! Surfaces lighting send failures in the logs without touching the RT path.
//!
//! The lighting thread only counts failures (`Stats::send_errors`) and leaves
//! the raw errno of the latest one in `Stats::last_send_errno`, via
//! `Stats::record_send_failures`. This tokio task samples both once a second
//! (`Stats::sample_send_failures`, the paired reader) and logs a warning the
//! first time an errno appears (or changes), then an info line once failures
//! stop. A steady failure therefore logs once, not 44 times a second.
//!
//! Every atomic here has exactly one writer. The lighting thread owns
//! `send_errors` and `last_send_errno` (never cleared). This task owns
//! `send_errno_active`, the "failing right now" value that telemetry shows.
//! With no cross-thread clearing there is no window in which a short failure
//! can be sampled without its errno and then erased unlogged.

use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::MissedTickBehavior;

use crate::stats::{NO_OS_ERRNO, Stats};

const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// What one sample of the counters means for the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Report {
    /// New failures with an errno not yet logged: warn.
    Failing(i32),
    /// New failures, but this errno was already logged (or none recorded yet).
    StillFailing,
    /// No new failures since the last sample after `errno` was logged.
    Recovered(i32),
    /// No new failures and nothing outstanding.
    Quiet,
}

/// Rate-limiting state carried between samples.
#[derive(Debug, Default)]
pub(crate) struct SendErrorWatch {
    last_logged: i32,
    errors_seen: u64,
}

impl SendErrorWatch {
    pub(crate) fn observe(&mut self, errno: i32, send_errors: u64) -> Report {
        let new_failures = send_errors != self.errors_seen;
        self.errors_seen = send_errors;
        if new_failures {
            if errno != 0 && errno != self.last_logged {
                self.last_logged = errno;
                return Report::Failing(errno);
            }
            return Report::StillFailing;
        }
        match std::mem::take(&mut self.last_logged) {
            0 => Report::Quiet,
            logged => Report::Recovered(logged),
        }
    }
}

/// Human-readable description of a stored errno, e.g. for telemetry.
pub(crate) fn describe(errno: i32) -> String {
    if errno == NO_OS_ERRNO {
        "send failed without an OS error code (no socket for the target's address family)".into()
    } else {
        io::Error::from_raw_os_error(errno).to_string()
    }
}

/// Likely-cause hint for errors that usually mean "the OS refused to let us
/// talk to the LAN" rather than "the target is down".
pub(crate) fn hint(errno: i32) -> Option<&'static str> {
    if errno == NO_OS_ERRNO {
        return None;
    }
    // macOS Local Network privacy denials surface as EHOSTUNREACH, so on
    // macOS that is the likeliest cause; elsewhere it is a routing problem.
    const LOCAL_NETWORK: &str = "macOS Local Network privacy may be blocking LAN \
        unicast/multicast: enable the app that launched showrunner (Terminal, VS Code, ...) \
        under System Settings > Privacy & Security > Local Network, then relaunch that app";
    match io::Error::from_raw_os_error(errno).kind() {
        io::ErrorKind::HostUnreachable | io::ErrorKind::NetworkUnreachable => {
            Some(if cfg!(target_os = "macos") {
                LOCAL_NETWORK
            } else {
                "check the output target address and routing table"
            })
        }
        // The lighting socket does not enable SO_BROADCAST, so a broadcast
        // target is refused with EACCES; a firewall can also cause it.
        io::ErrorKind::PermissionDenied => Some(
            "the OS refused the send: broadcast targets (e.g. x.x.x.255) are not supported for \
             static outputs (use the node's unicast IP or [output.artnet_discovery]), or a \
             firewall is blocking it",
        ),
        _ => None,
    }
}

/// One sample: read the lighting counters in the paired order, classify, and
/// publish the watcher-owned `send_errno_active`.
pub(crate) fn step(watch: &mut SendErrorWatch, stats: &Stats) -> Report {
    let (send_errors, errno) = stats.sample_send_failures();
    let report = watch.observe(errno, send_errors);
    let active = match report {
        Report::Failing(code) => code,
        Report::StillFailing => errno,
        Report::Recovered(_) | Report::Quiet => 0,
    };
    stats.send_errno_active.store(active, Relaxed);
    report
}

pub(crate) async fn run(stats: Arc<Stats>, mut shutdown: watch::Receiver<bool>) {
    let mut tick = tokio::time::interval(POLL_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut watch = SendErrorWatch::default();
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = shutdown.changed() => return,
        }
        let report = step(&mut watch, &stats);
        let send_errors = stats.send_errors.load(Relaxed);
        match report {
            Report::Failing(code) => match hint(code) {
                Some(h) => tracing::warn!(
                    errno = code,
                    send_errors,
                    hint = h,
                    "lighting send failing: {}",
                    describe(code)
                ),
                None => tracing::warn!(
                    errno = code,
                    send_errors,
                    "lighting send failing: {}",
                    describe(code)
                ),
            },
            Report::Recovered(code) => {
                tracing::info!(errno = code, send_errors, "lighting sends recovered");
            }
            Report::Quiet | Report::StillFailing => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_log_each_failure_episode_once_and_report_recovery() {
        // (errno, send_errors) samples → expected report, in order.
        let steps: &[(&str, i32, u64, Report)] = &[
            ("idle at boot", 0, 0, Report::Quiet),
            ("first failure warns", 65, 10, Report::Failing(65)),
            ("same errno is not re-logged", 65, 54, Report::StillFailing),
            ("different errno warns again", 13, 98, Report::Failing(13)),
            ("counter stops: recovered", 13, 98, Report::Recovered(13)),
            ("stays quiet after recovery", 0, 98, Report::Quiet),
            (
                "same errno regresses: warns again",
                13,
                120,
                Report::Failing(13),
            ),
            (
                "cleared errno mid-episode stays quiet",
                0,
                150,
                Report::StillFailing,
            ),
            ("recovers again", 0, 150, Report::Recovered(13)),
        ];
        let mut w = SendErrorWatch::default();
        for &(name, errno, errors, want) in steps {
            assert_eq!(w.observe(errno, errors), want, "step: {name}");
        }
    }

    #[test]
    fn should_not_warn_when_errors_rise_without_an_errno() {
        let mut w = SendErrorWatch::default();
        assert_eq!(w.observe(0, 5), Report::StillFailing);
        assert_eq!(w.observe(0, 5), Report::Quiet);
    }

    #[test]
    fn should_describe_os_errors_and_the_no_errno_sentinel() {
        assert!(describe(NO_OS_ERRNO).contains("without an OS error"));
        #[cfg(target_os = "macos")] // `libc` is a macOS-only dependency
        assert_eq!(
            describe(libc::EHOSTUNREACH),
            io::Error::from_raw_os_error(libc::EHOSTUNREACH).to_string()
        );
    }

    #[test]
    fn should_hint_for_host_unreachable_but_not_for_connection_refused() {
        #[cfg(target_os = "macos")] // `libc` is a macOS-only dependency
        {
            assert!(hint(libc::EHOSTUNREACH).unwrap().contains("Local Network"));
            assert!(hint(libc::EACCES).unwrap().contains("broadcast"));
            assert!(hint(libc::ECONNREFUSED).is_none());
        }
        #[cfg(target_os = "linux")] // fixed Linux errno values (the Pi / N100 targets)
        {
            const EACCES: i32 = 13;
            const ENETUNREACH: i32 = 101;
            const ECONNREFUSED: i32 = 111;
            const EHOSTUNREACH: i32 = 113;
            assert!(hint(EHOSTUNREACH).unwrap().contains("routing"));
            assert!(hint(ENETUNREACH).unwrap().contains("routing"));
            assert!(hint(EACCES).unwrap().contains("broadcast"));
            assert!(hint(ECONNREFUSED).is_none());
            assert!(
                describe(EHOSTUNREACH)
                    .to_lowercase()
                    .contains("no route to host")
            );
        }
        #[cfg(windows)] // Winsock codes
        {
            const WSAEACCES: i32 = 10013;
            const WSAEHOSTUNREACH: i32 = 10065;
            const WSAECONNREFUSED: i32 = 10061;
            assert!(hint(WSAEHOSTUNREACH).unwrap().contains("routing"));
            assert!(hint(WSAEACCES).unwrap().contains("broadcast"));
            assert!(hint(WSAECONNREFUSED).is_none());
        }
        assert!(hint(NO_OS_ERRNO).is_none());
    }

    /// Regression: a one-frame failure must be logged and shown. Before the
    /// single-writer protocol, a sample landing between the count bump and the
    /// errno store saw `StillFailing` with errno 0. The next quiet sample then
    /// cleared the errno, so the failure was never logged.
    #[test]
    fn should_log_and_show_a_single_transient_failure() {
        let stats = Stats::default();
        let mut w = SendErrorWatch::default();
        assert_eq!(step(&mut w, &stats), Report::Quiet);

        stats.record_send_failures(1, 113);
        assert_eq!(step(&mut w, &stats), Report::Failing(113));
        assert_eq!(stats.send_errno_active.load(Relaxed), 113);

        assert_eq!(step(&mut w, &stats), Report::Recovered(113));
        assert_eq!(stats.send_errno_active.load(Relaxed), 0);
        assert_eq!(
            stats.last_send_errno.load(Relaxed),
            113,
            "raw errno is never cleared"
        );
        assert_eq!(step(&mut w, &stats), Report::Quiet);
    }

    /// Regression: the same errno recurring right after recovery must warn
    /// again. The old compare-and-swap clear could erase it (ABA on the value).
    #[test]
    fn should_warn_again_when_the_same_errno_recurs_after_recovery() {
        let stats = Stats::default();
        let mut w = SendErrorWatch::default();
        stats.record_send_failures(3, 13);
        assert_eq!(step(&mut w, &stats), Report::Failing(13));
        assert_eq!(step(&mut w, &stats), Report::Recovered(13));
        stats.record_send_failures(1, 13);
        assert_eq!(step(&mut w, &stats), Report::Failing(13));
        assert_eq!(stats.send_errno_active.load(Relaxed), 13);
    }

    /// The publish/sample pair under real concurrency: a sample that sees a
    /// failure count must also see an errno (release/acquire pairing).
    #[test]
    fn should_never_sample_failures_without_an_errno() {
        use std::sync::atomic::{AtomicBool, Ordering::Relaxed as R};
        let stats = Arc::new(Stats::default());
        let done = Arc::new(AtomicBool::new(false));
        let (s, d) = (stats.clone(), done.clone());
        let writer = std::thread::spawn(move || {
            for i in 0..200_000u32 {
                s.record_send_failures(1, if i % 2 == 0 { 13 } else { 65 });
            }
            d.store(true, R);
        });
        let mut samples = 0u64;
        while !done.load(R) {
            let (count, errno) = stats.sample_send_failures();
            assert!(
                count == 0 || errno != 0,
                "count {count} sampled without its errno"
            );
            samples += 1;
        }
        writer.join().unwrap();
        assert!(samples > 0);
        assert_eq!(stats.sample_send_failures().0, 200_000);
    }
}
