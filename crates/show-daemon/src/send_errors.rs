//! Surfaces lighting send failures in the logs without touching the RT path.
//!
//! The lighting thread only counts failures (`Stats::send_errors`) and leaves
//! the raw errno of the latest one in `Stats::last_send_errno`. This tokio
//! task samples both once a second and logs a warning the first time an errno
//! appears (or changes), then an info line once failures stop. A steady
//! failure therefore logs once, not 44 times a second.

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

pub(crate) async fn run(stats: Arc<Stats>, mut shutdown: watch::Receiver<bool>) {
    let mut tick = tokio::time::interval(POLL_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut watch = SendErrorWatch::default();
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = shutdown.changed() => return,
        }
        let errno = stats.last_send_errno.load(Relaxed);
        let send_errors = stats.send_errors.load(Relaxed);
        match watch.observe(errno, send_errors) {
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
                clear(&stats, errno);
            }
            Report::Quiet => clear(&stats, errno),
            Report::StillFailing => {}
        }
    }
}

/// Reset the errno once failures have stopped, unless the lighting thread
/// stored a different one since we sampled it.
fn clear(stats: &Stats, observed: i32) {
    if observed != 0 {
        let _ = stats
            .last_send_errno
            .compare_exchange(observed, 0, Relaxed, Relaxed);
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
        assert!(hint(NO_OS_ERRNO).is_none());
    }

    #[test]
    fn should_clear_errno_only_if_unchanged_since_sampled() {
        let stats = Stats::default();
        stats.last_send_errno.store(65, Relaxed);
        clear(&stats, 13); // lighting stored a newer errno: keep it
        assert_eq!(stats.last_send_errno.load(Relaxed), 65);
        clear(&stats, 65);
        assert_eq!(stats.last_send_errno.load(Relaxed), 0);
    }
}
