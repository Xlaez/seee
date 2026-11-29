//! Best-effort OS scheduling hints for the real-time threads (core, lighting
//! pacer, audio). Called once when each thread starts, never inside a tick.
//!
//! On macOS, ordinary threads' `thread::sleep` wake-ups are coalesced. On
//! GitHub's macOS runners a 22.7 ms sleep overshot by 30–73 ms (p50–p90),
//! turning the 44 Hz pacer into ~15 Hz, and the QoS class alone did not
//! help. Mach's `THREAD_TIME_CONSTRAINT_POLICY` (what Core Audio uses, no
//! privileges needed) brought the same sleep to a p50 overshoot of 0.04 ms
//! and p99 under 3 ms. We declare each thread's real period and a small
//! computation budget; if the kernel refuses, fall back to the
//! user-interactive QoS class.
//!
//! Linux and Windows timers are already precise enough at 44/60 Hz without
//! privileges. SCHED_FIFO / MMCSS remain on the roadmap.

use std::time::Duration;

/// How the current thread was promoted, if at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(target_os = "macos"), allow(dead_code))] // promotions only exist on macOS today
pub(crate) enum Promotion {
    /// macOS Mach time-constraint (real-time) policy.
    TimeConstraint,
    /// macOS user-interactive QoS class (fallback).
    Qos,
    /// Not supported or refused on this platform.
    None,
}

/// Promote the calling thread, which wakes every `period`.
pub(crate) fn promote_current_thread(period: Duration) -> Promotion {
    #[cfg(target_os = "macos")]
    {
        if mac::time_constraint(period) {
            return Promotion::TimeConstraint;
        }
        if mac::qos_user_interactive() {
            return Promotion::Qos;
        }
        Promotion::None
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = period;
        Promotion::None
    }
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code, deprecated)] // libc marks the Mach helpers deprecated in favour of `mach2`.
mod mac {
    use std::time::Duration;

    unsafe extern "C" {
        // <mach/mach_port.h>; not exposed by `libc`.
        fn mach_port_deallocate(
            task: libc::mach_port_t,
            name: libc::mach_port_t,
        ) -> libc::kern_return_t;
    }

    fn ns_to_abs(ns: u128) -> u32 {
        let mut tb = libc::mach_timebase_info { numer: 0, denom: 0 };
        // SAFETY: writes into the valid, properly aligned struct we pass.
        unsafe { libc::mach_timebase_info(&mut tb) };
        if tb.numer == 0 {
            return 0;
        }
        (ns * u128::from(tb.denom) / u128::from(tb.numer)).min(u128::from(u32::MAX)) as u32
    }

    pub(super) fn time_constraint(period: Duration) -> bool {
        let period_ns = period.as_nanos();
        let policy = libc::thread_time_constraint_policy {
            period: ns_to_abs(period_ns),
            // Our ticks take microseconds; ask for little so the kernel keeps
            // honouring the policy instead of demoting a "greedy" thread.
            computation: ns_to_abs((period_ns / 8).min(1_000_000)),
            constraint: ns_to_abs((period_ns / 2).min(5_000_000)),
            preemptible: 1,
        };
        // SAFETY: `policy` is a valid thread_time_constraint_policy that
        // outlives the call, and the count matches its flavor. We release the
        // send right that mach_thread_self() returns.
        unsafe {
            let thread = libc::mach_thread_self();
            let rc = libc::thread_policy_set(
                thread,
                libc::THREAD_TIME_CONSTRAINT_POLICY as libc::thread_policy_flavor_t,
                &policy as *const libc::thread_time_constraint_policy as libc::thread_policy_t,
                libc::THREAD_TIME_CONSTRAINT_POLICY_COUNT,
            );
            mach_port_deallocate(libc::mach_task_self(), thread);
            rc == libc::KERN_SUCCESS
        }
    }

    pub(super) fn qos_user_interactive() -> bool {
        // SAFETY: affects only the calling thread's QoS class; no pointers.
        unsafe {
            libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE, 0)
                == 0
        }
    }
}
