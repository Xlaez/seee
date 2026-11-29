//! Best-effort OS scheduling hints for the real-time threads (core, lighting
//! pacer, audio). Called once when each thread starts, never inside a tick.
//!
//! macOS coalesces timers for ordinary-QoS threads, so `thread::sleep` can
//! wake a frame or more late. That was observed on CI as a ~15 Hz "44 Hz"
//! pacer. Marking the thread `QOS_CLASS_USER_INTERACTIVE` opts it out of
//! coalescing. Linux and Windows timers are already precise enough at 44/60 Hz
//! without privileges. SCHED_FIFO / MMCSS remain on the roadmap.

/// Returns `true` if the current thread was promoted.
pub(crate) fn promote_current_thread() -> bool {
    #[cfg(target_os = "macos")]
    {
        // SAFETY: plain FFI call that only affects the calling thread's QoS
        // class; it takes no pointers and has no memory-safety preconditions.
        #[allow(unsafe_code)]
        let rc = unsafe {
            libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE, 0)
        };
        rc == 0
    }
    #[cfg(not(target_os = "macos"))]
    {
        false
    }
}
