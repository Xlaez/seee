//! Messages that cross plane boundaries. Everything here is `Copy` and
//! fixed-size so sending/receiving never allocates or drops heap data.

use std::time::Instant;

/// Index of a sensor node within a specific [`crate::config::ShowSnapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NodeIdx(pub u16);

/// A normalized input event, produced by the I/O plane and consumed by the core.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ControlEvent {
    /// A sensor reading. `value` is the raw reading; the core clamps it to
    /// `0.0..=1.0` (non-finite values are dropped by the I/O plane).
    Sensor {
        /// Snapshot generation the `node` index refers to. The core drops
        /// events from a different generation instead of misrouting them.
        generation: u64,
        node: NodeIdx,
        value: f32,
        /// Monotonic receive timestamp, taken in the I/O plane.
        at: Instant,
    },
}

/// Stable identity of an audio cue: a hash of its `id`, so the same cue keeps
/// its key (and its playing voice) across snapshot hot-swaps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CueKey(pub u64);

impl CueKey {
    /// FNV-1a of the cue id.
    pub fn from_id(id: &str) -> Self {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in id.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01B3);
        }
        Self(h)
    }
}

/// Commands from the core to the audio engine, pushed through a lock-free
/// `rtrb` ring. `gain` is linear amplitude (`0.0..=1.0`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AudioCommand {
    /// Start (or restart) a cue's sound.
    Play {
        cue: CueKey,
        gain: f32,
        fade_in_ms: u32,
        looped: bool,
    },
    /// Fade a cue out and stop it.
    Stop { cue: CueKey, fade_out_ms: u32 },
    /// Tween a playing cue's gain.
    SetGain {
        cue: CueKey,
        gain: f32,
        tween_ms: u32,
    },
}
