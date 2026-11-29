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

/// Commands from the core to the audio engine (fed through an `rtrb` ring).
/// Milestone 0 defines the shape only; no cues emit audio yet.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AudioCommand {
    Play { cue: u16, fade_in_ms: u32 },
    Stop { cue: u16, fade_out_ms: u32 },
    SetBusGain { bus: u8, gain: f32 },
}
