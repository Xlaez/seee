//! `show-core`: the pure, deterministic half of showrunner.
//!
//! No sockets, threads, async runtimes, or clocks live here; time is always
//! injected. Everything on a real-time path (`Engine::tick`, protocol
//! encoders, `Pacer`) is allocation-free in steady state, which
//! `tests/zero_alloc.rs` enforces with a counting global allocator.

pub mod audio;
pub mod config;
pub mod dmx;
pub mod engine;
pub mod event;
pub mod pacing;
pub mod protocol;

pub use config::{ConfigError, ShowConfig, ShowSnapshot};
pub use dmx::{DmxFrame, SLOTS, Universe};
pub use engine::{CueTelemetry, Engine, NodeHealth, NodeTelemetry, Telemetry};
pub use event::{AudioCommand, ControlEvent, CueKey, NodeIdx};
pub use pacing::Pacer;
