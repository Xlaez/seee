//! Audio engine plane. Milestone 0 ships only the trait and a null backend so
//! headless CI (no sound card, no ALSA headers) builds and runs. A `kira` /
//! `cpal` backend will implement [`AudioBackend`] behind a cargo feature.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::JoinHandle;
use std::time::Duration;

use show_core::AudioCommand;

use crate::stats::{self, Stats};

/// Capacity of the core → audio command ring.
pub const COMMAND_CAPACITY: usize = 256;

/// An audio output backend. `process` runs on the audio thread (or inside the
/// OS audio callback): it must not allocate, lock, or block.
pub trait AudioBackend: Send + 'static {
    fn name(&self) -> &'static str;
    /// Drain pending commands and render. Returns commands consumed.
    fn process(&mut self, commands: &mut rtrb::Consumer<AudioCommand>) -> u64;
}

/// Discards all commands. Used when no audio device is configured.
#[derive(Debug, Default)]
pub struct NullAudio;

impl AudioBackend for NullAudio {
    fn name(&self) -> &'static str {
        "null"
    }

    fn process(&mut self, commands: &mut rtrb::Consumer<AudioCommand>) -> u64 {
        let mut n = 0;
        while commands.pop().is_ok() {
            n += 1;
        }
        n
    }
}

pub fn command_ring() -> (rtrb::Producer<AudioCommand>, rtrb::Consumer<AudioCommand>) {
    rtrb::RingBuffer::new(COMMAND_CAPACITY)
}

/// Drive a callback-less backend from a thread at a fixed "buffer" period,
/// emulating a device callback. Real device backends will instead be driven
/// by their OS callback.
pub(crate) fn spawn(
    mut backend: Box<dyn AudioBackend>,
    mut commands: rtrb::Consumer<AudioCommand>,
    running: Arc<AtomicBool>,
    stats: Arc<Stats>,
) -> std::io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name("showrunner-audio".into())
        .spawn(move || {
            crate::rt_priority::promote_current_thread(Duration::from_millis(10));
            while running.load(Relaxed) {
                let n = backend.process(&mut commands);
                stats::add(&stats.audio_commands, n);
                std::thread::sleep(Duration::from_millis(10));
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn null_backend_drains_ring() {
        let (mut tx, mut rx) = command_ring();
        tx.push(AudioCommand::Play {
            cue: 1,
            fade_in_ms: 100,
        })
        .unwrap();
        tx.push(AudioCommand::SetBusGain { bus: 0, gain: 0.5 })
            .unwrap();
        let mut b = NullAudio;
        assert_eq!(b.process(&mut rx), 2);
        assert_eq!(b.process(&mut rx), 0);
    }
}
