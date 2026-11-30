//! Audio engine plane.
//!
//! ```text
//! core thread ──rtrb (lock-free, Copy commands)──▶ audio pump thread ──▶ AudioBackend
//! Installer   ──crossbeam (sound bank + ack)─────▶ audio pump thread
//! ```
//!
//! The deterministic core only ever *pushes* `Copy` [`AudioCommand`]s into
//! the `rtrb` ring. It never allocates, locks, or waits on audio. The pump
//! thread applies them to a backend. With `--features audio` that's
//! [`crate::audio_kira::KiraAudio`], whose own renderer callback is
//! allocation-free. Without it (headless CI) it's [`NullAudio`] or the test
//! double [`RecordingAudio`].
//!
//! Sound banks are installed *before* a snapshot reaches the core, and the
//! installer waits for the pump's acknowledgement, so the core can never
//! reference a cue whose sound has not been loaded.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, Sender};
use show_core::{AudioCommand, CueKey, ShowSnapshot};

use crate::stats::{self, Stats};

/// Capacity of the core → audio command ring.
pub const COMMAND_CAPACITY: usize = 1024;
/// How often the pump drains the ring (bounds trigger latency).
const PUMP_PERIOD: Duration = Duration::from_millis(2);

/// A cue's sound file, resolved against the show file's directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCue {
    pub key: CueKey,
    pub id: String,
    pub path: PathBuf,
}

/// Resolve every cue's file relative to `base` (absolute paths are kept).
pub fn resolve_cues(snapshot: &ShowSnapshot, base: &Path) -> Vec<ResolvedCue> {
    snapshot
        .audio_cues
        .iter()
        .map(|c| ResolvedCue {
            key: c.key,
            id: c.id.clone(),
            path: base.join(&c.file),
        })
        .collect()
}

/// Check that every cue's file exists. Runs on the management plane, before
/// a snapshot is accepted, so a typo'd path is rejected instead of silent.
pub fn missing_files(cues: &[ResolvedCue]) -> Vec<String> {
    cues.iter()
        .filter(|c| !c.path.is_file())
        .map(|c| format!("audio_cue `{}`: file not found: {}", c.id, c.path.display()))
        .collect()
}

/// An audio output backend, driven from the audio pump thread.
pub trait AudioBackend: Send + 'static {
    fn name(&self) -> &'static str;
    /// Load a show's sound bank (may decode / allocate; not real-time). Cues
    /// missing from the new bank must stop. Returns load errors to report.
    fn install(&mut self, cues: &[ResolvedCue]) -> Vec<String>;
    /// Apply one command from the core.
    fn command(&mut self, cmd: AudioCommand);
}

/// Discards everything. Used when no audio device is available.
#[derive(Debug, Default)]
pub struct NullAudio;

impl AudioBackend for NullAudio {
    fn name(&self) -> &'static str {
        "null"
    }
    fn install(&mut self, _cues: &[ResolvedCue]) -> Vec<String> {
        Vec::new()
    }
    fn command(&mut self, _cmd: AudioCommand) {}
}

/// What a [`RecordingAudio`] backend observed.
#[derive(Debug, Clone, PartialEq)]
pub enum AudioEvent {
    /// A sound bank was installed (cue ids in order).
    Install(Vec<String>),
    Command(AudioCommand),
}

/// Shared log of a [`RecordingAudio`] backend.
#[derive(Debug, Clone, Default)]
pub struct AudioLog(Arc<Mutex<Vec<(Instant, AudioEvent)>>>);

impl AudioLog {
    pub fn events(&self) -> Vec<(Instant, AudioEvent)> {
        self.0.lock().expect("audio log poisoned").clone()
    }

    pub fn commands(&self) -> Vec<(Instant, AudioCommand)> {
        self.events()
            .into_iter()
            .filter_map(|(t, e)| match e {
                AudioEvent::Command(c) => Some((t, c)),
                AudioEvent::Install(_) => None,
            })
            .collect()
    }
}

/// Headless mock sink: records banks and commands with timestamps so tests
/// can verify triggers, fades and failover attenuation without speakers.
#[derive(Debug, Default)]
pub struct RecordingAudio {
    log: AudioLog,
}

impl RecordingAudio {
    pub fn new() -> (Self, AudioLog) {
        let log = AudioLog::default();
        (Self { log: log.clone() }, log)
    }
}

impl AudioBackend for RecordingAudio {
    fn name(&self) -> &'static str {
        "recording"
    }
    fn install(&mut self, cues: &[ResolvedCue]) -> Vec<String> {
        let ids = cues.iter().map(|c| c.id.clone()).collect();
        self.log
            .0
            .lock()
            .expect("audio log poisoned")
            .push((Instant::now(), AudioEvent::Install(ids)));
        Vec::new()
    }
    fn command(&mut self, cmd: AudioCommand) {
        self.log
            .0
            .lock()
            .expect("audio log poisoned")
            .push((Instant::now(), AudioEvent::Command(cmd)));
    }
}

pub fn command_ring() -> (rtrb::Producer<AudioCommand>, rtrb::Consumer<AudioCommand>) {
    rtrb::RingBuffer::new(COMMAND_CAPACITY)
}

/// Management-plane requests to the pump thread.
pub(crate) struct InstallBank {
    pub cues: Vec<ResolvedCue>,
    pub done: Sender<Vec<String>>,
}

/// Handle used by the installer to push a bank and wait until it's loaded.
#[derive(Clone)]
pub(crate) struct AudioControl {
    tx: Sender<InstallBank>,
}

impl AudioControl {
    /// Install a bank on the audio thread and wait for it (load errors are
    /// returned for logging; they never block a show).
    pub fn install(
        &self,
        cues: Vec<ResolvedCue>,
        timeout: Duration,
    ) -> Result<Vec<String>, String> {
        let (done, rx) = crossbeam_channel::bounded(1);
        self.tx
            .send(InstallBank { cues, done })
            .map_err(|_| "audio thread stopped".to_string())?;
        rx.recv_timeout(timeout)
            .map_err(|_| format!("audio bank not loaded within {timeout:?}"))
    }
}

pub(crate) fn control() -> (AudioControl, Receiver<InstallBank>) {
    let (tx, rx) = crossbeam_channel::bounded(4);
    (AudioControl { tx }, rx)
}

/// Run the pump: apply bank installs first, then drain core commands.
pub(crate) fn spawn(
    mut backend: Box<dyn AudioBackend>,
    mut commands: rtrb::Consumer<AudioCommand>,
    installs: Receiver<InstallBank>,
    running: Arc<AtomicBool>,
    stats: Arc<Stats>,
) -> std::io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name("showrunner-audio".into())
        .spawn(move || {
            crate::rt_priority::promote_current_thread(PUMP_PERIOD);
            tracing::info!("audio backend: {}", backend.name());
            while running.load(Relaxed) {
                while let Ok(req) = installs.try_recv() {
                    let errs = backend.install(&req.cues);
                    stats::add(&stats.audio_load_errors, errs.len() as u64);
                    for e in &errs {
                        tracing::warn!("{e}");
                    }
                    let _ = req.done.send(errs);
                }
                let mut n = 0;
                while let Ok(cmd) = commands.pop() {
                    backend.command(cmd);
                    n += 1;
                }
                stats::add(&stats.audio_commands, n);
                std::thread::sleep(PUMP_PERIOD);
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_backend_logs_in_order() {
        let (mut b, log) = RecordingAudio::new();
        let key = CueKey::from_id("x");
        b.install(&[ResolvedCue {
            key,
            id: "x".into(),
            path: "x.wav".into(),
        }]);
        b.command(AudioCommand::Stop {
            cue: key,
            fade_out_ms: 10,
        });
        let ev = log.events();
        assert_eq!(ev[0].1, AudioEvent::Install(vec!["x".into()]));
        assert_eq!(
            ev[1].1,
            AudioEvent::Command(AudioCommand::Stop {
                cue: key,
                fade_out_ms: 10
            })
        );
        assert_eq!(log.commands().len(), 1);
    }

    #[test]
    fn missing_files_are_reported_with_paths() {
        let key = CueKey::from_id("x");
        let cues = [ResolvedCue {
            key,
            id: "x".into(),
            path: "/no/such/file.wav".into(),
        }];
        let errs = missing_files(&cues);
        assert_eq!(errs.len(), 1);
        assert!(errs[0].contains("/no/such/file.wav"));
    }
}
