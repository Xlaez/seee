//! `show-daemon`: wires the planes together around a [`show_core::Engine`].
//!
//! ```text
//! tokio (I/O) ──crossbeam──▶ core thread ──triple buffer──▶ lighting thread ──UDP──▶
//!                                 └──────────rtrb──────────▶ audio backend
//! ```
//!
//! [`Daemon::start`] is used by both the `showrunner` binary and the loopback
//! integration tests, so tests exercise the exact production wiring.

pub mod audio;
mod core_thread;
mod io_osc;
mod io_serial;
mod lighting;
mod rt_priority;
pub mod stats;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::Context as _;
use crossbeam_channel::{Sender, TrySendError};
use show_core::{ControlEvent, DmxFrame, Engine, ShowSnapshot};
use tokio::sync::watch;

use crate::audio::{AudioBackend, NullAudio};
use crate::core_thread::{CoreCommand, CoreThread};
use crate::lighting::LightingThread;
use crate::stats::Stats;
pub use crate::stats::StatsSnapshot;

/// The snapshot currently installed, as seen by the I/O plane.
#[derive(Clone)]
pub(crate) struct Installed {
    pub generation: u64,
    pub snapshot: Arc<ShowSnapshot>,
}

#[derive(Debug, Clone)]
pub struct DaemonOptions {
    /// Capacity of the bounded I/O → core event channel.
    pub event_capacity: usize,
}

impl Default for DaemonOptions {
    fn default() -> Self {
        Self {
            event_capacity: 1024,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum InstallError {
    #[error(
        "inputs, outputs, or engine rates changed; a restart is required to apply them \
         (only nodes and routes are hot-swappable)"
    )]
    RequiresRestart,
    #[error("the core thread has stopped")]
    CoreStopped,
}

/// Hand an event to the core without ever blocking: on a full channel the
/// event is dropped and counted (invariant #1).
pub(crate) fn emit(events: &Sender<ControlEvent>, stats: &Stats, ev: ControlEvent) {
    match events.try_send(ev) {
        Ok(()) => stats::add(&stats.events_sent, 1),
        Err(TrySendError::Full(_)) => stats::add(&stats.events_dropped, 1),
        Err(TrySendError::Disconnected(_)) => {}
    }
}

pub struct Daemon;

impl Daemon {
    pub fn start(snapshot: ShowSnapshot) -> anyhow::Result<DaemonHandle> {
        Self::start_with(snapshot, DaemonOptions::default(), Box::new(NullAudio))
    }

    pub fn start_with(
        snapshot: ShowSnapshot,
        options: DaemonOptions,
        audio_backend: Box<dyn AudioBackend>,
    ) -> anyhow::Result<DaemonHandle> {
        let snapshot = Arc::new(snapshot);
        let generation = 1;
        let epoch = Instant::now();
        let stats = Arc::new(Stats::default());
        let running = Arc::new(AtomicBool::new(true));

        // Prime the first frame so the pacer emits fallback values, not zeros.
        let mut engine = Engine::new(snapshot.clone(), generation);
        let mut first = DmxFrame::with_layout(generation, &snapshot.universes);
        engine.tick(Duration::ZERO, &mut first);
        let (frames_in, frames_out) = triple_buffer::triple_buffer(&first);

        let (event_tx, event_rx) = crossbeam_channel::bounded(options.event_capacity);
        let (cmd_tx, cmd_rx) = crossbeam_channel::bounded(16);
        let (audio_tx, audio_rx) = audio::command_ring();
        let installed = Installed {
            generation,
            snapshot: snapshot.clone(),
        };
        let (view_tx, view_rx) = watch::channel(installed);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        // ---- I/O plane
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("showrunner-io")
            .enable_all()
            .build()
            .context("building tokio runtime")?;
        let osc_addr = match &snapshot.osc {
            Some(osc) => {
                let std_sock = std::net::UdpSocket::bind(osc.bind)
                    .with_context(|| format!("binding OSC input on {}", osc.bind))?;
                std_sock.set_nonblocking(true)?;
                let local = std_sock.local_addr()?;
                let sock = {
                    let _guard = runtime.enter();
                    tokio::net::UdpSocket::from_std(std_sock)?
                };
                runtime.spawn(io_osc::run(
                    sock,
                    view_rx.clone(),
                    event_tx.clone(),
                    stats.clone(),
                    shutdown_rx.clone(),
                ));
                tracing::info!("OSC input listening on {local}");
                Some(local)
            }
            None => None,
        };

        for cfg in &snapshot.serial {
            runtime.spawn(io_serial::run(
                cfg.clone(),
                view_rx.clone(),
                event_tx.clone(),
                stats.clone(),
                shutdown_rx.clone(),
            ));
        }
        drop((view_rx, event_tx, shutdown_rx));

        // ---- outputs + core
        let lighting =
            LightingThread::new(&snapshot, frames_out, stats.clone(), running.clone(), epoch)
                .context("opening lighting output sockets")?
                .spawn()?;
        let audio = audio::spawn(audio_backend, audio_rx, running.clone(), stats.clone())?;
        let core = CoreThread {
            engine,
            events: event_rx,
            commands: cmd_rx,
            frames: frames_in,
            audio: audio_tx,
            stats: stats.clone(),
            running: running.clone(),
            epoch,
        }
        .spawn()?;

        Ok(DaemonHandle {
            runtime: Some(runtime),
            osc_addr,
            stats,
            running,
            threads: vec![core, lighting, audio],
            commands: cmd_tx,
            view: view_tx,
            shutdown: shutdown_tx,
            current: snapshot,
            generation,
        })
    }
}

/// Owns all daemon threads; dropping it shuts everything down.
pub struct DaemonHandle {
    runtime: Option<tokio::runtime::Runtime>,
    osc_addr: Option<SocketAddr>,
    stats: Arc<Stats>,
    running: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
    commands: Sender<CoreCommand>,
    view: watch::Sender<Installed>,
    shutdown: watch::Sender<bool>,
    current: Arc<ShowSnapshot>,
    generation: u64,
}

impl DaemonHandle {
    /// Actual bound OSC address (useful when the show binds port 0).
    pub fn osc_addr(&self) -> Option<SocketAddr> {
        self.osc_addr
    }

    pub fn stats(&self) -> StatsSnapshot {
        self.stats.snapshot()
    }

    pub fn snapshot(&self) -> &Arc<ShowSnapshot> {
        &self.current
    }

    /// Atomically swap in a new show. The core applies it at its next frame
    /// boundary; the I/O plane starts tagging events with the new generation.
    /// Returns the new generation.
    pub fn install(&mut self, snapshot: ShowSnapshot) -> Result<u64, InstallError> {
        if !self.current.io_compatible_with(&snapshot) {
            return Err(InstallError::RequiresRestart);
        }
        let snapshot = Arc::new(snapshot);
        let generation = self.generation + 1;
        self.commands
            .send(CoreCommand::Install {
                snapshot: snapshot.clone(),
                generation,
            })
            .map_err(|_| InstallError::CoreStopped)?;
        self.view.send_replace(Installed {
            generation,
            snapshot: snapshot.clone(),
        });
        self.current = snapshot;
        self.generation = generation;
        Ok(generation)
    }

    /// Run a future on the daemon's I/O runtime (e.g. waiting for Ctrl-C).
    pub fn block_on<F: Future>(&self, f: F) -> F::Output {
        self.runtime
            .as_ref()
            .expect("runtime alive until shutdown")
            .block_on(f)
    }

    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        self.running.store(false, Relaxed);
        let _ = self.shutdown.send(true);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
        if let Some(rt) = self.runtime.take() {
            rt.shutdown_timeout(Duration::from_secs(1));
        }
    }
}

impl Drop for DaemonHandle {
    fn drop(&mut self) {
        self.stop();
    }
}
