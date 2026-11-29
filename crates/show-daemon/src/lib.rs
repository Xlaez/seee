//! `show-daemon`: wires the planes together around a [`show_core::Engine`].
//!
//! ```text
//! tokio (I/O: OSC, serial) ──crossbeam──▶ core thread ──triple buffer──▶ lighting thread ──UDP──▶
//!                                            │ └──────────rtrb──────────▶ audio backend
//!                                            └─triple buffer (telemetry)─▶ tokio (web: HTTP + WS)
//! tokio (web) ──Installer──▶ CoreCommand::Install (applied at a frame boundary)
//! ```
//!
//! [`Daemon::start`] is used by both the `showrunner` binary and the
//! integration tests, so tests exercise the exact production wiring.

pub mod audio;
mod core_thread;
mod io_osc;
mod io_serial;
mod lighting;
mod rt_priority;
pub mod stats;
mod web;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::Context as _;
use crossbeam_channel::{Sender, TrySendError};
use show_core::{ConfigError, ControlEvent, DmxFrame, Engine, ShowConfig, ShowSnapshot, Telemetry};
use tokio::sync::watch;

use crate::audio::{AudioBackend, NullAudio};
use crate::core_thread::{CoreCommand, CoreThread};
use crate::lighting::LightingThread;
use crate::stats::Stats;
pub use crate::stats::StatsSnapshot;

/// The snapshot currently installed, as seen by the I/O and web planes.
#[derive(Clone)]
pub(crate) struct Installed {
    pub generation: u64,
    pub snapshot: Arc<ShowSnapshot>,
}

#[derive(Debug, Clone, Default)]
pub struct DaemonOptions {
    /// Capacity of the bounded I/O → core event channel (`0` = default 1024).
    pub event_capacity: usize,
    /// The show file text the snapshot was compiled from (served to the web editor).
    pub source: Option<String>,
    /// `--dry-run`: shows posted to the web API are forced onto loopback too.
    pub loopback: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum InstallError {
    #[error(
        "inputs, outputs, web, or engine rates changed; a restart is required to apply them \
         (only nodes and routes are hot-swappable)"
    )]
    RequiresRestart,
    #[error("the core thread has stopped")]
    CoreStopped,
}

/// Why applying show-file text failed.
#[derive(Debug, thiserror::Error)]
pub enum ApplyError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Install(#[from] InstallError),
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

struct InstallState {
    current: Arc<ShowSnapshot>,
    generation: u64,
    source: Option<String>,
}

/// The single path by which a new show reaches the core, shared by
/// [`DaemonHandle::install`] and `POST /api/show`. Serialized by a mutex on
/// the management plane only; the core sees one `CoreCommand::Install`.
pub(crate) struct Installer {
    state: Mutex<InstallState>,
    commands: Sender<CoreCommand>,
    view: watch::Sender<Installed>,
    loopback: bool,
}

impl Installer {
    fn current(&self) -> Installed {
        let s = self.state.lock().expect("installer poisoned");
        Installed {
            generation: s.generation,
            snapshot: s.current.clone(),
        }
    }

    fn source(&self) -> Option<String> {
        self.state
            .lock()
            .expect("installer poisoned")
            .source
            .clone()
    }

    fn install(&self, snapshot: ShowSnapshot, source: Option<String>) -> Result<u64, InstallError> {
        let mut s = self.state.lock().expect("installer poisoned");
        if !s.current.io_compatible_with(&snapshot) {
            return Err(InstallError::RequiresRestart);
        }
        let snapshot = Arc::new(snapshot);
        let generation = s.generation + 1;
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
        s.current = snapshot;
        s.generation = generation;
        if source.is_some() {
            s.source = source;
        }
        Ok(generation)
    }

    /// Parse → (loopback) → validate → install. Nothing changes on error.
    fn apply_toml(&self, text: &str) -> Result<u64, ApplyError> {
        let mut cfg = ShowConfig::from_toml(text)?;
        if self.loopback {
            cfg = cfg.into_loopback();
        }
        let snapshot = cfg.compile()?;
        Ok(self.install(snapshot, Some(text.to_owned()))?)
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
        let mut first_tel = Telemetry::default();
        engine.write_telemetry(Duration::ZERO, &mut first_tel);
        first_tel.frame.copy_from(&first);
        let (tel_in, tel_out) = triple_buffer::triple_buffer(&first_tel);

        let capacity = if options.event_capacity == 0 {
            1024
        } else {
            options.event_capacity
        };
        let (event_tx, event_rx) = crossbeam_channel::bounded(capacity);
        let (cmd_tx, cmd_rx) = crossbeam_channel::bounded(16);
        let (audio_tx, audio_rx) = audio::command_ring();
        let (view_tx, view_rx) = watch::channel(Installed {
            generation,
            snapshot: snapshot.clone(),
        });
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let installer = Arc::new(Installer {
            state: Mutex::new(InstallState {
                current: snapshot.clone(),
                generation,
                source: options.source,
            }),
            commands: cmd_tx,
            view: view_tx,
            loopback: options.loopback,
        });

        // ---- I/O + management planes (tokio)
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("showrunner-io")
            .enable_all()
            .build()
            .context("building tokio runtime")?;
        let _rt = runtime.enter();

        let osc_addr = match &snapshot.osc {
            Some(osc) => {
                let std_sock = std::net::UdpSocket::bind(osc.bind)
                    .with_context(|| format!("binding OSC input on {}", osc.bind))?;
                std_sock.set_nonblocking(true)?;
                let local = std_sock.local_addr()?;
                let sock = tokio::net::UdpSocket::from_std(std_sock)?;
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
        drop((view_rx, event_tx));

        let web_addr = if snapshot.web.enabled {
            let listener = std::net::TcpListener::bind(snapshot.web.bind)
                .with_context(|| format!("binding web control plane on {}", snapshot.web.bind))?;
            listener.set_nonblocking(true)?;
            let local = listener.local_addr()?;
            let listener = tokio::net::TcpListener::from_std(listener)?;
            web::spawn(
                &runtime,
                listener,
                web::WebState::new(installer.clone(), stats.clone(), epoch),
                tel_out,
                snapshot.web.telemetry_hz,
                shutdown_rx.clone(),
            );
            tracing::info!("web control plane on http://{local}");
            Some(local)
        } else {
            None
        };
        drop(shutdown_rx);

        // ---- outputs + core
        let lighting =
            LightingThread::new(&snapshot, frames_out, stats.clone(), running.clone(), epoch)
                .context("opening lighting output sockets")?
                .spawn()?;
        let audio = audio::spawn(audio_backend, audio_rx, running.clone(), stats.clone())?;
        let telemetry_every = (snapshot.tick_hz / snapshot.web.telemetry_hz).max(1);
        let core = CoreThread {
            engine,
            events: event_rx,
            commands: cmd_rx,
            frames: frames_in,
            telemetry: tel_in,
            telemetry_every: u64::from(telemetry_every),
            audio: audio_tx,
            stats: stats.clone(),
            running: running.clone(),
            epoch,
        }
        .spawn()?;

        drop(_rt);
        Ok(DaemonHandle {
            runtime: Some(runtime),
            osc_addr,
            web_addr,
            stats,
            running,
            threads: vec![core, lighting, audio],
            installer,
            shutdown: shutdown_tx,
        })
    }
}

/// Owns all daemon threads; dropping it shuts everything down.
pub struct DaemonHandle {
    runtime: Option<tokio::runtime::Runtime>,
    osc_addr: Option<SocketAddr>,
    web_addr: Option<SocketAddr>,
    stats: Arc<Stats>,
    running: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
    installer: Arc<Installer>,
    shutdown: watch::Sender<bool>,
}

impl DaemonHandle {
    /// Actual bound OSC address (useful when the show binds port 0).
    pub fn osc_addr(&self) -> Option<SocketAddr> {
        self.osc_addr
    }

    /// Actual bound web control plane address, if enabled.
    pub fn web_addr(&self) -> Option<SocketAddr> {
        self.web_addr
    }

    pub fn stats(&self) -> StatsSnapshot {
        self.stats.snapshot()
    }

    pub fn snapshot(&self) -> Arc<ShowSnapshot> {
        self.installer.current().snapshot
    }

    pub fn generation(&self) -> u64 {
        self.installer.current().generation
    }

    /// Atomically swap in a new show. The core applies it at its next frame
    /// boundary; the I/O plane starts tagging events with the new generation.
    /// Returns the new generation.
    pub fn install(&self, snapshot: ShowSnapshot) -> Result<u64, InstallError> {
        self.installer.install(snapshot, None)
    }

    /// Parse, validate and install show-file text (what `POST /api/show` does).
    pub fn apply_toml(&self, text: &str) -> Result<u64, ApplyError> {
        self.installer.apply_toml(text)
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
