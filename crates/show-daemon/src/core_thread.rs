//! Deterministic core: a dedicated OS thread running the engine at a fixed
//! timestep. Steady-state ticks never allocate, lock, or block; snapshot
//! installs are applied only at frame boundaries.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::JoinHandle;
use std::time::Instant;

use crossbeam_channel::Receiver;
use show_core::{AudioCommand, ControlEvent, DmxFrame, Engine, ShowSnapshot, Telemetry};

use crate::stats::{self, Stats};

/// Upper bound on events applied per tick so an input flood can't stall a frame.
const MAX_EVENTS_PER_TICK: usize = 4096;

pub(crate) enum CoreCommand {
    Install {
        snapshot: Arc<ShowSnapshot>,
        generation: u64,
    },
}

pub(crate) struct CoreThread {
    pub engine: Engine,
    pub events: Receiver<ControlEvent>,
    pub commands: Receiver<CoreCommand>,
    pub frames: triple_buffer::Input<DmxFrame>,
    /// Latest-wins telemetry for the web plane; never blocks the core.
    pub telemetry: triple_buffer::Input<Telemetry>,
    /// Publish telemetry every N ticks (tick_hz / telemetry_hz).
    pub telemetry_every: u64,
    /// Lock-free ring to the audio pump (push-only; full ⇒ drop + count).
    pub audio: rtrb::Producer<AudioCommand>,
    pub stats: Arc<Stats>,
    pub running: Arc<AtomicBool>,
    pub epoch: Instant,
}

impl CoreThread {
    pub fn spawn(self) -> std::io::Result<JoinHandle<()>> {
        std::thread::Builder::new()
            .name("showrunner-core".into())
            .spawn(move || self.run())
    }

    fn run(mut self) {
        let period = self.engine.snapshot().tick_period();
        let how = crate::rt_priority::promote_current_thread(period);
        tracing::debug!("core thread scheduling: {how:?}");
        let mut deadline = Instant::now();
        while self.running.load(Relaxed) {
            // ---- frame boundary: snapshot swaps happen here and only here.
            while let Ok(cmd) = self.commands.try_recv() {
                match cmd {
                    CoreCommand::Install {
                        snapshot,
                        generation,
                    } => {
                        self.engine.install(snapshot, generation);
                        stats::add(&self.stats.snapshots_installed, 1);
                    }
                }
            }

            // ---- tick
            for ev in self.events.try_iter().take(MAX_EVENTS_PER_TICK) {
                self.engine.ingest(ev, self.epoch);
            }
            let now = Instant::now();
            self.engine
                .tick(now - self.epoch, self.frames.input_buffer_mut());
            let (audio, stats) = (&mut self.audio, &self.stats);
            self.engine.tick_audio(&mut |cmd| {
                if audio.push(cmd).is_err() {
                    stats::add(&stats.audio_dropped, 1);
                }
            });
            let ticks = self.engine.counters().ticks;
            if ticks.is_multiple_of(self.telemetry_every) {
                let t = self.telemetry.input_buffer_mut();
                self.engine.write_telemetry(now - self.epoch, t);
                t.frame.copy_from(self.frames.input_buffer());
                self.telemetry.publish();
            }
            self.frames.publish();

            let c = self.engine.counters();
            stats::set(&self.stats.core_ticks, c.ticks);
            stats::set(
                &self.stats.events_stale_generation,
                c.events_stale_generation,
            );
            stats::set(&self.stats.failovers, c.failovers);

            // ---- fixed timestep; on overrun, resync instead of spiralling.
            deadline += period;
            let after = Instant::now();
            if after < deadline {
                std::thread::sleep(deadline - after);
            } else {
                stats::add(&self.stats.core_overruns, 1);
                if after - deadline > period {
                    deadline = after;
                }
            }
        }
    }
}
