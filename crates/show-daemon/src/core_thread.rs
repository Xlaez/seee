//! Deterministic core: a dedicated OS thread running the engine at a fixed
//! timestep. Steady-state ticks never allocate, lock, or block; snapshot
//! installs are applied only at frame boundaries.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::JoinHandle;
use std::time::Instant;

use crossbeam_channel::Receiver;
use show_core::{AudioCommand, ControlEvent, DmxFrame, Engine, ShowSnapshot};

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
    /// Reserved for audio cues (no cue emits audio in Milestone 0).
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
        let _ = &self.audio;
        if crate::rt_priority::promote_current_thread() {
            tracing::debug!("core thread promoted to real-time QoS");
        }
        let period = self.engine.snapshot().tick_period();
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
