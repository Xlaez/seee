//! The deterministic show engine: EMA smoothing, per-node heartbeat watchdog,
//! failover crossfade, and route → DMX rendering.
//!
//! The engine is pure: time is injected as a [`Duration`] since an arbitrary
//! monotonic epoch, so unit tests are exact and reproducible. It is driven by
//! the core thread at a fixed timestep; [`Engine::tick`] and
//! [`Engine::ingest_sensor`] never allocate.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::audio::{self, CueState, NodeView};
use crate::config::ShowSnapshot;
use crate::dmx::DmxFrame;
use crate::event::{AudioCommand, ControlEvent, NodeIdx};

/// Health of a sensor node as seen by the watchdog.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NodeHealth {
    /// No packet received yet; output holds the fallback value.
    #[default]
    Waiting,
    /// Packets arriving within TTL; output follows the smoothed input.
    Live,
    /// TTL expired; output is crossfading to the fallback value.
    FailingOver,
    /// TTL expired and the crossfade has completed.
    Fallback,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mode {
    Live,
    Fading { from: f32, start: Duration },
    Fallback,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct NodeState {
    raw: f32,
    smoothed: f32,
    output: f32,
    last_seen: Option<Duration>,
    mode: Mode,
}

impl NodeState {
    fn boot(fallback: f32) -> Self {
        Self {
            raw: fallback,
            smoothed: fallback,
            output: fallback,
            last_seen: None,
            mode: Mode::Fallback,
        }
    }
}

/// Monotonic counters, readable by telemetry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EngineCounters {
    pub ticks: u64,
    pub events_applied: u64,
    /// Events dropped because they referenced an older/newer snapshot.
    pub events_stale_generation: u64,
    /// Events whose value was outside `0.0..=1.0` and got clamped.
    pub values_clamped: u64,
    pub failovers: u64,
}

pub struct Engine {
    snapshot: Arc<ShowSnapshot>,
    generation: u64,
    nodes: Vec<NodeState>,
    cues: Vec<CueState>,
    counters: EngineCounters,
}

impl Engine {
    pub fn new(snapshot: Arc<ShowSnapshot>, generation: u64) -> Self {
        let snapshot_cues = snapshot.audio_cues.len();
        let nodes = snapshot
            .nodes
            .iter()
            .map(|n| NodeState::boot(n.fallback))
            .collect();
        Self {
            snapshot,
            generation,
            nodes,
            cues: vec![CueState::default(); snapshot_cues],
            counters: EngineCounters::default(),
        }
    }

    pub fn snapshot(&self) -> &Arc<ShowSnapshot> {
        &self.snapshot
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn counters(&self) -> EngineCounters {
        self.counters
    }

    /// Atomically replace the show. Must be called *between* ticks (the core
    /// thread does this at a frame boundary). Nodes whose `id` survives keep
    /// their smoothing/watchdog state so edits don't cause visible jumps.
    /// Allocates; this is a snapshot boundary, not a real-time tick.
    pub fn install(&mut self, snapshot: Arc<ShowSnapshot>, generation: u64) {
        let nodes = snapshot
            .nodes
            .iter()
            .map(|spec| {
                self.snapshot
                    .node_index(&spec.id)
                    .map(|old| self.nodes[usize::from(old.0)])
                    .unwrap_or_else(|| NodeState::boot(spec.fallback))
            })
            .collect();
        let cues = snapshot
            .audio_cues
            .iter()
            .map(|spec| {
                self.snapshot
                    .audio_cues
                    .iter()
                    .position(|old| old.key == spec.key)
                    .map(|old| self.cues[old])
                    .unwrap_or_default()
            })
            .collect();
        self.nodes = nodes;
        self.cues = cues;
        self.snapshot = snapshot;
        self.generation = generation;
    }

    /// Apply a [`ControlEvent`], converting its `Instant` against `epoch`.
    pub fn ingest(&mut self, event: ControlEvent, epoch: Instant) {
        match event {
            ControlEvent::Sensor {
                generation,
                node,
                value,
                at,
            } => {
                self.ingest_sensor(generation, node, value, at.saturating_duration_since(epoch));
            }
        }
    }

    /// Record a sensor reading taken at `at` (time since epoch).
    pub fn ingest_sensor(&mut self, generation: u64, node: NodeIdx, value: f32, at: Duration) {
        if generation != self.generation {
            self.counters.events_stale_generation += 1;
            return;
        }
        let Some(st) = self.nodes.get_mut(usize::from(node.0)) else {
            self.counters.events_stale_generation += 1;
            return;
        };
        if !value.is_finite() {
            return;
        }
        let clamped = value.clamp(0.0, 1.0);
        if clamped != value {
            self.counters.values_clamped += 1;
        }
        st.raw = clamped;
        st.last_seen = Some(st.last_seen.map_or(at, |t| t.max(at)));
        self.counters.events_applied += 1;
    }

    /// Advance one fixed timestep at time `now` and render into `frame`.
    pub fn tick(&mut self, now: Duration, frame: &mut DmxFrame) {
        self.counters.ticks += 1;
        let snap = &*self.snapshot;

        for (st, spec) in self.nodes.iter_mut().zip(&snap.nodes) {
            let live = st
                .last_seen
                .is_some_and(|t| now.saturating_sub(t) <= spec.ttl);
            if live {
                if st.mode != Mode::Live {
                    // Recovering (or first packet): glide from wherever we are.
                    st.mode = Mode::Live;
                    st.smoothed = st.output;
                }
                st.smoothed += spec.alpha * (st.raw - st.smoothed);
                st.output = st.smoothed;
                continue;
            }
            if st.mode == Mode::Live {
                // Fade starts at the instant the TTL actually expired, not at
                // the tick that noticed it, so timing is tick-rate independent.
                let start = st.last_seen.map_or(now, |t| t + spec.ttl);
                st.mode = Mode::Fading {
                    from: st.output,
                    start,
                };
                self.counters.failovers += 1;
            }
            if let Mode::Fading { from, start } = st.mode {
                let elapsed = now.saturating_sub(start);
                if spec.fade.is_zero() || elapsed >= spec.fade {
                    st.mode = Mode::Fallback;
                } else {
                    let p = elapsed.as_secs_f32() / spec.fade.as_secs_f32();
                    st.output = from + (spec.fallback - from) * p;
                }
            }
            if st.mode == Mode::Fallback {
                st.output = spec.fallback;
            }
        }

        // Render. Layout changes only after a snapshot install.
        if frame.layout_generation != self.generation
            || frame.universes.len() != snap.universes.len()
        {
            frame.set_layout(self.generation, &snap.universes);
        }
        for u in &mut frame.universes {
            u.data.fill(0);
        }
        for r in &snap.routes {
            let v = self.nodes[usize::from(r.node.0)].output;
            let lo = f32::from(r.lo);
            let dmx = (lo + (f32::from(r.hi) - lo) * v).round().clamp(0.0, 255.0) as u8;
            for slot in &mut frame.universes[r.universe_slot].data[r.start..r.end] {
                *slot = (*slot).max(dmx); // HTP merge for overlapping routes
            }
        }
    }

    /// Evaluate audio cues for this tick (call after [`Engine::tick`]).
    /// Emits [`AudioCommand`]s; allocation-free.
    pub fn tick_audio(&mut self, emit: &mut impl FnMut(AudioCommand)) {
        let snap = &*self.snapshot;
        for (spec, st) in snap.audio_cues.iter().zip(self.cues.iter_mut()) {
            let view = match spec.node {
                Some(n) => {
                    let node = &self.nodes[usize::from(n.0)];
                    NodeView {
                        value: node.output,
                        live: node.health() == NodeHealth::Live,
                        fade: snap.nodes[usize::from(n.0)].fade,
                    }
                }
                None => NodeView {
                    value: 1.0,
                    live: true,
                    fade: Duration::ZERO,
                },
            };
            audio::step(spec, st, view, emit);
        }
    }

    pub fn node_output(&self, node: NodeIdx) -> Option<f32> {
        self.nodes.get(usize::from(node.0)).map(|s| s.output)
    }

    pub fn node_health(&self, node: NodeIdx) -> Option<NodeHealth> {
        self.nodes.get(usize::from(node.0)).map(NodeState::health)
    }

    /// Fill `out` with the current per-node state for the control plane.
    /// Allocation-free once `out` has been sized for this snapshot.
    pub fn write_telemetry(&self, now: Duration, out: &mut Telemetry) {
        out.generation = self.generation;
        out.at = now;
        if out.nodes.len() != self.nodes.len() {
            out.nodes.resize(self.nodes.len(), NodeTelemetry::default());
        }
        if out.cues.len() != self.cues.len() {
            out.cues.resize(self.cues.len(), CueTelemetry::default());
        }
        for (dst, st) in out.cues.iter_mut().zip(&self.cues) {
            *dst = CueTelemetry {
                playing: st.playing,
                gain: st.sent_gain,
            };
        }
        for (dst, st) in out.nodes.iter_mut().zip(&self.nodes) {
            *dst = NodeTelemetry {
                health: st.health(),
                value: st.output,
                raw: st.raw,
                since_last: st.last_seen.map(|t| now.saturating_sub(t)),
            };
        }
    }
}

impl NodeState {
    fn health(&self) -> NodeHealth {
        match self.mode {
            Mode::Live => NodeHealth::Live,
            Mode::Fading { .. } => NodeHealth::FailingOver,
            Mode::Fallback if self.last_seen.is_none() => NodeHealth::Waiting,
            Mode::Fallback => NodeHealth::Fallback,
        }
    }
}

/// Per-node state as reported to the control plane.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct NodeTelemetry {
    pub health: NodeHealth,
    /// Current (smoothed / faded) output value, `0.0..=1.0`.
    pub value: f32,
    /// Last raw (clamped) input value.
    pub raw: f32,
    /// Time since the last packet, `None` if none received yet.
    pub since_last: Option<Duration>,
}

/// Per-cue audio state as reported to the control plane.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct CueTelemetry {
    pub playing: bool,
    /// Last gain sent to the audio engine.
    pub gain: f32,
}

/// A point-in-time copy of engine state, published by the core thread at
/// `web.telemetry_hz` through a triple buffer. Indices in `nodes` follow the
/// snapshot of `generation`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Telemetry {
    pub generation: u64,
    /// Engine time of the sample.
    pub at: Duration,
    pub nodes: Vec<NodeTelemetry>,
    /// Indices follow `ShowSnapshot::audio_cues` of `generation`.
    pub cues: Vec<CueTelemetry>,
    pub frame: DmxFrame,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ShowConfig;
    use crate::dmx::Universe;

    const SHOW: &str = r#"
        [[node]]
        id = "a"
        protocol = "osc"
        address = "/a"
        ttl_ms = 100
        smoothing = 0.5
        fallback = 0.2
        fade_ms = 200
        [[route]]
        node = "a"
        universe = 1
        channels = [1, 2]
        [[route]]
        node = "a"
        universe = 2
        channels = [10, 10]
        range = [255, 0]
    "#;

    const TICK: Duration = Duration::from_micros(16_667);
    const A: NodeIdx = NodeIdx(0);

    fn engine() -> (Engine, DmxFrame) {
        let snap = Arc::new(ShowConfig::parse_and_compile(SHOW).unwrap());
        let frame = DmxFrame::with_layout(1, &snap.universes);
        (Engine::new(snap, 1), frame)
    }

    fn ch(frame: &DmxFrame, u: u16, c: usize) -> u8 {
        frame.get(Universe::new(u).unwrap()).unwrap()[c - 1]
    }

    #[test]
    fn boots_at_fallback() {
        let (mut e, mut f) = engine();
        e.tick(Duration::ZERO, &mut f);
        assert_eq!(ch(&f, 1, 1), 51); // 0.2 * 255
        assert_eq!(ch(&f, 2, 10), 204); // inverted
        assert_eq!(e.node_health(A), Some(NodeHealth::Waiting));
    }

    #[test]
    fn ema_is_exact_per_tick() {
        let (mut e, mut f) = engine();
        let mut t = Duration::ZERO;
        e.ingest_sensor(1, A, 1.0, t);
        // From fallback 0.2 with alpha 0.5 → 0.6, 0.8, 0.9, 0.95 ...
        for expected in [0.6f32, 0.8, 0.9, 0.95] {
            e.tick(t, &mut f);
            assert!((e.node_output(A).unwrap() - expected).abs() < 1e-6);
            t += TICK;
            e.ingest_sensor(1, A, 1.0, t);
        }
        assert_eq!(e.node_health(A), Some(NodeHealth::Live));
    }

    #[test]
    fn watchdog_crossfades_linearly_to_fallback() {
        let (mut e, mut f) = engine();
        let ms = Duration::from_millis;
        // Converge to 1.0 with frequent packets.
        for i in 0..60 {
            e.ingest_sensor(1, A, 1.0, ms(i * 10));
            e.tick(ms(i * 10), &mut f);
        }
        let last = ms(590);
        assert!(e.node_output(A).unwrap() > 0.999);

        // Within TTL: holds.
        e.tick(last + ms(100), &mut f);
        assert_eq!(e.node_health(A), Some(NodeHealth::Live));
        // TTL expired at last+100; at last+200 we are halfway through a 200 ms fade.
        e.tick(last + ms(200), &mut f);
        assert_eq!(e.node_health(A), Some(NodeHealth::FailingOver));
        let mid = e.node_output(A).unwrap();
        assert!((mid - 0.6).abs() < 1e-3, "mid-fade = {mid}");
        // Fade complete.
        e.tick(last + ms(300), &mut f);
        assert_eq!(e.node_health(A), Some(NodeHealth::Fallback));
        assert_eq!(e.node_output(A), Some(0.2));
        assert_eq!(ch(&f, 1, 1), 51);
        assert_eq!(e.counters().failovers, 1);

        // Recovery glides back via EMA from the fallback value.
        e.ingest_sensor(1, A, 1.0, last + ms(310));
        e.tick(last + ms(310), &mut f);
        assert!((e.node_output(A).unwrap() - 0.6).abs() < 1e-6);
    }

    #[test]
    fn clamps_and_drops_stale_generation() {
        let (mut e, mut f) = engine();
        e.ingest_sensor(1, A, 7.0, Duration::ZERO);
        e.ingest_sensor(99, A, 0.0, Duration::ZERO);
        e.ingest_sensor(1, A, f32::NAN, Duration::ZERO);
        e.tick(Duration::ZERO, &mut f);
        let c = e.counters();
        assert_eq!(
            (
                c.values_clamped,
                c.events_stale_generation,
                c.events_applied
            ),
            (1, 1, 1)
        );
        assert!((e.node_output(A).unwrap() - 0.6).abs() < 1e-6); // 0.2 → toward 1.0
    }

    #[test]
    fn install_swaps_at_boundary_and_keeps_state_by_id() {
        let (mut e, mut f) = engine();
        for i in 0..60 {
            e.ingest_sensor(1, A, 1.0, TICK * i);
            e.tick(TICK * i, &mut f);
        }
        let before = e.node_output(A).unwrap();
        let moved = SHOW
            .replace("channels = [1, 2]", "channels = [5, 5]")
            .replace("universe = 2", "universe = 7");
        let snap = Arc::new(ShowConfig::parse_and_compile(&moved).unwrap());
        e.install(snap, 2);
        assert_eq!(
            e.node_output(A).unwrap(),
            before,
            "state carried over by id"
        );
        // Old-generation events are rejected after the swap.
        e.ingest_sensor(1, A, 0.0, TICK * 60);
        assert_eq!(e.counters().events_stale_generation, 1);
        e.ingest_sensor(2, A, 1.0, TICK * 60);
        e.tick(TICK * 60, &mut f);
        assert_eq!(f.layout_generation, 2);
        assert_eq!(ch(&f, 1, 1), 0);
        assert_eq!(ch(&f, 1, 5), 255);
        assert!(f.get(Universe::new(7).unwrap()).is_some());
        assert!(f.get(Universe::new(2).unwrap()).is_none());
    }

    #[test]
    fn telemetry_reports_health_value_and_age() {
        let (mut e, mut f) = engine();
        let mut t = Telemetry::default();
        e.write_telemetry(Duration::ZERO, &mut t);
        assert_eq!(t.nodes[0].health, NodeHealth::Waiting);
        assert_eq!(t.nodes[0].since_last, None);

        e.ingest_sensor(1, A, 1.0, Duration::from_millis(10));
        e.tick(Duration::from_millis(15), &mut f);
        e.write_telemetry(Duration::from_millis(40), &mut t);
        assert_eq!(t.generation, 1);
        assert_eq!(t.nodes[0].health, NodeHealth::Live);
        assert_eq!(t.nodes[0].raw, 1.0);
        assert!((t.nodes[0].value - 0.6).abs() < 1e-6);
        assert_eq!(t.nodes[0].since_last, Some(Duration::from_millis(30)));

        let mut copy = DmxFrame::default();
        copy.copy_from(&f);
        assert_eq!(copy, f);
        f.universes[0].data[0] = 9;
        copy.copy_from(&f);
        assert_eq!(copy.universes[0].data[0], 9);
    }

    const CUE_SHOW: &str = r#"
        [[node]]
        id = "door"
        protocol = "osc"
        address = "/door"
        ttl_ms = 100
        smoothing = 1.0
        fallback = 0.0
        fade_ms = 400
        [[audio_cue]]
        id = "chime"
        file = "chime.wav"
        node = "door"
        trigger = "rising"
        threshold = 0.5
        [[audio_cue]]
        id = "bed"
        file = "bed.ogg"
        node = "door"
        loop = true
        gain = [0.2, 1.0]
        failover_gain = 0.0
    "#;

    fn audio_run(e: &mut Engine, f: &mut DmxFrame, now: Duration) -> Vec<AudioCommand> {
        let mut out = Vec::new();
        e.tick(now, f);
        e.tick_audio(&mut |c| out.push(c));
        out
    }

    #[test]
    fn audio_cues_trigger_attenuate_on_failover_and_survive_swaps() {
        use crate::event::CueKey;
        let snap = Arc::new(ShowConfig::parse_and_compile(CUE_SHOW).unwrap());
        let mut e = Engine::new(snap, 1);
        let mut f = DmxFrame::default();
        let (chime, bed) = (CueKey::from_id("chime"), CueKey::from_id("bed"));
        let ms = Duration::from_millis;

        // Boot: the bed starts silent (node still waiting → failover_gain 0.0).
        let boot = audio_run(&mut e, &mut f, ms(0));
        assert!(
            matches!(boot[..], [AudioCommand::Play { cue, looped: true, gain: 0.0, .. }] if cue == bed),
            "{boot:?}"
        );

        // Door opens: chime fires once, bed follows gain to 1.0 (node now live).
        e.ingest_sensor(1, NodeIdx(0), 1.0, ms(10));
        let open = audio_run(&mut e, &mut f, ms(10));
        assert!(
            open.iter()
                .any(|c| matches!(c, AudioCommand::Play { cue, .. } if *cue == chime))
        );
        assert!(open.iter().any(|c| matches!(c, AudioCommand::SetGain { cue, gain, .. } if *cue == bed && (gain - 1.0).abs() < 1e-6)), "{open:?}");
        e.ingest_sensor(1, NodeIdx(0), 1.0, ms(50));
        assert!(
            audio_run(&mut e, &mut f, ms(50)).is_empty(),
            "steady state is quiet"
        );

        // Sensor dies: after TTL the bed attenuates to 0 over the node's fade.
        let dead = audio_run(&mut e, &mut f, ms(200));
        assert!(
            matches!(dead[..], [AudioCommand::SetGain { cue, gain: 0.0, tween_ms: 400 }] if cue == bed),
            "{dead:?}"
        );

        // Hot-swap keeping both cues: nothing restarts.
        let snap2 = Arc::new(
            ShowConfig::parse_and_compile(&CUE_SHOW.replace("threshold = 0.5", "threshold = 0.6"))
                .unwrap(),
        );
        e.install(snap2, 2);
        assert!(
            audio_run(&mut e, &mut f, ms(220))
                .iter()
                .all(|c| !matches!(c, AudioCommand::Play { .. }))
        );
        let mut t = Telemetry::default();
        e.write_telemetry(ms(220), &mut t);
        assert_eq!(t.cues.len(), 2);
        assert!(t.cues[1].playing && t.cues[1].gain == 0.0, "{:?}", t.cues);
    }

    #[test]
    fn overlapping_routes_merge_htp() {
        let show = r#"
            [[node]]
            id = "lo"
            protocol = "osc"
            address = "/lo"
            ttl_ms = 1000
            fallback = 0.2
            [[node]]
            id = "hi"
            protocol = "osc"
            address = "/hi"
            ttl_ms = 1000
            fallback = 0.8
            [[route]]
            node = "lo"
            universe = 1
            channels = [1, 4]
            [[route]]
            node = "hi"
            universe = 1
            channels = [3, 6]
        "#;
        let snap = Arc::new(ShowConfig::parse_and_compile(show).unwrap());
        let mut f = DmxFrame::default();
        let mut e = Engine::new(snap, 1);
        e.tick(Duration::ZERO, &mut f);
        assert_eq!(
            &f.get(Universe::new(1).unwrap()).unwrap()[..7],
            &[51, 51, 204, 204, 204, 204, 0]
        );
    }
}
