//! Declarative audio cues: schema, compiled spec, and the deterministic cue
//! state machine evaluated by the core every tick.
//!
//! The core never touches audio I/O. It turns node values and health into
//! [`AudioCommand`]s, which the daemon pushes through a lock-free `rtrb` ring
//! to the audio engine. Evaluation is allocation-free.
//!
//! ```toml
//! [[audio_cue]]
//! id          = "door_chime"
//! file        = "sounds/chime.ogg"   # relative to the show file
//! node        = "lidar_door"         # optional driving sensor
//! trigger     = "rising"             # rising | while_above | always
//! threshold   = 0.6
//! hysteresis  = 0.05
//! fade_in_ms  = 50
//! fade_out_ms = 800
//! loop        = false
//! gain        = [0.2, 1.0]           # linear gain at node value 0.0 and 1.0
//! failover_gain = 0.0                # optional: gain while the node is not live
//! ```

use std::collections::HashMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::event::{AudioCommand, CueKey, NodeIdx};

/// Gain changes smaller than this are not sent (keeps the ring quiet).
pub const GAIN_EPSILON: f32 = 0.005;
/// Tween for continuous gain-follow updates.
pub const GAIN_FOLLOW_MS: u32 = 50;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerKind {
    /// Plays from the moment the cue is installed (boot or hot-swap), e.g. a
    /// looping ambience bed whose gain follows a sensor.
    #[default]
    Always,
    /// Plays once each time the node value crosses `threshold` upwards. It
    /// re-arms below `threshold - hysteresis`. A looped rising cue stops
    /// (fading out) when it re-arms.
    Rising,
    /// Plays while the value is at or above `threshold` and stops (fading
    /// out) below `threshold - hysteresis`.
    WhileAbove,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AudioCueConfig {
    pub id: String,
    /// WAV / OGG / FLAC / MP3 path, relative to the show file's directory.
    pub file: String,
    pub node: Option<String>,
    #[serde(default)]
    pub trigger: TriggerKind,
    #[serde(default = "default_threshold")]
    pub threshold: f32,
    #[serde(default = "default_hysteresis")]
    pub hysteresis: f32,
    #[serde(default)]
    pub fade_in_ms: u32,
    #[serde(default = "default_fade_out")]
    pub fade_out_ms: u32,
    #[serde(default, rename = "loop")]
    pub looped: bool,
    /// Linear gain at node value `0.0` and `1.0` (`0.0..=1.0` each).
    #[serde(default = "default_gain")]
    pub gain: [f32; 2],
    /// If set, gain while the node is not live (waiting / failing over /
    /// fallback), reached over the node's `fade_ms`. If unset, gain keeps
    /// following the node's own (crossfading) output.
    pub failover_gain: Option<f32>,
}

fn default_threshold() -> f32 {
    0.5
}
fn default_hysteresis() -> f32 {
    0.05
}
fn default_fade_out() -> u32 {
    500
}
fn default_gain() -> [f32; 2] {
    [1.0, 1.0]
}

/// A validated cue inside a [`crate::ShowSnapshot`].
#[derive(Debug, Clone, PartialEq)]
pub struct AudioCueSpec {
    pub id: String,
    /// Stable across snapshots (hash of `id`), so playback survives hot-swaps.
    pub key: CueKey,
    pub file: String,
    pub node: Option<NodeIdx>,
    pub trigger: TriggerKind,
    pub threshold: f32,
    pub hysteresis: f32,
    pub fade_in_ms: u32,
    pub fade_out_ms: u32,
    pub looped: bool,
    pub gain: [f32; 2],
    pub failover_gain: Option<f32>,
}

/// Validate and compile cues; problems are appended to `errs`.
pub(crate) fn compile_cues(
    cues: &[AudioCueConfig],
    node_ids: &HashMap<&str, NodeIdx>,
    errs: &mut Vec<String>,
) -> Vec<AudioCueSpec> {
    let mut out = Vec::with_capacity(cues.len());
    let mut keys: HashMap<CueKey, &str> = HashMap::new();
    for c in cues {
        let at = format!("audio_cue `{}`", c.id);
        if c.id.trim().is_empty() {
            errs.push("audio_cue with an empty id".into());
        }
        let key = CueKey::from_id(&c.id);
        if let Some(other) = keys.insert(key, &c.id) {
            errs.push(if other == c.id {
                format!("{at}: duplicate cue id")
            } else {
                format!("{at}: id hash collides with `{other}`; rename one of them")
            });
        }
        let ext = c.file.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
        if !matches!(ext.as_str(), "wav" | "ogg" | "flac" | "mp3") {
            errs.push(format!(
                "{at}: file `{}` must be .wav, .ogg, .flac or .mp3",
                c.file
            ));
        }
        let node = match &c.node {
            Some(n) => match node_ids.get(n.as_str()) {
                Some(&idx) => Some(idx),
                None => {
                    errs.push(format!("{at}: unknown node `{n}`"));
                    None
                }
            },
            None => None,
        };
        if c.node.is_none() && c.trigger != TriggerKind::Always {
            errs.push(format!("{at}: trigger `{:?}` needs a `node`", c.trigger));
        }
        if !(0.0..=1.0).contains(&c.threshold) {
            errs.push(format!("{at}: threshold must be within 0.0..=1.0"));
        }
        if !(0.0..=0.5).contains(&c.hysteresis) {
            errs.push(format!("{at}: hysteresis must be within 0.0..=0.5"));
        }
        let gains_ok = c
            .gain
            .iter()
            .chain(c.failover_gain.iter())
            .all(|g| (0.0..=1.0).contains(g));
        if !gains_ok {
            errs.push(format!(
                "{at}: gain and failover_gain must be within 0.0..=1.0"
            ));
        }
        out.push(AudioCueSpec {
            id: c.id.clone(),
            key,
            file: c.file.clone(),
            node,
            trigger: c.trigger,
            threshold: c.threshold,
            hysteresis: c.hysteresis,
            fade_in_ms: c.fade_in_ms,
            fade_out_ms: c.fade_out_ms,
            looped: c.looped,
            gain: c.gain,
            failover_gain: c.failover_gain,
        });
    }
    out
}

/// Per-cue runtime state, owned by the engine.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct CueState {
    pub playing: bool,
    armed: bool,
    pub sent_gain: f32,
    was_live: bool,
}

impl Default for CueState {
    fn default() -> Self {
        Self {
            playing: false,
            armed: true,
            sent_gain: 0.0,
            was_live: false,
        }
    }
}

/// What the cue sees of its node this tick.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NodeView {
    pub value: f32,
    pub live: bool,
    pub fade: Duration,
}

fn ms(d: Duration) -> u32 {
    d.as_millis().min(u128::from(u32::MAX)) as u32
}

fn play(spec: &AudioCueSpec, st: &mut CueState, gain: f32, emit: &mut impl FnMut(AudioCommand)) {
    emit(AudioCommand::Play {
        cue: spec.key,
        gain,
        fade_in_ms: spec.fade_in_ms,
        looped: spec.looped,
    });
    st.playing = true;
    st.sent_gain = gain;
}

/// Advance one cue by one tick. Pure and allocation-free.
pub(crate) fn step(
    spec: &AudioCueSpec,
    st: &mut CueState,
    node: NodeView,
    emit: &mut impl FnMut(AudioCommand),
) {
    let v = node.value;
    let mapped = spec.gain[0] + (spec.gain[1] - spec.gain[0]) * v;
    let target = if node.live {
        mapped
    } else {
        spec.failover_gain.unwrap_or(mapped)
    };
    let mut started = false;
    let below = v < spec.threshold - spec.hysteresis;
    match spec.trigger {
        TriggerKind::Always => {
            if !st.playing {
                play(spec, st, target, emit);
                started = true;
            }
        }
        TriggerKind::Rising => {
            if below {
                if !st.armed {
                    st.armed = true;
                    if spec.looped && st.playing {
                        emit(AudioCommand::Stop {
                            cue: spec.key,
                            fade_out_ms: spec.fade_out_ms,
                        });
                    }
                    st.playing = false;
                }
            } else if st.armed && node.live && v >= spec.threshold {
                st.armed = false;
                play(spec, st, target, emit);
                started = true;
            }
        }
        TriggerKind::WhileAbove => {
            if st.playing && below {
                emit(AudioCommand::Stop {
                    cue: spec.key,
                    fade_out_ms: spec.fade_out_ms,
                });
                st.playing = false;
            } else if !st.playing && node.live && v >= spec.threshold {
                play(spec, st, target, emit);
                started = true;
            }
        }
    }
    if st.playing && !started {
        if node.live != st.was_live && spec.failover_gain.is_some() {
            // Failover attenuation / recovery follows the node's crossfade time.
            let tween = if node.live {
                spec.fade_in_ms.max(GAIN_FOLLOW_MS)
            } else {
                ms(node.fade)
            };
            emit(AudioCommand::SetGain {
                cue: spec.key,
                gain: target,
                tween_ms: tween,
            });
            st.sent_gain = target;
        } else if (target - st.sent_gain).abs() > GAIN_EPSILON {
            emit(AudioCommand::SetGain {
                cue: spec.key,
                gain: target,
                tween_ms: GAIN_FOLLOW_MS,
            });
            st.sent_gain = target;
        }
    }
    st.was_live = node.live;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(trigger: TriggerKind, looped: bool, failover_gain: Option<f32>) -> AudioCueSpec {
        AudioCueSpec {
            id: "c".into(),
            key: CueKey::from_id("c"),
            file: "c.wav".into(),
            node: Some(NodeIdx(0)),
            trigger,
            threshold: 0.5,
            hysteresis: 0.1,
            fade_in_ms: 20,
            fade_out_ms: 300,
            looped,
            gain: [0.0, 1.0],
            failover_gain,
        }
    }

    fn live(value: f32) -> NodeView {
        NodeView {
            value,
            live: true,
            fade: Duration::from_millis(700),
        }
    }

    fn run(spec: &AudioCueSpec, st: &mut CueState, n: NodeView) -> Vec<AudioCommand> {
        let mut out = Vec::new();
        step(spec, st, n, &mut |c| out.push(c));
        out
    }

    #[test]
    fn rising_fires_once_per_crossing_with_hysteresis() {
        let s = spec(TriggerKind::Rising, false, None);
        let mut st = CueState::default();
        assert!(run(&s, &mut st, live(0.2)).is_empty());
        let fired = run(&s, &mut st, live(0.6));
        assert!(
            matches!(fired[..], [AudioCommand::Play { gain, fade_in_ms: 20, looped: false, .. }] if (gain - 0.6).abs() < 1e-6)
        );
        // Jitter inside the hysteresis band does not retrigger.
        run(&s, &mut st, live(0.45));
        assert!(
            !run(&s, &mut st, live(0.7))
                .iter()
                .any(|c| matches!(c, AudioCommand::Play { .. }))
        );
        // Dropping below threshold - hysteresis re-arms (one-shot: no Stop).
        assert!(run(&s, &mut st, live(0.3)).is_empty());
        assert!(matches!(
            run(&s, &mut st, live(0.9))[..],
            [AudioCommand::Play { .. }]
        ));
    }

    #[test]
    fn while_above_plays_and_stops_with_fade_out() {
        let s = spec(TriggerKind::WhileAbove, true, None);
        let mut st = CueState::default();
        assert!(matches!(
            run(&s, &mut st, live(0.8))[..],
            [AudioCommand::Play { looped: true, .. }]
        ));
        assert!(matches!(
            run(&s, &mut st, live(0.35))[..],
            [AudioCommand::Stop {
                fade_out_ms: 300,
                ..
            }]
        ));
        assert!(run(&s, &mut st, live(0.3)).is_empty());
    }

    #[test]
    fn always_plays_once_and_follows_gain() {
        let s = AudioCueSpec {
            trigger: TriggerKind::Always,
            ..spec(TriggerKind::Always, true, None)
        };
        let mut st = CueState::default();
        assert!(matches!(
            run(&s, &mut st, live(0.5))[..],
            [AudioCommand::Play { .. }]
        ));
        assert!(run(&s, &mut st, live(0.502)).is_empty(), "below epsilon");
        let g = run(&s, &mut st, live(0.8));
        assert!(
            matches!(g[..], [AudioCommand::SetGain { tween_ms: GAIN_FOLLOW_MS, gain, .. }] if (gain - 0.8).abs() < 1e-6)
        );
    }

    #[test]
    fn failover_attenuates_over_node_fade_and_restores() {
        let s = spec(TriggerKind::Always, true, Some(0.0));
        let mut st = CueState::default();
        run(&s, &mut st, live(0.9));
        run(&s, &mut st, live(0.9));
        let down = run(
            &s,
            &mut st,
            NodeView {
                live: false,
                ..live(0.9)
            },
        );
        assert!(
            matches!(
                down[..],
                [AudioCommand::SetGain {
                    gain: 0.0,
                    tween_ms: 700,
                    ..
                }]
            ),
            "{down:?}"
        );
        // Stays down while not live, even as the value moves.
        assert!(
            run(
                &s,
                &mut st,
                NodeView {
                    live: false,
                    ..live(0.4)
                }
            )
            .is_empty()
        );
        let up = run(&s, &mut st, live(0.9));
        assert!(
            matches!(
                up[..],
                [AudioCommand::SetGain {
                    tween_ms: GAIN_FOLLOW_MS,
                    ..
                }]
            ),
            "{up:?}"
        );
    }

    #[test]
    fn rising_ignores_non_live_nodes() {
        let s = spec(TriggerKind::Rising, false, None);
        let mut st = CueState::default();
        assert!(
            run(
                &s,
                &mut st,
                NodeView {
                    live: false,
                    ..live(0.9)
                }
            )
            .is_empty()
        );
        assert!(matches!(
            run(&s, &mut st, live(0.9))[..],
            [AudioCommand::Play { .. }]
        ));
    }
}
