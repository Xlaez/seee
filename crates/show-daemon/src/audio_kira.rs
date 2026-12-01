//! `kira` audio backend (`--features audio`).
//!
//! Runs on the audio pump thread. kira's own renderer callback (on the OS
//! audio thread) is allocation-free by design. This side may allocate:
//! decoding happens at bank install, and handles are created on Play.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use kira::sound::static_sound::{StaticSoundData, StaticSoundHandle};
use kira::{AudioManager, AudioManagerSettings, Decibels, DefaultBackend, Tween};
use show_core::{AudioCommand, CueKey};

use crate::audio::{AudioBackend, ResolvedCue};

/// Fade used when a cue disappears from the show or is restarted.
const REPLACE_FADE: Duration = Duration::from_millis(250);

/// Linear amplitude (`0.0..=1.0`) → decibels, clamped to kira's silence floor.
pub fn gain_to_db(gain: f32) -> Decibels {
    if gain <= 0.001 {
        Decibels::SILENCE
    } else {
        Decibels((20.0 * gain.log10()).max(Decibels::SILENCE.0))
    }
}

fn tween(ms: u32) -> Tween {
    Tween {
        duration: Duration::from_millis(u64::from(ms)),
        ..Default::default()
    }
}

/// Decode `cues`, re-using already-decoded files from `cache`.
pub fn load_bank(
    cues: &[ResolvedCue],
    cache: &mut HashMap<PathBuf, StaticSoundData>,
) -> (HashMap<CueKey, StaticSoundData>, Vec<String>) {
    let mut bank = HashMap::with_capacity(cues.len());
    let mut errs = Vec::new();
    for c in cues {
        let data = match cache.get(&c.path) {
            Some(d) => d.clone(), // cheap: samples are behind an Arc
            None => match StaticSoundData::from_file(&c.path) {
                Ok(d) => {
                    cache.insert(c.path.clone(), d.clone());
                    d
                }
                Err(e) => {
                    errs.push(format!(
                        "audio_cue `{}`: cannot decode {}: {e}",
                        c.id,
                        c.path.display()
                    ));
                    continue;
                }
            },
        };
        bank.insert(c.key, data);
    }
    (bank, errs)
}

/// Decode every cue's file and report problems, without any audio device.
/// Used by `showrunner check` and `run --dry-run`.
pub fn validate_files(cues: &[ResolvedCue]) -> Vec<String> {
    load_bank(cues, &mut HashMap::new()).1
}

/// Backend for `--dry-run`: decodes (validates) each sound bank on install
/// but never opens the OS audio device; commands are discarded.
#[derive(Default)]
pub struct DecodeOnly {
    cache: HashMap<PathBuf, StaticSoundData>,
}

impl AudioBackend for DecodeOnly {
    fn name(&self) -> &'static str {
        "decode-only (dry run)"
    }

    fn install(&mut self, cues: &[ResolvedCue]) -> Vec<String> {
        self.cache
            .retain(|path, _| cues.iter().any(|c| &c.path == path));
        load_bank(cues, &mut self.cache).1
    }

    fn command(&mut self, _cmd: AudioCommand) {}
}

pub struct KiraAudio {
    manager: AudioManager<DefaultBackend>,
    cache: HashMap<PathBuf, StaticSoundData>,
    bank: HashMap<CueKey, StaticSoundData>,
    voices: HashMap<CueKey, StaticSoundHandle>,
}

impl KiraAudio {
    /// Open the default output device. Fails (never panics) without one.
    pub fn new() -> Result<Self, String> {
        let manager = AudioManager::<DefaultBackend>::new(AudioManagerSettings::default())
            .map_err(|e| e.to_string())?;
        Ok(Self {
            manager,
            cache: HashMap::new(),
            bank: HashMap::new(),
            voices: HashMap::new(),
        })
    }
}

impl AudioBackend for KiraAudio {
    fn name(&self) -> &'static str {
        "kira"
    }

    fn install(&mut self, cues: &[ResolvedCue]) -> Vec<String> {
        // Drop decoded files no longer referenced, then decode the new bank.
        self.cache
            .retain(|path, _| cues.iter().any(|c| &c.path == path));
        let (bank, errs) = load_bank(cues, &mut self.cache);
        // Cues that left the show fade out; surviving voices keep playing.
        self.voices.retain(|key, voice| {
            let keep = bank.contains_key(key);
            if !keep {
                voice.stop(tween(REPLACE_FADE.as_millis() as u32));
            }
            keep
        });
        self.bank = bank;
        errs
    }

    fn command(&mut self, cmd: AudioCommand) {
        match cmd {
            AudioCommand::Play {
                cue,
                gain,
                fade_in_ms,
                looped,
            } => {
                let Some(data) = self.bank.get(&cue) else {
                    return;
                };
                if let Some(mut old) = self.voices.remove(&cue) {
                    old.stop(tween(REPLACE_FADE.as_millis() as u32));
                }
                let mut sound = data.volume(gain_to_db(gain));
                if fade_in_ms > 0 {
                    sound = sound.fade_in_tween(tween(fade_in_ms));
                }
                if looped {
                    sound = sound.loop_region(..);
                }
                match self.manager.play(sound) {
                    Ok(handle) => {
                        self.voices.insert(cue, handle);
                    }
                    Err(e) => tracing::warn!("audio: cannot play cue: {e}"),
                }
            }
            AudioCommand::Stop { cue, fade_out_ms } => {
                if let Some(mut voice) = self.voices.remove(&cue) {
                    voice.stop(tween(fade_out_ms));
                }
            }
            AudioCommand::SetGain {
                cue,
                gain,
                tween_ms,
            } => {
                if let Some(voice) = self.voices.get_mut(&cue) {
                    voice.set_volume(gain_to_db(gain), tween(tween_ms));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gain_maps_to_decibels() {
        assert_eq!(gain_to_db(1.0).0, 0.0);
        assert!((gain_to_db(0.5).0 - -6.0206).abs() < 1e-3);
        assert_eq!(gain_to_db(0.0), Decibels::SILENCE);
        assert_eq!(gain_to_db(1e-6), Decibels::SILENCE);
    }

    /// Decoding needs no audio device, so this runs on headless CI too.
    #[test]
    fn decodes_bank_with_cache_and_reports_bad_files() {
        let dir = std::env::temp_dir().join(format!("showrunner-kira-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let wav = dir.join("tone.wav");
        // 10 ms of 16-bit mono silence.
        let n = 441u32;
        let mut b = b"RIFF".to_vec();
        b.extend_from_slice(&(36 + n * 2).to_le_bytes());
        b.extend_from_slice(b"WAVEfmt ");
        for v in [
            16u32.to_le_bytes().to_vec(),
            1u16.to_le_bytes().to_vec(),
            1u16.to_le_bytes().to_vec(),
        ] {
            b.extend_from_slice(&v);
        }
        b.extend_from_slice(&44_100u32.to_le_bytes());
        b.extend_from_slice(&88_200u32.to_le_bytes());
        b.extend_from_slice(&2u16.to_le_bytes());
        b.extend_from_slice(&16u16.to_le_bytes());
        b.extend_from_slice(b"data");
        b.extend_from_slice(&(n * 2).to_le_bytes());
        b.resize(44 + n as usize * 2, 0);
        std::fs::write(&wav, b).unwrap();
        let bad = dir.join("garbage.ogg");
        std::fs::write(&bad, b"not audio").unwrap();

        let cues = vec![
            ResolvedCue {
                key: CueKey::from_id("a"),
                id: "a".into(),
                path: wav.clone(),
            },
            ResolvedCue {
                key: CueKey::from_id("b"),
                id: "b".into(),
                path: wav.clone(),
            },
            ResolvedCue {
                key: CueKey::from_id("c"),
                id: "c".into(),
                path: bad,
            },
        ];
        let mut cache = HashMap::new();
        let (bank, errs) = load_bank(&cues, &mut cache);
        assert_eq!(bank.len(), 2);
        assert_eq!(cache.len(), 1, "same file decoded once");
        assert_eq!(errs.len(), 1);
        assert!(errs[0].contains("`c`"), "{errs:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
