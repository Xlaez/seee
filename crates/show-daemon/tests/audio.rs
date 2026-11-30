//! Audio cue integration tests against the headless `RecordingAudio` sink:
//! OSC → core cue state machine → rtrb ring → audio pump → backend.

mod common;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use common::*;
use show_core::{AudioCommand, CueKey, ShowConfig};
use show_daemon::audio::{AudioEvent, AudioLog, RecordingAudio};
use show_daemon::{ApplyError, Daemon, DaemonHandle, DaemonOptions, InstallError};

/// Write a tiny valid 16-bit mono PCM WAV (100 ms of silence).
pub fn write_wav(path: &Path) {
    let samples = 4_410u32;
    let data_len = samples * 2;
    let mut b = Vec::with_capacity(44 + data_len as usize);
    b.extend_from_slice(b"RIFF");
    b.extend_from_slice(&(36 + data_len).to_le_bytes());
    b.extend_from_slice(b"WAVEfmt ");
    b.extend_from_slice(&16u32.to_le_bytes()); // fmt chunk size
    b.extend_from_slice(&1u16.to_le_bytes()); // PCM
    b.extend_from_slice(&1u16.to_le_bytes()); // mono
    b.extend_from_slice(&44_100u32.to_le_bytes());
    b.extend_from_slice(&(44_100u32 * 2).to_le_bytes()); // byte rate
    b.extend_from_slice(&2u16.to_le_bytes()); // block align
    b.extend_from_slice(&16u16.to_le_bytes()); // bits
    b.extend_from_slice(b"data");
    b.extend_from_slice(&data_len.to_le_bytes());
    b.resize(44 + data_len as usize, 0);
    std::fs::write(path, b).unwrap();
}

fn sound_dir(files: &[&str]) -> PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "showrunner-audio-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(dir.join("sounds")).unwrap();
    for f in files {
        write_wav(&dir.join(f));
    }
    dir
}

const TTL: u64 = 200;
const FADE: u64 = 300;

fn show(extra: &str) -> String {
    format!(
        r#"
[input.osc]
bind = "127.0.0.1:0"
[web]
bind = "127.0.0.1:0"
[[node]]
id = "door"
protocol = "osc"
address = "/door"
ttl_ms = {TTL}
smoothing = 1.0
fallback = 0.0
fade_ms = {FADE}
[[audio_cue]]
id = "chime"
file = "sounds/chime.wav"
node = "door"
trigger = "rising"
threshold = 0.5
fade_in_ms = 10
[[audio_cue]]
id = "bed"
file = "sounds/bed.wav"
node = "door"
loop = true
gain = [0.2, 1.0]
failover_gain = 0.0
{extra}
"#
    )
}

fn start(text: &str, dir: &Path) -> (DaemonHandle, AudioLog) {
    let (backend, log) = RecordingAudio::new();
    let opts = DaemonOptions {
        show_dir: Some(dir.to_path_buf()),
        source: Some(text.to_owned()),
        ..Default::default()
    };
    let snap = ShowConfig::parse_and_compile(text).unwrap();
    (
        Daemon::start_with(snap, opts, Box::new(backend)).unwrap(),
        log,
    )
}

fn plays(log: &AudioLog, key: CueKey) -> Vec<Instant> {
    log.commands()
        .into_iter()
        .filter(|(_, c)| matches!(c, AudioCommand::Play { cue, .. } if *cue == key))
        .map(|(t, _)| t)
        .collect()
}

#[test]
fn threshold_triggers_cue_and_failover_attenuates_bed() {
    let dir = sound_dir(&["sounds/chime.wav", "sounds/bed.wav"]);
    let (daemon, log) = start(&show(""), &dir);
    let (chime, bed) = (CueKey::from_id("chime"), CueKey::from_id("bed"));
    let osc = OscSender::new(daemon.osc_addr().unwrap());

    std::thread::sleep(ms(150));
    // Bank loaded before anything played; the bed starts silent (node waiting).
    let ev = log.events();
    assert_eq!(
        ev[0].1,
        AudioEvent::Install(vec!["chime".into(), "bed".into()])
    );
    assert!(
        matches!(ev[1].1, AudioEvent::Command(AudioCommand::Play { cue, gain: 0.0, looped: true, .. }) if cue == bed),
        "{ev:?}"
    );
    assert!(
        plays(&log, chime).is_empty(),
        "no trigger before the sensor crosses"
    );

    // Door opens (value 1.0): chime fires exactly once, bed rises to full gain.
    let t_stop = osc.stream(ms(400), ms(10), |o| o.send("/door", 1.0));
    std::thread::sleep(ms(TTL + FADE + 200));
    let stats = daemon.stats();
    daemon.shutdown();

    assert_eq!(
        plays(&log, chime).len(),
        1,
        "rising trigger must not retrigger while held"
    );
    assert_eq!(plays(&log, bed).len(), 1, "looping bed is never restarted");
    let gains: Vec<(Instant, f32, u32)> = log
        .commands()
        .into_iter()
        .filter_map(|(t, c)| match c {
            AudioCommand::SetGain {
                cue,
                gain,
                tween_ms,
            } if cue == bed => Some((t, gain, tween_ms)),
            _ => None,
        })
        .collect();
    assert!(
        gains.iter().any(|&(_, g, _)| (g - 1.0).abs() < 1e-6),
        "bed never followed the sensor: {gains:?}"
    );

    // Watchdog failover: attenuate to failover_gain over the node's fade_ms, at ≈ TTL.
    let (t_att, _, tween) = *gains
        .iter()
        .find(|&&(_, g, _)| g == 0.0)
        .expect("no failover attenuation");
    assert_eq!(
        tween, FADE as u32,
        "attenuation uses the node's crossfade time"
    );
    let after = t_att.saturating_duration_since(t_stop);
    assert!(
        after >= ms(TTL - 60) && after <= ms(TTL + 150),
        "attenuation at +{after:?}, expected ≈ +{TTL} ms"
    );
    assert_eq!(stats.audio_dropped, 0, "{stats:?}");
    assert!(stats.audio_commands >= 3, "{stats:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hot_swap_loads_bank_before_core_and_rejects_missing_files() {
    let dir = sound_dir(&["sounds/chime.wav", "sounds/bed.wav", "sounds/whoosh.wav"]);
    let base = show("");
    let (daemon, log) = start(&base, &dir);
    let bed = CueKey::from_id("bed");
    std::thread::sleep(ms(100));

    // A cue pointing at a file that does not exist is rejected up front.
    let missing = show("[[audio_cue]]\nid = \"oops\"\nfile = \"sounds/nope.wav\"\n");
    match daemon.apply_toml(&missing) {
        Err(ApplyError::Install(InstallError::AudioFiles(errs))) => {
            assert!(errs[0].contains("nope.wav"), "{errs:?}");
        }
        other => panic!("expected missing-file rejection, got {other:?}"),
    }
    assert_eq!(daemon.generation(), 1);

    // A valid swap adding an `always` cue: bank install precedes its Play.
    let added = show("[[audio_cue]]\nid = \"whoosh\"\nfile = \"sounds/whoosh.wav\"\n");
    assert_eq!(daemon.apply_toml(&added).unwrap(), 2);
    std::thread::sleep(ms(150));
    daemon.shutdown();

    let ev = log.events();
    let installs: Vec<usize> = ev
        .iter()
        .enumerate()
        .filter(|(_, (_, e))| matches!(e, AudioEvent::Install(_)))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(
        installs.len(),
        2,
        "boot + one hot-swap (the rejected one never loaded)"
    );
    assert_eq!(
        ev[installs[1]].1,
        AudioEvent::Install(vec!["chime".into(), "bed".into(), "whoosh".into()])
    );
    let whoosh_play = ev
        .iter()
        .position(|(_, e)| matches!(e, AudioEvent::Command(AudioCommand::Play { cue, .. }) if *cue == CueKey::from_id("whoosh")))
        .expect("new always-cue never played");
    assert!(
        whoosh_play > installs[1],
        "core triggered a cue before its bank was loaded"
    );
    assert_eq!(
        plays(&log, bed).len(),
        1,
        "surviving cue was restarted by the swap"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn startup_fails_fast_on_missing_audio_file() {
    let dir = sound_dir(&["sounds/chime.wav"]);
    let text = show("");
    let opts = DaemonOptions {
        show_dir: Some(dir.clone()),
        ..Default::default()
    };
    let snap = ShowConfig::parse_and_compile(&text).unwrap();
    let err = Daemon::start_with(snap, opts, Box::new(show_daemon::audio::NullAudio))
        .err()
        .expect("must refuse to start");
    assert!(err.to_string().contains("bed.wav"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}
