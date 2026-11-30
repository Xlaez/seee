//! `showrunner` CLI: `check` validates audio cue files without an audio
//! device, and `list-midi` behaves sensibly whether or not MIDI support is
//! compiled in.

use std::path::{Path, PathBuf};
use std::process::Command;

fn bin() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_showrunner"));
    c.env("RUST_BACKTRACE", "0").env("NO_COLOR", "1");
    c
}

fn temp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("showrunner-cli-{}-{name}", std::process::id()));
    std::fs::create_dir_all(d.join("sounds")).unwrap();
    d
}

/// 100 ms of 16-bit mono PCM silence.
fn write_wav(path: &Path) {
    let n = 4_410u32;
    let mut b = b"RIFF".to_vec();
    b.extend_from_slice(&(36 + n * 2).to_le_bytes());
    b.extend_from_slice(b"WAVEfmt ");
    b.extend_from_slice(&16u32.to_le_bytes());
    b.extend_from_slice(&1u16.to_le_bytes());
    b.extend_from_slice(&1u16.to_le_bytes());
    b.extend_from_slice(&44_100u32.to_le_bytes());
    b.extend_from_slice(&88_200u32.to_le_bytes());
    b.extend_from_slice(&2u16.to_le_bytes());
    b.extend_from_slice(&16u16.to_le_bytes());
    b.extend_from_slice(b"data");
    b.extend_from_slice(&(n * 2).to_le_bytes());
    b.resize(44 + n as usize * 2, 0);
    std::fs::write(path, b).unwrap();
}

fn show_with_cue(dir: &Path, file: &str) -> PathBuf {
    let p = dir.join("show.toml");
    std::fs::write(
        &p,
        format!("[[audio_cue]]\nid = \"bed\"\nfile = \"{file}\"\nloop = true\n"),
    )
    .unwrap();
    p
}

#[test]
fn check_accepts_present_audio_files_without_a_device() {
    let dir = temp_dir("ok");
    write_wav(&dir.join("sounds/bed.wav"));
    let out = bin()
        .arg("check")
        .arg(show_with_cue(&dir, "sounds/bed.wav"))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("1 cue file(s) found"), "{stdout}");
    assert!(stdout.trim_end().ends_with("ok"), "{stdout}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn check_rejects_missing_audio_files() {
    let dir = temp_dir("missing");
    let out = bin()
        .arg("check")
        .arg(show_with_cue(&dir, "sounds/nope.wav"))
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(
        stderr.contains("nope.wav") && stderr.contains("not found"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Only with `--features audio` are files decoded, so a corrupt file fails.
#[cfg(feature = "audio")]
#[test]
fn check_rejects_undecodable_audio_with_the_audio_feature() {
    let dir = temp_dir("corrupt");
    std::fs::write(dir.join("sounds/bad.ogg"), b"not audio").unwrap();
    let out = bin()
        .arg("check")
        .arg(show_with_cue(&dir, "sounds/bad.ogg"))
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(stderr.contains("cannot decode"), "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn list_midi_explains_itself_with_or_without_midi_support() {
    let out = bin().arg("list-midi").output().unwrap();
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    if cfg!(feature = "midi") {
        // Either lists ports (or says there are none), or explains why MIDI
        // could not initialise (e.g. no ALSA sequencer in a container).
        assert!(
            out.status.success() || all.contains("MIDI unavailable"),
            "{all}"
        );
    } else {
        assert!(!out.status.success());
        assert!(all.contains("--features midi"), "{all}");
    }
}
