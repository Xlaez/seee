use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context as _;
use clap::{Parser, Subcommand};
use show_core::{ShowConfig, ShowSnapshot};
use show_daemon::audio::{AudioBackend, NullAudio};
use show_daemon::{Daemon, DaemonOptions};
use tracing_subscriber::EnvFilter;

/// Headless, local-first live show controller.
#[derive(Parser)]
#[command(name = "showrunner", version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a show until Ctrl-C.
    Run {
        /// Path to the show file.
        #[arg(default_value = "show.toml")]
        show: PathBuf,
        /// Force every input/output endpoint onto 127.0.0.1 (sACN multicast becomes
        /// unicast to 127.0.0.1:5568). Safe for laptops and CI.
        #[arg(long)]
        dry_run: bool,
        /// Never open an audio device (cues are evaluated but silent).
        #[arg(long)]
        no_audio: bool,
        /// Seconds between telemetry log lines (0 disables).
        #[arg(long, default_value_t = 5)]
        stats_every: u64,
    },
    /// Validate a show file (config, and audio cue files) and print a summary.
    Check {
        #[arg(default_value = "show.toml")]
        show: PathBuf,
    },
    /// List the MIDI input ports this machine offers (for `[[input.midi]] port`).
    ListMidi,
}

fn load(path: &PathBuf, dry_run: bool) -> anyhow::Result<(ShowSnapshot, String)> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let mut cfg = ShowConfig::from_toml(&text)?;
    if dry_run {
        cfg = cfg.into_loopback();
    }
    Ok((cfg.compile()?, text))
}

fn summarize(s: &ShowSnapshot) {
    println!("show:      {}", s.name);
    println!(
        "engine:    core {} Hz, lighting {} Hz",
        s.tick_hz, s.lighting_hz
    );
    if let Some(osc) = &s.osc {
        println!("osc in:    {}", osc.bind);
    }
    for p in &s.serial {
        println!("serial in: {} @ {} baud", p.path, p.baud_rate);
    }
    if s.web.enabled {
        println!(
            "web:       http://{} (telemetry {} Hz)",
            s.web.bind, s.web.telemetry_hz
        );
    }
    for a in &s.artnet {
        println!("art-net:   {}", a.target);
    }
    for o in &s.sacn {
        let t = o
            .target
            .map_or_else(|| "multicast 239.255.x.y:5568".into(), |t| t.to_string());
        println!(
            "sacn:      {t} (priority {}, \"{}\")",
            o.priority, o.source_name
        );
    }
    let us: Vec<String> = s.universes.iter().map(|u| u.get().to_string()).collect();
    println!("universes: [{}]", us.join(", "));
    println!("nodes:     {}, routes: {}", s.nodes.len(), s.routes.len());
}

/// Pick the audio backend: kira when built with `--features audio` and a
/// device opens, otherwise silence (with a warning if the show has cues).
fn audio_backend(snap: &ShowSnapshot, no_audio: bool, dry_run: bool) -> Box<dyn AudioBackend> {
    if no_audio || snap.audio_cues.is_empty() {
        return Box::new(NullAudio);
    }
    if dry_run {
        // Validate sound files, never touch the OS audio device.
        tracing::info!("dry run: audio device not opened; cue files are validated only");
        #[cfg(feature = "audio")]
        return Box::new(show_daemon::audio_kira::DecodeOnly::default());
        #[cfg(not(feature = "audio"))]
        return Box::new(NullAudio);
    }
    #[cfg(feature = "audio")]
    match show_daemon::audio_kira::KiraAudio::new() {
        Ok(kira) => Box::new(kira),
        Err(e) => {
            tracing::warn!("no audio output device ({e}); audio cues will be silent");
            Box::new(NullAudio)
        }
    }
    #[cfg(not(feature = "audio"))]
    {
        tracing::warn!(
            "{} audio cue(s) but built without `--features audio`; cues will be silent",
            snap.audio_cues.len()
        );
        Box::new(NullAudio)
    }
}

/// Audio cue files exist (and, with `--features audio`, decode). No device.
fn check_audio_files(snap: &ShowSnapshot, show: &std::path::Path) -> anyhow::Result<()> {
    if snap.audio_cues.is_empty() {
        return Ok(());
    }
    let base = show.parent().unwrap_or(std::path::Path::new(""));
    let cues = show_daemon::audio::resolve_cues(snap, base);
    let errs = show_daemon::audio::missing_files(&cues);
    #[cfg(feature = "audio")]
    let errs = if errs.is_empty() {
        show_daemon::audio_kira::validate_files(&cues)
    } else {
        errs
    };
    anyhow::ensure!(
        errs.is_empty(),
        "audio cue problems:\n  - {}",
        errs.join("\n  - ")
    );
    let how = if cfg!(feature = "audio") {
        "found and decoded"
    } else {
        "found (build with --features audio to also decode)"
    };
    println!("audio:     {} cue file(s) {how}", cues.len());
    Ok(())
}

fn list_midi() -> anyhow::Result<()> {
    #[cfg(feature = "midi")]
    {
        let ports = show_daemon::list_midi_ports().map_err(|e| {
            let hint = if cfg!(target_os = "linux") {
                " (Linux: needs the ALSA sequencer, /dev/snd/seq; try `sudo modprobe snd-seq`)"
            } else {
                ""
            };
            anyhow::anyhow!("MIDI unavailable: {e}{hint}")
        })?;
        if ports.is_empty() {
            println!("no MIDI input ports found");
        }
        for (i, name) in ports.iter().enumerate() {
            println!("{i}: {name}");
        }
        Ok(())
    }
    #[cfg(not(feature = "midi"))]
    anyhow::bail!(
        "built without MIDI support; rebuild with `cargo build --release --features midi` \
         (Linux needs libasound2-dev)"
    )
}

/// Ctrl-C everywhere, plus SIGTERM on Unix (how systemd stops services).
async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            r = tokio::signal::ctrl_c() => r,
            _ = term.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    match Cli::parse().command {
        Command::Check { show } => {
            let (snap, _) = load(&show, false)?;
            summarize(&snap);
            check_audio_files(&snap, &show)?;
            println!("ok");
        }
        Command::ListMidi => list_midi()?,
        Command::Run {
            show,
            dry_run,
            no_audio,
            stats_every,
        } => {
            let (snap, source) = load(&show, dry_run)?;
            summarize(&snap);
            if dry_run {
                tracing::info!("dry run: all endpoints forced to 127.0.0.1");
            }
            let options = DaemonOptions {
                source: Some(source),
                loopback: dry_run,
                show_dir: show.parent().map(|p| p.to_path_buf()),
                ..Default::default()
            };
            let backend = audio_backend(&snap, no_audio, dry_run);
            let daemon = Daemon::start_with(snap, options, backend)?;
            daemon.block_on(async {
                let mut tick = tokio::time::interval(Duration::from_secs(stats_every.max(1)));
                tick.tick().await;
                loop {
                    tokio::select! {
                        r = shutdown_signal() => { r?; break; }
                        _ = tick.tick(), if stats_every > 0 => {
                            let s = daemon.stats();
                            tracing::info!(
                                frames = s.lighting_frames, packets = s.packets_sent,
                                send_errors = s.send_errors, osc = s.osc_packets,
                                events = s.events_sent, dropped = s.events_dropped,
                                failovers = s.failovers, overruns = s.core_overruns,
                                "telemetry"
                            );
                        }
                    }
                }
                anyhow::Ok(())
            })?;
            tracing::info!("shutting down");
            daemon.shutdown();
        }
    }
    Ok(())
}
