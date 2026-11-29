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
    /// Validate a show file and print a summary.
    Check {
        #[arg(default_value = "show.toml")]
        show: PathBuf,
    },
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
fn audio_backend(snap: &ShowSnapshot, no_audio: bool) -> Box<dyn AudioBackend> {
    if no_audio || snap.audio_cues.is_empty() {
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
            println!("ok");
        }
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
            let backend = audio_backend(&snap, no_audio);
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
