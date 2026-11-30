//! Lock-free telemetry counters shared by all planes. Real-time threads only
//! ever do `fetch_add`/`store` with `Relaxed` ordering here; never log.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

macro_rules! stats {
    ($($(#[$m:meta])* $name:ident),* $(,)?) => {
        #[derive(Debug, Default)]
        pub struct Stats { $($(#[$m])* pub $name: AtomicU64,)* }

        /// Plain copy of [`Stats`] at one instant.
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
        pub struct StatsSnapshot { $($(#[$m])* pub $name: u64,)* }

        impl Stats {
            pub fn snapshot(&self) -> StatsSnapshot {
                StatsSnapshot { $($name: self.$name.load(Relaxed),)* }
            }
        }
    };
}

stats! {
    /// UDP datagrams received on the OSC socket.
    osc_packets,
    /// OSC datagrams that failed to decode.
    osc_decode_errors,
    /// OSC messages whose address matched no node (or had no usable argument).
    osc_unmapped,
    /// Complete lines read from serial ports.
    serial_lines,
    /// Serial lines that were not `<id>:<value>` (or were over-long).
    serial_malformed,
    /// Well-formed serial lines whose sensor id matched no node.
    serial_unmapped,
    /// Successful serial port opens (initial + reconnects).
    serial_connects,
    /// Serial ports lost after being open (cable yanked, device reset).
    serial_disconnects,
    /// MQTT PUBLISH packets received.
    mqtt_messages,
    /// MQTT payloads that were not a finite number.
    mqtt_malformed,
    /// MQTT messages on a topic no node maps.
    mqtt_unmapped,
    /// Successful MQTT broker connections (initial + reconnects).
    mqtt_connects,
    /// MQTT broker connections lost after being established.
    mqtt_disconnects,
    /// Complete MIDI messages parsed (any kind).
    midi_messages,
    /// Orphan / truncated MIDI bytes skipped by the parser.
    midi_malformed,
    /// MIDI CC / notes no node maps.
    midi_unmapped,
    /// MIDI chunks dropped because the parse queue was full.
    midi_dropped,
    /// Hardware MIDI port connections (initial + reconnects).
    midi_connects,
    /// Hardware MIDI ports that disappeared after connecting.
    midi_disconnects,
    /// Events handed to the core.
    events_sent,
    /// Events dropped because the core's bounded channel was full.
    events_dropped,
    /// Core ticks executed.
    core_ticks,
    /// Core ticks that finished after their deadline.
    core_overruns,
    /// Events the core rejected for referencing another snapshot generation.
    events_stale_generation,
    /// Watchdog failovers triggered.
    failovers,
    /// Snapshots installed after boot.
    snapshots_installed,
    /// ArtPoll packets sent by discovery.
    artnet_polls_sent,
    /// ArtPollReply packets received.
    artnet_replies,
    /// Art-Net nodes currently in the discovery table.
    artnet_nodes,
    /// Lighting frames emitted by the pacer (one per paced tick).
    lighting_frames,
    /// UDP packets successfully sent (all protocols/universes/targets).
    packets_sent,
    /// UDP send failures.
    send_errors,
    /// Audio commands consumed by the audio backend.
    audio_commands,
    /// Audio commands dropped because the core → audio ring was full.
    audio_dropped,
    /// Sound files that failed to load/decode.
    audio_load_errors,
}

pub(crate) fn add(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Relaxed);
}

pub(crate) fn set(c: &AtomicU64, n: u64) {
    c.store(n, Relaxed);
}
