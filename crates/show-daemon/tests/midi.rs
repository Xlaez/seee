//! MIDI end to end without hardware: raw bytes into the virtual MIDI input
//! (the same parse path a midir port feeds) → ControlEvents → DMX on the
//! wire. The configured hardware port does not exist; the daemon must not
//! care (and, with `--features midi`, must keep rescanning without panic).

mod common;

use std::time::Instant;

use common::*;
use show_core::ShowConfig;
use show_daemon::Daemon;

/// (label, byte chunks to inject, expected [ch1, ch2] afterwards)
type Step<'a> = (&'a str, &'a [&'a [u8]], [u8; 2]);

#[test]
fn raw_midi_bytes_normalize_to_dmx() {
    let art = Capture::bind();
    let text = format!(
        r#"
[web]
bind = "127.0.0.1:0"
[[input.midi]]
port = "showrunner-test-port-that-does-not-exist"
[[output.artnet]]
target = "{art}"
[[node]]
id = "fader"
protocol = "midi"
address = "cc:1:74"
ttl_ms = 60000
smoothing = 1.0
[[node]]
id = "pad"
protocol = "midi"
address = "note:10:36"
ttl_ms = 60000
smoothing = 1.0
[[route]]
node = "fader"
universe = 1
channels = [1, 1]
[[route]]
node = "pad"
universe = 1
channels = [2, 2]
"#,
        art = art.addr
    );
    let daemon = Daemon::start(ShowConfig::parse_and_compile(&text).unwrap()).unwrap();
    let midi = daemon.midi_input(0).expect("virtual MIDI input");
    assert!(daemon.midi_input(1).is_none());

    let steps: [Step; 8] = [
        ("orphan data bytes are skipped", &[&[0x05, 0x06]], [0, 0]),
        ("CC 74 = 127 on channel 1", &[&[0xB0, 74, 127]], [255, 0]),
        ("running status CC 74 = 64", &[&[74, 64]], [129, 0]),
        // Real-time bytes interleaved and a message split across chunks.
        (
            "split + real-time CC 74 = 0",
            &[&[0xF8, 0xB0, 0xF8], &[74, 0xFE], &[0]],
            [0, 0],
        ),
        // SysEx cancels running status, so the trailing bytes are orphans.
        (
            "sysex then orphans",
            &[&[0xF0, 0x7E, 0x01, 0xF7], &[74, 99]],
            [0, 0],
        ),
        ("note on ch10 #36 vel 100", &[&[0x99, 36, 100]], [0, 201]),
        ("running-status note on vel 0 = off", &[&[36, 0]], [0, 0]),
        (
            "unmapped CC 75 and CC 74 on ch2",
            &[&[0xB0, 75, 10, 0xB1, 74, 127]],
            [0, 0],
        ),
    ];
    std::thread::sleep(ms(100));
    let mut marks = Vec::new();
    for (label, chunks, expect) in steps {
        for c in chunks {
            assert!(midi.send(c), "{label}: injector dropped bytes");
        }
        let t = Instant::now();
        std::thread::sleep(ms(120));
        marks.push((label, t, expect));
    }

    let artnet = artnet_packets(&art.finish());
    let stats = daemon.stats();
    daemon.shutdown();

    for (label, t, expect) in marks {
        // First frame sent comfortably after the bytes were injected.
        let frame = artnet
            .iter()
            .find(|p| p.wire_universe == 0 && p.at >= t + ms(80))
            .unwrap_or_else(|| panic!("{label}: no frame"));
        assert_eq!([frame.data[0], frame.data[1]], expect, "{label}");
    }
    // 7 complete messages; 5 mapped; 4 malformed bytes (2 + 2 orphans);
    // 2 unmapped controls.
    assert_eq!(stats.midi_messages, 7, "{stats:?}");
    assert_eq!(stats.events_sent, 5, "{stats:?}");
    assert_eq!(stats.midi_malformed, 4, "{stats:?}");
    assert_eq!(stats.midi_unmapped, 2, "{stats:?}");
    assert_eq!(stats.midi_dropped, 0, "{stats:?}");
}
