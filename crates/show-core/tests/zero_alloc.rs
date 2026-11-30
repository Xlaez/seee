//! Enforces invariant #2: the steady-state engine tick and the protocol
//! encoders perform zero heap allocations.
#![allow(unsafe_code)] // GlobalAlloc impl requires `unsafe`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use show_core::protocol::{artnet::ArtDmxEncoder, sacn::SacnEncoder};
use show_core::{DmxFrame, Engine, NodeIdx, Pacer, ShowConfig, Telemetry};

struct Counting;

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
}

fn note() {
    // `try_with` so allocations during thread teardown don't panic.
    let _ = TRACKING.try_with(|t| {
        if t.get() {
            let _ = ALLOCS.try_with(|a| a.set(a.get() + 1));
        }
    });
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        note();
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        note();
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        note();
        unsafe { System.realloc(p, l, n) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        note();
        unsafe { System.dealloc(p, l) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// Count allocations + deallocations made by `f` on this thread.
fn count_allocs(f: impl FnOnce()) -> usize {
    ALLOCS.with(|a| a.set(0));
    TRACKING.with(|t| t.set(true));
    f();
    TRACKING.with(|t| t.set(false));
    ALLOCS.with(|a| a.get())
}

const SHOW: &str = r#"
    [[node]]
    id = "a"
    protocol = "osc"
    address = "/a"
    ttl_ms = 50
    smoothing = 0.3
    fallback = 0.1
    fade_ms = 100
    [[node]]
    id = "b"
    protocol = "osc"
    address = "/b"
    ttl_ms = 1000
    [[route]]
    node = "a"
    universe = 1
    channels = [1, 512]
    [[audio_cue]]
    id = "bed"
    file = "bed.ogg"
    node = "a"
    loop = true
    gain = [0.1, 1.0]
    failover_gain = 0.0
    [[audio_cue]]
    id = "hit"
    file = "hit.wav"
    node = "a"
    trigger = "rising"
    [[route]]
    node = "b"
    universe = 300
    channels = [1, 16]
    range = [255, 0]
"#;

#[test]
fn engine_tick_and_encoders_do_not_allocate() {
    let snap = Arc::new(ShowConfig::parse_and_compile(SHOW).unwrap());
    let mut engine = Engine::new(snap.clone(), 1);
    let mut frame = DmxFrame::with_layout(1, &snap.universes);
    let mut art = ArtDmxEncoder::new();
    let mut sacn = SacnEncoder::new([7; 16], "zero-alloc", 100);
    let mut pacer = Pacer::new(44);
    // Telemetry buffers are sized once per snapshot (outside the RT path).
    let mut telemetry = Telemetry::default();
    engine.write_telemetry(Duration::ZERO, &mut telemetry);
    telemetry.frame.copy_from(&frame);
    let tick = Duration::from_micros(16_667);

    let n = count_allocs(|| {
        let mut sent = 0usize;
        let mut audio_cmds = 0usize;
        // 600 ticks = 10 s of show time: live → failover → fallback → recovery.
        for i in 0..600u32 {
            let now = tick * i;
            if !(200..400).contains(&i) {
                engine.ingest_sensor(1, NodeIdx(0), (i % 100) as f32 / 100.0, now);
            }
            engine.ingest_sensor(1, NodeIdx(1), 0.5, now);
            engine.tick(now, &mut frame);
            engine.tick_audio(&mut |_cmd| audio_cmds += 1);
            if i % 3 == 0 {
                engine.write_telemetry(now, &mut telemetry);
                telemetry.frame.copy_from(&frame);
            }
            if pacer.try_fire(now) {
                for u in &frame.universes {
                    sent += art
                        .encode(u.universe, (i % 255 + 1) as u8, &u.data)
                        .unwrap()
                        .len();
                    sent += sacn.encode(u.universe, i as u8, &u.data).unwrap().len();
                }
            }
        }
        assert!(sent > 0);
        assert!(audio_cmds > 10, "test must exercise audio cues");
    });
    assert_eq!(n, 0, "real-time path performed {n} heap (de)allocations");
    assert!(
        engine.counters().failovers >= 1,
        "test must exercise failover"
    );
}

#[test]
fn art_net_discovery_wire_path_does_not_allocate() {
    use show_core::protocol::artnet::{
        NodeAdvert, encode_art_poll, encode_art_poll_reply, is_art_poll, parse_art_poll_reply,
    };
    let advert = NodeAdvert {
        ip: [10, 0, 0, 7],
        port: 6454,
        short_name: "node",
        long_name: "a node",
        net_switch: 0,
        sub_switch: 1,
        outputs: &[0, 1, 2, 3],
        bind_index: 0,
    };
    let reply = encode_art_poll_reply(&advert);
    let n = count_allocs(|| {
        let mut total = 0u32;
        for _ in 0..100 {
            let poll = encode_art_poll();
            assert!(is_art_poll(&poll));
            let r = parse_art_poll_reply(&reply).unwrap();
            total += r
                .output_universes()
                .map(|u| u32::from(u.get()))
                .sum::<u32>();
            let _ = encode_art_poll_reply(&advert);
        }
        assert!(total > 0);
    });
    assert_eq!(
        n, 0,
        "ArtPoll/ArtPollReply path performed {n} heap (de)allocations"
    );
}

#[test]
fn midi_parser_does_not_allocate() {
    use show_core::protocol::midi::MidiParser;
    let stream: &[u8] = &[
        0xF8, 0xB0, 74, 127, 74, 64, 0xF0, 1, 2, 0xF7, 0x99, 36, 100, 36, 0, 5,
    ];
    let mut p = MidiParser::new();
    let n = count_allocs(|| {
        let mut msgs = 0;
        for _ in 0..200 {
            for &b in stream {
                if let Some(m) = p.push(b) {
                    msgs += 1;
                    let _ = m.to_sensor();
                }
            }
        }
        assert!(msgs > 0);
    });
    assert_eq!(n, 0, "MIDI parser performed {n} heap (de)allocations");
}

#[test]
fn counter_detects_allocations() {
    // Guards against the main test passing vacuously.
    assert!(count_allocs(|| drop(std::hint::black_box(vec![1u8; 64]))) >= 2);
}
