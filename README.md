# showrunner

[![Fund my work on FLOSSAfrica](https://flossafrica.com/badge.svg)](https://flossafrica.com/m/xlaez?p=seee)

Connect sensors, phones, and MIDI gear directly to your lights and sound—without heavy software or expensive licenses. Run it on a Mac, Windows PC, or Raspberry Pi, monitor it from your browser, and let it run the room. Built for interactive installations and live stages: no dongles, no output caps, no universe limits.

> **Status: Milestone 2.** OSC, USB-serial, MQTT and MIDI sensors feed
> smoothing and a watchdog. They drive Art-Net (static targets or ArtPoll
> discovery) and sACN at 44 Hz, plus sensor-triggered audio cues. A browser
> dashboard shows live telemetry and lets you hot-swap the show file.

## Quickstart (no hardware needed)

```bash
cargo run -p show-daemon -- check show.toml
```

```bash
cargo run -p show-daemon -- run show.toml --dry-run
```

Then send a sensor value and watch the output in
[sACNView](https://sacnview.org) or ArtNetView on `127.0.0.1`:

```bash
python3 -c "from pythonosc.udp_client import SimpleUDPClient as C; C('127.0.0.1', 9000).send_message('/sensor/ultrasonic_1', 0.8)"
```

Open <http://127.0.0.1:8080> for the dashboard: sensor health, a live
512-channel DMX monitor, and a show-file editor that hot-swaps on Apply.
Stop sending, and after `ttl_ms` the light crossfades to the node's
`fallback` value.

## Show files

See [`show.toml`](show.toml) for an annotated example. A show declares
sensor **nodes** (protocol, address, heartbeat TTL, EMA smoothing,
fallback value, fade time) and **routes** that map each node's normalized
`0.0..=1.0` value onto 1-indexed DMX universe/channel ranges.

## Optional features

```bash
cargo build --release --features audio,midi   # kira audio output + hardware MIDI
```

On Linux both need ALSA headers (`sudo apt install libasound2-dev`). Without
them, audio cues are evaluated but silent, and hardware MIDI ports aren't
opened.

## Development

```bash
cargo test --workspace
```

Architecture, invariants and contribution rules are in [AGENTS.md](AGENTS.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this project by you, as defined in the Apache-2.0 license,
shall be dual licensed as above, without any additional terms or conditions.
