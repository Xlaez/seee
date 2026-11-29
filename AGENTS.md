# AGENTS.md — working on `showrunner`

Guide for humans and coding agents. Read this before changing code.

`showrunner` is a local-first, headless live show controller: a single Rust
binary that turns sensor input (OSC today; serial/MIDI/MQTT next) into
lighting (Art-Net 4, sACN/E1.31), audio, and later GPU output. It is
controlled from a browser on the LAN. There are no license gates, output caps
or universe limits.

## Workspace layout

```
crates/show-core    pure + deterministic: schema, engine, protocol encoders, pacer
crates/show-daemon  threads, sockets, tokio, CLI (`showrunner` binary)
show.toml           example show file (loopback-safe)
```

Keep it to **two crates** until there is a concrete reason to split. New
protocol *logic* (packet layouts, parsing, smoothing math) goes in
`show-core`; anything that touches a socket, file, thread, or clock goes in
`show-daemon`.

## The 4-plane architecture

```
 Browser control plane (axum + rust-embed, tokio)
   │  POST /api/show → validate → compile → Installer → CoreCommand::Install
   │  ▲ WS telemetry ← watch (latest JSON) ← pump ← triple buffer ← core
   ▼
 I/O plane (tokio)            Deterministic core (dedicated OS thread)
   OSC (rosc) ──────────────▶   fixed timestep (tick_hz, default 60 Hz)
   serial (tokio-serial)        EMA smoothing, heartbeat watchdog,
   MIDI/MQTT [next]
   bounded crossbeam,           failover crossfade, route → DmxFrame
   try_send (drop + count)            │ triple buffer (lock-free, latest-wins)
                                      ▼
                              Real-time output plane
                                Lighting pacer thread (std UDP, ≤ 44 Hz)
                                  Art-Net 4 unicast / sACN multicast|unicast
                                Audio engine (AudioBackend trait, fed by rtrb)
                                  NullAudio in M0; kira/cpal later
```

| Plane | Runs on | Talks to the next plane via | May allocate / block? |
|---|---|---|---|
| Browser control | tokio | `Installer` → `CoreCommand::Install` (crossbeam); reads telemetry `triple_buffer` | yes (never blocks the core) |
| I/O | tokio | `ControlEvent` over **bounded** `crossbeam-channel` (`try_send`) | yes (never blocks the core) |
| Deterministic core | own `std::thread` | `triple_buffer` (DMX), `rtrb` (audio) | **no** in steady-state ticks |
| Lighting pacer | own `std::thread` | UDP sockets | **no** |
| Audio callback | OS audio thread | — | **no** |

## Non-negotiable invariants

1. **Plane isolation.** The core and output threads never `.await`, never
   touch tokio, and never wait on the I/O plane. The I/O plane never blocks on
   the core: a full channel means the event is dropped and counted
   (`Stats::events_dropped`).
2. **Zero allocation on real-time paths.** `Engine::tick`, the protocol
   encoders, the lighting pacer loop and (later) the audio callback must not
   heap-allocate, must not `.clone()` dynamic collections, and must not take
   blocking mutexes. This includes logging: count errors in atomics and
   report them from a non-RT thread. `crates/show-core/tests/zero_alloc.rs`
   enforces this with a counting global allocator. Extend that test when you
   add RT code.
3. **Immutable snapshots, swapped at frame boundaries.** A show is
   `TOML → ShowConfig → compile() → Arc<ShowSnapshot>`. Live state is never
   edited in place. A new snapshot is installed between two ticks, and node
   state carries over by `id`. Every `ControlEvent` carries the snapshot
   `generation`, and the core drops events from a different generation
   instead of misrouting them. Allocating at the install boundary is fine
   because it is not a tick.
4. **Universes are 1-indexed internally.** `Universe` is a
   `NonZeroU16` newtype. Translation to wire numbering happens only in
   `show_core::protocol`: Art-Net `N → N-1` (15-bit Port-Address); sACN is
   natively 1-indexed (identity).
5. **Lighting rate is hard-capped at 44 Hz** (DMX512-A ceiling). The
   `Pacer` guarantees that consecutive frames are never closer than
   `1/lighting_hz` apart, and it never bursts to catch up after a late
   wake-up. Config validation rejects `lighting_hz > 44`.
6. **Deterministic core.** `show-core` takes time as an injected `Duration`.
   It never calls `Instant::now()` itself, so engine behaviour is exactly
   unit-testable. EMA alpha is applied once per fixed tick. The failover fade
   is timed from the instant the TTL expired, not from the tick that noticed
   it.
7. **Hardware-free development.** Every feature must be testable on
   `127.0.0.1` with `cargo test`. Tests bind port `0` and pass the real
   addresses into the show config so they can run in parallel.

### Anti-over-engineering

- Prefer a small, well-tested hand-rolled encoder to a crate that allocates on
  the hot path. Art-Net and sACN packets are fixed-size, so we write them
  ourselves.
- Add a dependency only when it removes real complexity. Put heavy or
  platform-specific ones (kira/cpal, wgpu, midir) behind cargo features so
  headless CI keeps building.
- No speculative traits or generic plumbing. `AudioBackend` exists because
  CI has no sound card.

## Behaviour reference

- **Node lifecycle:** `Waiting` (boot, outputs `fallback`) → `Live` (packets
  within `ttl_ms`; output = EMA of input) → `FailingOver` (linear fade from the
  last output to `fallback` over `fade_ms`, starting at TTL expiry) →
  `Fallback`. On recovery the EMA restarts from the current output, so there
  are no jumps.
- **Rendering:** each tick clears the frame, then every route writes
  `round(lo + (hi - lo) * value)` into its channel span. Overlapping routes
  merge **HTP** (highest takes precedence).
- **Inputs:** OSC messages and bundles. The first argument may be a
  float/double/int/bool. Values are clamped to `0..=1`; non-finite values are
  dropped.
- **Serial:** each `[[input.serial]]` port reads newline-delimited
  `<sensor_id>:<value>` frames (`\r\n` is fine). A node with
  `protocol = "serial"` matches on `address`, which defaults to its `id`.
  Malformed or over-long lines (more than 128 bytes) are counted
  (`serial_malformed`) and skipped. Lines with an unknown id are counted as
  `serial_unmapped`. A lost port (EOF or I/O error, e.g. a yanked USB cable)
  is reopened with 200 ms → 2 s exponential backoff. While the port is down
  no events flow, so the ordinary watchdog fails the affected nodes over;
  there is no special-case path. Line framing (`show_core::protocol::serial`)
  uses a fixed buffer.
- **Outputs:** every Art-Net/sACN output sends every universe that a route
  references, continuously at `lighting_hz`, with full 512-slot packets.
  sACN with no `target` sends multicast to `239.255.hi.lo:5568`.
- **`--dry-run`** rewrites every endpoint to `127.0.0.1`, including the web
  bind and any show posted to `/api/show`. sACN multicast becomes unicast
  `127.0.0.1:5568`.
- **Web control plane** (`[web]`, default `127.0.0.1:8080`, no auth yet):
  - `GET /` serves the embedded single-file dashboard
    (`crates/show-daemon/web/index.html`). It uses no build step and makes no
    external requests.
  - `GET /ws` streams telemetry JSON at `telemetry_hz`: per node `status`
    (`online` / `failover` / `waiting`), `health`, `value`, `raw` and
    `since_last_ms`; per universe all 512 channels; plus `stats`. The core
    publishes into a triple buffer every `tick_hz / telemetry_hz` ticks
    (allocation-free). One pump task turns it into JSON and stores it in a
    `watch`. A slow client only ever gets the newest frame, so it can never
    backpressure the core or other clients.
  - `GET /api/telemetry` returns the latest frame. `GET /api/show` returns the
    live show-file text.
  - `POST /api/show` takes raw TOML. It returns `200 {ok, generation, show}`
    or `400 {ok:false, kind, errors[]}`, where `kind` is `parse`,
    `validation` or `requires_restart`. Changes to inputs, outputs, `[web]` or
    engine rates are refused. On any error, nothing changes.

## Commands

```bash
cargo build --workspace
cargo test --workspace                     # all unit + loopback integration tests
cargo test -p show-core                    # pure logic only (fast)
cargo test -p show-daemon --test loopback  # UDP loopback harness
cargo test -p show-daemon --test serial_socat  # virtual serial (needs `socat`; skips otherwise)
cargo test -p show-daemon --test web       # HTTP / WebSocket control plane
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

cargo run -p show-daemon -- check show.toml          # validate a show file
cargo run -p show-daemon -- run show.toml --dry-run  # run on loopback, dashboard at http://127.0.0.1:8080
RUST_LOG=debug cargo run -p show-daemon -- run show.toml
```

Manual poking without hardware:

```bash
# Virtual ESP32: link two PTYs, point [[input.serial]] path at /tmp/esp32, then type frames
socat -d -d pty,raw,echo=0,link=/tmp/esp32 pty,raw,echo=0,link=/tmp/sensor &
echo "sonar:0.6" > /tmp/sensor

# Send a sensor value (needs python-osc), then watch with sACNView / ArtNetView
python3 -c "from pythonosc.udp_client import SimpleUDPClient as C; C('127.0.0.1', 9000).send_message('/sensor/ultrasonic_1', 0.8)"
```

Before every commit, run `cargo fmt`, `cargo clippy -D warnings` and
`cargo test --workspace`. All three must pass.

## Commit style

Use [Conventional Commits](https://www.conventionalcommits.org/):
`type(scope): summary`, in the imperative and under 72 characters.

- Types: `feat`, `fix`, `chore`, `test`, `docs`, `refactor`, `perf`, `ci`.
- Scopes: `core`, `daemon`, `io`, `lighting`, `audio`, `web`, `config`.
- Examples: `feat(io): add MQTT ingestion`,
  `fix(lighting): never send universe 0 on the Art-Net wire`,
  `chore: bump tokio`.
- Keep each commit buildable with green tests. Make one logical change per
  commit.

## Roadmap pointers (not in Milestone 0)

MIDI (`midir`) and MQTT (`rumqttc`) ingestion;
ArtPoll discovery; sACN sync, change-detection and keep-alive modes; noise
(out-of-bounds) failover; the kira audio backend; web UI authentication; OS real-time thread priority
on Linux and Windows (macOS RT threads already use the Mach
time-constraint policy; see `show-daemon/src/rt_priority.rs`); Phase 2 wgpu
compositor and pixel sampling.
