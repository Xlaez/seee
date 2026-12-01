//! Declarative show file schema (`show.toml`) and its validated, immutable
//! compiled form, [`ShowSnapshot`].
//!
//! Flow: TOML text → [`ShowConfig`] (serde, permissive) → [`ShowConfig::compile`]
//! (collects *all* validation errors) → `Arc<ShowSnapshot>` (immutable; swapped
//! atomically into the core at a frame boundary, never mutated).

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::audio::{AudioCueConfig, AudioCueSpec, compile_cues};
use crate::dmx::{SLOTS, Universe};
use crate::event::NodeIdx;
use crate::protocol::midi::MidiKey;
use crate::protocol::sacn;

/// Hard ceiling for lighting refresh: DMX512-A's maximum full-universe rate.
pub const MAX_LIGHTING_HZ: u32 = 44;

// ---------------------------------------------------------------------------
// Raw schema
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShowConfig {
    #[serde(default)]
    pub show: ShowMeta,
    #[serde(default)]
    pub engine: EngineConfig,
    #[serde(default)]
    pub input: InputConfig,
    #[serde(default)]
    pub output: OutputConfig,
    #[serde(default)]
    pub web: WebConfig,
    #[serde(default, rename = "node")]
    pub nodes: Vec<NodeConfig>,
    #[serde(default, rename = "route")]
    pub routes: Vec<RouteConfig>,
    #[serde(default, rename = "audio_cue")]
    pub audio_cues: Vec<AudioCueConfig>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShowMeta {
    #[serde(default = "default_show_name")]
    pub name: String,
}

impl Default for ShowMeta {
    fn default() -> Self {
        Self {
            name: default_show_name(),
        }
    }
}

fn default_show_name() -> String {
    "untitled show".into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    /// Deterministic core tick rate. EMA smoothing is applied once per tick.
    #[serde(default = "default_tick_hz")]
    pub tick_hz: u32,
    /// Lighting output rate; must be `1..=44`.
    #[serde(default = "default_lighting_hz")]
    pub lighting_hz: u32,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            tick_hz: default_tick_hz(),
            lighting_hz: default_lighting_hz(),
        }
    }
}

fn default_tick_hz() -> u32 {
    60
}
fn default_lighting_hz() -> u32 {
    MAX_LIGHTING_HZ
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputConfig {
    pub osc: Option<OscInputConfig>,
    /// Newline-delimited `<sensor_id>:<value>` serial ports (ESP32/Arduino).
    #[serde(default)]
    pub serial: Vec<SerialInputConfig>,
    /// MQTT brokers; `protocol = "mqtt"` nodes subscribe to their `address` topic.
    #[serde(default)]
    pub mqtt: Vec<MqttInputConfig>,
    /// MIDI inputs; `protocol = "midi"` nodes map CC / notes via `address`.
    #[serde(default)]
    pub midi: Vec<MidiInputConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerialInputConfig {
    /// Device path, e.g. `/dev/ttyUSB0`, `/dev/cu.usbserial-0001`, `COM3`.
    pub path: String,
    #[serde(default = "default_baud_rate")]
    pub baud_rate: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqttInputConfig {
    pub host: String,
    #[serde(default = "default_mqtt_port")]
    pub port: u16,
    /// Defaults to `showrunner-<pid>-<n>` so instances never kick each other.
    pub client_id: Option<String>,
    #[serde(default = "default_keep_alive")]
    pub keep_alive_s: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MidiInputConfig {
    /// Case-insensitive substring of the hardware port name to open
    /// (requires `--features midi`; re-scanned while missing).
    pub port: String,
}

fn default_mqtt_port() -> u16 {
    1883
}
fn default_keep_alive() -> u64 {
    5
}

fn default_baud_rate() -> u32 {
    115_200
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OscInputConfig {
    pub bind: SocketAddr,
}

/// Embedded browser control plane (HTTP + WebSocket telemetry).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebConfig {
    #[serde(default = "default_web_enabled")]
    pub enabled: bool,
    /// Listen address. Defaults to loopback; set `0.0.0.0:8080` to expose on
    /// the LAN (there is no authentication yet).
    #[serde(default = "default_web_bind")]
    pub bind: SocketAddr,
    /// WebSocket telemetry rate, `1..=30` Hz.
    #[serde(default = "default_telemetry_hz")]
    pub telemetry_hz: u32,
}

impl Default for WebConfig {
    fn default() -> Self {
        Self {
            enabled: default_web_enabled(),
            bind: default_web_bind(),
            telemetry_hz: default_telemetry_hz(),
        }
    }
}

fn default_web_enabled() -> bool {
    true
}
fn default_web_bind() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8080))
}
fn default_telemetry_hz() -> u32 {
    20
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputConfig {
    #[serde(default)]
    pub artnet: Vec<ArtNetOutputConfig>,
    #[serde(default)]
    pub sacn: Vec<SacnOutputConfig>,
    /// ArtPoll discovery: unicast ArtDmx to nodes that announce our universes.
    pub artnet_discovery: Option<ArtNetDiscoveryConfig>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtNetDiscoveryConfig {
    /// `false` keeps the section but turns discovery off (e.g. while a local
    /// visualizer such as DMXhub or Capture owns port 6454).
    #[serde(default = "default_discovery_enabled")]
    pub enabled: bool,
    /// Where ArtPoll is sent: the limited or directed broadcast address.
    #[serde(default = "default_poll_target")]
    pub poll_target: SocketAddr,
    /// Local socket polls are sent from and ArtPollReplies are received on
    /// (nodes reply to port 6454). Bound with SO_REUSEADDR (+ SO_REUSEPORT
    /// on Unix) so it can share 6454 with a visualizer on the same machine.
    #[serde(default = "default_discovery_listen")]
    pub listen: SocketAddr,
    #[serde(default = "default_poll_interval")]
    pub interval_ms: u64,
    /// Mark a node offline (and stop unicasting to it) after this much
    /// silence; it is forgotten entirely after ten times this.
    #[serde(default = "default_node_timeout")]
    pub node_timeout_ms: u64,
}

fn default_poll_target() -> SocketAddr {
    SocketAddr::from(([255, 255, 255, 255], crate::protocol::artnet::PORT))
}
fn default_discovery_listen() -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], crate::protocol::artnet::PORT))
}
fn default_discovery_enabled() -> bool {
    true
}
fn default_poll_interval() -> u64 {
    3_000
}
fn default_node_timeout() -> u64 {
    10_000
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtNetOutputConfig {
    /// Unicast destination (node IP, usually port 6454).
    pub target: SocketAddr,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SacnOutputConfig {
    /// Unicast destination. Omit to use standard multicast (`239.255.hi.lo:5568`).
    pub target: Option<SocketAddr>,
    #[serde(default = "default_sacn_priority")]
    pub priority: u8,
    #[serde(default = "default_source_name")]
    pub source_name: String,
    /// Optional fixed CID (UUID). Defaults to a stable value derived from `source_name`.
    pub cid: Option<String>,
}

fn default_sacn_priority() -> u8 {
    sacn::DEFAULT_PRIORITY
}
fn default_source_name() -> String {
    "showrunner".into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    Osc,
    Serial,
    Midi,
    Mqtt,
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Protocol::Osc => "osc",
            Protocol::Serial => "serial",
            Protocol::Midi => "midi",
            Protocol::Mqtt => "mqtt",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    pub id: String,
    pub protocol: Protocol,
    /// Protocol address: OSC path for `osc`; sensor id in `<id>:<value>`
    /// frames for `serial` (defaults to the node `id`).
    pub address: Option<String>,
    /// Heartbeat TTL: no packet for longer than this ⇒ failover.
    pub ttl_ms: u64,
    /// EMA alpha in `(0, 1]`; `1.0` disables smoothing.
    #[serde(default = "default_smoothing")]
    pub smoothing: f32,
    /// Value (`0.0..=1.0`) to crossfade to on failover; also the boot value.
    #[serde(default)]
    pub fallback: f32,
    /// Crossfade duration to `fallback` once the TTL expires.
    #[serde(default = "default_fade_ms")]
    pub fade_ms: u64,
}

fn default_smoothing() -> f32 {
    1.0
}
fn default_fade_ms() -> u64 {
    1000
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteConfig {
    pub node: String,
    /// 1-indexed universe.
    pub universe: u16,
    /// Inclusive, 1-indexed channel span `[first, last]` within `1..=512`.
    pub channels: [u16; 2],
    /// DMX values for normalized `0.0` and `1.0`. `[255, 0]` inverts.
    #[serde(default = "default_range")]
    pub range: [u8; 2],
}

fn default_range() -> [u8; 2] {
    [0, 255]
}

// ---------------------------------------------------------------------------
// Validation errors
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to parse show file: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("invalid show file:\n{}", .0.iter().map(|e| format!("  - {e}")).collect::<Vec<_>>().join("\n"))]
    Invalid(Vec<String>),
}

// ---------------------------------------------------------------------------
// Compiled snapshot
// ---------------------------------------------------------------------------

/// Immutable, validated show. Build with [`ShowConfig::compile`].
#[derive(Debug, Clone, PartialEq)]
pub struct ShowSnapshot {
    pub name: String,
    pub tick_hz: u32,
    pub lighting_hz: u32,
    pub osc: Option<OscInputConfig>,
    pub artnet: Vec<ArtNetOutputConfig>,
    pub sacn: Vec<SacnOutput>,
    pub artnet_discovery: Option<ArtNetDiscoveryConfig>,
    pub nodes: Vec<NodeSpec>,
    pub routes: Vec<RouteSpec>,
    /// Sorted, de-duplicated universes referenced by routes; defines frame layout.
    pub universes: Vec<Universe>,
    /// OSC address → node, for the I/O plane.
    pub osc_addresses: HashMap<String, NodeIdx>,
    pub serial: Vec<SerialInputConfig>,
    /// Serial sensor id → node, for the I/O plane.
    pub serial_addresses: HashMap<String, NodeIdx>,
    pub mqtt: Vec<MqttInputConfig>,
    /// MQTT topic → node, for the I/O plane.
    pub mqtt_topics: HashMap<String, NodeIdx>,
    pub midi: Vec<MidiInputConfig>,
    /// MIDI CC / note → node, for the I/O plane.
    pub midi_map: HashMap<MidiKey, NodeIdx>,
    pub web: WebConfig,
    pub audio_cues: Vec<AudioCueSpec>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SacnOutput {
    pub target: Option<SocketAddr>,
    pub priority: u8,
    pub source_name: String,
    pub cid: [u8; 16],
}

#[derive(Debug, Clone, PartialEq)]
pub struct NodeSpec {
    pub id: String,
    pub protocol: Protocol,
    pub address: Option<String>,
    pub ttl: Duration,
    pub alpha: f32,
    pub fallback: f32,
    pub fade: Duration,
}

/// A compiled route with 0-based array offsets precomputed.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RouteSpec {
    pub node: NodeIdx,
    /// Index into [`ShowSnapshot::universes`] / `DmxFrame::universes`.
    pub universe_slot: usize,
    /// 0-based inclusive start / exclusive end into the 512-slot array.
    pub start: usize,
    pub end: usize,
    pub lo: u8,
    pub hi: u8,
}

impl ShowSnapshot {
    pub fn tick_period(&self) -> Duration {
        Duration::from_secs_f64(1.0 / f64::from(self.tick_hz))
    }

    pub fn node_index(&self, id: &str) -> Option<NodeIdx> {
        self.nodes
            .iter()
            .position(|n| n.id == id)
            .map(|i| NodeIdx(i as u16))
    }

    /// `true` if `other` differs only in hot-swappable parts (nodes, routes,
    /// name). Input/output/engine changes need a restart in Milestone 0.
    pub fn io_compatible_with(&self, other: &ShowSnapshot) -> bool {
        self.tick_hz == other.tick_hz
            && self.lighting_hz == other.lighting_hz
            && self.osc == other.osc
            && self.serial == other.serial
            && self.mqtt == other.mqtt
            && self.midi == other.midi
            && self.web == other.web
            && self.artnet_discovery == other.artnet_discovery
            && self.artnet == other.artnet
            && self.sacn == other.sacn
    }
}

impl ShowConfig {
    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        Ok(toml::from_str(text)?)
    }

    /// Parse and compile in one go.
    pub fn parse_and_compile(text: &str) -> Result<ShowSnapshot, ConfigError> {
        Self::from_toml(text)?.compile()
    }

    /// Rewrite every network endpoint to `127.0.0.1` (ports preserved; sACN
    /// multicast becomes unicast to `127.0.0.1:5568`). Used by `--dry-run`.
    pub fn into_loopback(mut self) -> Self {
        let lo = |a: SocketAddr| SocketAddr::from(([127, 0, 0, 1], a.port()));
        if let Some(osc) = &mut self.input.osc {
            osc.bind = lo(osc.bind);
        }
        self.web.bind = lo(self.web.bind);
        for m in &mut self.input.mqtt {
            m.host = "127.0.0.1".into();
        }
        if let Some(d) = &mut self.output.artnet_discovery {
            d.poll_target = lo(d.poll_target);
            d.listen = lo(d.listen);
        }
        for a in &mut self.output.artnet {
            a.target = lo(a.target);
        }
        for s in &mut self.output.sacn {
            s.target = Some(
                s.target
                    .map_or(SocketAddr::from(([127, 0, 0, 1], sacn::PORT)), lo),
            );
        }
        self
    }

    /// Validate everything and produce an immutable snapshot. Reports all
    /// problems at once rather than stopping at the first.
    pub fn compile(&self) -> Result<ShowSnapshot, ConfigError> {
        let mut errs: Vec<String> = Vec::new();

        let e = &self.engine;
        if !(1..=MAX_LIGHTING_HZ).contains(&e.lighting_hz) {
            errs.push(format!(
                "engine.lighting_hz = {} must be within 1..={MAX_LIGHTING_HZ} (DMX512-A ceiling)",
                e.lighting_hz
            ));
        }
        if !(1..=1000).contains(&e.tick_hz) {
            errs.push(format!(
                "engine.tick_hz = {} must be within 1..=1000",
                e.tick_hz
            ));
        }

        // --- nodes
        let mut ids: HashMap<&str, NodeIdx> = HashMap::new();
        let mut osc_addresses = HashMap::new();
        let mut serial_addresses = HashMap::new();
        let mut mqtt_topics = HashMap::new();
        let mut midi_map = HashMap::new();
        let mut nodes = Vec::with_capacity(self.nodes.len());
        if self.nodes.len() > usize::from(u16::MAX) {
            errs.push("too many nodes".into());
        }
        for (i, n) in self.nodes.iter().enumerate() {
            let at = format!("node `{}`", n.id);
            let idx = NodeIdx(i as u16);
            if n.id.trim().is_empty() {
                errs.push(format!("node #{} has an empty id", i + 1));
            }
            if ids.insert(n.id.as_str(), idx).is_some() {
                errs.push(format!("{at}: duplicate node id"));
            }
            match n.protocol {
                Protocol::Osc => match &n.address {
                    Some(a) if a.starts_with('/') => {
                        if osc_addresses.insert(a.clone(), idx).is_some() {
                            errs.push(format!("{at}: OSC address `{a}` is used by another node"));
                        }
                    }
                    Some(a) => errs.push(format!("{at}: OSC address `{a}` must start with `/`")),
                    None => errs.push(format!("{at}: protocol `osc` requires `address`")),
                },
                Protocol::Serial => {
                    let a = n.address.as_deref().unwrap_or(&n.id);
                    if a.is_empty() || a.contains(':') || a.chars().any(char::is_whitespace) {
                        errs.push(format!(
                            "{at}: serial sensor id `{a}` must be non-empty, without `:` or whitespace"
                        ));
                    } else if serial_addresses.insert(a.to_owned(), idx).is_some() {
                        errs.push(format!(
                            "{at}: serial sensor id `{a}` is used by another node"
                        ));
                    }
                    if self.input.serial.is_empty() {
                        errs.push(format!(
                            "{at}: protocol `serial` requires at least one [[input.serial]]"
                        ));
                    }
                }
                Protocol::Mqtt => {
                    match n.address.as_deref() {
                        Some(t) if !t.is_empty() && !t.contains(['+', '#']) => {
                            if mqtt_topics.insert(t.to_owned(), idx).is_some() {
                                errs.push(format!("{at}: MQTT topic `{t}` is used by another node"));
                            }
                        }
                        Some(t) => errs.push(format!(
                            "{at}: MQTT topic `{t}` must be non-empty and exact (no + or # wildcards)"
                        )),
                        None => errs.push(format!("{at}: protocol `mqtt` requires `address` (the topic)")),
                    }
                    if self.input.mqtt.is_empty() {
                        errs.push(format!(
                            "{at}: protocol `mqtt` requires at least one [[input.mqtt]]"
                        ));
                    }
                }
                Protocol::Midi => {
                    match n.address.as_deref().map(MidiKey::parse) {
                        Some(Ok(key)) => {
                            if midi_map.insert(key, idx).is_some() {
                                errs.push(format!("{at}: MIDI `{key}` is used by another node"));
                            }
                        }
                        Some(Err(e)) => errs.push(format!("{at}: {e}")),
                        None => errs.push(format!(
                            "{at}: protocol `midi` requires `address` (e.g. \"cc:1:74\" or \"note:10:36\")"
                        )),
                    }
                    if self.input.midi.is_empty() {
                        errs.push(format!(
                            "{at}: protocol `midi` requires at least one [[input.midi]]"
                        ));
                    }
                }
            }
            if n.ttl_ms == 0 {
                errs.push(format!("{at}: ttl_ms must be > 0"));
            }
            if !(n.smoothing > 0.0 && n.smoothing <= 1.0) {
                errs.push(format!(
                    "{at}: smoothing = {} must be within (0, 1]",
                    n.smoothing
                ));
            }
            if !(0.0..=1.0).contains(&n.fallback) {
                errs.push(format!(
                    "{at}: fallback = {} must be within 0.0..=1.0",
                    n.fallback
                ));
            }
            nodes.push(NodeSpec {
                id: n.id.clone(),
                protocol: n.protocol,
                address: n.address.clone(),
                ttl: Duration::from_millis(n.ttl_ms),
                alpha: n.smoothing,
                fallback: n.fallback,
                fade: Duration::from_millis(n.fade_ms),
            });
        }

        // --- routes
        let universes: Vec<Universe> = self
            .routes
            .iter()
            .filter_map(|r| Universe::new(r.universe))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut routes = Vec::with_capacity(self.routes.len());
        for (i, r) in self.routes.iter().enumerate() {
            let at = format!("route #{} (node `{}`)", i + 1, r.node);
            let node = ids.get(r.node.as_str()).copied();
            if node.is_none() {
                errs.push(format!("{at}: unknown node `{}`", r.node));
            }
            let universe = Universe::new(r.universe);
            match universe {
                None => errs.push(format!(
                    "{at}: universe 0 is invalid (universes are 1-indexed)"
                )),
                Some(u) => {
                    if u.get() > Universe::SACN_MAX {
                        errs.push(format!("{at}: universe {u} exceeds the sACN maximum 63999"));
                    }
                    if !self.output.artnet.is_empty() && u.artnet_port_address().is_none() {
                        errs.push(format!(
                            "{at}: universe {u} exceeds the Art-Net maximum {}",
                            Universe::ARTNET_MAX
                        ));
                    }
                }
            }
            let [first, last] = r.channels;
            let span_ok = (1..=SLOTS as u16).contains(&first)
                && (1..=SLOTS as u16).contains(&last)
                && first <= last;
            if !span_ok {
                errs.push(format!(
                    "{at}: channels = [{first}, {last}] must satisfy 1 <= first <= last <= 512"
                ));
            }
            if let (Some(node), Some(u), true) = (node, universe, span_ok) {
                routes.push(RouteSpec {
                    node,
                    universe_slot: universes.binary_search(&u).expect("collected above"),
                    start: usize::from(first - 1),
                    end: usize::from(last),
                    lo: r.range[0],
                    hi: r.range[1],
                });
            }
        }

        // --- outputs
        let mut sacn_out = Vec::with_capacity(self.output.sacn.len());
        for (i, s) in self.output.sacn.iter().enumerate() {
            if s.priority > sacn::MAX_PRIORITY {
                errs.push(format!(
                    "output.sacn #{}: priority {} must be within 0..=200",
                    i + 1,
                    s.priority
                ));
            }
            let cid = match &s.cid {
                Some(c) => sacn::parse_cid(c).unwrap_or_else(|| {
                    errs.push(format!(
                        "output.sacn #{}: cid `{c}` is not a valid UUID",
                        i + 1
                    ));
                    [0; 16]
                }),
                None => sacn::cid_from_name(&s.source_name),
            };
            sacn_out.push(SacnOutput {
                target: s.target,
                priority: s.priority,
                source_name: s.source_name.clone(),
                cid,
            });
        }
        for (i, a) in self.output.artnet.iter().enumerate() {
            if a.target.port() == 0 {
                errs.push(format!(
                    "output.artnet #{}: target port must be non-zero",
                    i + 1
                ));
            }
        }

        let audio_cues = compile_cues(&self.audio_cues, &ids, &mut errs);

        if let Some(d) = &self.output.artnet_discovery {
            if !(100..=60_000).contains(&d.interval_ms) {
                errs.push("output.artnet_discovery.interval_ms must be within 100..=60000".into());
            }
            if d.node_timeout_ms <= d.interval_ms {
                errs.push("output.artnet_discovery.node_timeout_ms must exceed interval_ms".into());
            }
            if d.poll_target.port() == 0 {
                errs.push("output.artnet_discovery.poll_target needs a port (usually 6454)".into());
            }
        }
        if !(1..=30).contains(&self.web.telemetry_hz) {
            errs.push(format!(
                "web.telemetry_hz = {} must be within 1..=30",
                self.web.telemetry_hz
            ));
        }
        for (i, m) in self.input.mqtt.iter().enumerate() {
            if m.host.trim().is_empty() || m.port == 0 {
                errs.push(format!("input.mqtt #{}: host and port are required", i + 1));
            }
            if !(1..=3600).contains(&m.keep_alive_s) {
                errs.push(format!(
                    "input.mqtt #{}: keep_alive_s must be within 1..=3600",
                    i + 1
                ));
            }
        }
        for (i, sp) in self.input.serial.iter().enumerate() {
            if sp.path.trim().is_empty() {
                errs.push(format!("input.serial #{}: path must not be empty", i + 1));
            }
            if sp.baud_rate == 0 {
                errs.push(format!("input.serial #{}: baud_rate must be > 0", i + 1));
            }
        }

        if !errs.is_empty() {
            return Err(ConfigError::Invalid(errs));
        }
        Ok(ShowSnapshot {
            name: self.show.name.clone(),
            tick_hz: e.tick_hz,
            lighting_hz: e.lighting_hz,
            osc: self.input.osc.clone(),
            artnet: self.output.artnet.clone(),
            sacn: sacn_out,
            artnet_discovery: self.output.artnet_discovery.filter(|d| d.enabled),
            nodes,
            routes,
            universes,
            osc_addresses,
            serial: self.input.serial.clone(),
            serial_addresses,
            mqtt: self.input.mqtt.clone(),
            mqtt_topics,
            midi: self.input.midi.clone(),
            midi_map,
            web: self.web,
            audio_cues,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: &str = r#"
        [show]
        name = "t"
        [input.osc]
        bind = "127.0.0.1:9000"
        [[output.artnet]]
        target = "127.0.0.1:6454"
        [[output.sacn]]
        priority = 120
        [[node]]
        id = "a"
        protocol = "osc"
        address = "/a"
        ttl_ms = 500
        smoothing = 0.5
        fallback = 0.25
        [[route]]
        node = "a"
        universe = 3
        channels = [1, 4]
        [[route]]
        node = "a"
        universe = 1
        channels = [512, 512]
        range = [255, 0]
    "#;

    #[test]
    fn compiles_valid_show() {
        let s = ShowConfig::parse_and_compile(GOOD).unwrap();
        assert_eq!(
            s.universes,
            vec![Universe::new(1).unwrap(), Universe::new(3).unwrap()]
        );
        assert_eq!(s.routes[0].universe_slot, 1);
        assert_eq!((s.routes[0].start, s.routes[0].end), (0, 4));
        assert_eq!((s.routes[1].start, s.routes[1].end), (511, 512));
        assert_eq!((s.routes[1].lo, s.routes[1].hi), (255, 0));
        assert_eq!(s.osc_addresses["/a"], NodeIdx(0));
        assert_eq!(s.sacn[0].priority, 120);
        assert_eq!(s.sacn[0].source_name, "showrunner");
        assert_eq!(s.lighting_hz, 44);
    }

    #[test]
    fn reports_all_errors() {
        let bad = r#"
            [engine]
            lighting_hz = 60
            [[output.artnet]]
            target = "127.0.0.1:6454"
            [[node]]
            id = "a"
            protocol = "osc"
            address = "no-slash"
            ttl_ms = 0
            smoothing = 0.0
            fallback = 2.0
            [[node]]
            id = "a"
            protocol = "midi"
            ttl_ms = 10
            [[route]]
            node = "ghost"
            universe = 0
            channels = [0, 513]
            [[route]]
            node = "a"
            universe = 40000
            channels = [1, 1]
        "#;
        let ConfigError::Invalid(errs) = ShowConfig::parse_and_compile(bad).unwrap_err() else {
            panic!("expected validation errors");
        };
        let all = errs.join("\n");
        for needle in [
            "lighting_hz",
            "must start with `/`",
            "ttl_ms",
            "smoothing",
            "fallback",
            "duplicate node id",
            "protocol `midi` requires",
            "unknown node `ghost`",
            "1-indexed",
            "first <= last",
            "Art-Net maximum",
        ] {
            assert!(all.contains(needle), "missing `{needle}` in:\n{all}");
        }
    }

    #[test]
    fn serial_nodes_default_to_id_and_need_a_port() {
        let ok = r#"
            [[input.serial]]
            path = "/dev/ttyUSB0"
            [[node]]
            id = "sonar"
            protocol = "serial"
            ttl_ms = 500
            [[node]]
            id = "lidar"
            protocol = "serial"
            address = "L1"
            ttl_ms = 500
        "#;
        let s = ShowConfig::parse_and_compile(ok).unwrap();
        assert_eq!(s.serial[0].baud_rate, 115_200);
        assert_eq!(s.serial_addresses["sonar"], NodeIdx(0));
        assert_eq!(s.serial_addresses["L1"], NodeIdx(1));

        let no_port = "[[node]]\nid = \"x\"\nprotocol = \"serial\"\nttl_ms = 5\n";
        let err = ShowConfig::parse_and_compile(no_port)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("requires at least one [[input.serial]]"),
            "{err}"
        );

        let bad_id = ok.replace("address = \"L1\"", "address = \"a:b\"");
        let err = ShowConfig::parse_and_compile(&bad_id)
            .unwrap_err()
            .to_string();
        assert!(err.contains("without `:`"), "{err}");
    }

    #[test]
    fn audio_cue_validation() {
        let bad = r#"
            [[node]]
            id = "n"
            protocol = "osc"
            address = "/n"
            ttl_ms = 100
            [[audio_cue]]
            id = "a"
            file = "a.aiff"
            node = "ghost"
            threshold = 1.5
            gain = [0.0, 3.0]
            [[audio_cue]]
            id = "a"
            file = "b.wav"
            trigger = "rising"
        "#;
        let err = ShowConfig::parse_and_compile(bad).unwrap_err().to_string();
        for needle in [
            ".wav, .ogg",
            "unknown node `ghost`",
            "threshold",
            "gain and failover_gain",
            "duplicate cue id",
            "needs a `node`",
        ] {
            assert!(err.contains(needle), "missing `{needle}` in {err}");
        }
        let ok = "[[audio_cue]]\nid = \"bed\"\nfile = \"bed.FLAC\"\nloop = true\n";
        let s = ShowConfig::parse_and_compile(ok).unwrap();
        assert_eq!(s.audio_cues[0].key, crate::CueKey::from_id("bed"));
        assert!(s.audio_cues[0].looped);
    }

    #[test]
    fn mqtt_nodes_need_exact_topics_and_a_broker() {
        let ok = r#"
            [[input.mqtt]]
            host = "broker.local"
            [[node]]
            id = "temp"
            protocol = "mqtt"
            address = "venue/hall/temp"
            ttl_ms = 2000
        "#;
        let s = ShowConfig::parse_and_compile(ok).unwrap();
        assert_eq!((s.mqtt[0].port, s.mqtt[0].keep_alive_s), (1883, 5));
        assert_eq!(s.mqtt_topics["venue/hall/temp"], NodeIdx(0));
        let lo = ShowConfig::from_toml(ok).unwrap().into_loopback();
        assert_eq!(lo.input.mqtt[0].host, "127.0.0.1");

        let wild = ok.replace("venue/hall/temp", "venue/+/temp");
        assert!(
            ShowConfig::parse_and_compile(&wild)
                .unwrap_err()
                .to_string()
                .contains("wildcards")
        );
        let no_broker = ok.replace("[[input.mqtt]]\n            host = \"broker.local\"", "");
        let err = ShowConfig::parse_and_compile(&no_broker)
            .unwrap_err()
            .to_string();
        assert!(err.contains("at least one [[input.mqtt]]"), "{err}");
    }

    #[test]
    fn midi_nodes_map_cc_and_notes() {
        let ok = r#"
            [[input.midi]]
            port = "nanoKONTROL"
            [[node]]
            id = "fader"
            protocol = "midi"
            address = "cc:1:74"
            ttl_ms = 60000
            [[node]]
            id = "pad"
            protocol = "midi"
            address = "note:10:36"
            ttl_ms = 60000
        "#;
        let s = ShowConfig::parse_and_compile(ok).unwrap();
        assert_eq!(
            s.midi_map[&MidiKey::Cc {
                channel: 0,
                controller: 74
            }],
            NodeIdx(0)
        );
        assert_eq!(
            s.midi_map[&MidiKey::Note {
                channel: 9,
                note: 36
            }],
            NodeIdx(1)
        );
        let dup = ok.replace("note:10:36", "cc:1:74");
        assert!(
            ShowConfig::parse_and_compile(&dup)
                .unwrap_err()
                .to_string()
                .contains("used by another node")
        );
        let bad = ok.replace("note:10:36", "note:17:36");
        assert!(
            ShowConfig::parse_and_compile(&bad)
                .unwrap_err()
                .to_string()
                .contains("1..=16")
        );
        let no_input = ok.replace("[[input.midi]]\n            port = \"nanoKONTROL\"", "");
        assert!(
            ShowConfig::parse_and_compile(&no_input)
                .unwrap_err()
                .to_string()
                .contains("[[input.midi]]")
        );
    }

    #[test]
    fn rejects_unknown_fields() {
        let err = ShowConfig::from_toml("[engine]\ntick_hz = 60\nbogus = 1\n").unwrap_err();
        assert!(err.to_string().contains("bogus"));
    }

    #[test]
    fn loopback_rewrites_endpoints() {
        let disc = ShowConfig::from_toml("[output.artnet_discovery]\n")
            .unwrap()
            .into_loopback();
        let d = disc.output.artnet_discovery.unwrap();
        assert_eq!(d.poll_target.to_string(), "127.0.0.1:6454");
        assert_eq!(d.listen.to_string(), "127.0.0.1:6454");
        assert!(disc.compile().unwrap().artnet_discovery.is_some());
        let d = ShowConfig::from_toml("[output.artnet_discovery]\n").unwrap();
        let d = d.output.artnet_discovery.unwrap();
        assert_eq!(
            (d.enabled, d.interval_ms, d.node_timeout_ms),
            (true, 3_000, 10_000)
        );
        let off =
            ShowConfig::parse_and_compile("[output.artnet_discovery]\nenabled = false\n").unwrap();
        assert!(
            off.artnet_discovery.is_none(),
            "enabled = false turns discovery off"
        );
        let cfg = ShowConfig::from_toml(GOOD).unwrap().into_loopback();
        assert_eq!(
            cfg.output.sacn[0].target.unwrap().to_string(),
            "127.0.0.1:5568"
        );
        assert!(cfg.output.artnet[0].target.ip().is_loopback());
        let mut exposed = ShowConfig::from_toml("[web]\nbind = \"0.0.0.0:8081\"\n").unwrap();
        exposed = exposed.into_loopback();
        assert_eq!(exposed.web.bind.to_string(), "127.0.0.1:8081");
        assert_eq!(
            ShowConfig::from_toml("").unwrap().web.bind.to_string(),
            "127.0.0.1:8080"
        );
    }

    #[test]
    fn repo_example_show_compiles() {
        let text = include_str!("../../../show.toml");
        ShowConfig::parse_and_compile(text).unwrap();
    }
}
