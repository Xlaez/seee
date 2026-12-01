//! Browser control plane: embedded SPA, WebSocket telemetry, hot-swap API.
//!
//! Runs on tokio and never touches the core directly:
//! - **Telemetry** comes from a latest-wins triple buffer the core publishes
//!   at `web.telemetry_hz`. One pump task serializes it to JSON and stores it
//!   in a `watch` channel. Each WebSocket client only ever sees the newest
//!   frame, so a slow client drops frames instead of applying backpressure.
//! - **Hot-swap** goes through [`Installer::apply_toml`], the same atomic path
//!   as [`crate::DaemonHandle::install`].
//!
//! Routes: `GET /` (SPA), `GET /api/show`, `POST /api/show`,
//! `GET /api/telemetry`, `GET /ws`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::Serialize;
use show_core::{ConfigError, NodeHealth, Telemetry};
use tokio::sync::watch;

use crate::io_artnet::NodeList;
use crate::stats::{Stats, StatsSnapshot};
use crate::{ApplyError, InstallError, Installer};

#[derive(rust_embed::Embed)]
#[folder = "web/"]
struct Assets;

#[derive(Clone)]
pub(crate) struct WebState {
    installer: Arc<Installer>,
    stats: Arc<Stats>,
    epoch: Instant,
    telemetry: watch::Receiver<Arc<str>>,
    artnet_nodes: watch::Receiver<NodeList>,
}

impl WebState {
    /// The telemetry receiver is attached in [`spawn`].
    pub(crate) fn new(
        installer: Arc<Installer>,
        stats: Arc<Stats>,
        epoch: Instant,
        artnet_nodes: watch::Receiver<NodeList>,
    ) -> Self {
        let (_, telemetry) = watch::channel(Arc::from("{}"));
        Self {
            installer,
            stats,
            epoch,
            telemetry,
            artnet_nodes,
        }
    }
}

pub(crate) fn spawn(
    runtime: &tokio::runtime::Runtime,
    listener: tokio::net::TcpListener,
    mut state: WebState,
    telemetry: triple_buffer::Output<Telemetry>,
    telemetry_hz: u32,
    mut shutdown: watch::Receiver<bool>,
) {
    // Seed with the core's primed sample so the very first request or
    // WebSocket frame is real telemetry, never an empty placeholder.
    let first = render(telemetry.output_buffer(), &state).unwrap_or_else(|| "{}".into());
    let (tx, rx) = watch::channel(Arc::<str>::from(first));
    state.telemetry = rx;
    runtime.spawn(pump(
        telemetry,
        tx,
        state.clone(),
        telemetry_hz,
        shutdown.clone(),
    ));
    let app = router(state);
    runtime.spawn(async move {
        let stop = async move {
            let _ = shutdown.changed().await;
        };
        if let Err(e) = axum::serve(listener, app)
            .with_graceful_shutdown(stop)
            .await
        {
            tracing::error!("web control plane stopped: {e}");
        }
    });
}

fn router(state: WebState) -> Router {
    Router::new()
        .route("/api/show", get(get_show).post(post_show))
        .route("/api/telemetry", get(get_telemetry))
        // Same live frame as /api/telemetry: nodes, audio cues (playing, gain),
        // universes, discovered Art-Net nodes, stats.
        .route("/api/state", get(get_telemetry))
        .route("/api/nodes", get(get_nodes))
        .route("/ws", get(ws_upgrade))
        .fallback(get(asset))
        .with_state(state)
}

// ---------------------------------------------------------------------------
// Telemetry
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct TelemetryMsg<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    show: &'a str,
    generation: u64,
    uptime_ms: u64,
    nodes: Vec<NodeMsg<'a>>,
    universes: Vec<UniverseMsg<'a>>,
    cues: Vec<CueMsg<'a>>,
    artnet_nodes: Vec<ArtNetNodeMsg>,
    stats: StatsSnapshot,
    /// Description of `stats.send_errno_active` (`null` while sends are healthy).
    /// `StatsSnapshot` is `Copy`, so the string lives here instead.
    last_send_error: Option<String>,
}

#[derive(Serialize)]
struct ArtNetNodeMsg {
    ip: String,
    port: u16,
    bind_index: u8,
    short_name: String,
    long_name: String,
    universes: Vec<u16>,
    last_seen_ms: u64,
    /// `false` once silent past `node_timeout_ms` (no unicast until it replies).
    online: bool,
}

impl ArtNetNodeMsg {
    fn from_node(n: &crate::io_artnet::DiscoveredNode) -> Self {
        Self {
            ip: n.addr.ip().to_string(),
            port: n.addr.port(),
            bind_index: n.bind_index,
            short_name: n.short_name.clone(),
            long_name: n.long_name.clone(),
            universes: n.universes.clone(),
            last_seen_ms: n.last_seen.elapsed().as_millis() as u64,
            online: n.online,
        }
    }
}

#[derive(Serialize)]
struct CueMsg<'a> {
    id: &'a str,
    playing: bool,
    gain: f32,
}

#[derive(Serialize)]
struct NodeMsg<'a> {
    id: &'a str,
    protocol: String,
    /// `online` | `failover` | `waiting`
    status: &'static str,
    /// `live` | `failing_over` | `fallback` | `waiting`
    health: &'static str,
    value: f32,
    raw: f32,
    since_last_ms: Option<u64>,
}

#[derive(Serialize)]
struct UniverseMsg<'a> {
    universe: u16,
    channels: &'a [u8],
}

fn status(h: NodeHealth) -> (&'static str, &'static str) {
    match h {
        NodeHealth::Live => ("online", "live"),
        NodeHealth::FailingOver => ("failover", "failing_over"),
        NodeHealth::Fallback => ("failover", "fallback"),
        NodeHealth::Waiting => ("waiting", "waiting"),
    }
}

/// Render a telemetry sample, or `None` if it belongs to a snapshot other
/// than the one currently installed (only possible for a frame mid-swap).
fn render(t: &Telemetry, state: &WebState) -> Option<String> {
    let installed = state.installer.current();
    if installed.generation != t.generation
        || installed.snapshot.nodes.len() != t.nodes.len()
        || installed.snapshot.audio_cues.len() != t.cues.len()
    {
        return None;
    }
    let snap = &installed.snapshot;
    let stats = state.stats.snapshot();
    let msg = TelemetryMsg {
        kind: "telemetry",
        show: &snap.name,
        generation: t.generation,
        uptime_ms: state.epoch.elapsed().as_millis() as u64,
        nodes: snap
            .nodes
            .iter()
            .zip(&t.nodes)
            .map(|(spec, n)| {
                let (status, health) = status(n.health);
                NodeMsg {
                    id: &spec.id,
                    protocol: spec.protocol.to_string(),
                    status,
                    health,
                    value: n.value,
                    raw: n.raw,
                    since_last_ms: n.since_last.map(|d| d.as_millis() as u64),
                }
            })
            .collect(),
        artnet_nodes: state
            .artnet_nodes
            .borrow()
            .iter()
            .map(ArtNetNodeMsg::from_node)
            .collect(),
        cues: snap
            .audio_cues
            .iter()
            .zip(&t.cues)
            .map(|(spec, c)| CueMsg {
                id: &spec.id,
                playing: c.playing,
                gain: c.gain,
            })
            .collect(),
        universes: t
            .frame
            .universes
            .iter()
            .map(|u| UniverseMsg {
                universe: u.universe.get(),
                channels: &u.data,
            })
            .collect(),
        last_send_error: (stats.send_errno_active != 0)
            .then(|| crate::send_errors::describe(stats.send_errno_active)),
        stats,
    };
    serde_json::to_string(&msg).ok()
}

async fn pump(
    mut telemetry: triple_buffer::Output<Telemetry>,
    tx: watch::Sender<Arc<str>>,
    state: WebState,
    hz: u32,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut every = tokio::time::interval(Duration::from_secs_f64(1.0 / f64::from(hz.max(1))));
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = every.tick() => {}
            _ = shutdown.changed() => return,
        }
        if !telemetry.update() {
            continue; // core hasn't published anything new
        }
        if let Some(json) = render(telemetry.output_buffer(), &state) {
            tx.send_replace(Arc::from(json));
        }
    }
}

/// Discovered Art-Net nodes (online and offline), fresh on every request.
async fn get_nodes(State(state): State<WebState>) -> Response {
    let nodes: Vec<ArtNetNodeMsg> = state
        .artnet_nodes
        .borrow()
        .iter()
        .map(ArtNetNodeMsg::from_node)
        .collect();
    axum::Json(nodes).into_response()
}

async fn get_telemetry(State(state): State<WebState>) -> Response {
    let json = state.telemetry.borrow().clone();
    (
        [(header::CONTENT_TYPE, "application/json")],
        json.to_string(),
    )
        .into_response()
}

async fn ws_upgrade(ws: WebSocketUpgrade, State(state): State<WebState>) -> Response {
    ws.on_upgrade(move |socket| ws_client(socket, state.telemetry))
}

async fn ws_client(mut socket: WebSocket, mut rx: watch::Receiver<Arc<str>>) {
    rx.mark_changed(); // send the latest frame immediately
    loop {
        tokio::select! {
            changed = rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let json = rx.borrow_and_update().clone();
                // A slow client parks here; meanwhile `watch` keeps only the
                // newest frame, so intermediate frames are dropped for it alone.
                if socket.send(Message::Text(json.to_string().into())).await.is_err() {
                    break;
                }
            }
            msg = socket.recv() => match msg {
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => {} // client → server messages are ignored
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Show file API
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct ApplyOk<'a> {
    ok: bool,
    generation: u64,
    show: &'a str,
}

#[derive(Serialize)]
struct ApplyErr {
    ok: bool,
    /// `parse` | `validation` | `audio` | `requires_restart` | `unavailable`
    kind: &'static str,
    errors: Vec<String>,
}

async fn get_show(State(state): State<WebState>) -> Response {
    match state.installer.source() {
        Some(text) => ([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], text).into_response(),
        None => (StatusCode::NOT_FOUND, "show source not available").into_response(),
    }
}

async fn post_show(State(state): State<WebState>, body: String) -> Response {
    let installer = state.installer.clone();
    // Validation is CPU-bound but cheap; keep it off the async workers anyway.
    let result = tokio::task::spawn_blocking(move || installer.apply_toml(&body)).await;
    let (status, kind, errors) = match result {
        Ok(Ok(generation)) => {
            let snap = state.installer.current().snapshot;
            tracing::info!("hot-swapped show `{}` (generation {generation})", snap.name);
            let ok = ApplyOk {
                ok: true,
                generation,
                show: &snap.name,
            };
            return (StatusCode::OK, axum::Json(ok)).into_response();
        }
        Ok(Err(ApplyError::Config(ConfigError::Parse(e)))) => {
            (StatusCode::BAD_REQUEST, "parse", vec![e.to_string()])
        }
        Ok(Err(ApplyError::Config(ConfigError::Invalid(errs)))) => {
            (StatusCode::BAD_REQUEST, "validation", errs)
        }
        Ok(Err(ApplyError::Install(e @ InstallError::RequiresRestart))) => (
            StatusCode::BAD_REQUEST,
            "requires_restart",
            vec![e.to_string()],
        ),
        Ok(Err(ApplyError::Install(InstallError::AudioFiles(errs)))) => {
            (StatusCode::BAD_REQUEST, "audio", errs)
        }
        Ok(Err(ApplyError::Install(e @ (InstallError::CoreStopped | InstallError::Audio(_))))) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            vec![e.to_string()],
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "unavailable",
            vec![e.to_string()],
        ),
    };
    (
        status,
        axum::Json(ApplyErr {
            ok: false,
            kind,
            errors,
        }),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Embedded assets
// ---------------------------------------------------------------------------

async fn asset(uri: Uri) -> Response {
    let path = match uri.path().trim_start_matches('/') {
        "" => "index.html",
        p => p,
    };
    match Assets::get(path) {
        Some(file) => {
            let mime = match path.rsplit('.').next() {
                Some("html") => "text/html; charset=utf-8",
                Some("js") => "text/javascript; charset=utf-8",
                Some("css") => "text/css; charset=utf-8",
                Some("svg") => "image/svg+xml",
                Some("json") => "application/json",
                _ => "application/octet-stream",
            };
            (
                [
                    (header::CONTENT_TYPE, mime),
                    (header::CACHE_CONTROL, "no-cache"),
                ],
                file.data.into_owned(),
            )
                .into_response()
        }
        None => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}
