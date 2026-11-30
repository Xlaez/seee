//! Art-Net 4 discovery on the I/O plane: periodic ArtPoll, ArtPollReply
//! ingestion, and a live node table.
//!
//! The table may allocate (tokio side). The lighting pacer only sees a
//! sorted `(universe, unicast address)` list published through a latest-wins
//! triple buffer, so its 44 Hz loop stays lock- and allocation-free. Static
//! `[[output.artnet]]` targets keep working alongside discovered ones.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use show_core::Universe;
use show_core::config::ArtNetDiscoveryConfig;
use show_core::protocol::artnet::{PORT, encode_art_poll, parse_art_poll_reply};
use tokio::net::UdpSocket;
use tokio::sync::watch;

use crate::stats::{self, Stats};

/// Unicast routes for the pacer, sorted by universe.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Routes {
    pub targets: Vec<(Universe, SocketAddr)>,
}

/// One ArtPollReply source (a node, or one bind index of a large node).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredNode {
    /// Unicast destination for ArtDmx.
    pub addr: SocketAddr,
    pub bind_index: u8,
    pub short_name: String,
    pub long_name: String,
    /// Internal 1-indexed universes the node outputs.
    pub universes: Vec<u16>,
    pub last_seen: Instant,
}

pub(crate) type NodeList = Arc<Vec<DiscoveredNode>>;

pub(crate) struct Discovery {
    pub cfg: ArtNetDiscoveryConfig,
    pub socket: UdpSocket,
    pub routes: triple_buffer::Input<Routes>,
    pub nodes: watch::Sender<NodeList>,
    pub stats: Arc<Stats>,
    pub shutdown: watch::Receiver<bool>,
}

impl Discovery {
    pub async fn run(mut self) {
        // On a loopback-bound discovery (e.g. --dry-run) never route frames
        // off-box, even if a reply advertises a LAN address.
        let loopback_only = self.cfg.listen.ip().is_loopback();
        let timeout = Duration::from_millis(self.cfg.node_timeout_ms);
        let mut table: HashMap<(SocketAddr, u8), DiscoveredNode> = HashMap::new();
        let mut poll = tokio::time::interval(Duration::from_millis(self.cfg.interval_ms));
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut buf = vec![0u8; 2048];
        let packet = encode_art_poll();
        loop {
            let mut changed = false;
            tokio::select! {
                _ = poll.tick() => {
                    match self.socket.send_to(&packet, self.cfg.poll_target).await {
                        Ok(_) => stats::add(&self.stats.artnet_polls_sent, 1),
                        Err(e) => tracing::debug!("ArtPoll send failed: {e}"),
                    }
                    let before = table.len();
                    let now = Instant::now();
                    table.retain(|_, n| now.duration_since(n.last_seen) <= timeout);
                    if table.len() != before {
                        tracing::info!("Art-Net: {} node(s) timed out", before - table.len());
                        changed = true;
                    }
                }
                r = self.socket.recv_from(&mut buf) => {
                    let Ok((n, src)) = r else { continue };
                    let Some(reply) = parse_art_poll_reply(&buf[..n]) else { continue };
                    stats::add(&self.stats.artnet_replies, 1);
                    let ip = match reply.ip {
                        [0, 0, 0, 0] => src.ip(),
                        ip => IpAddr::V4(Ipv4Addr::from(ip)),
                    };
                    if loopback_only && !ip.is_loopback() {
                        continue;
                    }
                    let port = if reply.port == 0 { PORT } else { reply.port };
                    let addr = SocketAddr::new(ip, port);
                    let node = DiscoveredNode {
                        addr,
                        bind_index: reply.bind_index,
                        short_name: reply.short_name.to_owned(),
                        long_name: reply.long_name.to_owned(),
                        universes: reply.output_universes().map(Universe::get).collect(),
                        last_seen: Instant::now(),
                    };
                    match table.get_mut(&(addr, node.bind_index)) {
                        Some(old) if old.universes == node.universes && old.short_name == node.short_name => {
                            old.last_seen = node.last_seen;
                        }
                        _ => {
                            tracing::info!(
                                "Art-Net node {} `{}` → universes {:?}",
                                addr, node.short_name, node.universes
                            );
                            table.insert((addr, node.bind_index), node);
                            changed = true;
                        }
                    }
                }
                _ = self.shutdown.changed() => return,
            }
            if changed {
                self.publish_routes(&table);
            }
            // Node list for the web plane (cheap; keeps last_seen fresh).
            let mut list: Vec<DiscoveredNode> = table.values().cloned().collect();
            list.sort_by_key(|n| (n.addr, n.bind_index));
            stats::set(&self.stats.artnet_nodes, list.len() as u64);
            self.nodes.send_replace(Arc::new(list));
        }
    }

    fn publish_routes(&mut self, table: &HashMap<(SocketAddr, u8), DiscoveredNode>) {
        let routes = self.routes.input_buffer_mut();
        routes.targets.clear();
        for n in table.values() {
            routes.targets.extend(
                n.universes
                    .iter()
                    .filter_map(|&u| Universe::new(u))
                    .map(|u| (u, n.addr)),
            );
        }
        routes.targets.sort_unstable();
        routes.targets.dedup();
        self.routes.publish();
    }
}
