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
    /// `false` once the node has been silent for `node_timeout_ms`. Offline
    /// nodes stay listed (so operators can see what dropped) but receive no
    /// unicast until they reply again.
    pub online: bool,
}

pub(crate) type NodeList = Arc<Vec<DiscoveredNode>>;

/// Offline nodes are forgotten after this many node timeouts of silence.
const FORGET_AFTER_TIMEOUTS: u32 = 10;

/// The discovered-node table. Pure bookkeeping (time is passed in), so it is
/// unit-testable without sockets.
pub(crate) struct Registry {
    nodes: HashMap<(SocketAddr, u8), DiscoveredNode>,
    timeout: Duration,
}

impl Registry {
    pub fn new(timeout: Duration) -> Self {
        Self {
            nodes: HashMap::new(),
            timeout,
        }
    }

    /// Record a reply. Returns `true` if unicast routing changed.
    pub fn observe(&mut self, node: DiscoveredNode) -> bool {
        match self.nodes.get_mut(&(node.addr, node.bind_index)) {
            Some(old) if old.online && old.universes == node.universes => {
                old.last_seen = node.last_seen;
                old.short_name = node.short_name;
                old.long_name = node.long_name;
                false
            }
            Some(old) => {
                if !old.online {
                    tracing::info!(
                        "Art-Net node {} `{}` is back online",
                        node.addr,
                        node.short_name
                    );
                }
                *old = DiscoveredNode {
                    online: true,
                    ..node
                };
                true
            }
            None => {
                tracing::info!(
                    "Art-Net node {} `{}` → universes {:?}",
                    node.addr,
                    node.short_name,
                    node.universes
                );
                self.nodes.insert(
                    (node.addr, node.bind_index),
                    DiscoveredNode {
                        online: true,
                        ..node
                    },
                );
                true
            }
        }
    }

    /// Mark silent nodes offline and forget long-gone ones. Returns `true`
    /// if unicast routing changed.
    pub fn sweep(&mut self, now: Instant) -> bool {
        let mut changed = false;
        for n in self.nodes.values_mut() {
            if n.online && now.saturating_duration_since(n.last_seen) > self.timeout {
                tracing::warn!("Art-Net node {} `{}` went offline", n.addr, n.short_name);
                n.online = false;
                changed = true;
            }
        }
        let forget = self.timeout * FORGET_AFTER_TIMEOUTS;
        self.nodes
            .retain(|_, n| n.online || now.saturating_duration_since(n.last_seen) <= forget);
        changed
    }

    /// Fill `out` with sorted, de-duplicated `(universe, addr)` for online nodes.
    pub fn routes(&self, out: &mut Vec<(Universe, SocketAddr)>) {
        out.clear();
        for n in self.nodes.values().filter(|n| n.online) {
            out.extend(
                n.universes
                    .iter()
                    .filter_map(|&u| Universe::new(u))
                    .map(|u| (u, n.addr)),
            );
        }
        out.sort_unstable();
        out.dedup();
    }

    /// All known nodes (online and offline), sorted by address.
    pub fn list(&self) -> Vec<DiscoveredNode> {
        let mut list: Vec<DiscoveredNode> = self.nodes.values().cloned().collect();
        list.sort_by_key(|n| (n.addr, n.bind_index));
        list
    }

    pub fn online_count(&self) -> usize {
        self.nodes.values().filter(|n| n.online).count()
    }
}

/// Bind the discovery socket so it can share a port (typically 6454) with
/// other Art-Net software on this machine: SO_REUSEADDR everywhere, plus
/// SO_REUSEPORT on Unix. Broadcast enabled, non-blocking.
///
/// Caveat: when two processes share a port, broadcast replies reach both,
/// but the OS hands each *unicast* reply to only one of them (Linux balances
/// across sockets; macOS favours the latest binder). Nodes that unicast their
/// ArtPollReply may therefore be missed while a visualizer shares the port.
/// Use a different `listen` port, or `enabled = false`, if that bites.
pub(crate) fn bind_shared(addr: SocketAddr) -> std::io::Result<std::net::UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let sock = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_reuse_address(true)?;
    #[cfg(all(unix, not(any(target_os = "solaris", target_os = "illumos"))))]
    sock.set_reuse_port(true)?;
    sock.set_broadcast(true)?;
    sock.set_nonblocking(true)?;
    sock.bind(&addr.into())?;
    Ok(sock.into())
}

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
        let mut registry = Registry::new(Duration::from_millis(self.cfg.node_timeout_ms));
        let mut poll = tokio::time::interval(Duration::from_millis(self.cfg.interval_ms));
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut buf = vec![0u8; 2048];
        let packet = encode_art_poll();
        loop {
            let changed = tokio::select! {
                _ = poll.tick() => {
                    match self.socket.send_to(&packet, self.cfg.poll_target).await {
                        Ok(_) => stats::add(&self.stats.artnet_polls_sent, 1),
                        Err(e) => tracing::debug!("ArtPoll send failed: {e}"),
                    }
                    registry.sweep(Instant::now())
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
                    registry.observe(DiscoveredNode {
                        addr: SocketAddr::new(ip, port),
                        bind_index: reply.bind_index,
                        short_name: reply.short_name.to_owned(),
                        long_name: reply.long_name.to_owned(),
                        universes: reply.output_universes().map(Universe::get).collect(),
                        last_seen: Instant::now(),
                        online: true,
                    })
                }
                _ = self.shutdown.changed() => return,
            };
            if changed {
                registry.routes(&mut self.routes.input_buffer_mut().targets);
                self.routes.publish();
            }
            // Node list for the web plane (cheap; keeps last_seen fresh).
            stats::set(&self.stats.artnet_nodes, registry.online_count() as u64);
            self.nodes.send_replace(Arc::new(registry.list()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: Duration = Duration::from_millis(1000);

    fn node(port: u16, universes: &[u16], at: Instant) -> DiscoveredNode {
        DiscoveredNode {
            addr: SocketAddr::from(([10, 0, 0, 9], port)),
            bind_index: 0,
            short_name: "n".into(),
            long_name: String::new(),
            universes: universes.to_vec(),
            last_seen: at,
            online: true,
        }
    }

    fn routes(r: &Registry) -> Vec<(u16, u16)> {
        let mut out = Vec::new();
        r.routes(&mut out);
        out.iter().map(|(u, a)| (u.get(), a.port())).collect()
    }

    #[test]
    fn should_route_online_nodes_and_keep_offline_ones_listed() {
        let t0 = Instant::now();
        let mut r = Registry::new(T);
        assert!(r.observe(node(1, &[2, 1], t0)), "new node changes routing");
        assert!(r.observe(node(2, &[1], t0)));
        assert_eq!(routes(&r), vec![(1, 1), (1, 2), (2, 1)]);
        assert!(
            !r.observe(node(1, &[2, 1], t0 + T / 2)),
            "refresh only bumps last_seen"
        );

        // Node 2 goes silent past the timeout: listed offline, unrouted.
        assert!(r.sweep(t0 + T + Duration::from_millis(1)));
        assert_eq!(routes(&r), vec![(1, 1), (2, 1)]);
        let list = r.list();
        assert_eq!(list.len(), 2);
        assert!(list[0].online && !list[1].online);
        assert_eq!(r.online_count(), 1);
        assert!(
            !r.sweep(t0 + T + Duration::from_millis(2)),
            "nothing new to change"
        );

        // It replies again: back online and routed.
        assert!(r.observe(node(2, &[1], t0 + T * 3)));
        assert_eq!(routes(&r), vec![(1, 1), (1, 2), (2, 1)]);
    }

    #[test]
    fn should_share_the_discovery_port_with_another_process_socket() {
        // Two sockets on one port, as with DMXhub/Capture beside showrunner.
        let a = bind_shared(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
        let port = a.local_addr().unwrap().port();
        let b = bind_shared(SocketAddr::from(([127, 0, 0, 1], port)));
        assert!(b.is_ok(), "second bind on {port} failed: {:?}", b.err());
    }

    #[test]
    fn should_reroute_when_a_node_changes_universes_and_forget_long_gone_nodes() {
        let t0 = Instant::now();
        let mut r = Registry::new(T);
        r.observe(node(1, &[1], t0));
        assert!(r.observe(node(1, &[5], t0)), "universe change reroutes");
        assert_eq!(routes(&r), vec![(5, 1)]);
        r.sweep(t0 + T * 2);
        assert_eq!(r.list().len(), 1, "offline but still listed");
        r.sweep(t0 + T * (FORGET_AFTER_TIMEOUTS + 2));
        assert!(
            r.list().is_empty(),
            "forgotten after {FORGET_AFTER_TIMEOUTS} timeouts"
        );
    }
}
