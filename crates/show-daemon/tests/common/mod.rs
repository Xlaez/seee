//! Loopback test harness: UDP capture receivers, an OSC sender, and helpers to
//! turn captured packets into per-universe value timelines. Everything binds
//! port 0 on 127.0.0.1 so tests run in parallel without hardware.
#![allow(dead_code)]

use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use rosc::{OscBundle, OscMessage, OscPacket, OscTime, OscType};
use show_core::protocol::{artnet, sacn};

#[derive(Debug, Clone)]
pub struct Packet {
    pub at: Instant,
    pub bytes: Vec<u8>,
}

/// A UDP receiver recording every datagram with its arrival time.
pub struct Capture {
    pub addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: JoinHandle<Vec<Packet>>,
}

impl Capture {
    pub fn bind() -> Self {
        let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        sock.set_read_timeout(Some(Duration::from_millis(10)))
            .unwrap();
        let addr = sock.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let thread = std::thread::spawn(move || {
            let mut out = Vec::new();
            let mut buf = [0u8; 2048];
            while !flag.load(Ordering::Relaxed) {
                if let Ok((n, _)) = sock.recv_from(&mut buf) {
                    out.push(Packet {
                        at: Instant::now(),
                        bytes: buf[..n].to_vec(),
                    });
                }
            }
            out
        });
        Self { addr, stop, thread }
    }

    pub fn finish(self) -> Vec<Packet> {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.join().unwrap()
    }
}

pub struct OscSender {
    sock: UdpSocket,
    target: SocketAddr,
}

impl OscSender {
    pub fn new(target: SocketAddr) -> Self {
        Self {
            sock: UdpSocket::bind("127.0.0.1:0").unwrap(),
            target,
        }
    }

    pub fn send(&self, addr: &str, value: f32) {
        self.send_packet(&OscPacket::Message(msg(addr, value)));
    }

    pub fn send_bundle(&self, msgs: &[(&str, f32)]) {
        let content = msgs
            .iter()
            .map(|(a, v)| OscPacket::Message(msg(a, *v)))
            .collect();
        self.send_packet(&OscPacket::Bundle(OscBundle {
            timetag: OscTime {
                seconds: 0,
                fractional: 1,
            },
            content,
        }));
    }

    fn send_packet(&self, p: &OscPacket) {
        let bytes = rosc::encoder::encode(p).unwrap();
        self.sock.send_to(&bytes, self.target).unwrap();
    }

    /// Send `f()`'s messages every `every` for `dur`; returns the instant the
    /// last datagram was handed to the kernel.
    pub fn stream(&self, dur: Duration, every: Duration, mut f: impl FnMut(&Self)) -> Instant {
        let end = Instant::now() + dur;
        let mut last = Instant::now();
        while Instant::now() < end {
            f(self);
            last = Instant::now();
            std::thread::sleep(every);
        }
        last
    }
}

fn msg(addr: &str, value: f32) -> OscMessage {
    OscMessage {
        addr: addr.into(),
        args: vec![OscType::Float(value)],
    }
}

/// One emitted DMX packet, protocol-agnostic.
#[derive(Debug, Clone)]
pub struct Dmx {
    pub at: Instant,
    /// Universe number exactly as it appears on the wire.
    pub wire_universe: u16,
    pub sequence: u8,
    pub data: Vec<u8>,
}

pub fn artnet_packets(pkts: &[Packet]) -> Vec<Dmx> {
    pkts.iter()
        .map(|p| {
            let a = artnet::parse_art_dmx(&p.bytes).expect("only ArtDmx expected on this port");
            Dmx {
                at: p.at,
                wire_universe: a.port_address,
                sequence: a.sequence,
                data: a.data.to_vec(),
            }
        })
        .collect()
}

pub fn sacn_packets(pkts: &[Packet]) -> Vec<Dmx> {
    pkts.iter()
        .map(|p| {
            let s =
                sacn::parse_data_packet(&p.bytes).expect("only E1.31 data expected on this port");
            Dmx {
                at: p.at,
                wire_universe: s.universe,
                sequence: s.sequence,
                data: s.data.to_vec(),
            }
        })
        .collect()
}

/// `(arrival, value)` of a 1-indexed channel for one wire universe.
pub fn channel_series(pkts: &[Dmx], wire_universe: u16, channel: usize) -> Vec<(Instant, u8)> {
    pkts.iter()
        .filter(|p| p.wire_universe == wire_universe)
        .map(|p| (p.at, p.data[channel - 1]))
        .collect()
}

pub fn last_frame(pkts: &[Dmx], wire_universe: u16) -> &[u8] {
    &pkts
        .iter()
        .rev()
        .find(|p| p.wire_universe == wire_universe)
        .unwrap_or_else(|| panic!("no packets for wire universe {wire_universe}"))
        .data
}

pub fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// Minimal blocking HTTP GET (Connection: close) → (status, body).
pub fn http_get(addr: SocketAddr, path: &str) -> (u16, String) {
    use std::io::{Read, Write};
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut raw = String::new();
    s.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    (
        head.split(' ').nth(1).unwrap().parse().unwrap(),
        body.to_owned(),
    )
}
