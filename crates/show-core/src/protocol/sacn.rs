//! ANSI E1.31-2018 (sACN) data packet encoding and parsing.
//!
//! A full 512-slot data packet is exactly 638 bytes:
//! root layer (0..38), framing layer (38..115), DMP layer (115..638).
//! E1.31 universes are natively 1-indexed, so no translation is needed.

use std::net::{Ipv4Addr, SocketAddrV4};

use crate::dmx::{SLOTS, Universe};

pub const PORT: u16 = 5568;
pub const PACKET_LEN: usize = 638;
pub const SOURCE_NAME_LEN: usize = 64;
pub const MAX_PRIORITY: u8 = 200;
pub const DEFAULT_PRIORITY: u8 = 100;

const ACN_PACKET_ID: &[u8; 12] = b"ASC-E1.17\0\0\0";
const VECTOR_ROOT_E131_DATA: u32 = 0x0000_0004;
const VECTOR_E131_DATA_PACKET: u32 = 0x0000_0002;
const VECTOR_DMP_SET_PROPERTY: u8 = 0x02;

const OFF_CID: usize = 22;
const OFF_SOURCE_NAME: usize = 44;
const OFF_PRIORITY: usize = 108;
const OFF_SEQUENCE: usize = 111;
const OFF_OPTIONS: usize = 112;
const OFF_UNIVERSE: usize = 113;
const OFF_DMP: usize = 115;
const OFF_DATA: usize = 126;

/// Standard multicast group for a universe: `239.255.{hi}.{lo}:5568`.
pub fn multicast_addr(universe: Universe) -> SocketAddrV4 {
    let [hi, lo] = universe.get().to_be_bytes();
    SocketAddrV4::new(Ipv4Addr::new(239, 255, hi, lo), PORT)
}

fn flags_len(len: usize) -> [u8; 2] {
    (0x7000u16 | (len as u16 & 0x0FFF)).to_be_bytes()
}

/// Reusable fixed-size E1.31 data packet builder. The per-source fields
/// (CID, source name, priority) are written once; [`SacnEncoder::encode`]
/// only patches sequence, universe and slot data, and never allocates.
#[derive(Clone)]
pub struct SacnEncoder {
    buf: [u8; PACKET_LEN],
}

impl SacnEncoder {
    pub fn new(cid: [u8; 16], source_name: &str, priority: u8) -> Self {
        let mut b = [0u8; PACKET_LEN];
        // Root layer
        b[0..2].copy_from_slice(&0x0010u16.to_be_bytes()); // preamble size
        b[2..4].copy_from_slice(&0x0000u16.to_be_bytes()); // postamble size
        b[4..16].copy_from_slice(ACN_PACKET_ID);
        b[16..18].copy_from_slice(&flags_len(PACKET_LEN - 16));
        b[18..22].copy_from_slice(&VECTOR_ROOT_E131_DATA.to_be_bytes());
        b[OFF_CID..OFF_CID + 16].copy_from_slice(&cid);
        // Framing layer
        b[38..40].copy_from_slice(&flags_len(PACKET_LEN - 38));
        b[40..44].copy_from_slice(&VECTOR_E131_DATA_PACKET.to_be_bytes());
        let name = truncate_utf8(source_name, SOURCE_NAME_LEN - 1);
        b[OFF_SOURCE_NAME..OFF_SOURCE_NAME + name.len()].copy_from_slice(name.as_bytes());
        b[OFF_PRIORITY] = priority.min(MAX_PRIORITY);
        // 109..111 sync address = 0, 112 options = 0
        // DMP layer
        b[OFF_DMP..OFF_DMP + 2].copy_from_slice(&flags_len(PACKET_LEN - OFF_DMP));
        b[117] = VECTOR_DMP_SET_PROPERTY;
        b[118] = 0xA1; // address & data type
        b[119..121].copy_from_slice(&0x0000u16.to_be_bytes()); // first property address
        b[121..123].copy_from_slice(&0x0001u16.to_be_bytes()); // address increment
        b[123..125].copy_from_slice(&((SLOTS + 1) as u16).to_be_bytes()); // value count
        b[125] = 0x00; // DMX start code
        Self { buf: b }
    }

    /// Encode a data packet. Returns `None` if the universe exceeds E1.31's range.
    pub fn encode(
        &mut self,
        universe: Universe,
        sequence: u8,
        data: &[u8; SLOTS],
    ) -> Option<&[u8]> {
        let wire = universe.sacn_universe()?;
        self.buf[OFF_SEQUENCE] = sequence;
        self.buf[OFF_OPTIONS] = 0;
        self.buf[OFF_UNIVERSE..OFF_UNIVERSE + 2].copy_from_slice(&wire.to_be_bytes());
        self.buf[OFF_DATA..].copy_from_slice(data);
        Some(&self.buf)
    }
}

fn truncate_utf8(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Derive a stable 16-byte CID from a string (FNV-1a based). Stable across
/// restarts, which keeps receivers from seeing a "new source" on every boot.
/// Not a UUID generator; use an explicit `cid` in the show file for fleets.
pub fn cid_from_name(name: &str) -> [u8; 16] {
    let mut out = [0u8; 16];
    for (half, seed) in [
        (0usize, 0xcbf2_9ce4_8422_2325u64),
        (8, 0x6c62_272e_07bb_0142),
    ] {
        let mut h = seed;
        for &byte in name.as_bytes() {
            h ^= u64::from(byte);
            h = h.wrapping_mul(0x0000_0100_0000_01B3);
        }
        out[half..half + 8].copy_from_slice(&h.to_be_bytes());
    }
    out[6] = (out[6] & 0x0F) | 0x80; // mark as a name-derived (v8-style) UUID
    out[8] = (out[8] & 0x3F) | 0x80; // RFC 4122 variant
    out
}

/// Parse a UUID string (`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`, dashes optional).
pub fn parse_cid(s: &str) -> Option<[u8; 16]> {
    let hex: Vec<u8> = s.bytes().filter(|&c| c != b'-').collect();
    if hex.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for (i, pair) in hex.chunks(2).enumerate() {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out[i] = (hi * 16 + lo) as u8;
    }
    Some(out)
}

/// A parsed E1.31 data packet borrowing from the receive buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SacnData<'a> {
    pub cid: [u8; 16],
    pub source_name: &'a str,
    pub priority: u8,
    pub sequence: u8,
    pub options: u8,
    pub universe: u16,
    pub start_code: u8,
    pub data: &'a [u8],
}

/// Parse an E1.31 data packet (any slot count up to 512).
pub fn parse_data_packet(pkt: &[u8]) -> Option<SacnData<'_>> {
    if pkt.len() < OFF_DATA || &pkt[4..16] != ACN_PACKET_ID {
        return None;
    }
    let be32 = |o: usize| u32::from_be_bytes([pkt[o], pkt[o + 1], pkt[o + 2], pkt[o + 3]]);
    let be16 = |o: usize| u16::from_be_bytes([pkt[o], pkt[o + 1]]);
    if be32(18) != VECTOR_ROOT_E131_DATA || be32(40) != VECTOR_E131_DATA_PACKET {
        return None;
    }
    if pkt[117] != VECTOR_DMP_SET_PROPERTY || pkt[118] != 0xA1 {
        return None;
    }
    let count = be16(123) as usize; // includes start code
    if count == 0 || count > SLOTS + 1 || pkt.len() < OFF_DATA - 1 + count {
        return None;
    }
    let name_bytes = &pkt[OFF_SOURCE_NAME..OFF_SOURCE_NAME + SOURCE_NAME_LEN];
    let name_end = name_bytes
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(SOURCE_NAME_LEN);
    let mut cid = [0u8; 16];
    cid.copy_from_slice(&pkt[OFF_CID..OFF_CID + 16]);
    Some(SacnData {
        cid,
        source_name: std::str::from_utf8(&name_bytes[..name_end]).ok()?,
        priority: pkt[OFF_PRIORITY],
        sequence: pkt[OFF_SEQUENCE],
        options: pkt[OFF_OPTIONS],
        universe: be16(OFF_UNIVERSE),
        start_code: pkt[125],
        data: &pkt[OFF_DATA..OFF_DATA - 1 + count],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_full_packet() {
        let cid = cid_from_name("test");
        let mut enc = SacnEncoder::new(cid, "showrunner", 150);
        let mut data = [0u8; SLOTS];
        data[0] = 1;
        data[511] = 2;
        let pkt = enc
            .encode(Universe::new(300).unwrap(), 42, &data)
            .unwrap()
            .to_vec();
        assert_eq!(pkt.len(), PACKET_LEN);
        // Flags & length fields per E1.31 §5–7.
        assert_eq!(&pkt[16..18], &[0x72, 0x6E]);
        assert_eq!(&pkt[38..40], &[0x72, 0x58]);
        assert_eq!(&pkt[115..117], &[0x72, 0x0B]);

        let p = parse_data_packet(&pkt).unwrap();
        assert_eq!(p.universe, 300, "sACN is 1-indexed on the wire");
        assert_eq!(p.priority, 150);
        assert_eq!(p.sequence, 42);
        assert_eq!(p.source_name, "showrunner");
        assert_eq!(p.cid, cid);
        assert_eq!(p.start_code, 0);
        assert_eq!(p.data, &data[..]);
    }

    #[test]
    fn priority_is_clamped_to_200() {
        let mut enc = SacnEncoder::new([0; 16], "x", 255);
        let pkt = enc
            .encode(Universe::new(1).unwrap(), 0, &[0; SLOTS])
            .unwrap();
        assert_eq!(parse_data_packet(pkt).unwrap().priority, 200);
    }

    #[test]
    fn multicast_group() {
        let a = multicast_addr(Universe::new(1).unwrap());
        assert_eq!(a.to_string(), "239.255.0.1:5568");
        let a = multicast_addr(Universe::new(300).unwrap());
        assert_eq!(a.to_string(), "239.255.1.44:5568");
    }

    #[test]
    fn cid_parsing() {
        let c = parse_cid("5d0a6f3e-1c2b-4a99-8f00-0123456789ab").unwrap();
        assert_eq!(c[0], 0x5d);
        assert_eq!(c[15], 0xab);
        assert!(parse_cid("nope").is_none());
        assert_ne!(cid_from_name("a"), cid_from_name("b"));
    }

    #[test]
    fn long_source_name_is_truncated_on_char_boundary() {
        let name = "é".repeat(40); // 80 bytes
        let mut enc = SacnEncoder::new([0; 16], &name, 100);
        let pkt = enc
            .encode(Universe::new(1).unwrap(), 0, &[0; SLOTS])
            .unwrap();
        let p = parse_data_packet(pkt).unwrap();
        assert_eq!(p.source_name.len(), 62);
    }
}
