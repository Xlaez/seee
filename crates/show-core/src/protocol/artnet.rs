//! Art-Net 4 `ArtDmx` (OpCode 0x5000) encoding and parsing.
//!
//! Wire layout (all offsets in bytes):
//! ```text
//!  0..8   "Art-Net\0"
//!  8..10  OpCode 0x5000 (little-endian)
//! 10..12  ProtVer 14 (big-endian)
//! 12      Sequence (1..=255, 0 = disabled)
//! 13      Physical
//! 14      SubUni  (low 8 bits of 15-bit Port-Address)
//! 15      Net     (high 7 bits of Port-Address)
//! 16..18  Length  (big-endian, even, 2..=512)
//! 18..    DMX data
//! ```
//! Port-Address is **0-indexed** on the wire; callers pass a 1-indexed
//! [`Universe`] and the encoder translates.

use crate::dmx::{SLOTS, Universe};

pub const PORT: u16 = 6454;
pub const ID: &[u8; 8] = b"Art-Net\0";
pub const OP_DMX: u16 = 0x5000;
pub const PROTOCOL_VERSION: u16 = 14;
pub const HEADER_LEN: usize = 18;
pub const MAX_PACKET_LEN: usize = HEADER_LEN + SLOTS;

/// Reusable fixed-size ArtDmx packet builder. Encoding never allocates.
#[derive(Clone)]
pub struct ArtDmxEncoder {
    buf: [u8; MAX_PACKET_LEN],
}

impl Default for ArtDmxEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl ArtDmxEncoder {
    pub fn new() -> Self {
        let mut buf = [0u8; MAX_PACKET_LEN];
        buf[0..8].copy_from_slice(ID);
        buf[8..10].copy_from_slice(&OP_DMX.to_le_bytes());
        buf[10..12].copy_from_slice(&PROTOCOL_VERSION.to_be_bytes());
        buf[16..18].copy_from_slice(&(SLOTS as u16).to_be_bytes());
        Self { buf }
    }

    /// Encode a full 512-slot ArtDmx packet. Returns `None` if the universe is
    /// outside Art-Net's addressable range.
    pub fn encode(
        &mut self,
        universe: Universe,
        sequence: u8,
        data: &[u8; SLOTS],
    ) -> Option<&[u8]> {
        let port_address = universe.artnet_port_address()?;
        self.buf[12] = sequence;
        self.buf[13] = 0; // Physical: informational only
        self.buf[14] = (port_address & 0xFF) as u8; // SubUni
        self.buf[15] = ((port_address >> 8) & 0x7F) as u8; // Net
        self.buf[HEADER_LEN..].copy_from_slice(data);
        Some(&self.buf)
    }
}

/// A parsed ArtDmx packet borrowing from the receive buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArtDmx<'a> {
    pub sequence: u8,
    pub physical: u8,
    /// 0-indexed wire Port-Address.
    pub port_address: u16,
    pub data: &'a [u8],
}

impl ArtDmx<'_> {
    /// The internal 1-indexed universe this packet addresses.
    pub fn universe(&self) -> Universe {
        Universe::new(self.port_address + 1).expect("port_address + 1 is non-zero")
    }
}

/// Parse an ArtDmx packet. Returns `None` for anything that isn't a
/// well-formed ArtDmx (other OpCodes, truncated packets, bad length).
pub fn parse_art_dmx(pkt: &[u8]) -> Option<ArtDmx<'_>> {
    if pkt.len() < HEADER_LEN || &pkt[0..8] != ID {
        return None;
    }
    if u16::from_le_bytes([pkt[8], pkt[9]]) != OP_DMX {
        return None;
    }
    if u16::from_be_bytes([pkt[10], pkt[11]]) < PROTOCOL_VERSION {
        return None;
    }
    let len = u16::from_be_bytes([pkt[16], pkt[17]]) as usize;
    if !(2..=SLOTS).contains(&len) || pkt.len() < HEADER_LEN + len {
        return None;
    }
    Some(ArtDmx {
        sequence: pkt[12],
        physical: pkt[13],
        port_address: (u16::from(pkt[15] & 0x7F) << 8) | u16::from(pkt[14]),
        data: &pkt[HEADER_LEN..HEADER_LEN + len],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_translates_universe_to_zero_indexed() {
        let mut enc = ArtDmxEncoder::new();
        let mut data = [0u8; SLOTS];
        data[0] = 10;
        data[511] = 255;
        let u = Universe::new(300).unwrap(); // wire 299 = 0x012B
        let pkt = enc.encode(u, 7, &data).unwrap().to_vec();
        assert_eq!(pkt.len(), MAX_PACKET_LEN);
        assert_eq!(pkt[14], 0x2B, "SubUni");
        assert_eq!(pkt[15], 0x01, "Net");

        let p = parse_art_dmx(&pkt).unwrap();
        assert_eq!(p.port_address, 299);
        assert_eq!(p.universe(), u);
        assert_eq!(p.sequence, 7);
        assert_eq!(p.data, &data[..]);
    }

    #[test]
    fn universe_one_is_wire_zero() {
        let mut enc = ArtDmxEncoder::new();
        let pkt = enc
            .encode(Universe::new(1).unwrap(), 1, &[0; SLOTS])
            .unwrap();
        assert_eq!((pkt[14], pkt[15]), (0, 0));
    }

    #[test]
    fn rejects_out_of_range_universe_and_garbage() {
        let mut enc = ArtDmxEncoder::new();
        assert!(
            enc.encode(Universe::new(40_000).unwrap(), 1, &[0; SLOTS])
                .is_none()
        );
        assert!(parse_art_dmx(b"not art-net").is_none());
        let mut poll = [0u8; HEADER_LEN];
        poll[0..8].copy_from_slice(ID);
        poll[8..10].copy_from_slice(&0x2000u16.to_le_bytes()); // ArtPoll
        assert!(parse_art_dmx(&poll).is_none());
    }
}
