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

// ---------------------------------------------------------------------------
// Discovery: ArtPoll / ArtPollReply
// ---------------------------------------------------------------------------

pub const OP_POLL: u16 = 0x2000;
pub const OP_POLL_REPLY: u16 = 0x2100;
/// Art-Net 4 ArtPoll length (with the targeted-mode and ESTA/OEM fields).
pub const POLL_LEN: usize = 22;
/// Full Art-Net 4 ArtPollReply length.
pub const POLL_REPLY_LEN: usize = 239;
/// Shortest reply we accept (older nodes stop after `SwOut`).
pub const POLL_REPLY_MIN_LEN: usize = 194;
/// PortTypes bit 7: the port outputs DMX received from the Art-Net network.
pub const PORT_TYPE_OUTPUT: u8 = 0x80;
/// ArtPoll flag: send ArtPollReply whenever node conditions change.
const POLL_FLAG_REPLY_ON_CHANGE: u8 = 0x02;

/// Build an ArtPoll (fixed 22 bytes; no allocation).
pub fn encode_art_poll() -> [u8; POLL_LEN] {
    let mut b = [0u8; POLL_LEN];
    b[0..8].copy_from_slice(ID);
    b[8..10].copy_from_slice(&OP_POLL.to_le_bytes());
    b[10..12].copy_from_slice(&PROTOCOL_VERSION.to_be_bytes());
    b[12] = POLL_FLAG_REPLY_ON_CHANGE;
    // DiagPriority, TargetPortAddress{Top,Bottom}, EstaMan, Oem: zero.
    b
}

/// `true` if `pkt` is an ArtPoll (any length ≥ the Art-Net 3 minimum of 14).
pub fn is_art_poll(pkt: &[u8]) -> bool {
    pkt.len() >= 14 && &pkt[0..8] == ID && u16::from_le_bytes([pkt[8], pkt[9]]) == OP_POLL
}

/// A parsed ArtPollReply, borrowing names from the receive buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArtPollReply<'a> {
    pub ip: [u8; 4],
    /// UDP port the node listens on (spec: always 6454; `0` if unset).
    pub port: u16,
    pub net_switch: u8,
    pub sub_switch: u8,
    pub short_name: &'a str,
    pub long_name: &'a str,
    pub num_ports: u8,
    pub port_types: [u8; 4],
    pub sw_out: [u8; 4],
    pub style: u8,
    /// Distinguishes replies from one node with more than four ports.
    pub bind_index: u8,
}

impl ArtPollReply<'_> {
    /// Internal (1-indexed) universes this reply's output ports listen to.
    pub fn output_universes(&self) -> impl Iterator<Item = Universe> + '_ {
        let ports = usize::from(self.num_ports.min(4));
        (0..ports)
            .filter(move |&i| self.port_types[i] & PORT_TYPE_OUTPUT != 0)
            .filter_map(move |i| {
                let pa = (u16::from(self.net_switch & 0x7F) << 8)
                    | (u16::from(self.sub_switch & 0x0F) << 4)
                    | u16::from(self.sw_out[i] & 0x0F);
                Universe::new(pa + 1)
            })
    }
}

fn fixed_str(b: &[u8]) -> &str {
    let end = b.iter().position(|&c| c == 0).unwrap_or(b.len());
    std::str::from_utf8(&b[..end]).unwrap_or("")
}

/// Parse an ArtPollReply. Returns `None` for anything else.
pub fn parse_art_poll_reply(pkt: &[u8]) -> Option<ArtPollReply<'_>> {
    if pkt.len() < POLL_REPLY_MIN_LEN || &pkt[0..8] != ID {
        return None;
    }
    if u16::from_le_bytes([pkt[8], pkt[9]]) != OP_POLL_REPLY {
        return None;
    }
    let mut ip = [0u8; 4];
    ip.copy_from_slice(&pkt[10..14]);
    let mut port_types = [0u8; 4];
    port_types.copy_from_slice(&pkt[174..178]);
    let mut sw_out = [0u8; 4];
    sw_out.copy_from_slice(&pkt[190..194]);
    Some(ArtPollReply {
        ip,
        port: u16::from_le_bytes([pkt[14], pkt[15]]),
        net_switch: pkt[18],
        sub_switch: pkt[19],
        short_name: fixed_str(&pkt[26..44]),
        long_name: fixed_str(&pkt[44..108]),
        num_ports: u16::from_be_bytes([pkt[172], pkt[173]]).min(4) as u8,
        port_types,
        sw_out,
        style: pkt.get(200).copied().unwrap_or(0),
        bind_index: pkt.get(211).copied().unwrap_or(0),
    })
}

/// What a node advertises, for building replies (mock nodes, tests).
#[derive(Debug, Clone, Copy)]
pub struct NodeAdvert<'a> {
    pub ip: [u8; 4],
    pub port: u16,
    pub short_name: &'a str,
    pub long_name: &'a str,
    pub net_switch: u8,
    pub sub_switch: u8,
    /// Low nibble of each output port's Port-Address (≤ 4 ports).
    pub outputs: &'a [u8],
    pub bind_index: u8,
}

/// Encode a full 239-byte ArtPollReply (no allocation).
pub fn encode_art_poll_reply(n: &NodeAdvert<'_>) -> [u8; POLL_REPLY_LEN] {
    let mut b = [0u8; POLL_REPLY_LEN];
    b[0..8].copy_from_slice(ID);
    b[8..10].copy_from_slice(&OP_POLL_REPLY.to_le_bytes());
    b[10..14].copy_from_slice(&n.ip);
    b[14..16].copy_from_slice(&n.port.to_le_bytes());
    b[18] = n.net_switch & 0x7F;
    b[19] = n.sub_switch & 0x0F;
    let copy_name = |dst: &mut [u8], s: &str| {
        let len = s.len().min(dst.len() - 1);
        dst[..len].copy_from_slice(&s.as_bytes()[..len]);
    };
    copy_name(&mut b[26..44], n.short_name);
    copy_name(&mut b[44..108], n.long_name);
    let ports = n.outputs.len().min(4);
    b[172..174].copy_from_slice(&(ports as u16).to_be_bytes());
    for (i, &o) in n.outputs.iter().take(4).enumerate() {
        b[174 + i] = PORT_TYPE_OUTPUT; // DMX512 output port
        b[182 + i] = 0x80; // GoodOutputA: data being transmitted
        b[190 + i] = o & 0x0F;
    }
    b[200] = 0x00; // StNode
    b[211] = n.bind_index;
    b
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

    #[test]
    fn art_poll_layout() {
        let p = encode_art_poll();
        assert!(is_art_poll(&p));
        assert_eq!(&p[8..10], &[0x00, 0x20], "OpCode little-endian");
        assert_eq!(&p[10..12], &[0, 14], "ProtVer big-endian");
        assert_eq!(p[12], 0x02);
        assert!(!is_art_poll(&[0; 14]));
        assert!(parse_art_dmx(&p).is_none());
    }

    #[test]
    fn poll_reply_round_trip_and_universe_mapping() {
        let advert = NodeAdvert {
            ip: [10, 0, 0, 42],
            port: 6454,
            short_name: "WLED-Bar",
            long_name: "WLED pixel bar, stage left",
            net_switch: 1,
            sub_switch: 2,
            outputs: &[0, 5],
            bind_index: 1,
        };
        let pkt = encode_art_poll_reply(&advert);
        let r = parse_art_poll_reply(&pkt).unwrap();
        assert_eq!(r.ip, [10, 0, 0, 42]);
        assert_eq!(r.port, 6454);
        assert_eq!(
            (r.short_name, r.long_name),
            ("WLED-Bar", "WLED pixel bar, stage left")
        );
        assert_eq!(r.bind_index, 1);
        // Port-Address = net<<8 | sub<<4 | swout → 0x120 and 0x125; internal +1.
        let us: Vec<u16> = r.output_universes().map(Universe::get).collect();
        assert_eq!(us, vec![0x121, 0x126]);
        // Round-trips through the ArtDmx translation too.
        assert_eq!(
            Universe::new(0x126).unwrap().artnet_port_address(),
            Some(0x125)
        );
    }

    #[test]
    fn poll_reply_rejects_short_or_foreign_packets_and_skips_input_ports() {
        let pkt = encode_art_poll_reply(&NodeAdvert {
            ip: [127, 0, 0, 1],
            port: 0,
            short_name: "x",
            long_name: "",
            net_switch: 0,
            sub_switch: 0,
            outputs: &[1],
            bind_index: 0,
        });
        assert!(parse_art_poll_reply(&pkt[..POLL_REPLY_MIN_LEN - 1]).is_none());
        assert!(
            parse_art_poll_reply(&pkt[..POLL_REPLY_MIN_LEN]).is_some(),
            "old short replies accepted"
        );
        let mut input_only = pkt;
        input_only[174] = 0x40; // input port, not output
        assert_eq!(
            parse_art_poll_reply(&input_only)
                .unwrap()
                .output_universes()
                .count(),
            0
        );
        let mut poll = pkt;
        poll[8..10].copy_from_slice(&OP_POLL.to_le_bytes());
        assert!(parse_art_poll_reply(&poll).is_none());
    }
}
