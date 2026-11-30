//! Raw MIDI 1.0 byte-stream parsing and sensor mapping.
//!
//! [`MidiParser`] is a byte-at-a-time state machine (no allocation). It
//! handles running status, real-time bytes interleaved anywhere (even
//! mid-message), SysEx, and system-common messages that cancel running
//! status. Truncated messages and orphan data bytes are counted in
//! [`MidiParser::malformed`] and skipped.
//!
//! Nodes map with `address = "cc:<channel>:<controller>"` or
//! `"note:<channel>:<note>"`, channels 1-16 as musicians number them.
//! Values normalize as `0..=127 → 0.0..=1.0`, and Note Off reads as `0.0`.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MidiMessage {
    NoteOn {
        channel: u8,
        note: u8,
        velocity: u8,
    },
    NoteOff {
        channel: u8,
        note: u8,
        velocity: u8,
    },
    ControlChange {
        channel: u8,
        controller: u8,
        value: u8,
    },
}

/// What a node listens to. `channel` is 0-based internally.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MidiKey {
    Cc { channel: u8, controller: u8 },
    Note { channel: u8, note: u8 },
}

impl MidiKey {
    /// Parse `cc:<1-16>:<0-127>` or `note:<1-16>:<0-127>`.
    pub fn parse(s: &str) -> Result<Self, String> {
        let mut it = s.split(':');
        let (kind, ch, num) = match (it.next(), it.next(), it.next(), it.next()) {
            (Some(k), Some(c), Some(n), None) => (k, c, n),
            _ => {
                return Err(format!(
                    "`{s}` must look like `cc:<channel>:<number>` or `note:<channel>:<number>`"
                ));
            }
        };
        let channel: u8 = ch
            .trim()
            .parse()
            .ok()
            .filter(|c| (1..=16).contains(c))
            .ok_or_else(|| format!("`{s}`: channel must be 1..=16"))?;
        let number: u8 = num
            .trim()
            .parse()
            .ok()
            .filter(|n| *n <= 127)
            .ok_or_else(|| format!("`{s}`: number must be 0..=127"))?;
        match kind.trim().to_ascii_lowercase().as_str() {
            "cc" => Ok(Self::Cc {
                channel: channel - 1,
                controller: number,
            }),
            "note" => Ok(Self::Note {
                channel: channel - 1,
                note: number,
            }),
            _ => Err(format!("`{s}`: kind must be `cc` or `note`")),
        }
    }
}

impl fmt::Display for MidiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cc {
                channel,
                controller,
            } => write!(f, "cc:{}:{controller}", channel + 1),
            Self::Note { channel, note } => write!(f, "note:{}:{note}", channel + 1),
        }
    }
}

impl MidiMessage {
    /// The mapping key and normalized value (`0.0..=1.0`) of a message.
    pub fn to_sensor(self) -> (MidiKey, f32) {
        let n = |v: u8| f32::from(v) / 127.0;
        match self {
            Self::ControlChange {
                channel,
                controller,
                value,
            } => (
                MidiKey::Cc {
                    channel,
                    controller,
                },
                n(value),
            ),
            Self::NoteOn {
                channel,
                note,
                velocity,
            } => (MidiKey::Note { channel, note }, n(velocity)),
            Self::NoteOff { channel, note, .. } => (MidiKey::Note { channel, note }, 0.0),
        }
    }
}

/// Byte-at-a-time MIDI parser.
#[derive(Debug, Clone, Default)]
pub struct MidiParser {
    /// Running status (a channel voice status byte), if any.
    status: Option<u8>,
    data: [u8; 2],
    len: usize,
    in_sysex: bool,
    /// Data bytes of a system-common message still to swallow.
    skip: u8,
    /// Orphan data bytes and truncated messages seen so far.
    pub malformed: u64,
}

fn data_len(status: u8) -> usize {
    match status & 0xF0 {
        0xC0 | 0xD0 => 1,
        _ => 2,
    }
}

impl MidiParser {
    pub const fn new() -> Self {
        Self {
            status: None,
            data: [0; 2],
            len: 0,
            in_sysex: false,
            skip: 0,
            malformed: 0,
        }
    }

    /// Feed one byte; returns a message when one completes.
    pub fn push(&mut self, b: u8) -> Option<MidiMessage> {
        if b >= 0xF8 {
            return None; // real-time: transparent, may appear anywhere
        }
        if b >= 0x80 {
            if self.len > 0 {
                self.malformed += 1; // previous message was cut short
            }
            self.len = 0;
            self.skip = 0;
            self.in_sysex = b == 0xF0;
            self.status = match b {
                0x80..=0xEF => Some(b),
                _ => {
                    // System common cancels running status; F1/F3 take 1
                    // data byte, F2 takes 2, the rest none.
                    self.skip = match b {
                        0xF1 | 0xF3 => 1,
                        0xF2 => 2,
                        _ => 0,
                    };
                    None
                }
            };
            return None;
        }
        // Data byte.
        if self.in_sysex {
            return None;
        }
        if self.skip > 0 {
            self.skip -= 1;
            return None;
        }
        let Some(status) = self.status else {
            self.malformed += 1; // orphan data byte
            return None;
        };
        self.data[self.len] = b;
        self.len += 1;
        if self.len < data_len(status) {
            return None;
        }
        self.len = 0; // keep `status` for running status
        let channel = status & 0x0F;
        let [d1, d2] = self.data;
        match status & 0xF0 {
            0x90 if d2 > 0 => Some(MidiMessage::NoteOn {
                channel,
                note: d1,
                velocity: d2,
            }),
            0x90 | 0x80 => Some(MidiMessage::NoteOff {
                channel,
                note: d1,
                velocity: d2,
            }),
            0xB0 => Some(MidiMessage::ControlChange {
                channel,
                controller: d1,
                value: d2,
            }),
            _ => None, // aftertouch, program change, pitch bend: parsed, not mapped
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use MidiMessage::*;

    fn feed(p: &mut MidiParser, bytes: &[u8]) -> Vec<MidiMessage> {
        bytes.iter().filter_map(|&b| p.push(b)).collect()
    }

    #[test]
    fn cc_and_notes() {
        let mut p = MidiParser::new();
        assert_eq!(
            feed(&mut p, &[0xB0, 74, 127, 0x99, 36, 100, 0x89, 36, 64]),
            vec![
                ControlChange {
                    channel: 0,
                    controller: 74,
                    value: 127
                },
                NoteOn {
                    channel: 9,
                    note: 36,
                    velocity: 100
                },
                NoteOff {
                    channel: 9,
                    note: 36,
                    velocity: 64
                },
            ]
        );
        assert_eq!(p.malformed, 0);
    }

    #[test]
    fn running_status_and_note_on_velocity_zero() {
        let mut p = MidiParser::new();
        let got = feed(&mut p, &[0xB2, 1, 10, 1, 20, 2, 30, 0x93, 60, 90, 60, 0]);
        assert_eq!(
            got,
            vec![
                ControlChange {
                    channel: 2,
                    controller: 1,
                    value: 10
                },
                ControlChange {
                    channel: 2,
                    controller: 1,
                    value: 20
                },
                ControlChange {
                    channel: 2,
                    controller: 2,
                    value: 30
                },
                NoteOn {
                    channel: 3,
                    note: 60,
                    velocity: 90
                },
                NoteOff {
                    channel: 3,
                    note: 60,
                    velocity: 0
                },
            ]
        );
    }

    #[test]
    fn realtime_is_transparent_even_mid_message() {
        let mut p = MidiParser::new();
        let got = feed(&mut p, &[0xF8, 0xB0, 0xF8, 7, 0xFE, 100, 0xFA]);
        assert_eq!(
            got,
            vec![ControlChange {
                channel: 0,
                controller: 7,
                value: 100
            }]
        );
        assert_eq!(p.malformed, 0);
    }

    #[test]
    fn sysex_and_system_common_are_skipped_and_cancel_running_status() {
        let mut p = MidiParser::new();
        let mut got = feed(&mut p, &[0xB0, 7, 1, 0xF0, 0x7E, 0x01, 0x06, 0xF7]);
        // Running status cancelled by SysEx: these are orphan data bytes.
        got.extend(feed(&mut p, &[7, 2]));
        assert_eq!(p.malformed, 2);
        // Song position (F2 + 2 data bytes) swallowed, then a fresh CC.
        got.extend(feed(&mut p, &[0xF2, 0x10, 0x20, 0xB1, 9, 9]));
        assert_eq!(
            got,
            vec![
                ControlChange {
                    channel: 0,
                    controller: 7,
                    value: 1
                },
                ControlChange {
                    channel: 1,
                    controller: 9,
                    value: 9
                },
            ]
        );
        assert_eq!(p.malformed, 2);
    }

    #[test]
    fn truncated_messages_and_orphans_are_counted() {
        let mut p = MidiParser::new();
        let got = feed(&mut p, &[5, 6, 0xB0, 74, 0x90, 60, 127]);
        assert_eq!(
            got,
            vec![NoteOn {
                channel: 0,
                note: 60,
                velocity: 127
            }]
        );
        assert_eq!(p.malformed, 3, "two orphans + one truncated CC");
    }

    #[test]
    fn unmapped_kinds_parse_without_emitting() {
        let mut p = MidiParser::new();
        // Program change (1 data byte), pitch bend (2), channel pressure (1).
        assert!(feed(&mut p, &[0xC0, 5, 0xE0, 0, 64, 0xD0, 30]).is_empty());
        assert_eq!(p.malformed, 0);
    }

    #[test]
    fn keys_parse_and_normalize() {
        assert_eq!(
            MidiKey::parse("cc:1:74").unwrap(),
            MidiKey::Cc {
                channel: 0,
                controller: 74
            }
        );
        assert_eq!(
            MidiKey::parse("NOTE:10:36").unwrap(),
            MidiKey::Note {
                channel: 9,
                note: 36
            }
        );
        assert_eq!(
            MidiKey::parse("note:10:36").unwrap().to_string(),
            "note:10:36"
        );
        for bad in [
            "cc:0:1", "cc:17:1", "cc:1:128", "pb:1:1", "cc:1", "cc:1:2:3",
        ] {
            assert!(MidiKey::parse(bad).is_err(), "{bad}");
        }
        let (k, v) = ControlChange {
            channel: 0,
            controller: 74,
            value: 127,
        }
        .to_sensor();
        assert_eq!(
            (k, v),
            (
                MidiKey::Cc {
                    channel: 0,
                    controller: 74
                },
                1.0
            )
        );
        assert_eq!(
            NoteOff {
                channel: 9,
                note: 36,
                velocity: 99
            }
            .to_sensor()
            .1,
            0.0
        );
        assert!(
            (NoteOn {
                channel: 9,
                note: 36,
                velocity: 64
            }
            .to_sensor()
            .1 - 0.50394)
                .abs()
                < 1e-4
        );
    }
}
