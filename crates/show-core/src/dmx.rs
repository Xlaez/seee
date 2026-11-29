//! DMX primitives. Universes are **1-indexed everywhere inside showrunner**;
//! translation to a protocol's wire numbering happens only in [`crate::protocol`].

use std::fmt;
use std::num::NonZeroU16;

use serde::{Deserialize, Serialize};

/// Number of slots (channels) in one DMX512 universe.
pub const SLOTS: usize = 512;

/// A 1-indexed DMX universe number. `0` is unrepresentable by construction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u16", into = "u16")]
pub struct Universe(NonZeroU16);

impl Universe {
    /// Highest universe addressable by Art-Net 4 (15-bit Port-Address `0..=32767`, shifted by one).
    pub const ARTNET_MAX: u16 = 32_768;
    /// Highest universe allowed by ANSI E1.31 (sACN).
    pub const SACN_MAX: u16 = 63_999;

    pub const fn new(n: u16) -> Option<Self> {
        match NonZeroU16::new(n) {
            Some(n) => Some(Self(n)),
            None => None,
        }
    }

    /// The 1-indexed universe number.
    pub const fn get(self) -> u16 {
        self.0.get()
    }

    /// Art-Net 4 wire Port-Address (0-indexed, 15 bits). `None` if out of Art-Net range.
    pub const fn artnet_port_address(self) -> Option<u16> {
        let n = self.0.get();
        if n <= Self::ARTNET_MAX {
            Some(n - 1)
        } else {
            None
        }
    }

    /// sACN wire universe. E1.31 is natively 1-indexed, so this is the identity
    /// (`None` above the E1.31 maximum).
    pub const fn sacn_universe(self) -> Option<u16> {
        let n = self.0.get();
        if n <= Self::SACN_MAX { Some(n) } else { None }
    }
}

impl TryFrom<u16> for Universe {
    type Error = &'static str;
    fn try_from(n: u16) -> Result<Self, Self::Error> {
        Self::new(n).ok_or("DMX universes are 1-indexed; 0 is not a valid universe")
    }
}

impl From<Universe> for u16 {
    fn from(u: Universe) -> u16 {
        u.get()
    }
}

impl fmt::Display for Universe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "U{}", self.get())
    }
}

/// One universe worth of output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniverseFrame {
    pub universe: Universe,
    pub data: [u8; SLOTS],
}

/// A full lighting frame produced by the core and consumed by the lighting pacer.
///
/// The universe list is laid out once per show snapshot ([`DmxFrame::set_layout`]);
/// steady-state ticks only overwrite the fixed-size `data` arrays, so producing
/// and consuming a frame never allocates.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DmxFrame {
    /// Generation of the snapshot whose layout this frame follows.
    pub layout_generation: u64,
    pub universes: Vec<UniverseFrame>,
}

impl DmxFrame {
    pub fn with_layout(generation: u64, universes: &[Universe]) -> Self {
        let mut f = Self::default();
        f.set_layout(generation, universes);
        f
    }

    /// Re-lay out the frame for a new snapshot. May allocate; only called at
    /// snapshot-install boundaries, never in steady state.
    pub fn set_layout(&mut self, generation: u64, universes: &[Universe]) {
        self.layout_generation = generation;
        self.universes.clear();
        self.universes
            .extend(universes.iter().map(|&universe| UniverseFrame {
                universe,
                data: [0; SLOTS],
            }));
    }

    /// Copy `src` into `self`, reusing this frame's allocation. Allocates only
    /// if the universe layout differs (i.e. after a snapshot install).
    pub fn copy_from(&mut self, src: &DmxFrame) {
        if self.layout_generation != src.layout_generation
            || self.universes.len() != src.universes.len()
        {
            self.layout_generation = src.layout_generation;
            self.universes.clone_from(&src.universes);
            return;
        }
        for (dst, s) in self.universes.iter_mut().zip(&src.universes) {
            dst.universe = s.universe;
            dst.data = s.data;
        }
    }

    /// Look up a universe's data (test/telemetry helper; linear scan).
    pub fn get(&self, universe: Universe) -> Option<&[u8; SLOTS]> {
        self.universes
            .iter()
            .find(|u| u.universe == universe)
            .map(|u| &u.data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_is_not_a_universe() {
        assert!(Universe::new(0).is_none());
        assert!(Universe::try_from(0u16).is_err());
    }

    #[test]
    fn artnet_translation_is_minus_one() {
        assert_eq!(Universe::new(1).unwrap().artnet_port_address(), Some(0));
        assert_eq!(Universe::new(300).unwrap().artnet_port_address(), Some(299));
        assert_eq!(
            Universe::new(32_768).unwrap().artnet_port_address(),
            Some(32_767)
        );
        assert_eq!(Universe::new(32_769).unwrap().artnet_port_address(), None);
    }

    #[test]
    fn sacn_is_identity() {
        assert_eq!(Universe::new(1).unwrap().sacn_universe(), Some(1));
        assert_eq!(Universe::new(63_999).unwrap().sacn_universe(), Some(63_999));
        assert_eq!(Universe::new(64_000).unwrap().sacn_universe(), None);
    }
}
