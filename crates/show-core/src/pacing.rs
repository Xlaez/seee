//! Hard rate cap for lighting output.
//!
//! The guarantee is per-interval: two consecutive fires are **never** closer
//! than `1 / hz`. A late wake-up is never "caught up" with a burst; the
//! schedule simply restarts from the late fire. The observable rate is
//! therefore `<= hz` over every window, at the cost of drifting slightly
//! below `hz` when the OS oversleeps.

use std::time::Duration;

use crate::config::MAX_LIGHTING_HZ;

#[derive(Debug, Clone, Copy)]
pub struct Pacer {
    period: Duration,
    last_fire: Option<Duration>,
}

impl Pacer {
    /// `hz` is clamped into `1..=44`.
    pub fn new(hz: u32) -> Self {
        let hz = hz.clamp(1, MAX_LIGHTING_HZ);
        Self {
            // Round the period *up* so rounding can never push us above `hz`.
            period: Duration::from_nanos(1_000_000_000u64.div_ceil(u64::from(hz))),
            last_fire: None,
        }
    }

    pub fn period(&self) -> Duration {
        self.period
    }

    /// Earliest time the next fire is allowed.
    pub fn next_due(&self, now: Duration) -> Duration {
        self.last_fire.map_or(now, |l| (l + self.period).max(now))
    }

    /// Fire if allowed at `now`; returns whether the caller should send.
    pub fn try_fire(&mut self, now: Duration) -> bool {
        if self.last_fire.is_some_and(|l| now < l + self.period) {
            return false;
        }
        self.last_fire = Some(now);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: fn(u64) -> Duration = Duration::from_millis;

    #[test]
    fn caps_at_44hz_even_if_asked_for_more() {
        let p = Pacer::new(1000);
        assert!(p.period() >= Duration::from_secs_f64(1.0 / 44.0));
    }

    #[test]
    fn refuses_early_fires() {
        let mut p = Pacer::new(44);
        assert!(p.try_fire(MS(0)));
        assert!(!p.try_fire(MS(10)));
        assert!(!p.try_fire(MS(22)));
        assert!(p.try_fire(p.next_due(MS(22))));
    }

    #[test]
    fn late_wakeup_never_bursts() {
        let mut p = Pacer::new(44);
        assert!(p.try_fire(MS(0)));
        // Thread stalled for 200 ms: exactly one fire, then normal spacing.
        assert!(p.try_fire(MS(200)));
        assert!(!p.try_fire(MS(201)));
        assert_eq!(p.next_due(MS(201)), MS(200) + p.period());
    }

    #[test]
    fn any_one_second_window_holds_at_most_45_fires() {
        // Simulate a scheduler that oversleeps by a varying amount.
        let mut p = Pacer::new(44);
        let mut now = Duration::ZERO;
        let mut fires = Vec::new();
        for i in 0..2000u64 {
            now = p.next_due(now) + Duration::from_micros((i * 7919) % 900);
            assert!(p.try_fire(now));
            fires.push(now);
        }
        for w in fires.windows(2) {
            assert!(w[1] - w[0] >= p.period());
        }
        let mut j = 0;
        for i in 0..fires.len() {
            while fires[j] + Duration::from_secs(1) <= fires[i] {
                j += 1;
            }
            assert!(i - j < 45, "{} fires inside one second", i - j + 1);
        }
    }
}
