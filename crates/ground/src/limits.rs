use core::fmt;

use proto::channel;

/// Alarm level of one channel. Ordered by how far from normal it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    RedLow,
    YellowLow,
    Normal,
    YellowHigh,
    RedHigh,
    /// The value is NaN or infinite. Comparisons with NaN are always false,
    /// so without this state a NaN would silently never alarm.
    Invalid,
}

impl Level {
    /// Signed severity: negative below normal, positive above. Hysteresis is
    /// then just min/max on these numbers.
    fn severity(self) -> i8 {
        match self {
            Level::RedLow => -2,
            Level::YellowLow => -1,
            Level::Normal | Level::Invalid => 0,
            Level::YellowHigh => 1,
            Level::RedHigh => 2,
        }
    }

    fn from_severity(s: i8) -> Self {
        match s {
            i8::MIN..=-2 => Level::RedLow,
            -1 => Level::YellowLow,
            0 => Level::Normal,
            1 => Level::YellowHigh,
            2..=i8::MAX => Level::RedHigh,
        }
    }

    pub fn is_alarm(self) -> bool {
        self != Level::Normal
    }
}

impl fmt::Display for Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Level::RedLow => "RED LOW",
            Level::YellowLow => "YELLOW LOW",
            Level::Normal => "NORMAL",
            Level::YellowHigh => "YELLOW HIGH",
            Level::RedHigh => "RED HIGH",
            Level::Invalid => "INVALID",
        })
    }
}

/// Limits for one channel. A side with no limit uses an infinity, which no
/// finite value can cross, so the checks need no special cases.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limits {
    pub channel: u16,
    pub red_low: f32,
    pub yellow_low: f32,
    pub yellow_high: f32,
    pub red_high: f32,
    /// How far back past a limit the value must come before the level drops.
    /// Pick it well above the sensor noise, or the alarm still flaps.
    pub margin: f32,
}

impl Limits {
    /// Limits are hand-written tables; this catches a typo such as yellow
    /// above red, or a margin wide enough to make the bands overlap.
    pub fn is_valid(&self) -> bool {
        let ordered = self.red_low <= self.yellow_low
            && self.yellow_low < self.yellow_high
            && self.yellow_high <= self.red_high;
        // Infinite limits make the width infinite, which is fine.
        let width = self.yellow_high - self.yellow_low;
        ordered && self.margin >= 0.0 && self.margin < width / 2.0
    }

    /// Severity zone of `v`, with every limit moved `relax` toward normal.
    /// `relax = 0` gives the entry zone; `relax = margin` gives the zone the
    /// value would still hold an existing alarm in.
    fn zone(&self, v: f32, relax: f32) -> i8 {
        if v > self.red_high - relax {
            2
        } else if v > self.yellow_high - relax {
            1
        } else if v < self.red_low + relax {
            -2
        } else if v < self.yellow_low + relax {
            -1
        } else {
            0
        }
    }

    /// The level after seeing `v`, given the current level.
    pub fn next_level(&self, current: Level, v: f32) -> Level {
        if !v.is_finite() {
            return Level::Invalid;
        }
        let enter = self.zone(v, 0.0);
        let hold = self.zone(v, self.margin);
        let c = current.severity();
        let next = if c > 0 {
            // Already high. Never drop below what the value currently earns
            // (`enter`), never rise above `current` without earning it, and in
            // between keep whatever the margin-relaxed limits still allow.
            enter.max(c.min(hold))
        } else if c < 0 {
            enter.min(c.max(hold))
        } else {
            enter
        };
        Level::from_severity(next)
    }
}

/// One channel's alarm state.
#[derive(Debug, Clone)]
pub struct LimitMonitor {
    pub limits: Limits,
    pub level: Level,
}

impl LimitMonitor {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            level: Level::Normal,
        }
    }

    /// Feeds one reading. Returns `(from, to)` when the level changes.
    pub fn check(&mut self, v: f32) -> Option<(Level, Level)> {
        let next = self.limits.next_level(self.level, v);
        let from = self.level;
        self.level = next;
        (next != from).then_some((from, next))
    }
}

/// Default limits for the simulated vehicle. Chosen against the simulator so a
/// normal flight never alarms:
///
/// - Temperature peaks near 32 C at burnout. Yellow at 45, red at 60. The
///   margin (1 C) is 10x the sensor noise (sigma 0.1 C).
/// - The battery starts at 16.8 V and drains 2 mV/s, so it only reaches the
///   yellow limit after about 23 minutes. Margin 0.1 V = 10x noise.
pub const DEFAULT_LIMITS: &[Limits] = &[
    Limits {
        channel: channel::TEMPERATURE_C,
        red_low: f32::NEG_INFINITY,
        yellow_low: f32::NEG_INFINITY,
        yellow_high: 45.0,
        red_high: 60.0,
        margin: 1.0,
    },
    Limits {
        channel: channel::BATTERY_V,
        red_low: 13.2,
        yellow_low: 14.0,
        yellow_high: f32::INFINITY,
        red_high: f32::INFINITY,
        margin: 0.1,
    },
];

#[cfg(test)]
mod tests {
    use super::*;

    fn temp() -> LimitMonitor {
        LimitMonitor::new(DEFAULT_LIMITS[0])
    }

    fn battery() -> LimitMonitor {
        LimitMonitor::new(DEFAULT_LIMITS[1])
    }

    #[test]
    fn default_limits_are_valid() {
        for l in DEFAULT_LIMITS {
            assert!(l.is_valid(), "{l:?}");
        }
    }

    #[test]
    fn bad_limits_are_rejected() {
        let good = DEFAULT_LIMITS[0];
        let yellow_above_red = Limits {
            yellow_high: 70.0,
            ..good
        };
        let huge_margin = Limits {
            yellow_low: 40.0,
            margin: 3.0,
            ..good
        };
        let nan_margin = Limits {
            margin: f32::NAN,
            ..good
        };
        assert!(!yellow_above_red.is_valid());
        assert!(!huge_margin.is_valid());
        assert!(!nan_margin.is_valid());
    }

    #[test]
    fn enters_at_the_limit_and_leaves_only_past_the_margin() {
        let mut m = temp();
        assert_eq!(m.check(45.0), None, "at the line is not over it");
        assert_eq!(m.check(45.1), Some((Level::Normal, Level::YellowHigh)));
        assert_eq!(m.check(44.5), None, "inside the margin: still yellow");
        assert_eq!(m.check(44.01), None);
        assert_eq!(m.check(44.0), Some((Level::YellowHigh, Level::Normal)));
    }

    #[test]
    fn value_hovering_at_the_line_raises_once() {
        let mut m = temp();
        let mut changes = 0;
        // +-0.4 C of noise around the limit, for 1,000 samples.
        for i in 0..1000 {
            let noise = if i % 2 == 0 { 0.4 } else { -0.4 };
            if m.check(45.0 + noise).is_some() {
                changes += 1;
            }
        }
        assert_eq!(changes, 1);
        assert_eq!(m.level, Level::YellowHigh);
    }

    #[test]
    fn forced_overheat_raises_exactly_one_alarm_that_escalates() {
        // The node's overheat fault: +1.08 C/s at 100 Hz, with noise. The
        // alarm is raised once (yellow), escalated once (red), never cleared
        // and never re-raised.
        let mut m = temp();
        let mut changes = Vec::new();
        for i in 0..6000 {
            let t = i as f32 * 0.01;
            let noise = 0.3 * ((i * 7919) % 13) as f32 / 13.0 - 0.15;
            if let Some(c) = m.check(22.0 + 1.08 * t + noise) {
                changes.push(c);
            }
        }
        assert_eq!(
            changes,
            vec![
                (Level::Normal, Level::YellowHigh),
                (Level::YellowHigh, Level::RedHigh),
            ]
        );
    }

    #[test]
    fn red_steps_down_through_yellow() {
        let mut m = temp();
        m.check(61.0);
        assert_eq!(m.level, Level::RedHigh);
        assert_eq!(m.check(59.5), None, "within red margin");
        assert_eq!(m.check(58.0), Some((Level::RedHigh, Level::YellowHigh)));
        assert_eq!(m.check(30.0), Some((Level::YellowHigh, Level::Normal)));
    }

    #[test]
    fn a_jump_skips_straight_to_red_and_back() {
        let mut m = temp();
        assert_eq!(m.check(80.0), Some((Level::Normal, Level::RedHigh)));
        assert_eq!(m.check(20.0), Some((Level::RedHigh, Level::Normal)));
    }

    #[test]
    fn low_side_mirrors_high_side() {
        let mut m = battery();
        assert_eq!(m.check(13.95), Some((Level::Normal, Level::YellowLow)));
        assert_eq!(m.check(14.05), None, "inside the margin");
        assert_eq!(m.check(13.1), Some((Level::YellowLow, Level::RedLow)));
        assert_eq!(m.check(14.2), Some((Level::RedLow, Level::Normal)));
    }

    #[test]
    fn nan_and_infinity_are_invalid_not_silent() {
        let mut m = temp();
        assert_eq!(m.check(f32::NAN), Some((Level::Normal, Level::Invalid)));
        assert_eq!(m.check(f32::INFINITY), None);
        assert_eq!(m.check(30.0), Some((Level::Invalid, Level::Normal)));
    }
}
