//! Fixed-rate loop timing.
//!
//! The loop sleeps until an *absolute* deadline (`next += period`) rather than
//! sleeping a fixed amount after the work. Sleeping `period` after each tick
//! would add the work time to every cycle, and the rate would drift slow.

use std::time::{Duration, Instant};

use hdrhistogram::Histogram;

#[derive(Debug, Default, Clone, Copy)]
pub struct RateStats {
    pub ticks: u64,
    /// Ticks where the work ran past the next deadline.
    pub misses: u64,
    /// Ticks skipped to catch up after falling far behind.
    pub skipped: u64,
    /// Worst wake-up lateness seen.
    pub max_late: Duration,
    /// Lateness of the most recent wake-up. Sent to the ground every tick.
    pub last_late: Duration,
    total_late: Duration,
}

impl RateStats {
    pub fn mean_late(&self) -> Duration {
        if self.ticks == 0 {
            Duration::ZERO
        } else {
            self.total_late / self.ticks as u32
        }
    }
}

pub struct RateLoop {
    period: Duration,
    next: Instant,
    stats: RateStats,
    /// Every wake-up's lateness in microseconds, for percentiles. An HDR
    /// histogram has fixed-size buckets with bounded relative error (here 3
    /// significant digits), so recording never allocates and memory doesn't
    /// grow with the number of ticks.
    /// `None` only if the histogram couldn't be created, which can't happen
    /// with the constant bounds used below; percentiles then read as zero.
    late_us: Option<Histogram<u64>>,
}

impl RateLoop {
    pub fn new(hz: u32) -> Self {
        let period = Duration::from_secs(1) / hz;
        Self {
            period,
            next: Instant::now() + period,
            stats: RateStats::default(),
            // 1 us to 60 s, 3 significant digits.
            late_us: Histogram::new_with_bounds(1, 60_000_000, 3).ok(),
        }
    }

    pub fn period(&self) -> Duration {
        self.period
    }

    /// Changes the rate (a SET_RATE command). Keeps the stats; the next
    /// deadline is one new period from now.
    pub fn set_rate(&mut self, hz: u32) {
        self.period = Duration::from_secs(1) / hz.max(1);
        self.next = Instant::now() + self.period;
    }

    pub fn stats(&self) -> RateStats {
        self.stats
    }

    /// Wake-up lateness at quantile `q` (0.5 = median, 0.99 = p99).
    pub fn late_quantile(&self, q: f64) -> Duration {
        Duration::from_micros(self.late_us.as_ref().map_or(0, |h| h.value_at_quantile(q)))
    }

    /// Sleeps until the next deadline, records how late we woke, and moves
    /// the deadline forward one period.
    pub fn wait(&mut self) {
        let now = Instant::now();
        if now < self.next {
            std::thread::sleep(self.next - now);
        } else {
            self.stats.misses += 1;
        }
        let late = Instant::now().saturating_duration_since(self.next);
        self.stats.ticks += 1;
        self.stats.total_late += late;
        self.stats.max_late = self.stats.max_late.max(late);
        self.stats.last_late = late;
        let us = u64::try_from(late.as_micros()).unwrap_or(u64::MAX);
        if let Some(h) = self.late_us.as_mut() {
            h.saturating_record(us);
        }

        self.next += self.period;
        // If we're more than a full period behind (machine stalled, debugger
        // paused us), skip the missed ticks instead of bursting to catch up.
        let now = Instant::now();
        if now > self.next + self.period {
            let behind = now - self.next;
            let skip = (behind.as_nanos() / self.period.as_nanos()) as u32;
            self.stats.skipped += u64::from(skip);
            self.next += self.period * skip;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn holds_rate_over_many_ticks() {
        let mut r = RateLoop::new(200);
        let start = Instant::now();
        for _ in 0..100 {
            r.wait();
        }
        let elapsed = start.elapsed();
        // 100 ticks at 200 Hz = 500 ms. Allow slack for a busy CI machine.
        assert!(elapsed >= Duration::from_millis(495), "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(700), "{elapsed:?}");
    }

    #[test]
    fn skips_instead_of_bursting_after_a_stall() {
        let mut r = RateLoop::new(100);
        r.wait();
        std::thread::sleep(Duration::from_millis(100)); // ~10 periods
        r.wait();
        assert!(r.stats().skipped >= 7, "{:?}", r.stats());
        assert_eq!(r.stats().misses, 1);
    }
}
