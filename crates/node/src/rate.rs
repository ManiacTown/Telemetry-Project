use std::time::{Duration, Instant};

#[derive(Debug, Default, Clone, Copy)]
pub struct RateStats {
    pub ticks: u64,
    /// Ticks where the work ran past the next deadline.
    pub misses: u64,
    /// Ticks skipped to catch up after falling far behind.
    pub skipped: u64,
    /// Worst wake-up lateness seen.
    pub max_late: Duration,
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
}

impl RateLoop {
    pub fn new(hz: u32) -> Self {
        let period = Duration::from_secs(1) / hz;
        Self {
            period,
            next: Instant::now() + period,
            stats: RateStats::default(),
        }
    }

    pub fn period(&self) -> Duration {
        self.period
    }

    pub fn set_rate(&mut self, hz: u32) {
        self.period = Duration::from_secs(1) / hz.max(1);
        self.next = Instant::now() + self.period;
    }

    pub fn stats(&self) -> RateStats {
        self.stats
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
