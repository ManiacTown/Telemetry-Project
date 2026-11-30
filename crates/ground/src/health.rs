use core::fmt;
use std::time::{Duration, Instant};

use proto::SeqStats;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Health {
    Nominal,
    Degraded,
    Stale,
    Lost,
}

impl fmt::Display for Health {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Health::Nominal => "NOMINAL",
            Health::Degraded => "DEGRADED",
            Health::Stale => "STALE",
            Health::Lost => "LOST",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HealthConfig {
    /// No fresh telemetry for this long: STALE.
    pub stale_after: Duration,
    /// No heartbeat (or anything else) for this long: LOST. Three missed
    /// 1 Hz heartbeats.
    pub lost_after: Duration,
    /// Loss and jitter are judged over windows of this length.
    pub window: Duration,
    /// Loss ratio that makes a window DEGRADED...
    pub loss_enter: f64,
    /// ...and the ratio a window must fall below to become NOMINAL again.
    pub loss_exit: f64,
    /// A node wake-up later than this counts as late. Default: one full
    /// period at 100 Hz, i.e. the node missed a tick.
    pub max_late_us: f32,
    /// Share of late wake-ups that makes a window DEGRADED...
    pub late_enter: f64,
    /// ...and the share a window must fall below to become NOMINAL again.
    ///
    /// These are per-platform settings. A desktop OS isn't real-time: on
    /// Windows, healthy nodes measured ~0.8 ms late on average, but about 1%
    /// of wake-ups were more than 5 ms late, in machine-wide bursts. With a
    /// 5 ms / 1% rule every node flickered DEGRADED. The defaults (10 ms / 5%)
    /// ignore those bursts but still catch a node that is really overloaded;
    /// on an RTOS you would tighten them.
    pub late_exit: f64,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            stale_after: Duration::from_millis(500),
            lost_after: Duration::from_secs(3),
            window: Duration::from_secs(5),
            loss_enter: 0.01,
            loss_exit: 0.005,
            max_late_us: 10_000.0,
            late_enter: 0.05,
            late_exit: 0.025,
        }
    }
}

/// A window needs at least this many expected packets to judge loss. With
/// fewer (a node sending only 1 Hz heartbeats), one lost packet would read as
/// 20% loss; the window simply stays open until enough have been expected.
const MIN_WINDOW_PACKETS: u64 = 20;

/// Hysteresis on a rate: reaching `enter` sets the latch, and only falling
/// below `exit` clears it. In between, the latch keeps its current value.
fn latch(on: bool, rate: f64, enter: f64, exit: f64) -> bool {
    rate >= if on { exit } else { enter }
}

#[derive(Debug, Clone)]
pub struct HealthMonitor {
    cfg: HealthConfig,
    state: Health,
    last_telemetry: Instant,
    last_alive: Instant,
    degraded: bool,
    lossy: bool,
    jittery: bool,
    // Current window: when it started, the sequence counters at that point,
    // and how many of the node's reported wake-ups were late.
    window_start: Instant,
    base_expected: u64,
    base_received: u64,
    window_wakeups: u64,
    window_late_wakeups: u64,
}

impl HealthMonitor {
    /// A node starts NOMINAL: we only create a monitor when its first valid
    /// packet arrives.
    pub fn new(cfg: HealthConfig, now: Instant) -> Self {
        Self {
            cfg,
            state: Health::Nominal,
            last_telemetry: now,
            last_alive: now,
            degraded: false,
            lossy: false,
            jittery: false,
            window_start: now,
            base_expected: 0,
            base_received: 0,
            window_wakeups: 0,
            window_late_wakeups: 0,
        }
    }

    pub fn state(&self) -> Health {
        self.state
    }

    /// A fresh (new, in-order) telemetry packet arrived.
    pub fn on_telemetry(&mut self, now: Instant, late_us: Option<f32>) {
        self.last_telemetry = now;
        self.last_alive = now;
        if let Some(l) = late_us {
            self.window_wakeups += 1;
            // A NaN reading compares false, so it counts as on time: one bad
            // value can't make the node look degraded.
            if l > self.cfg.max_late_us {
                self.window_late_wakeups += 1;
            }
        }
    }

    /// A fresh heartbeat arrived.
    pub fn on_heartbeat(&mut self, now: Instant) {
        self.last_alive = now;
    }

    /// The node restarted: its sequence counters start again from zero, so
    /// the loss window must too. The DEGRADED latch is kept on purpose: a
    /// restart says nothing about whether the link got better.
    pub fn on_new_session(&mut self, now: Instant) {
        self.window_start = now;
        self.base_expected = 0;
        self.base_received = 0;
        self.window_wakeups = 0;
        self.window_late_wakeups = 0;
    }

    /// Re-evaluates the state. Returns `(from, to)` if it changed.
    pub fn update(&mut self, now: Instant, stats: SeqStats) -> Option<(Health, Health)> {
        self.close_window_if_due(now, stats);

        // saturating_duration_since: never panics, even if a caller passes a
        // `now` older than a stored time.
        let silent = now.saturating_duration_since(self.last_alive);
        let no_telemetry = now.saturating_duration_since(self.last_telemetry);
        let next = if silent >= self.cfg.lost_after {
            Health::Lost
        } else if no_telemetry >= self.cfg.stale_after {
            Health::Stale
        } else if self.degraded {
            Health::Degraded
        } else {
            Health::Nominal
        };

        let from = self.state;
        self.state = next;
        (next != from).then_some((from, next))
    }

    fn close_window_if_due(&mut self, now: Instant, stats: SeqStats) {
        let expected = stats.expected.saturating_sub(self.base_expected);
        if now.saturating_duration_since(self.window_start) < self.cfg.window
            || expected < MIN_WINDOW_PACKETS
        {
            return;
        }
        // Late packets from the previous window can push `received` above
        // `expected` here; that counts as zero loss, not negative loss.
        let received = stats.received.saturating_sub(self.base_received);
        let lost = expected.saturating_sub(received);
        let loss = lost as f64 / expected as f64;

        self.lossy = latch(self.lossy, loss, self.cfg.loss_enter, self.cfg.loss_exit);

        // Jitter is judged only on windows with enough wake-up reports, for
        // the same reason as loss; otherwise the latch keeps its value.
        if self.window_wakeups >= MIN_WINDOW_PACKETS {
            let late = self.window_late_wakeups as f64 / self.window_wakeups as f64;
            self.jittery = latch(self.jittery, late, self.cfg.late_enter, self.cfg.late_exit);
        }
        self.degraded = self.lossy || self.jittery;

        self.window_start = now;
        self.base_expected = stats.expected;
        self.base_received = stats.received;
        self.window_wakeups = 0;
        self.window_late_wakeups = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn stats(expected: u64, received: u64) -> SeqStats {
        SeqStats {
            expected,
            received,
            ..SeqStats::default()
        }
    }

    /// Feeds a 100 Hz telemetry stream with 1 Hz heartbeats from `from` to
    /// `to` (ms), losing `lost_per_100` of every 100 packets. Returns the
    /// counters after the last packet.
    fn stream(
        h: &mut HealthMonitor,
        t0: Instant,
        from: u64,
        to: u64,
        base: SeqStats,
        lost_per_100: u64,
    ) -> SeqStats {
        let mut s = base;
        for t in (from..to).step_by(10) {
            s.expected += 1;
            if (s.expected % 100) >= lost_per_100 {
                s.received += 1;
                h.on_telemetry(t0 + ms(t), Some(500.0));
            }
            if t % 1000 == 0 {
                h.on_heartbeat(t0 + ms(t));
            }
            h.update(t0 + ms(t), s);
        }
        s
    }

    #[test]
    fn killed_node_goes_stale_at_500ms_then_lost_at_3s() {
        let t0 = Instant::now();
        let mut h = HealthMonitor::new(HealthConfig::default(), t0);
        // Last telemetry and last heartbeat both at t0, then nothing.
        h.on_heartbeat(t0);
        let s = stats(1, 1);
        assert_eq!(h.update(t0 + ms(499), s), None);
        assert_eq!(
            h.update(t0 + ms(500), s),
            Some((Health::Nominal, Health::Stale))
        );
        assert_eq!(h.update(t0 + ms(2999), s), None);
        assert_eq!(
            h.update(t0 + ms(3000), s),
            Some((Health::Stale, Health::Lost))
        );
    }

    #[test]
    fn heartbeats_without_telemetry_stay_stale_not_lost() {
        let t0 = Instant::now();
        let mut h = HealthMonitor::new(HealthConfig::default(), t0);
        let s = stats(1, 1);
        for sec in 1..=30 {
            h.on_heartbeat(t0 + Duration::from_secs(sec));
            h.update(t0 + Duration::from_secs(sec) + ms(10), s);
            assert_eq!(h.state(), Health::Stale, "at {sec} s");
        }
    }

    #[test]
    fn telemetry_coming_back_recovers_immediately() {
        let t0 = Instant::now();
        let mut h = HealthMonitor::new(HealthConfig::default(), t0);
        h.update(t0 + ms(4000), stats(1, 1));
        assert_eq!(h.state(), Health::Lost);
        h.on_telemetry(t0 + ms(4001), None);
        assert_eq!(
            h.update(t0 + ms(4001), stats(2, 2)),
            Some((Health::Lost, Health::Nominal))
        );
    }

    #[test]
    fn clean_stream_stays_nominal() {
        let t0 = Instant::now();
        let mut h = HealthMonitor::new(HealthConfig::default(), t0);
        stream(&mut h, t0, 0, 30_000, SeqStats::default(), 0);
        assert_eq!(h.state(), Health::Nominal);
    }

    #[test]
    fn two_percent_loss_degrades_after_one_window_and_recovers() {
        let t0 = Instant::now();
        let mut h = HealthMonitor::new(HealthConfig::default(), t0);
        let s = stream(&mut h, t0, 0, 4_990, SeqStats::default(), 2);
        assert_eq!(h.state(), Health::Nominal, "window not closed yet");
        let s = stream(&mut h, t0, 4_990, 10_000, s, 2);
        assert_eq!(h.state(), Health::Degraded);
        // Loss stops. The next full window is clean, so it recovers.
        stream(&mut h, t0, 10_000, 20_010, s, 0);
        assert_eq!(h.state(), Health::Nominal);
    }

    #[test]
    fn loss_between_exit_and_enter_thresholds_keeps_current_state() {
        let t0 = Instant::now();
        let mut h = HealthMonitor::new(HealthConfig::default(), t0);
        // Degrade with 3% loss, then run at 0.6%: below the 1% entry level
        // but above the 0.5% exit level, so it stays DEGRADED. A single
        // threshold would flip back and forth here on random loss.
        let mut s = stream(&mut h, t0, 0, 10_000, SeqStats::default(), 3);
        assert_eq!(h.state(), Health::Degraded);
        for k in 0..10u64 {
            // 3 lost of 500 per window = 0.6%.
            let from = 10_000 + k * 5_000;
            s = stream(&mut h, t0, from, from + 5_000, s, 0);
            s.expected += 3;
            h.update(t0 + ms(from + 5_000), s);
            assert_eq!(h.state(), Health::Degraded, "window {k}");
        }
    }

    /// One 5 s window of a clean 100 Hz stream in which every
    /// `late_every`-th wake-up is 80 ms late (0 = none are).
    fn jitter_window(late_every: u64, late_us: f32) -> Health {
        let t0 = Instant::now();
        let mut h = HealthMonitor::new(HealthConfig::default(), t0);
        let mut s = SeqStats::default();
        for t in (0..5_010).step_by(10) {
            s.expected += 1;
            s.received += 1;
            let tick = t / 10;
            let late = if late_every > 0 && tick % late_every == 1 {
                late_us
            } else {
                300.0
            };
            h.on_telemetry(t0 + ms(t), Some(late));
            h.update(t0 + ms(t), s);
        }
        h.state()
    }

    #[test]
    fn a_few_os_hiccups_do_not_degrade() {
        // What a healthy node on Windows actually did in the demo: a couple
        // of very late wake-ups per window (2 of 501 = 0.4%).
        assert_eq!(jitter_window(250, 80_000.0), Health::Nominal);
    }

    #[test]
    fn steady_late_wakeups_degrade() {
        // 1 in 10 = 10% of wake-ups late.
        assert_eq!(jitter_window(10, 80_000.0), Health::Degraded);
    }

    #[test]
    fn late_but_within_threshold_is_not_late() {
        // Every wake-up 8 ms late: under the 10 ms default, so on time.
        assert_eq!(jitter_window(1, 8_000.0), Health::Nominal);
    }

    #[test]
    fn nan_lateness_counts_as_on_time() {
        assert_eq!(jitter_window(1, f32::NAN), Health::Nominal);
    }

    #[test]
    fn heartbeat_only_node_does_not_judge_loss_on_tiny_windows() {
        let t0 = Instant::now();
        let mut h = HealthMonitor::new(HealthConfig::default(), t0);
        // 10 s of 1 Hz packets, one lost: 10% of 10, but only 10 expected.
        let s = stats(10, 9);
        h.update(t0 + Duration::from_secs(10), s);
        assert!(!h.degraded);
    }

    #[test]
    fn new_session_resets_the_loss_baseline() {
        let t0 = Instant::now();
        let mut h = HealthMonitor::new(HealthConfig::default(), t0);
        let _ = stream(&mut h, t0, 0, 3_000, SeqStats::default(), 0);
        // Restart: counters start over at zero. Without the reset, the
        // saturating subtraction would hide a whole window of new data.
        h.on_new_session(t0 + ms(3_000));
        let s = stream(&mut h, t0, 3_000, 8_010, SeqStats::default(), 5);
        assert_eq!(s.expected, 501);
        assert_eq!(h.state(), Health::Degraded);
    }
}
