const WINDOW: u32 = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeqStatus {
    /// First packet ever seen from this node
    First,
    /// Newer than anything before, `skipped` packets in between are missing
    /// (for now; they may still arrive late)
    New { skipped: u32 },
    /// Older than the highest, inside the window, and not seen before
    Late,
    /// Already seen
    Duplicate,
    /// Too far behind the window to tell; dropped
    TooOld,
}

/// Running counts for one node.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SeqStats {
    /// Distinct packets received (first + new + late).
    pub received: u64,
    /// Packets the sender must have sent so far: highest - first + 1.
    pub expected: u64,
    pub duplicates: u64,
    pub late: u64,
    pub too_old: u64,
}

impl SeqStats {
    /// Packets never received. Late arrivals inside the window are subtracted
    /// back out, so reordering alone never counts as loss.
    pub fn lost(&self) -> u64 {
        self.expected.saturating_sub(self.received)
    }

    /// Fraction lost, 0.0 to 1.0.
    pub fn loss_ratio(&self) -> f64 {
        if self.expected == 0 {
            0.0
        } else {
            self.lost() as f64 / self.expected as f64
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SeqWindow {
    started: bool,
    highest: u32,
    bitmap: u64,
    stats: SeqStats,
}

impl SeqWindow {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn stats(&self) -> SeqStats {
        self.stats
    }

    pub fn highest(&self) -> Option<u32> {
        self.started.then_some(self.highest)
    }

    /// Records an arriving sequence number and says what kind of arrival it was.
    pub fn observe(&mut self, seq: u32) -> SeqStatus {
        if !self.started {
            self.started = true;
            self.highest = seq;
            self.bitmap = 1;
            self.stats.received = 1;
            self.stats.expected = 1;
            return SeqStatus::First;
        }

        // Signed distance from the highest, wrapping-aware. Positive = ahead.
        // A distance of 2^31 or more in either direction reads as "behind",
        // which is TooOld: such a jump can't be told apart from garbage.
        let diff = seq.wrapping_sub(self.highest) as i32;

        if diff > 0 {
            let ahead = diff as u32;
            self.bitmap = if ahead >= WINDOW {
                1
            } else {
                (self.bitmap << ahead) | 1
            };
            self.highest = seq;
            self.stats.expected += u64::from(ahead);
            self.stats.received += 1;
            SeqStatus::New { skipped: ahead - 1 }
        } else if diff == 0 {
            self.stats.duplicates += 1;
            SeqStatus::Duplicate
        } else {
            let behind = diff.unsigned_abs();
            if behind >= WINDOW {
                self.stats.too_old += 1;
                return SeqStatus::TooOld;
            }
            let bit = 1u64 << behind;
            if self.bitmap & bit != 0 {
                self.stats.duplicates += 1;
                SeqStatus::Duplicate
            } else {
                self.bitmap |= bit;
                self.stats.received += 1;
                self.stats.late += 1;
                SeqStatus::Late
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_order_stream_has_no_loss() {
        let mut w = SeqWindow::new();
        assert_eq!(w.observe(0), SeqStatus::First);
        for s in 1..1000 {
            assert_eq!(w.observe(s), SeqStatus::New { skipped: 0 });
        }
        assert_eq!(w.stats().lost(), 0);
        assert_eq!(w.stats().expected, 1000);
    }

    #[test]
    fn gap_counts_as_lost() {
        let mut w = SeqWindow::new();
        w.observe(10);
        assert_eq!(w.observe(14), SeqStatus::New { skipped: 3 });
        assert_eq!(w.stats().lost(), 3);
    }

    #[test]
    fn late_packet_fills_the_gap() {
        let mut w = SeqWindow::new();
        w.observe(10);
        w.observe(14);
        assert_eq!(w.observe(12), SeqStatus::Late);
        assert_eq!(w.stats().lost(), 2);
        assert_eq!(w.stats().late, 1);
    }

    #[test]
    fn duplicates_are_detected_at_head_and_in_window() {
        let mut w = SeqWindow::new();
        w.observe(5);
        w.observe(6);
        assert_eq!(w.observe(6), SeqStatus::Duplicate);
        assert_eq!(w.observe(5), SeqStatus::Duplicate);
        assert_eq!(w.stats().duplicates, 2);
        assert_eq!(w.stats().lost(), 0);
    }

    #[test]
    fn packets_behind_the_window_are_too_old() {
        let mut w = SeqWindow::new();
        w.observe(100);
        assert_eq!(w.observe(36), SeqStatus::TooOld); // 64 behind
        assert_eq!(w.observe(37), SeqStatus::Late); // 63 behind: still inside
    }

    #[test]
    fn big_jump_resets_the_bitmap() {
        let mut w = SeqWindow::new();
        w.observe(0);
        assert_eq!(w.observe(1000), SeqStatus::New { skipped: 999 });
        assert_eq!(w.observe(999), SeqStatus::Late);
        assert_eq!(w.observe(1000), SeqStatus::Duplicate);
    }

    #[test]
    fn wraparound_moves_forward() {
        let mut w = SeqWindow::new();
        w.observe(u32::MAX - 1);
        assert_eq!(w.observe(u32::MAX), SeqStatus::New { skipped: 0 });
        assert_eq!(w.observe(0), SeqStatus::New { skipped: 0 });
        assert_eq!(w.observe(2), SeqStatus::New { skipped: 1 });
        assert_eq!(w.observe(u32::MAX), SeqStatus::Duplicate);
        assert_eq!(w.observe(1), SeqStatus::Late);
        assert_eq!(w.stats().lost(), 0);
        assert_eq!(w.stats().expected, 5);
    }
}
