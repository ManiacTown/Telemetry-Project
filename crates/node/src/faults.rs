//! Fault injection between the encoder and the socket.
//!
//! Each encoded packet goes through a fixed pipeline, and every stage is
//! something a real network (or a flaky radio) does to datagrams:
//!
//! ```text
//! drop -> corrupt -> duplicate -> reorder -> delay -> socket
//! ```
//!
//! Every fault draws from its own seeded RNG stream. Turning one fault on
//! therefore never changes the decisions of another: `--drop-rate 0.05` drops
//! the same packets whether or not `--dup-rate` is also set. That makes each
//! fault's effect on the ground station checkable on its own.
//!
//! The injector never touches a socket. It hands finished datagrams to a
//! callback, so tests can capture exactly what would have been sent.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::time::{Duration, Instant};

use proto::MAX_PACKET_LEN;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

/// Most packets the delay stage holds at once. At 100 Hz with a 1 s maximum
/// delay, about 100 are in flight; this leaves plenty of room. Past it,
/// packets go out undelayed (and are counted) instead of growing without bound.
const DELAY_QUEUE_CAP: usize = 4096;

/// What to inject. Rates are probabilities per packet, 0.0 to 1.0.
#[derive(Debug, Clone, Copy, Default)]
pub struct FaultConfig {
    pub drop_rate: f64,
    pub corrupt_rate: f64,
    pub dup_rate: f64,
    pub reorder_rate: f64,
    /// Each packet is held for a random time between zero and this.
    pub max_delay: Duration,
}

/// What was injected, so a run can be checked against the ground's counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FaultStats {
    pub dropped: u64,
    pub corrupted: u64,
    pub duplicated: u64,
    pub reordered: u64,
    pub delayed: u64,
    /// Packets sent undelayed because the delay queue was full.
    pub delay_overflow: u64,
}

/// One packet's bytes, copied out of the encode buffer so it can wait in a
/// queue. A fixed array rather than a `Vec`: no allocation per packet.
#[derive(Clone)]
struct Datagram {
    len: usize,
    /// 2 when the duplicate fault hit: both copies go out back to back.
    copies: u8,
    bytes: [u8; MAX_PACKET_LEN],
}

impl Datagram {
    /// `None` if `src` is longer than any valid packet.
    fn copy_of(src: &[u8]) -> Option<Self> {
        let mut bytes = [0u8; MAX_PACKET_LEN];
        bytes.get_mut(..src.len())?.copy_from_slice(src);
        Some(Self {
            len: src.len(),
            copies: 1,
            bytes,
        })
    }

    fn emit(&self, out: &mut impl FnMut(&[u8])) {
        for _ in 0..self.copies {
            out(&self.bytes[..self.len]);
        }
    }
}

/// A packet in the delay queue. Ordered by release time, then by the order it
/// was queued, so packets due at the same instant leave in send order and a
/// run is reproducible.
struct Delayed {
    due: Instant,
    order: u64,
    dgram: Datagram,
}

impl Delayed {
    fn key(&self) -> (Instant, u64) {
        (self.due, self.order)
    }
}

impl PartialEq for Delayed {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}
impl Eq for Delayed {}
impl PartialOrd for Delayed {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Delayed {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}

/// A yes/no fault with its own random stream.
struct Chance {
    p: f64,
    rng: ChaCha8Rng,
}

impl Chance {
    fn new(p: f64, seed: u64, stream: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        // ChaCha has 2^64 independent streams per seed. The sensor-noise RNG
        // uses stream 0 of the same seed; faults use 1 and up.
        rng.set_stream(stream);
        Self { p, rng }
    }

    /// Draws only when the fault is enabled, so a disabled fault costs nothing.
    fn hit(&mut self) -> bool {
        self.p > 0.0 && self.rng.gen::<f64>() < self.p
    }
}

pub struct Faults {
    drop: Chance,
    corrupt: Chance,
    dup: Chance,
    reorder: Chance,
    delay_rng: ChaCha8Rng,
    max_delay: Duration,
    /// A packet held back by the reorder fault, waiting for the next one.
    held: Option<Datagram>,
    /// Min-heap on release time (`Reverse` turns Rust's max-heap around).
    /// A heap, not a FIFO, because random delays release out of send order.
    queue: BinaryHeap<Reverse<Delayed>>,
    next_order: u64,
    stats: FaultStats,
}

impl Faults {
    pub fn new(cfg: FaultConfig, seed: u64) -> Self {
        let mut delay_rng = ChaCha8Rng::seed_from_u64(seed);
        delay_rng.set_stream(5);
        Self {
            drop: Chance::new(cfg.drop_rate, seed, 1),
            corrupt: Chance::new(cfg.corrupt_rate, seed, 2),
            dup: Chance::new(cfg.dup_rate, seed, 3),
            reorder: Chance::new(cfg.reorder_rate, seed, 4),
            delay_rng,
            max_delay: cfg.max_delay,
            held: None,
            // Reserve up front only if delay is on: then queueing never
            // reallocates, and a run without delay doesn't pay ~5 MB for it.
            queue: if cfg.max_delay.is_zero() {
                BinaryHeap::new()
            } else {
                BinaryHeap::with_capacity(DELAY_QUEUE_CAP)
            },
            next_order: 0,
            stats: FaultStats::default(),
        }
    }

    pub fn stats(&self) -> FaultStats {
        self.stats
    }

    /// Runs one encoded packet through the fault pipeline. Whatever survives
    /// is passed to `out` now, or later from [`release_due`](Self::release_due).
    pub fn send(&mut self, packet: &[u8], now: Instant, out: &mut impl FnMut(&[u8])) {
        if self.drop.hit() {
            self.stats.dropped += 1;
            return;
        }
        let Some(mut d) = Datagram::copy_of(packet) else {
            // Can't happen: the encoder never writes more than MAX_PACKET_LEN.
            // If it ever did, send it untouched rather than silently lose it.
            out(packet);
            return;
        };

        // `d.len > 0` keeps `gen_range` off an empty range (which panics).
        // Encoded packets are never empty, but this shouldn't rely on it.
        if self.corrupt.hit() && d.len > 0 {
            // Flip one random bit. CRC-32 catches every single-bit error, so
            // the ground must reject all of these (see the codec's exhaustive
            // bit-flip test). Flips in magic, version or length are rejected
            // even before the CRC check, under their own error counters.
            let bit = self.corrupt.rng.gen_range(0..d.len * 8);
            d.bytes[bit / 8] ^= 1 << (bit % 8);
            self.stats.corrupted += 1;
        }

        if self.dup.hit() {
            d.copies = 2;
            self.stats.duplicated += 1;
        }

        // Reorder: hold this packet and send it right after the next one, so
        // it arrives one place late. Only one is held at a time; while the
        // slot is full the roll is skipped, so packets are never held twice.
        if self.held.is_none() && self.reorder.hit() {
            self.stats.reordered += 1;
            self.held = Some(d);
            return;
        }

        self.delay_or_emit(d, now, out);
        if let Some(h) = self.held.take() {
            self.delay_or_emit(h, now, out);
        }
    }

    fn delay_or_emit(&mut self, d: Datagram, now: Instant, out: &mut impl FnMut(&[u8])) {
        if self.max_delay.is_zero() {
            d.emit(out);
            return;
        }
        if self.queue.len() >= DELAY_QUEUE_CAP {
            self.stats.delay_overflow += 1;
            d.emit(out);
            return;
        }
        let max_us = u64::try_from(self.max_delay.as_micros()).unwrap_or(u64::MAX);
        let wait = Duration::from_micros(self.delay_rng.gen_range(0..=max_us));
        self.stats.delayed += 1;
        self.queue.push(Reverse(Delayed {
            due: now + wait,
            order: self.next_order,
            dgram: d,
        }));
        self.next_order += 1;
    }

    /// Sends every delayed packet whose time has come. Call once per tick, so
    /// delays are only as precise as the loop period (10 ms at 100 Hz).
    pub fn release_due(&mut self, now: Instant, out: &mut impl FnMut(&[u8])) {
        while self.queue.peek().is_some_and(|Reverse(d)| d.due <= now) {
            if let Some(Reverse(d)) = self.queue.pop() {
                d.dgram.emit(out);
            }
        }
    }

    /// Sends everything still held or queued, in release order. Called on exit
    /// so the ground's counts can be compared with ours at the end of a run.
    pub fn flush(&mut self, out: &mut impl FnMut(&[u8])) {
        while let Some(Reverse(d)) = self.queue.pop() {
            d.dgram.emit(out);
        }
        if let Some(h) = self.held.take() {
            h.emit(out);
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    /// Ten one-byte "packets" 0..10 through the injector; returns what came out.
    fn run(cfg: FaultConfig, seed: u64) -> (Vec<Vec<u8>>, FaultStats) {
        let mut f = Faults::new(cfg, seed);
        let mut sent = Vec::new();
        let now = Instant::now();
        for i in 0..10u8 {
            f.send(&[i], now, &mut |b| sent.push(b.to_vec()));
        }
        f.flush(&mut |b| sent.push(b.to_vec()));
        (sent, f.stats())
    }

    fn ids(sent: &[Vec<u8>]) -> Vec<u8> {
        sent.iter().map(|b| b[0]).collect()
    }

    #[test]
    fn no_faults_passes_everything_through_in_order() {
        let (sent, stats) = run(FaultConfig::default(), 1);
        assert_eq!(ids(&sent), (0..10).collect::<Vec<_>>());
        assert_eq!(stats, FaultStats::default());
    }

    #[test]
    fn drop_all_sends_nothing() {
        let cfg = FaultConfig {
            drop_rate: 1.0,
            ..FaultConfig::default()
        };
        let (sent, stats) = run(cfg, 1);
        assert!(sent.is_empty());
        assert_eq!(stats.dropped, 10);
    }

    #[test]
    fn dup_all_sends_each_twice_back_to_back() {
        let cfg = FaultConfig {
            dup_rate: 1.0,
            ..FaultConfig::default()
        };
        let (sent, _) = run(cfg, 1);
        assert_eq!(
            ids(&sent),
            vec![0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9]
        );
    }

    #[test]
    fn reorder_all_swaps_neighbours() {
        let cfg = FaultConfig {
            reorder_rate: 1.0,
            ..FaultConfig::default()
        };
        let (sent, stats) = run(cfg, 1);
        assert_eq!(ids(&sent), vec![1, 0, 3, 2, 5, 4, 7, 6, 9, 8]);
        assert_eq!(stats.reordered, 5);
    }

    #[test]
    fn corrupt_flips_exactly_one_bit() {
        let cfg = FaultConfig {
            corrupt_rate: 1.0,
            ..FaultConfig::default()
        };
        let (sent, stats) = run(cfg, 1);
        assert_eq!(stats.corrupted, 10);
        for (i, b) in sent.iter().enumerate() {
            assert_eq!((b[0] ^ i as u8).count_ones(), 1, "packet {i}: {b:?}");
        }
    }

    #[test]
    fn delayed_packets_wait_then_all_arrive() {
        let cfg = FaultConfig {
            max_delay: Duration::from_millis(50),
            ..FaultConfig::default()
        };
        let mut f = Faults::new(cfg, 7);
        let start = Instant::now();
        let mut sent: Vec<u8> = Vec::new();
        for i in 0..100u8 {
            f.send(&[i], start, &mut |b| sent.push(b[0]));
        }
        assert!(sent.is_empty(), "nothing leaves before its delay");
        f.release_due(start + Duration::from_millis(50), &mut |b| sent.push(b[0]));
        sent.sort_unstable();
        assert_eq!(sent, (0..100).collect::<Vec<_>>());
        assert_eq!(f.stats().delayed, 100);
    }

    #[test]
    fn faults_are_independent_of_each_other() {
        let drop_only = FaultConfig {
            drop_rate: 0.3,
            ..FaultConfig::default()
        };
        let drop_and_dup = FaultConfig {
            dup_rate: 0.5,
            ..drop_only
        };
        let (a, _) = run(drop_only, 42);
        let (mut b, _) = run(drop_and_dup, 42);
        b.dedup();
        assert_eq!(ids(&a), ids(&b), "dup must not change which packets drop");
    }

    #[test]
    fn same_seed_same_faults() {
        let cfg = FaultConfig {
            drop_rate: 0.2,
            corrupt_rate: 0.2,
            dup_rate: 0.2,
            reorder_rate: 0.2,
            max_delay: Duration::ZERO,
        };
        assert_eq!(run(cfg, 9), run(cfg, 9));
    }
}
