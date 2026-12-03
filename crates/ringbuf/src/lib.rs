use core::fmt;
use core::mem::MaybeUninit;
use core::ops::Deref;

mod sync;
use sync::{Arc, AtomicU64, AtomicUsize, Ordering, UnsafeCell};

/// Largest capacity `channel` will create (16M slots).
pub const MAX_CAPACITY: usize = 1 << 24;

/// Aligns its contents to 128 bytes so that two of them never share a cache
/// line. `head` is written by the consumer and `tail` by the producer; on the
/// same 64-byte line, every write by one core would invalidate the other
/// core's copy ("false sharing"). 128, not 64, because modern Intel CPUs
/// prefetch cache lines in pairs.
#[repr(align(128))]
struct CachePadded<T>(T);

impl<T> Deref for CachePadded<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

struct Slot<T> {
    seq: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}

struct Ring<T> {
    /// Next position to read. Advanced by compare-and-swap, by the consumer
    /// and by the producer when it evicts.
    head: CachePadded<AtomicUsize>,
    /// Next position to write. Only the producer writes it; it's atomic so
    /// `len()` can read it from any thread.
    tail: CachePadded<AtomicUsize>,
    /// Oldest items dropped to make room.
    evicted: AtomicU64,
    /// New items dropped because the slot was busy being read.
    rejected: AtomicU64,
    /// `capacity - 1`. Capacity is a power of two, so `pos & mask` equals
    /// `pos % capacity` without a division.
    mask: usize,
    slots: Box<[Slot<T>]>,
}

// SAFETY: `Ring` is shared between exactly one producer and one consumer
// thread through an `Arc`. The only non-thread-safe part is the slot values in
// `UnsafeCell`s, and each is accessed by one thread at a time: the producer
// writes a slot only while its `seq` says "empty", and a reader reads it only
// after winning the compare-and-swap that claims its position. The
// Release/Acquire pairs on `seq` order those accesses. Values move between
// threads, so `T: Send` is required; no `&T` is ever shared, so `T: Sync` is not.
unsafe impl<T: Send> Send for Ring<T> {}
// SAFETY: see above.
unsafe impl<T: Send> Sync for Ring<T> {}

impl<T> Ring<T> {
    fn new(capacity: usize) -> Self {
        let slots = (0..capacity)
            .map(|i| Slot {
                seq: AtomicUsize::new(i),
                value: UnsafeCell::new(MaybeUninit::uninit()),
            })
            .collect();
        Self {
            head: CachePadded(AtomicUsize::new(0)),
            tail: CachePadded(AtomicUsize::new(0)),
            evicted: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            mask: capacity - 1,
            slots,
        }
    }

    fn capacity(&self) -> usize {
        self.mask + 1
    }

    fn slot(&self, pos: usize) -> &Slot<T> {
        // `pos & mask` is always < capacity == slots.len(), so this never
        // goes out of bounds.
        &self.slots[pos & self.mask]
    }

    /// Writes `v` at `tail` if that slot is empty. Producer only.
    fn try_enqueue(&self, v: T) -> Result<(), T> {
        // Relaxed: only the producer writes `tail`, so it always sees its own
        // latest value.
        let pos = self.tail.load(Ordering::Relaxed);
        let slot = self.slot(pos);
        // Acquire: pairs with the reader's Release store of `pos` below, so
        // the reader has finished copying the old value out before we write.
        if slot.seq.load(Ordering::Acquire) != pos {
            // Still holds the item from one lap ago: full.
            return Err(v);
        }
        slot.value.with_mut(|p| {
            // SAFETY: `seq == pos` means this slot is empty and released, and
            // only the producer (us, through `&mut Producer`) writes slots, so
            // nothing else touches it until we publish below.
            unsafe { (*p).write(v) };
        });
        // Release: publishes the value. A reader that sees `pos + 1` with
        // Acquire also sees the bytes written above.
        slot.seq.store(pos.wrapping_add(1), Ordering::Release);
        self.tail.store(pos.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Claims and reads the oldest item. Called by the consumer, and by the
    /// producer to evict.
    fn dequeue(&self) -> Option<T> {
        let mut pos = self.head.load(Ordering::Relaxed);
        loop {
            let slot = self.slot(pos);
            // Acquire: pairs with the producer's Release store of `pos + 1`.
            let seq = slot.seq.load(Ordering::Acquire);
            // As a signed number: 0 = ready to read, negative = not written
            // yet (empty), positive = another reader already took `pos`.
            let diff = seq.wrapping_sub(pos.wrapping_add(1)) as isize;
            if diff == 0 {
                // Relaxed is enough: the value's visibility comes from the
                // Acquire on `seq` above. The CAS only decides who owns `pos`.
                match self.head.compare_exchange(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        let v = slot.value.with(|p| {
                            // SAFETY: winning the CAS makes us the only reader
                            // of `pos`, and `seq == pos + 1` (seen with
                            // Acquire) means the producer's write of this
                            // value is complete and visible. The producer
                            // won't reuse the slot until we store the new
                            // `seq` below. `assume_init_read` moves the value
                            // out; the slot is then logically empty, so it is
                            // never read or dropped twice.
                            unsafe { (*p).assume_init_read() }
                        });
                        // Release: tells the producer the slot is free, and
                        // that our read of it happened before its next write.
                        slot.seq
                            .store(pos.wrapping_add(self.capacity()), Ordering::Release);
                        return Some(v);
                    }
                    Err(actual) => pos = actual,
                }
            } else if diff < 0 {
                return None;
            } else {
                pos = self.head.load(Ordering::Relaxed);
            }
        }
    }

    fn len(&self) -> usize {
        let tail = self.tail.load(Ordering::Acquire);
        let head = self.head.load(Ordering::Acquire);
        // The two loads aren't one atomic snapshot, so the difference can be
        // briefly off; clamp it into range.
        tail.wrapping_sub(head).min(self.capacity())
    }
}

impl<T> Drop for Ring<T> {
    fn drop(&mut self) {
        // The last `Arc` is gone, so no other thread can touch the ring. Read
        // out and drop every value still inside, or its destructor would never
        // run (MaybeUninit never drops its contents on its own).
        while self.dequeue().is_some() {}
    }
}

/// What `push` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Push {
    /// Stored; nothing was dropped.
    Stored,
    /// Stored after dropping the oldest item to make room.
    Evicted,
    /// Dropped the new item: the queue was full and the consumer was reading
    /// the very slot it needed.
    Rejected,
}

/// The sending half. Not `Clone`, and `push` takes `&mut self`: the type
/// system guarantees a single producer.
pub struct Producer<T> {
    ring: Arc<Ring<T>>,
}

/// The receiving half. Not `Clone`; `pop` takes `&mut self`.
pub struct Consumer<T> {
    ring: Arc<Ring<T>>,
}

/// Creates a queue holding at least `min_capacity` items (rounded up to a
/// power of two, clamped to `2..=MAX_CAPACITY`). All slots are allocated
/// here, once; pushing and popping never allocate.
pub fn channel<T>(min_capacity: usize) -> (Producer<T>, Consumer<T>) {
    let capacity = min_capacity.clamp(2, MAX_CAPACITY).next_power_of_two();
    let ring = Arc::new(Ring::new(capacity));
    (
        Producer {
            ring: Arc::clone(&ring),
        },
        Consumer { ring },
    )
}

/// How many times `push` retries when the slot it needs is being read.
const PUSH_ATTEMPTS: usize = 4;

impl<T> Producer<T> {
    /// Adds `v`, dropping the oldest item if the queue is full. Never blocks.
    pub fn push(&mut self, v: T) -> Push {
        let ring = &*self.ring;
        let mut v = v;
        let mut evicted = false;
        for _ in 0..PUSH_ATTEMPTS {
            match ring.try_enqueue(v) {
                Ok(()) => {
                    return if evicted { Push::Evicted } else { Push::Stored };
                }
                Err(back) => v = back,
            }
            // Full. The slot we need last held position `tail - capacity`.
            let tail = ring.tail.load(Ordering::Relaxed);
            let oldest = tail.wrapping_sub(ring.capacity());
            if ring.head.load(Ordering::Acquire) == oldest {
                // Nobody has claimed it: it's the oldest unread item. Take it
                // out and drop it. (If the consumer claims it first, this
                // takes the next one instead; the retry sorts it out.)
                if ring.dequeue().is_some() {
                    ring.evicted.fetch_add(1, Ordering::Relaxed);
                    evicted = true;
                }
            } else {
                // The consumer has claimed that slot and is copying it out.
                // That takes nanoseconds; spin briefly and retry.
                core::hint::spin_loop();
            }
        }
        // Still blocked (the consumer was descheduled mid-copy). Don't wait
        // for it: drop the new item and count it.
        drop(v);
        ring.rejected.fetch_add(1, Ordering::Relaxed);
        Push::Rejected
    }

    /// Adds `v` only if there is room, handing it back otherwise. Never
    /// drops anything. For callers that would rather wait than lose data
    /// (and for benchmarking against queues that work that way).
    pub fn try_push(&mut self, v: T) -> Result<(), T> {
        self.ring.try_enqueue(v)
    }

    pub fn stats(&self) -> Stats {
        stats(&self.ring)
    }
}

impl<T> Consumer<T> {
    /// Takes the oldest item, or `None` if the queue is empty. Never blocks.
    pub fn pop(&mut self) -> Option<T> {
        self.ring.dequeue()
    }

    pub fn stats(&self) -> Stats {
        stats(&self.ring)
    }
}

/// A point-in-time view of the queue, for the dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub len: usize,
    pub capacity: usize,
    /// Oldest items dropped to make room for new ones.
    pub evicted: u64,
    /// New items dropped because their slot was busy.
    pub rejected: u64,
}

fn stats<T>(ring: &Ring<T>) -> Stats {
    Stats {
        len: ring.len(),
        capacity: ring.capacity(),
        evicted: ring.evicted.load(Ordering::Relaxed),
        rejected: ring.rejected.load(Ordering::Relaxed),
    }
}

impl<T> fmt::Debug for Producer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer")
            .field("stats", &self.stats())
            .finish()
    }
}

impl<T> fmt::Debug for Consumer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer")
            .field("stats", &self.stats())
            .finish()
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize as StdAtomicUsize;

    #[test]
    fn capacity_rounds_up_to_a_power_of_two() {
        assert_eq!(channel::<u8>(0).0.stats().capacity, 2);
        assert_eq!(channel::<u8>(5).0.stats().capacity, 8);
        assert_eq!(channel::<u8>(8).0.stats().capacity, 8);
    }

    #[test]
    fn first_in_first_out() {
        let (mut p, mut c) = channel(8);
        assert_eq!(c.pop(), None);
        for i in 0..5 {
            assert_eq!(p.push(i), Push::Stored);
        }
        assert_eq!(c.stats().len, 5);
        for i in 0..5 {
            assert_eq!(c.pop(), Some(i));
        }
        assert_eq!(c.pop(), None);
    }

    #[test]
    fn full_queue_drops_the_oldest() {
        let (mut p, mut c) = channel(4);
        for i in 0..4 {
            assert_eq!(p.push(i), Push::Stored);
        }
        assert_eq!(p.push(4), Push::Evicted);
        assert_eq!(p.push(5), Push::Evicted);
        let got: Vec<_> = std::iter::from_fn(|| c.pop()).collect();
        assert_eq!(got, vec![2, 3, 4, 5]);
        assert_eq!(c.stats().evicted, 2);
        assert_eq!(c.stats().rejected, 0);
    }

    #[test]
    fn wraps_around_many_times() {
        let (mut p, mut c) = channel(4);
        for i in 0..10_000u32 {
            p.push(i);
            assert_eq!(c.pop(), Some(i));
        }
    }

    #[test]
    fn remaining_items_are_dropped_with_the_queue() {
        struct Counted(Arc<StdAtomicUsize>);
        impl Drop for Counted {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let drops = Arc::new(StdAtomicUsize::new(0));
        let (mut p, c) = channel(4);
        for _ in 0..6 {
            p.push(Counted(Arc::clone(&drops)));
        }
        // Two were evicted (and dropped) on push.
        assert_eq!(drops.load(Ordering::Relaxed), 2);
        drop(p);
        drop(c);
        assert_eq!(drops.load(Ordering::Relaxed), 6, "every value dropped once");
    }

    #[test]
    fn two_threads_lose_nothing_unaccounted() {
        // Smaller under Miri, which is ~1000x slower.
        let n: u64 = if cfg!(miri) { 2_000 } else { 1_000_000 };
        let (mut p, mut c) = channel::<u64>(64);
        let producer = std::thread::spawn(move || {
            for i in 0..n {
                p.push(i);
            }
            p.stats()
        });
        let mut received = 0u64;
        let mut last = None;
        loop {
            match c.pop() {
                Some(v) => {
                    // Order is preserved: drops only remove items.
                    assert!(last.is_none_or(|l| v > l), "{v} after {last:?}");
                    last = Some(v);
                    received += 1;
                    if v == n - 1 {
                        break;
                    }
                }
                None if producer.is_finished() && c.stats().len == 0 => break,
                None => std::hint::spin_loop(),
            }
        }
        let s = match producer.join() {
            Ok(s) => s,
            Err(e) => std::panic::resume_unwind(e),
        };
        while c.pop().is_some() {
            received += 1;
        }
        assert_eq!(received + s.evicted + s.rejected, n);
    }
}
