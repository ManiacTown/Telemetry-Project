#![cfg(loom)]

use loom::sync::atomic::{AtomicBool, Ordering};
use loom::sync::Arc;
use loom::thread;
use ringbuf::{channel, Push};

const PREEMPTION_BOUND: usize = 2;

/// Producer pushes `n` items into a capacity-2 queue (so it must evict while
/// the consumer may be reading). In every interleaving: items arrive in
/// order, none twice, and each one is received, evicted or rejected exactly
/// once.
fn model(n: usize) {
    // Bounding preemptions (forced thread switches) keeps the search finite:
    // with a spinning consumer, unbounded exploration never finishes. loom's
    // own guidance is that 2-3 preemptions find almost every real bug; the
    // injected-bug check in the README shows this bound catches ours.
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(PREEMPTION_BOUND);
    builder.check(move || {
        let (mut p, mut c) = channel::<usize>(2);
        let done = Arc::new(AtomicBool::new(false));
        let producer_done = Arc::clone(&done);

        let producer = thread::spawn(move || {
            let outcomes: Vec<Push> = (0..n).map(|i| p.push(i)).collect();
            producer_done.store(true, Ordering::Release);
            (outcomes, p.stats())
        });

        let mut got = Vec::new();
        loop {
            if let Some(v) = c.pop() {
                got.push(v);
            } else if done.load(Ordering::Acquire) {
                // The producer finished; take whatever is left.
                while let Some(v) = c.pop() {
                    got.push(v);
                }
                break;
            } else {
                thread::yield_now();
            }
        }

        let (outcomes, s) = match producer.join() {
            Ok(r) => r,
            Err(e) => std::panic::resume_unwind(e),
        };
        assert!(got.windows(2).all(|w| w[0] < w[1]), "order: {got:?}");
        let rejected = outcomes.iter().filter(|o| **o == Push::Rejected).count();
        assert_eq!(s.rejected as usize, rejected);
        assert_eq!(
            got.len() + s.evicted as usize + s.rejected as usize,
            n,
            "got {got:?}, stats {s:?}"
        );
    });
}

#[test]
fn push_pop_without_overflow() {
    model(2);
}

#[test]
fn producer_evicts_while_consumer_reads() {
    model(3);
}

#[test]
fn producer_evicts_repeatedly_while_consumer_reads() {
    model(4);
}
