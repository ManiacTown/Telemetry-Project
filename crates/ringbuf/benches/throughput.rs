use std::hint::spin_loop;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use crossbeam_queue::ArrayQueue;

const MESSAGES: u64 = 1_000_000;
const CAPACITY: usize = 1024;

fn join<T>(h: thread::JoinHandle<T>) -> T {
    match h.join() {
        Ok(v) => v,
        Err(e) => std::panic::resume_unwind(e),
    }
}

fn ringbuf_spsc() -> Duration {
    let (mut tx, mut rx) = ringbuf::channel::<u64>(CAPACITY);
    let start = Instant::now();
    let producer = thread::spawn(move || {
        for i in 0..MESSAGES {
            let mut v = i;
            while let Err(back) = tx.try_push(v) {
                v = back;
                spin_loop();
            }
        }
    });
    let mut sum = 0u64;
    let mut n = 0;
    while n < MESSAGES {
        match rx.pop() {
            Some(v) => {
                sum = sum.wrapping_add(v);
                n += 1;
            }
            None => spin_loop(),
        }
    }
    join(producer);
    std::hint::black_box(sum);
    start.elapsed()
}

fn std_sync_channel() -> Duration {
    let (tx, rx) = mpsc::sync_channel::<u64>(CAPACITY);
    let start = Instant::now();
    let producer = thread::spawn(move || {
        for i in 0..MESSAGES {
            if tx.send(i).is_err() {
                return;
            }
        }
    });
    let mut sum = 0u64;
    for v in rx.iter().take(MESSAGES as usize) {
        sum = sum.wrapping_add(v);
    }
    join(producer);
    std::hint::black_box(sum);
    start.elapsed()
}

fn crossbeam_array_queue() -> Duration {
    let q = Arc::new(ArrayQueue::<u64>::new(CAPACITY));
    let start = Instant::now();
    let producer = {
        let q = Arc::clone(&q);
        thread::spawn(move || {
            for i in 0..MESSAGES {
                let mut v = i;
                while let Err(back) = q.push(v) {
                    v = back;
                    spin_loop();
                }
            }
        })
    };
    let mut sum = 0u64;
    let mut n = 0;
    while n < MESSAGES {
        match q.pop() {
            Some(v) => {
                sum = sum.wrapping_add(v);
                n += 1;
            }
            None => spin_loop(),
        }
    }
    join(producer);
    std::hint::black_box(sum);
    start.elapsed()
}

fn bench(c: &mut Criterion) {
    let mut g = c.benchmark_group("spsc_1M_u64");
    g.throughput(Throughput::Elements(MESSAGES));
    g.sample_size(20);
    g.bench_function("ringbuf", |b| {
        b.iter_custom(|iters| (0..iters).map(|_| ringbuf_spsc()).sum())
    });
    g.bench_function("crossbeam_ArrayQueue", |b| {
        b.iter_custom(|iters| (0..iters).map(|_| crossbeam_array_queue()).sum())
    });
    g.bench_function("std_sync_channel", |b| {
        b.iter_custom(|iters| (0..iters).map(|_| std_sync_channel()).sum())
    });
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
