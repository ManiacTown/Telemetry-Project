use std::net::UdpSocket;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ground::health::HealthConfig;
use ground::processor::Processor;
use ground::receiver::{self, Datagram};
use ground::record::Settings;
use ground::uplink::UplinkConfig;
use hdrhistogram::Histogram;
use proto::{channel, decode, encode, Body, Header, Packet, Samples, MAX_PACKET_LEN};

/// Node IDs per sender thread.
const NODES_PER_SENDER: u16 = 10;
const SENDERS: u16 = 4;
/// The pipeline counts as drained after this long with no packets.
const QUIET: Duration = Duration::from_millis(300);

#[derive(Clone, Copy, PartialEq)]
enum Idle {
    Nap,
    Spin,
}

struct RunResult {
    sent: u64,
    /// Datagrams the receiver got from the kernel.
    received_by_socket: u64,
    /// Dropped by the ring buffer (processor too slow).
    ring_dropped: u64,
    /// Distinct packets the processor accepted.
    delivered: u64,
    latency_ns: Histogram<u64>,
    send_time: Duration,
}

fn telemetry() -> Samples {
    let mut s = Samples::new();
    for ch in [
        channel::ALTITUDE_M,
        channel::VELOCITY_MPS,
        channel::ACCEL_MPS2,
        channel::BATTERY_V,
        channel::TEMPERATURE_C,
        channel::PROPELLANT_KG,
        channel::LOOP_TIME_US,
    ] {
        s.push(ch, 1.0);
    }
    s
}

/// One sender thread: `rate` packets/s for `duration`, on its own node IDs.
fn sender(
    k: u16,
    addr: std::net::SocketAddr,
    rate: u64,
    duration: Duration,
    t0: Instant,
) -> std::io::Result<(u64, Duration)> {
    let sock = UdpSocket::bind("127.0.0.1:0")?;
    sock.connect(addr)?;
    let mut buf = [0u8; MAX_PACKET_LEN];
    let mut seq = [0u32; NODES_PER_SENDER as usize];
    let samples = telemetry();
    let mut sent = 0u64;
    let start = Instant::now();
    loop {
        let elapsed = start.elapsed();
        if elapsed >= duration {
            return Ok((sent, elapsed));
        }
        // Pace by catching up to where the schedule says we should be.
        let due = (elapsed.as_secs_f64() * rate as f64) as u64;
        while sent < due {
            let slot = (sent % u64::from(NODES_PER_SENDER)) as u16;
            // Node IDs k+1, k+1+SENDERS, ...: no two threads share one.
            let node = slot * SENDERS + k + 1;
            let header = Header {
                node_id: node,
                session: 1,
                seq: seq[usize::from(slot)],
                // Send time on the shared clock, for latency.
                timestamp_ns: t0.elapsed().as_nanos() as u64,
            };
            seq[usize::from(slot)] += 1;
            let p = Packet {
                header,
                body: Body::Telemetry(samples),
            };
            if let Ok(n) = encode(&p, &mut buf) {
                let _ = sock.send(&buf[..n]);
            }
            sent += 1;
        }
        // At modest rates, sleep between bursts like a real node does.
        // Spinning here would take whole CPU cores away from the receiver
        // and processor and inflate the very latency being measured.
        if rate <= 50_000 {
            thread::sleep(Duration::from_micros(200));
        } else {
            std::hint::spin_loop();
        }
    }
}

/// Sends `rate` packets/s in total for `duration` into a fresh ground
/// pipeline, and measures what comes out of the processor.
fn run(rate: u64, duration: Duration, idle: Idle) -> std::io::Result<RunResult> {
    let ground = UdpSocket::bind("127.0.0.1:0")?;
    let addr = ground.local_addr()?;
    let (tx, mut rx) = ringbuf::channel::<Datagram>(1 << 16);
    let stop = Arc::new(AtomicBool::new(false));
    let receiver = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || receiver::run(ground, tx, stop))
    };

    let t0 = Instant::now();
    let share = rate / u64::from(SENDERS);
    let senders: Vec<_> = (0..SENDERS)
        .map(|k| thread::spawn(move || sender(k, addr, share, duration, t0)))
        .collect();

    let settings = Settings {
        health: HealthConfig::default(),
        uplink: UplinkConfig::default(),
        session: 1,
    };
    let mut processor = Processor::new(settings, t0);
    let mut latency_ns = Histogram::new_with_bounds(1, 10_000_000_000, 3)
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    let mut last_packet = Instant::now();
    loop {
        let mut got = false;
        while let Some(d) = rx.pop() {
            got = true;
            processor.on_packet(d.at, None, d.payload());
            let done = Instant::now();
            if let Ok(p) = decode(d.payload()) {
                let sent_at = t0 + Duration::from_nanos(p.header.timestamp_ns);
                let ns = done.saturating_duration_since(sent_at).as_nanos();
                latency_ns.saturating_record(u64::try_from(ns).unwrap_or(u64::MAX));
            }
        }
        if got {
            last_packet = Instant::now();
        } else {
            let senders_done = senders.iter().all(|h| h.is_finished());
            if senders_done && last_packet.elapsed() >= QUIET {
                break;
            }
            match idle {
                Idle::Nap => thread::sleep(Duration::from_millis(1)),
                Idle::Spin => std::hint::spin_loop(),
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    let rx_stats = match receiver.join() {
        Ok(r) => r?,
        Err(_) => return Err(std::io::Error::other("receiver panicked")),
    };
    let mut sent = 0;
    let mut send_time = Duration::ZERO;
    for h in senders {
        let (n, t) = match h.join() {
            Ok(r) => r?,
            Err(_) => return Err(std::io::Error::other("sender panicked")),
        };
        sent += n;
        send_time = send_time.max(t);
    }
    let ring = rx.stats();
    Ok(RunResult {
        sent,
        received_by_socket: rx_stats.datagrams,
        ring_dropped: ring.evicted + ring.rejected,
        delivered: processor
            .fleet
            .nodes
            .values()
            .map(|n| n.total_stats().received)
            .sum(),
        latency_ns,
        send_time,
    })
}

fn us(ns: u64) -> f64 {
    ns as f64 / 1000.0
}

fn main() -> std::io::Result<()> {
    println!("== latency, 10,000 packets/s for 3 s (40 nodes x 250 Hz)");
    for (name, idle) in [("nap ", Idle::Nap), ("spin", Idle::Spin)] {
        let r = run(10_000, Duration::from_secs(3), idle)?;
        let h = &r.latency_ns;
        println!(
            "{name}: p50 {:7.1} us   p99 {:7.1} us   max {:8.1} us   ({} sent, {} delivered)",
            us(h.value_at_quantile(0.50)),
            us(h.value_at_quantile(0.99)),
            us(h.max()),
            r.sent,
            r.delivered
        );
    }

    println!("\n== throughput: highest rate with zero drops (2 s per rate, spin)");
    let mut best = None;
    for rate in [50_000, 100_000, 150_000, 200_000, 300_000, 400_000] {
        let r = run(rate, Duration::from_secs(2), Idle::Spin)?;
        let achieved = r.sent as f64 / r.send_time.as_secs_f64();
        let kernel_dropped = r.sent.saturating_sub(r.received_by_socket);
        let total_dropped = r.sent.saturating_sub(r.delivered);
        println!(
            "target {rate:>6}/s: achieved {achieved:>8.0}/s  sent {:>7}  delivered {:>7}  \
             dropped {:>6} (kernel {}, ring {})",
            r.sent, r.delivered, total_dropped, kernel_dropped, r.ring_dropped
        );
        let reached = achieved >= rate as f64 * 0.95;
        if total_dropped > 0 {
            break;
        }
        if !reached {
            println!("(the senders couldn't reach this rate: the limit here is the sending side)");
            break;
        }
        best = Some(rate);
    }
    match best {
        Some(b) => println!("highest tested rate with zero drops: {b} packets/s"),
        None => println!("drops even at the lowest rate"),
    }
    Ok(())
}
