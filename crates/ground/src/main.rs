use std::net::UdpSocket;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use clap::Parser;
use ground::fleet::Fleet;
use ground::health::HealthConfig;
use ground::limits::DEFAULT_LIMITS;
use ground::receiver::{self, Datagram};
use proto::channel;

#[derive(Parser, Debug)]
#[command(about = "Ground station for telemetry-rs")]
struct Args {
    /// Address to listen on.
    #[arg(long, default_value = "0.0.0.0:7000")]
    listen: String,
    /// Stop after this many seconds (runs until killed if not set).
    #[arg(long)]
    duration: Option<f64>,
    /// Seconds between status reports.
    #[arg(long, default_value_t = 1.0)]
    report_every: f64,
    /// A node with no fresh telemetry for this many ms is STALE.
    #[arg(long, default_value_t = 500)]
    stale_ms: u64,
    /// A node with no heartbeat (or anything else) for this many ms is LOST.
    #[arg(long, default_value_t = 3000)]
    lost_ms: u64,
    /// A node loop wake-up later than this many ms counts as late.
    #[arg(long, default_value_t = 10.0, value_parser = non_negative)]
    late_ms: f64,
    /// A window with at least this percentage of late wake-ups is DEGRADED
    /// (it clears below half of it). Tighten on a real-time OS.
    #[arg(long, default_value_t = 5.0, value_parser = percent)]
    late_pct: f64,
    /// Datagrams the receiver-to-processor ring buffer holds (rounded up to
    /// a power of two). When full, the oldest are dropped and counted.
    #[arg(long, default_value_t = 4096)]
    ring_capacity: usize,
}

/// Parses a finite, non-negative number for clap.
fn non_negative(s: &str) -> Result<f64, String> {
    let v: f64 = s.parse().map_err(|e| format!("{e}"))?;
    if v.is_finite() && v >= 0.0 {
        Ok(v)
    } else {
        Err(format!("{v} must be a non-negative number"))
    }
}

/// Parses a percentage between 0 and 100 for clap.
fn percent(s: &str) -> Result<f64, String> {
    let v = non_negative(s)?;
    if v <= 100.0 {
        Ok(v)
    } else {
        Err(format!("{v} is more than 100%"))
    }
}

fn main() -> ExitCode {
    let args = Args::parse();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("ground: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &Args) -> std::io::Result<()> {
    let socket = UdpSocket::bind(&args.listen)?;
    println!("ground station listening on {}", socket.local_addr()?);

    let health = HealthConfig {
        stale_after: Duration::from_millis(args.stale_ms),
        lost_after: Duration::from_millis(args.lost_ms),
        max_late_us: (args.late_ms * 1000.0) as f32,
        late_enter: args.late_pct / 100.0,
        late_exit: args.late_pct / 200.0,
        ..HealthConfig::default()
    };
    let mut fleet = Fleet::with_config(health, DEFAULT_LIMITS);

    // Receiver thread -> ring buffer -> this (processor) thread.
    let (tx, mut rx) = ringbuf::channel::<Datagram>(args.ring_capacity);
    let stop = Arc::new(AtomicBool::new(false));
    let receiver = {
        let stop = Arc::clone(&stop);
        thread::Builder::new()
            .name("receiver".into())
            .spawn(move || receiver::run(socket, tx, stop))?
    };

    let start = Instant::now();
    let report_every = Duration::from_secs_f64(args.report_every);
    let mut last_report = start;
    let mut last_tick = start;

    loop {
        // Drain the ring completely before judging health. After a pause,
        // it holds packets from every node; judging after only some of them
        // would call the others STALE.
        let mut idle = true;
        while let Some(d) = rx.pop() {
            idle = false;
            // Errors are counted inside the fleet; nothing more to do.
            let _ = fleet.ingest(d.payload(), d.at);
        }

        // Check health regularly, packet or not: a node that has gone silent
        // only shows up as time passing, never as a packet.
        let now = Instant::now();
        if now.duration_since(last_tick) >= TICK_EVERY {
            fleet.tick(now);
            last_tick = now;
        }
        for event in fleet.drain_events() {
            println!("[{:9.3}s] {event}", now.duration_since(start).as_secs_f64());
        }

        if now.duration_since(last_report) >= report_every {
            print_report(&mut fleet, rx.stats(), now, now.duration_since(last_report));
            last_report = now;
        }
        if args
            .duration
            .is_some_and(|d| now.duration_since(start).as_secs_f64() >= d)
        {
            break;
        }
        if idle {
            // Nothing to do: nap instead of spinning a core at 100%. Adds at
            // most ~1 ms of latency; packets wait safely in the ring.
            thread::sleep(IDLE_NAP);
        }
    }

    stop.store(true, Ordering::Relaxed);
    let rx_stats = match receiver.join() {
        Ok(r) => r?,
        Err(_) => return Err(std::io::Error::other("receiver thread panicked")),
    };
    let now = Instant::now();
    println!(
        "
final:"
    );
    print_report(&mut fleet, rx.stats(), now, now.duration_since(last_report));
    println!(
        "receiver: {} datagrams, {} survivable socket errors",
        rx_stats.datagrams, rx_stats.socket_errors
    );
    Ok(())
}

/// How often node health is re-evaluated.
const TICK_EVERY: Duration = Duration::from_millis(10);

/// How long the processor sleeps when the ring is empty.
const IDLE_NAP: Duration = Duration::from_millis(1);

fn print_report(fleet: &mut Fleet, ring: ringbuf::Stats, now: Instant, interval: Duration) {
    // The final report can follow a regular one within the same instant;
    // don't divide by zero.
    let secs = interval.as_secs_f64();
    println!(
        "\n{:>4} {:>8} {:>3} {:>8} {:>9} {:>7} {:>7} {:>5} {:>5} {:>5} {:>10} {:>9} {:>6} {:>9}  alarms",
        "node",
        "state",
        "rst",
        "pkt/s",
        "received",
        "lost",
        "loss%",
        "dup",
        "late",
        "old",
        "alt m",
        "vel m/s",
        "temp C",
        "silent ms"
    );
    for (id, node) in fleet.nodes.iter_mut() {
        let s = node.total_stats();
        let t = &node.last_telemetry;
        let alarms: Vec<String> = node
            .alarms
            .iter()
            .filter(|m| m.level.is_alarm())
            .map(|m| format!("{} {}", channel::name(m.limits.channel), m.level))
            .collect();
        println!(
            "{:>4} {:>8} {:>3} {:>8.1} {:>9} {:>7} {:>7.2} {:>5} {:>5} {:>5} {:>10.1} {:>9.1} {:>6.1} {:>9}  {}",
            id,
            node.health.state().to_string(),
            node.restarts,
            if secs > 0.0 {
                node.interval_packets as f64 / secs
            } else {
                0.0
            },
            s.received,
            s.lost(),
            s.loss_ratio() * 100.0,
            s.duplicates,
            s.late,
            s.too_old,
            t.get(channel::ALTITUDE_M).unwrap_or(f32::NAN),
            t.get(channel::VELOCITY_MPS).unwrap_or(f32::NAN),
            t.get(channel::TEMPERATURE_C).unwrap_or(f32::NAN),
            now.duration_since(node.last_seen).as_millis(),
            alarms.join(", "),
        );
        node.interval_packets = 0;
    }
    println!(
        "ring buffer: {}/{} queued, {} oldest dropped, {} newest dropped",
        ring.len, ring.capacity, ring.evicted, ring.rejected
    );
    let e = fleet.decode_errors;
    if e.total() > 0 {
        println!(
            "decode errors: crc {} magic {} version {} truncated {} trailing {} malformed {}",
            e.bad_crc, e.bad_magic, e.bad_version, e.truncated, e.trailing, e.malformed
        );
    }
}
