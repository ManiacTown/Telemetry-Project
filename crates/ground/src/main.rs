use std::io::ErrorKind;
use std::net::UdpSocket;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::Parser;
use ground::fleet::Fleet;
use ground::health::HealthConfig;
use ground::limits::DEFAULT_LIMITS;
use proto::{channel, MAX_PACKET_LEN};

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
    // Wake up at least every 100 ms even with no traffic, so reports keep
    // coming (and a silent node shows as silent).
    socket.set_read_timeout(Some(Duration::from_millis(100)))?;
    println!("ground station listening on {}", socket.local_addr()?);

    let report_every = Duration::from_secs_f64(args.report_every);
    let start = Instant::now();
    let health = HealthConfig {
        stale_after: Duration::from_millis(args.stale_ms),
        lost_after: Duration::from_millis(args.lost_ms),
        max_late_us: (args.late_ms * 1000.0) as f32,
        late_enter: args.late_pct / 100.0,
        late_exit: args.late_pct / 200.0,
        ..HealthConfig::default()
    };
    let mut fleet = Fleet::with_config(health, DEFAULT_LIMITS);
    // One byte bigger than the largest valid packet, so an oversized datagram
    // shows up as "trailing bytes" instead of being silently cut to size.
    let mut buf = [0u8; MAX_PACKET_LEN + 1];
    let mut last_report = start;
    let mut last_tick = start;

    loop {
        match socket.recv_from(&mut buf) {
            Ok((n, _from)) => {
                // Errors are already counted inside the fleet; nothing more to do.
                let _ = fleet.ingest(&buf[..n], Instant::now());
            }
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(e) => return Err(e),
        }

        // Check health regularly, packet or not: a node that has gone silent
        // only shows up as time passing, never as a packet.
        let now = Instant::now();
        if now.duration_since(last_tick) >= TICK_EVERY {
            // Catch up on everything already waiting at the socket first.
            // If this process was paused (OS scheduling, a debugger), the
            // socket holds packets from every node; judging health after
            // reading only one of them would call all the others STALE.
            drain(&socket, &mut fleet, &mut buf)?;
            fleet.tick(Instant::now());
            last_tick = now;
        }
        for event in fleet.drain_events() {
            println!("[{:9.3}s] {event}", now.duration_since(start).as_secs_f64());
        }

        if now.duration_since(last_report) >= report_every {
            print_report(&mut fleet, now, now.duration_since(last_report));
            last_report = now;
        }
        if args
            .duration
            .is_some_and(|d| start.elapsed().as_secs_f64() >= d)
        {
            println!("\nfinal:");
            print_report(&mut fleet, now, now.duration_since(last_report));
            return Ok(());
        }
    }
}

/// How often node health is re-evaluated.
const TICK_EVERY: Duration = Duration::from_millis(10);

/// Most datagrams read in one catch-up. Bounded so a flood of traffic can't
/// keep the loop draining forever and starve the health checks.
const MAX_DRAIN: usize = 4096;

/// Reads every datagram already queued at the socket, without waiting.
fn drain(socket: &UdpSocket, fleet: &mut Fleet, buf: &mut [u8]) -> std::io::Result<()> {
    socket.set_nonblocking(true)?;
    let mut result = Ok(());
    for _ in 0..MAX_DRAIN {
        match socket.recv_from(buf) {
            Ok((n, _from)) => {
                let _ = fleet.ingest(&buf[..n], Instant::now());
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) => {
                result = Err(e);
                break;
            }
        }
    }
    // Back to blocking with the read timeout set at startup, even if a read
    // failed, so the main loop's behavior doesn't change.
    socket.set_nonblocking(false)?;
    result
}

fn print_report(fleet: &mut Fleet, now: Instant, interval: Duration) {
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
    let e = fleet.decode_errors;
    if e.total() > 0 {
        println!(
            "decode errors: crc {} magic {} version {} truncated {} trailing {} malformed {}",
            e.bad_crc, e.bad_magic, e.bad_version, e.truncated, e.trailing, e.malformed
        );
    }
}
