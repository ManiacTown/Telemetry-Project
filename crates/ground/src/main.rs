//! Ground station, week 2 version: a single thread that receives, decodes and
//! tracks packets, and prints a status table once a second. Week 4 splits
//! this into receiver, processor and recorder threads joined by a ring buffer.
//!
//!     cargo run --release --bin ground

use std::io::ErrorKind;
use std::net::UdpSocket;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::Parser;
use ground::fleet::Fleet;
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
    let mut fleet = Fleet::new();
    // One byte bigger than the largest valid packet, so an oversized datagram
    // shows up as "trailing bytes" instead of being silently cut to size.
    let mut buf = [0u8; MAX_PACKET_LEN + 1];
    let mut last_report = start;

    loop {
        match socket.recv_from(&mut buf) {
            Ok((n, _from)) => {
                // Errors are already counted inside the fleet; nothing more to do.
                let _ = fleet.ingest(&buf[..n], Instant::now());
            }
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(e) => return Err(e),
        }

        let now = Instant::now();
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

fn print_report(fleet: &mut Fleet, now: Instant, interval: Duration) {
    println!(
        "\n{:>4} {:>8} {:>9} {:>7} {:>7} {:>5} {:>5} {:>5} {:>10} {:>9} {:>9}",
        "node",
        "pkt/s",
        "received",
        "lost",
        "loss%",
        "dup",
        "late",
        "old",
        "alt m",
        "vel m/s",
        "silent ms"
    );
    for (id, node) in fleet.nodes.iter_mut() {
        let s = node.window.stats();
        let t = &node.last_telemetry;
        println!(
            "{:>4} {:>8.1} {:>9} {:>7} {:>7.2} {:>5} {:>5} {:>5} {:>10.1} {:>9.1} {:>9}",
            id,
            node.interval_packets as f64 / interval.as_secs_f64(),
            s.received,
            s.lost(),
            s.loss_ratio() * 100.0,
            s.duplicates,
            s.late,
            s.too_old,
            t.get(channel::ALTITUDE_M).unwrap_or(f32::NAN),
            t.get(channel::VELOCITY_MPS).unwrap_or(f32::NAN),
            now.duration_since(node.last_seen).as_millis(),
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
