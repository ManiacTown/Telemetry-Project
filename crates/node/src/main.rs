//! Simulated vehicle node. Runs the physics model at a fixed rate and streams
//! telemetry (plus a 1 Hz heartbeat) to the ground station over UDP.
//!
//!     cargo run --release --bin node -- --id 1 --drop-rate 0.05

use std::net::UdpSocket;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::Parser;
use node::{rate::RateLoop, sim::Vehicle};
use proto::{encode, Body, Header, Packet, MAX_PACKET_LEN};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

#[derive(Parser, Debug)]
#[command(about = "Simulated vehicle node for telemetry-rs")]
struct Args {
    /// This node's ID (shown on the ground station).
    #[arg(long, default_value_t = 1)]
    id: u16,
    /// Ground station address.
    #[arg(long, default_value = "127.0.0.1:7000")]
    ground: String,
    /// Telemetry rate in Hz.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=1000))]
    rate: u32,
    /// Stop after this many seconds (runs until killed if not set).
    #[arg(long)]
    duration: Option<f64>,
    /// Fault injection: fraction of packets to drop before sending (0.0 to 1.0).
    #[arg(long, default_value_t = 0.0)]
    drop_rate: f64,
    /// RNG seed. Same seed, same noise and same dropped packets.
    #[arg(long, default_value_t = 1)]
    seed: u64,
}

#[derive(Default)]
struct SendStats {
    sent: u64,
    injected_drops: u64,
    send_errors: u64,
}

fn main() -> ExitCode {
    let args = Args::parse();
    if !(0.0..=1.0).contains(&args.drop_rate) {
        eprintln!("--drop-rate must be between 0.0 and 1.0");
        return ExitCode::FAILURE;
    }
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("node {}: {e}", args.id);
            ExitCode::FAILURE
        }
    }
}

fn run(args: &Args) -> std::io::Result<()> {
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.connect(&args.ground)?;

    let mut rng = ChaCha8Rng::seed_from_u64(args.seed ^ u64::from(args.id));
    let mut vehicle = Vehicle::default();
    let mut rate = RateLoop::new(args.rate);
    let dt = rate.period().as_secs_f64();
    let start = Instant::now();
    let mut seq: u32 = 0;
    let mut stats = SendStats::default();
    let mut buf = [0u8; MAX_PACKET_LEN];
    let mut last_report = start;

    println!(
        "node {} -> {} at {} Hz (drop rate {:.1}%)",
        args.id,
        args.ground,
        args.rate,
        args.drop_rate * 100.0
    );

    for tick in 0u64.. {
        rate.wait();
        vehicle.step(dt);

        // Telemetry every tick, heartbeat once a second. A fixed-size array,
        // not a Vec, so the loop never allocates.
        let heartbeat_due = tick % u64::from(args.rate) == 0;
        let bodies = [
            Some(Body::Telemetry(vehicle.read_sensors(&mut rng))),
            heartbeat_due.then_some(Body::Heartbeat),
        ];

        for body in bodies.into_iter().flatten() {
            let header = Header {
                node_id: args.id,
                seq,
                timestamp_ns: start.elapsed().as_nanos() as u64,
            };
            seq = seq.wrapping_add(1);

            // Dropped packets still use up a sequence number, exactly like a
            // packet lost on the network. That's how the ground detects them.
            if args.drop_rate > 0.0 && rng.gen::<f64>() < args.drop_rate {
                stats.injected_drops += 1;
                continue;
            }
            let n = encode(&Packet { header, body }, &mut buf)
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            match socket.send(&buf[..n]) {
                Ok(_) => stats.sent += 1,
                // With no ground station listening, Linux reports the ICMP
                // "port unreachable" as an error on the next send. Count it
                // and keep flying: the vehicle doesn't stop for the ground.
                Err(_) => stats.send_errors += 1,
            }
        }

        if last_report.elapsed() >= Duration::from_secs(5) {
            report(args.id, &vehicle, &stats, &rate);
            last_report = Instant::now();
        }
        if args
            .duration
            .is_some_and(|d| start.elapsed().as_secs_f64() >= d)
        {
            break;
        }
    }
    report(args.id, &vehicle, &stats, &rate);
    Ok(())
}

fn report(id: u16, v: &Vehicle, s: &SendStats, rate: &RateLoop) {
    let r = rate.stats();
    println!(
        "node {id} t={:6.1}s alt={:8.1}m vel={:7.1}m/s | sent {} dropped {} send_err {} | \
         ticks {} missed {} skipped {} late mean {:?} max {:?}",
        v.time_s,
        v.altitude_m,
        v.velocity_mps,
        s.sent,
        s.injected_drops,
        s.send_errors,
        r.ticks,
        r.misses,
        r.skipped,
        r.mean_late(),
        r.max_late,
    );
}
