//! Simulated vehicle node. Runs the physics model at a fixed rate, streams
//! telemetry (plus a 1 Hz heartbeat) to the ground station over UDP, and
//! runs commands from the ground (each exactly once, each acknowledged).
//!
//!     cargo run --release --bin node -- --id 1 --drop-rate 0.05

use std::io::ErrorKind;
use std::net::UdpSocket;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::Parser;
use node::commands::{Action, CommandHandler};
use node::faults::{FaultConfig, FaultStats, Faults};
use node::{rate::RateLoop, sim::Vehicle};
use proto::{channel, decode, encode, Body, Header, Packet, MAX_PACKET_LEN};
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
    /// RNG seed. Same seed, same noise and same injected faults.
    #[arg(long, default_value_t = 1)]
    seed: u64,

    /// Fault: fraction of packets to drop before sending.
    #[arg(long, default_value_t = 0.0, value_parser = probability)]
    drop_rate: f64,
    /// Fault: fraction of packets to send twice.
    #[arg(long, default_value_t = 0.0, value_parser = probability)]
    dup_rate: f64,
    /// Fault: fraction of packets swapped with the packet after them.
    #[arg(long, default_value_t = 0.0, value_parser = probability)]
    reorder_rate: f64,
    /// Fault: fraction of packets with one bit flipped after encoding.
    #[arg(long, default_value_t = 0.0, value_parser = probability)]
    corrupt_rate: f64,
    /// Fault: hold each packet for a random 0..=N ms (network jitter).
    #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u64).range(0..=10_000))]
    delay_ms: u64,
    /// Fault: telemetry stops after this many seconds; heartbeats continue,
    /// as when the telemetry task hangs but the computer is still alive.
    #[arg(long, value_parser = seconds)]
    stall_after: Option<Duration>,
    /// How long the stall lasts (forever if not set).
    #[arg(long, value_parser = seconds, requires = "stall_after")]
    stall_for: Option<Duration>,
    /// Fault: after this many seconds, the vehicle starts overheating and
    /// temperature climbs past the ground's red limit.
    #[arg(long, value_parser = seconds)]
    overheat_after: Option<Duration>,
    /// Fault: fraction of incoming commands to drop (uplink loss). Outgoing
    /// acks are dropped by --drop-rate like any other packet.
    #[arg(long, default_value_t = 0.0, value_parser = probability)]
    uplink_drop_rate: f64,
}

/// Telemetry rate in safe mode: enough to watch the vehicle, little enough
/// to spare a struggling link.
const SAFE_MODE_HZ: u32 = 10;

/// Parses a probability for clap, so a bad value is rejected with a usage
/// message before anything runs.
fn probability(s: &str) -> Result<f64, String> {
    let p: f64 = s.parse().map_err(|e| format!("{e}"))?;
    if (0.0..=1.0).contains(&p) {
        Ok(p)
    } else {
        Err(format!("{p} is not between 0.0 and 1.0"))
    }
}

/// Parses a non-negative number of seconds.
fn seconds(s: &str) -> Result<Duration, String> {
    let secs: f64 = s.parse().map_err(|e| format!("{e}"))?;
    Duration::try_from_secs_f64(secs).map_err(|e| format!("{secs}: {e}"))
}

#[derive(Default)]
struct SendStats {
    sent: u64,
    send_errors: u64,
}

fn main() -> ExitCode {
    let args = Args::parse();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("node {}: {e}", args.id);
            ExitCode::FAILURE
        }
    }
}

/// Puts one datagram on the wire.
fn transmit(socket: &UdpSocket, stats: &mut SendStats, bytes: &[u8]) {
    match socket.send(bytes) {
        Ok(_) => stats.sent += 1,
        // With no ground station listening, Linux reports the ICMP "port
        // unreachable" as an error on the next send. Count it and keep
        // flying: the vehicle doesn't stop for the ground.
        Err(_) => stats.send_errors += 1,
    }
}

/// True while `t` is inside the window that starts at `start` and lasts
/// `length` (forever if `None`).
fn in_window(t: Duration, start: Option<Duration>, length: Option<Duration>) -> bool {
    // checked_add: a huge --stall-for would overflow `s + l` and panic. An
    // end time past what Duration can hold is simply "never ends".
    start.is_some_and(|s| {
        t >= s
            && length
                .and_then(|l| s.checked_add(l))
                .is_none_or(|end| t < end)
    })
}

fn run(args: &Args) -> std::io::Result<()> {
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.connect(&args.ground)?;
    // Commands are checked once per tick without waiting: the control loop
    // must never block on the network.
    socket.set_nonblocking(true)?;

    // Sensor noise is seeded (repeatable runs). The session ID deliberately
    // isn't: it comes from the OS, so that a restarted node with the same
    // --seed still gets a new session and the ground can tell the runs apart.
    let rng_seed = args.seed ^ u64::from(args.id);
    let mut rng = ChaCha8Rng::seed_from_u64(rng_seed);
    let session: u32 = rand::random();
    let mut faults = Faults::new(
        FaultConfig {
            drop_rate: args.drop_rate,
            corrupt_rate: args.corrupt_rate,
            dup_rate: args.dup_rate,
            reorder_rate: args.reorder_rate,
            max_delay: Duration::from_millis(args.delay_ms),
        },
        rng_seed,
    );

    // Uplink loss has its own stream, like every other fault.
    let mut uplink_rng = ChaCha8Rng::seed_from_u64(rng_seed);
    uplink_rng.set_stream(6);
    let mut commands = CommandHandler::new();
    let mut rx_buf = [0u8; MAX_PACKET_LEN + 1];

    let mut vehicle = Vehicle::default();
    let mut hz = args.rate;
    let mut rate = RateLoop::new(hz);
    let mut dt = rate.period().as_secs_f64();
    let start = Instant::now();
    let mut seq: u32 = 0;
    let mut stats = SendStats::default();
    let mut buf = [0u8; MAX_PACKET_LEN];
    let mut last_report = start;

    println!(
        "node {} session {session:08x} -> {} at {} Hz",
        args.id, args.ground, args.rate,
    );

    for tick in 0u64.. {
        rate.wait();
        let now = Instant::now();
        let t = now.duration_since(start);
        vehicle.overheating = in_window(t, args.overheat_after, None);
        vehicle.step(dt);

        // Delayed packets whose time has come go out first, as they would
        // from a real network queue.
        faults.release_due(now, &mut |b| transmit(&socket, &mut stats, b));

        // Commands from the ground, then their acks (sent below with the
        // telemetry, through the same fault injector).
        // `const { None }`: Body is not Copy, so `[None; N]` would not compile.
        let mut acks: [Option<Body>; MAX_COMMANDS_PER_TICK] =
            [const { None }; MAX_COMMANDS_PER_TICK];
        for ack in acks.iter_mut() {
            let n = match socket.recv(&mut rx_buf) {
                Ok(n) => n,
                // Nothing waiting (the normal case).
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                // On Windows, an ICMP "port unreachable" from an earlier send
                // (ground not running) surfaces here. Not a command; go on.
                Err(e) if e.kind() == ErrorKind::ConnectionReset => continue,
                Err(e) => return Err(e),
            };
            // Anything that doesn't decode, isn't a command, or isn't for us
            // is ignored: the uplink is network input like any other.
            let Ok(packet) = decode(&rx_buf[..n]) else {
                continue;
            };
            let Body::Command { cmd_id, command } = packet.body else {
                continue;
            };
            if packet.header.node_id != args.id {
                continue;
            }
            if args.uplink_drop_rate > 0.0 && uplink_rng.gen::<f64>() < args.uplink_drop_rate {
                continue;
            }
            let outcome = commands.handle(packet.header.session, cmd_id, command);
            match outcome.action {
                Some(Action::SetRate(new_hz)) => {
                    hz = new_hz;
                    rate.set_rate(hz);
                    dt = rate.period().as_secs_f64();
                }
                Some(Action::SafeMode) => {
                    vehicle.engine_cut = true;
                    hz = hz.min(SAFE_MODE_HZ);
                    rate.set_rate(hz);
                    dt = rate.period().as_secs_f64();
                }
                None => {}
            }
            if outcome.action.is_some() {
                println!(
                    "node {} t={:.1}s: command #{cmd_id} {command:?} -> {:?}, now {hz} Hz",
                    args.id,
                    t.as_secs_f64(),
                    outcome.status
                );
            }
            *ack = Some(Body::Ack {
                cmd_id,
                status: outcome.status,
            });
        }

        // Telemetry every tick (unless stalled), heartbeat once a second. A
        // fixed-size array, not a Vec, so the loop never allocates.
        let stalled = in_window(t, args.stall_after, args.stall_for);
        let heartbeat_due = tick % u64::from(hz) == 0;
        let telemetry = (!stalled).then(|| {
            let mut samples = vehicle.read_sensors(&mut rng);
            let late_us = rate.stats().last_late.as_micros() as f32;
            // 7 of 64 slots are used, so this can't run out of room.
            samples.push(channel::LOOP_TIME_US, late_us);
            Body::Telemetry(samples)
        });
        let bodies = [telemetry, heartbeat_due.then_some(Body::Heartbeat)];

        for body in acks.into_iter().chain(bodies).flatten() {
            let header = Header {
                node_id: args.id,
                session,
                seq,
                timestamp_ns: start.elapsed().as_nanos() as u64,
            };
            // Every packet built takes a sequence number, even one the fault
            // injector then drops: that's what makes it visible as a gap on
            // the ground. A stalled tick builds no packet, takes no number,
            // and so is silence, not loss.
            seq = seq.wrapping_add(1);
            let n = encode(&Packet { header, body }, &mut buf)
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            faults.send(&buf[..n], now, &mut |b| transmit(&socket, &mut stats, b));
        }

        if last_report.elapsed() >= Duration::from_secs(5) {
            report(args.id, &vehicle, &stats, &faults.stats(), &rate, &commands);
            last_report = Instant::now();
        }
        if args.duration.is_some_and(|d| t.as_secs_f64() >= d) {
            break;
        }
    }
    faults.flush(&mut |b| transmit(&socket, &mut stats, b));

    // Closing heartbeat, sent around the fault injector. If the last few
    // packets were dropped, nothing after them would ever reveal the gap, so
    // the ground would undercount the loss. This one always goes out with
    // the next sequence number, so the ground's lost count matches exactly
    // what was dropped. (Killing the node skips it, which is fine: that's a
    // crash, not a clean shutdown.)
    let header = Header {
        node_id: args.id,
        session,
        seq,
        timestamp_ns: start.elapsed().as_nanos() as u64,
    };
    if let Ok(n) = encode(
        &Packet {
            header,
            body: Body::Heartbeat,
        },
        &mut buf,
    ) {
        transmit(&socket, &mut stats, &buf[..n]);
    }
    report(args.id, &vehicle, &stats, &faults.stats(), &rate, &commands);
    Ok(())
}

/// Most commands read per tick. Bounds the work a burst of uplink traffic
/// can add to one tick, and lets the acks live in a fixed-size array.
const MAX_COMMANDS_PER_TICK: usize = 8;

fn report(
    id: u16,
    v: &Vehicle,
    s: &SendStats,
    f: &FaultStats,
    rate: &RateLoop,
    c: &CommandHandler,
) {
    let r = rate.stats();
    println!(
        "node {id} t={:6.1}s alt={:8.1}m vel={:7.1}m/s temp={:5.1}C | sent {} send_err {} | \
         injected: drop {} dup {} reorder {} corrupt {} delay {} | \
         commands: ran {} repeats {} rejected {} | \
         ticks {} missed {} skipped {} late p50 {:?} p99 {:?} max {:?}",
        v.time_s,
        v.altitude_m,
        v.velocity_mps,
        v.temperature_c,
        s.sent,
        s.send_errors,
        f.dropped,
        f.duplicated,
        f.reordered,
        f.corrupted,
        f.delayed,
        c.executed,
        c.repeats,
        c.rejected,
        r.ticks,
        r.misses,
        r.skipped,
        rate.late_quantile(0.5),
        rate.late_quantile(0.99),
        r.max_late,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_open_and_close_on_time() {
        let s = |x| Duration::from_secs(x);
        assert!(!in_window(s(5), None, None));
        assert!(!in_window(s(4), Some(s(5)), None));
        assert!(in_window(s(500), Some(s(5)), None));
        assert!(in_window(s(5), Some(s(5)), Some(s(2))));
        assert!(!in_window(s(7), Some(s(5)), Some(s(2))));
    }

    #[test]
    fn probability_is_range_checked() {
        assert_eq!(probability("0.25"), Ok(0.25));
        assert!(probability("1.5").is_err());
        assert!(probability("-0.1").is_err());
        assert!(probability("NaN").is_err());
    }
}
