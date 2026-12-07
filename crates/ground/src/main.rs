use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, IsTerminal};
use std::net::{SocketAddr, UdpSocket};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use ground::dashboard::{self, Snapshot};
use ground::fleet::Event;
use ground::health::HealthConfig;
use ground::processor::Processor;
use ground::receiver::{self, Datagram};
use ground::record::{self, Record, Settings};
use ground::uplink::UplinkConfig;
use ground::{operator, recorder, report, web};
use ringbuf::Producer;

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
    /// Record everything to this file, for `replay`.
    #[arg(long)]
    record: Option<std::path::PathBuf>,
    /// Start six simulated nodes and run a scripted fault scenario.
    #[arg(long)]
    demo: bool,
    /// Print the event log and a status table instead of the dashboard.
    #[arg(long)]
    plain: bool,
    /// Serves a live browser dashboard (and lets the demo be started from
    /// it) at this address, e.g. 127.0.0.1:8090. Off by default.
    #[arg(long)]
    web: Option<String>,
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

/// How often node health is re-evaluated and command retries are checked.
const TICK_EVERY: Duration = Duration::from_millis(10);

/// How long the processor sleeps when there's nothing to do.
const IDLE_NAP: Duration = Duration::from_millis(1);

/// How often the processor publishes a snapshot for the dashboard.
const SNAPSHOT_EVERY: Duration = Duration::from_millis(100);

/// Records the recorder's ring holds. Packets arrive at ~100/s per node, so
/// this is many seconds of slack for a slow disk.
const RECORD_RING: usize = 16_384;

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

/// This run's session ID, so nodes can tell a restarted ground's command IDs
/// (which start over at 1) from repeats. Doesn't need to be secret, only
/// different each run: the clock's nanoseconds mixed with the process ID.
fn ground_session() -> u32 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    nanos ^ std::process::id().rotate_left(16)
}

fn join<T>(h: thread::JoinHandle<std::io::Result<T>>, name: &str) -> std::io::Result<T> {
    match h.join() {
        Ok(r) => r,
        Err(_) => Err(std::io::Error::other(format!("{name} thread panicked"))),
    }
}

/// Hands a record to the recorder, if recording.
fn record(tx: &mut Option<Producer<Record>>, r: Option<Record>) {
    if let (Some(tx), Some(r)) = (tx.as_mut(), r) {
        // The ring counts its own drops.
        let _ = tx.push(r);
    }
}

fn run(args: &Args) -> std::io::Result<()> {
    let socket = UdpSocket::bind(&args.listen)?;
    let port = socket.local_addr()?.port();
    let send_socket = socket.try_clone()?;
    let tui = !args.plain && std::io::stdout().is_terminal();
    if !tui {
        println!("ground station listening on {}", socket.local_addr()?);
    }

    let settings = Settings {
        health: HealthConfig {
            stale_after: Duration::from_millis(args.stale_ms),
            lost_after: Duration::from_millis(args.lost_ms),
            max_late_us: (args.late_ms * 1000.0) as f32,
            late_enter: args.late_pct / 100.0,
            late_exit: args.late_pct / 200.0,
            ..HealthConfig::default()
        },
        uplink: UplinkConfig::default(),
        session: ground_session(),
    };
    let start = Instant::now();
    let mut processor = Processor::new(settings, start);
    let stop = Arc::new(AtomicBool::new(false));

    // Receiver thread -> ring buffer -> this (processor) thread.
    let (tx, mut rx) = ringbuf::channel::<Datagram>(args.ring_capacity);
    let receiver = {
        let stop = Arc::clone(&stop);
        thread::Builder::new()
            .name("receiver".into())
            .spawn(move || receiver::run(socket, tx, stop))?
    };

    // This thread -> ring buffer -> recorder thread -> file.
    let (mut rec_tx, recorder) = match &args.record {
        Some(path) => {
            let file = BufWriter::new(File::create(path)?);
            let writer = record::Writer::new(file, &settings)?;
            let (tx, rx) = ringbuf::channel::<Record>(RECORD_RING);
            let stop = Arc::clone(&stop);
            let h = thread::Builder::new()
                .name("recorder".into())
                .spawn(move || recorder::run(writer, rx, stop))?;
            if !tui {
                println!("recording to {}", path.display());
            }
            (Some(tx), Some(h))
        }
        None => (None, None),
    };

    // Operator commands: typed into the dashboard, or read from stdin. The
    // stdin reader isn't joined: it may be blocked on a terminal read, and it
    // ends by itself once the station's end of the channel is gone.
    let (order_tx, orders) = mpsc::channel();
    let shared = Arc::new(Mutex::new(Snapshot {
        recording: args.record.as_ref().map(|p| p.display().to_string()),
        ..Snapshot::default()
    }));
    let dashboard = if tui {
        let (shared, orders, stop) = (Arc::clone(&shared), order_tx.clone(), Arc::clone(&stop));
        Some(
            thread::Builder::new()
                .name("dashboard".into())
                .spawn(move || dashboard::run(shared, orders, stop))?,
        )
    } else {
        operator::spawn_stdin(start, order_tx.clone())?;
        None
    };
    let demo_ctl = web::DemoControl::new(
        format!("127.0.0.1:{port}"),
        start,
        order_tx.clone(),
        Arc::clone(&stop),
    );
    drop(order_tx);
    if args.demo {
        demo_ctl.try_start()?;
    }
    let web_server = match &args.web {
        Some(addr) => {
            let (addr, shared, demo_ctl, stop) = (
                addr.clone(),
                Arc::clone(&shared),
                demo_ctl.clone(),
                Arc::clone(&stop),
            );
            Some(
                thread::Builder::new()
                    .name("web".into())
                    .spawn(move || web::run(&addr, shared, demo_ctl, stop))?,
            )
        }
        None => None,
    };

    let mut send = |addr: SocketAddr, bytes: &[u8]| {
        // A send can fail if the node's address is gone; the uplink's
        // retries and failure report cover it.
        let _ = send_socket.send_to(bytes, addr);
    };

    let report_every = Duration::from_secs_f64(args.report_every);
    let mut last_report = start;
    let mut last_tick = start;
    let mut last_snapshot = start;
    let mut snapshot = Snapshot {
        recording: args.record.as_ref().map(|p| p.display().to_string()),
        ..Snapshot::default()
    };
    let mut command_rtt: BTreeMap<u16, f64> = BTreeMap::new();
    let publish = tui || args.web.is_some();

    // The order of calls below is the order they are recorded in, and so the
    // order replay repeats them in.
    loop {
        // Drain the ring completely before judging health. After a pause,
        // it holds packets from every node; judging after only some of them
        // would call the others STALE.
        let mut idle = true;
        while let Some(d) = rx.pop() {
            idle = false;
            processor.on_packet(d.at, Some(d.from), d.payload());
            record(&mut rec_tx, Record::packet(processor.ns(d.at), d.payload()));
        }

        while let Ok(order) = orders.try_recv() {
            let now = Instant::now();
            match processor.submit(order.node, order.command, now, &mut send) {
                Ok(()) => record(
                    &mut rec_tx,
                    Some(Record::Command {
                        t_ns: processor.ns(now),
                        node: order.node,
                        command: order.command,
                    }),
                ),
                Err(e) => {
                    if !tui {
                        eprintln!("command not sent: {e}");
                    }
                    if publish {
                        snapshot.push_event(format!("command not sent: {e}"));
                    }
                }
            }
        }

        // Check health and retries regularly, packet or not: a node that has
        // gone silent only shows up as time passing, never as a packet.
        let now = Instant::now();
        if now.duration_since(last_tick) >= TICK_EVERY {
            processor.on_tick(now, &mut send);
            record(
                &mut rec_tx,
                Some(Record::Tick {
                    t_ns: processor.ns(now),
                }),
            );
            last_tick = now;
        }
        for event in processor.drain_events() {
            if let Event::CommandAcked { node, rtt_ms, .. } = &event {
                command_rtt.insert(*node, *rtt_ms);
            }
            let line = format!("[{:9.3}s] {event}", now.duration_since(start).as_secs_f64());
            if !tui {
                println!("{line}");
            }
            if publish {
                snapshot.push_event(line);
            }
        }

        if publish && now.duration_since(last_snapshot) >= SNAPSHOT_EVERY {
            snapshot.elapsed = now.duration_since(start);
            snapshot.nodes = dashboard::rows(
                &mut processor.fleet,
                now.duration_since(last_snapshot),
                &command_rtt,
            );
            snapshot.ring = Some(rx.stats());
            snapshot.decode_errors = processor.fleet.decode_errors.total();
            snapshot.commands_pending = processor.uplink.pending();
            snapshot.recorder_dropped = rec_tx
                .as_ref()
                .map(|r| r.stats().evicted + r.stats().rejected)
                .unwrap_or(0);
            // Hold the lock only for this copy.
            match shared.lock() {
                Ok(mut s) => s.clone_from(&snapshot),
                Err(poisoned) => poisoned.into_inner().clone_from(&snapshot),
            }
            last_snapshot = now;
        }
        if !tui && now.duration_since(last_report) >= report_every {
            print_status(
                &mut processor,
                &rx.stats(),
                rec_tx.as_ref(),
                now,
                last_report,
            );
            last_report = now;
        }

        // Acquire: pairs with the dashboard's Release when the operator quits.
        if stop.load(Ordering::Acquire)
            || args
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

    // Release: the recorder must see every record pushed above once it sees
    // the flag (see recorder::run).
    stop.store(true, Ordering::Release);
    // The dashboard first: it gives the terminal back before we print.
    if let Some(h) = dashboard {
        join(h, "dashboard")?;
    }
    demo_ctl.join_if_started();
    if let Some(h) = web_server {
        if h.join().is_err() {
            eprintln!("web thread panicked");
        }
    }
    let rx_stats = join(receiver, "receiver")?;
    let rec_stats = recorder.map(|h| join(h, "recorder")).transpose()?;

    let now = Instant::now();
    println!("\nfinal:");
    print_status(
        &mut processor,
        &rx.stats(),
        rec_tx.as_ref(),
        now,
        last_report,
    );
    println!(
        "receiver: {} datagrams, {} survivable socket errors",
        rx_stats.datagrams, rx_stats.socket_errors
    );
    if let (Some(s), Some(tx)) = (rec_stats, rec_tx.as_ref()) {
        let dropped = tx.stats().evicted + tx.stats().rejected;
        println!(
            "recorder: {} records written{}",
            s.records,
            if dropped > 0 {
                format!(", {dropped} DROPPED (recording incomplete)")
            } else {
                String::new()
            }
        );
    }
    Ok(())
}

fn print_status(
    processor: &mut Processor,
    ring: &ringbuf::Stats,
    recorder: Option<&Producer<Record>>,
    now: Instant,
    last_report: Instant,
) {
    report::print_table(&mut processor.fleet, now, now.duration_since(last_report));
    println!(
        "ring buffer: {}/{} queued, {} oldest dropped, {} newest dropped | commands pending: {}",
        ring.len,
        ring.capacity,
        ring.evicted,
        ring.rejected,
        processor.uplink.pending()
    );
    if let Some(r) = recorder {
        let s = r.stats();
        if s.evicted + s.rejected > 0 {
            println!(
                "RECORDER BEHIND: {} records dropped",
                s.evicted + s.rejected
            );
        }
    }
}
