//! End to end on localhost: the real `node` binary sends to the ground
//! station's real receiver thread, ring buffer and processor over UDP.
//!
//! With a fixed seed and 5% injected drop, the ground must count exactly the
//! packets the node says it dropped: not about 5%, the same number. That
//! holds because every dropped packet still used up a sequence number, and
//! the node's closing heartbeat (which bypasses fault injection) carries the
//! last one, so even drops at the very end show up as a gap.

use std::net::UdpSocket;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ground::health::HealthConfig;
use ground::processor::Processor;
use ground::receiver::{self, Datagram};
use ground::record::Settings;
use ground::uplink::UplinkConfig;

/// Runs one node to completion against an in-process ground station and
/// returns (ground's lost count, node's injected-drop count, ground's
/// received count, node's sent count).
fn run_node(extra_args: &[&str]) -> (u64, u64, u64, u64) {
    let socket = match UdpSocket::bind("127.0.0.1:0") {
        Ok(s) => s,
        Err(e) => panic!("bind: {e}"),
    };
    let addr = match socket.local_addr() {
        Ok(a) => a,
        Err(e) => panic!("{e}"),
    };
    let (tx, mut rx) = ringbuf::channel::<Datagram>(8192);
    let stop = Arc::new(AtomicBool::new(false));
    let receiver = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || receiver::run(socket, tx, stop))
    };

    let out = Command::new(env!("CARGO_BIN_EXE_node"))
        .args([
            "--id",
            "7",
            "--ground",
            &addr.to_string(),
            "--duration",
            "3",
        ])
        .args(extra_args)
        .output();
    let out = match out {
        Ok(o) => o,
        Err(e) => panic!("running node: {e}"),
    };
    assert!(out.status.success(), "node failed: {out:?}");
    // Let the last datagrams reach the ring.
    thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::Relaxed);
    match receiver.join() {
        Ok(Ok(_)) => {}
        other => panic!("receiver: {other:?}"),
    }

    let settings = Settings {
        health: HealthConfig::default(),
        uplink: UplinkConfig::default(),
        session: 1,
    };
    let mut p = Processor::new(settings, Instant::now());
    while let Some(d) = rx.pop() {
        p.on_packet(d.at, None, d.payload());
    }
    assert_eq!(rx.stats().evicted, 0, "the ring must not drop anything");
    let stats = match p.fleet.nodes.get(&7) {
        Some(n) => n.total_stats(),
        None => panic!("no packets from node 7"),
    };

    // The node's last line: "... sent N ... injected: drop M ...".
    let stdout = String::from_utf8_lossy(&out.stdout);
    let last = stdout.lines().last().unwrap_or_default();
    let number_after = |key: &str| -> u64 {
        last.split(key)
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("no {key:?} in {last:?}"))
    };
    (
        stats.lost(),
        number_after("injected: drop "),
        stats.received,
        number_after("| sent "),
    )
}

#[test]
fn ground_counts_exactly_the_packets_the_node_dropped() {
    let (lost, dropped, received, sent) = run_node(&["--seed", "7", "--drop-rate", "0.05"]);
    println!("node: sent {sent}, dropped {dropped}; ground: received {received}, lost {lost}");
    assert!(dropped > 0);
    assert_eq!(lost, dropped);
    assert_eq!(received, sent);
}

#[test]
fn same_seed_same_drops() {
    let a = run_node(&["--seed", "11", "--drop-rate", "0.05", "--rate", "200"]);
    let b = run_node(&["--seed", "11", "--drop-rate", "0.05", "--rate", "200"]);
    // The same seed drops the same sequence numbers. A run can end a tick
    // earlier or later than the other (OS scheduling), so the totals may
    // differ by the one packet that tick would have dropped, never more.
    assert!(a.1.abs_diff(b.1) <= 1, "{a:?} vs {b:?}");
    // And each run's ground count is exact.
    assert_eq!(a.0, a.1);
    assert_eq!(b.0, b.1);
}
