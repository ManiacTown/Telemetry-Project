use std::time::{Duration, Instant};

use proto::channel;

use crate::fleet::{Fleet, NodeTracker};

/// Active alarms on a node, as "channel LEVEL" strings.
pub fn active_alarms(node: &NodeTracker) -> Vec<String> {
    node.alarms
        .iter()
        .filter(|m| m.level.is_alarm())
        .map(|m| format!("{} {}", channel::name(m.limits.channel), m.level))
        .collect()
}

/// Prints one row per node. `interval` is the time since the last table,
/// for packets per second; the per-interval counters are reset.
pub fn print_table(fleet: &mut Fleet, now: Instant, interval: Duration) {
    // The final table can follow a regular one within the same instant;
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
            now.saturating_duration_since(node.last_seen).as_millis(),
            active_alarms(node).join(", "),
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
