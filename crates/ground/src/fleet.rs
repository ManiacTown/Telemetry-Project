use std::collections::BTreeMap;
use std::fmt;
use std::time::Instant;

use proto::{
    channel, decode, AckStatus, Body, Command, DecodeError, Samples, SeqStats, SeqStatus, SeqWindow,
};

use crate::health::{Health, HealthConfig, HealthMonitor};
use crate::limits::{Level, LimitMonitor, Limits, DEFAULT_LIMITS};

/// How many past sessions per node we remember. Packets from them are late
/// stragglers from before a restart and get dropped. One would almost always
/// do; four covers a node that restarts several times in quick succession.
const RETIRED_SESSIONS: usize = 4;

/// Something worth logging, in the order it happened.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    NodeSeen {
        node: u16,
        session: u32,
    },
    Restarted {
        node: u16,
        old: u32,
        new: u32,
    },
    Health {
        node: u16,
        from: Health,
        to: Health,
    },
    Alarm {
        node: u16,
        channel: u16,
        from: Level,
        to: Level,
        value: f32,
    },
    /// The operator sent a command (first attempt).
    CommandSent {
        node: u16,
        cmd_id: u32,
        command: Command,
    },
    /// The node acknowledged a command.
    CommandAcked {
        node: u16,
        cmd_id: u32,
        command: Command,
        status: AckStatus,
        attempts: u32,
        /// From the first send to the ack, in ms.
        rtt_ms: f64,
    },
    /// No ack after every retry. The command may still have run: only the
    /// acks might have been lost.
    CommandFailed {
        node: u16,
        cmd_id: u32,
        command: Command,
        attempts: u32,
    },
}

/// A command as an operator would type it.
pub fn describe(command: Command) -> String {
    match command {
        Command::SetRate(hz) => format!("SET_RATE {hz}"),
        Command::SafeMode => "SAFE_MODE".to_string(),
    }
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Event::NodeSeen { node, session } => {
                write!(f, "node {node}: first contact, session {session:08x}")
            }
            Event::Restarted { node, old, new } => {
                write!(f, "node {node}: RESTARTED, session {old:08x} -> {new:08x}")
            }
            Event::Health { node, from, to } => write!(f, "node {node}: {from} -> {to}"),
            Event::Alarm {
                node,
                channel: ch,
                from,
                to,
                value,
            } => {
                let what = if to.is_alarm() { "ALARM" } else { "clear" };
                write!(
                    f,
                    "node {node}: {what} {} {from} -> {to} (value {value:.2})",
                    channel::name(*ch)
                )
            }
            Event::CommandSent {
                node,
                cmd_id,
                command,
            } => write!(f, "node {node}: command #{cmd_id} {} sent", describe(*command)),
            Event::CommandAcked {
                node,
                cmd_id,
                command,
                status,
                attempts,
                rtt_ms,
            } => {
                let verdict = match status {
                    AckStatus::Accepted => "ACCEPTED",
                    AckStatus::Rejected => "REJECTED",
                };
                write!(
                    f,
                    "node {node}: command #{cmd_id} {} {verdict} after {attempts} attempt(s), {rtt_ms:.1} ms",
                    describe(*command)
                )
            }
            Event::CommandFailed {
                node,
                cmd_id,
                command,
                attempts,
            } => write!(
                f,
                "node {node}: command #{cmd_id} {} NO ACK after {attempts} attempts (may or may not have run)",
                describe(*command)
            ),
        }
    }
}

/// What `Fleet::ingest` learned from a packet that decoded cleanly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Received {
    pub node: u16,
    pub status: Ingest,
    /// The ack it carried, if it was an ack from the node's current session.
    pub ack: Option<(u32, AckStatus)>,
}

/// What happened to a packet that decoded cleanly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ingest {
    /// Belongs to the node's current session; classified by its window.
    Seq(SeqStatus),
    /// From a session the node has since restarted out of. Dropped.
    RetiredSession,
}

/// Everything the ground knows about one node.
#[derive(Debug)]
pub struct NodeTracker {
    pub session: u32,
    /// Sequence window for the current session only.
    pub window: SeqWindow,
    /// Counts from sessions before the latest restart, so totals survive it.
    pub prior: SeqStats,
    pub restarts: u32,
    retired: [Option<u32>; RETIRED_SESSIONS],
    /// Packets dropped because they came from a retired session. A steady
    /// stream of these means two processes are using the same node ID.
    pub retired_session_packets: u64,
    pub health: HealthMonitor,
    pub alarms: Vec<LimitMonitor>,
    pub last_seen: Instant,
    pub last_telemetry: Samples,
    pub telemetry_packets: u64,
    pub heartbeats: u64,
    /// Packets since the last report, for a packets-per-second figure.
    pub interval_packets: u64,
}

impl NodeTracker {
    fn new(session: u32, now: Instant, health: HealthConfig, limits: &[Limits]) -> Self {
        Self {
            session,
            window: SeqWindow::new(),
            prior: SeqStats::default(),
            restarts: 0,
            retired: [None; RETIRED_SESSIONS],
            retired_session_packets: 0,
            health: HealthMonitor::new(health, now),
            alarms: limits.iter().copied().map(LimitMonitor::new).collect(),
            last_seen: now,
            last_telemetry: Samples::new(),
            telemetry_packets: 0,
            heartbeats: 0,
            interval_packets: 0,
        }
    }

    /// Counts across every session of this node.
    pub fn total_stats(&self) -> SeqStats {
        let (a, b) = (self.prior, self.window.stats());
        SeqStats {
            received: a.received + b.received,
            expected: a.expected + b.expected,
            duplicates: a.duplicates + b.duplicates,
            late: a.late + b.late,
            too_old: a.too_old + b.too_old,
        }
    }

    fn is_retired(&self, session: u32) -> bool {
        self.retired.contains(&Some(session))
    }

    /// Starts a new session: archives the old counters and remembers the old
    /// session ID so its stragglers are recognized. Alarms are kept: they
    /// describe the vehicle, which didn't change because its software
    /// restarted. New readings will clear them in the normal way.
    fn start_session(&mut self, session: u32, now: Instant) {
        self.prior = self.total_stats();
        self.retired.rotate_right(1);
        self.retired[0] = Some(self.session);
        self.session = session;
        self.window = SeqWindow::new();
        self.restarts += 1;
        self.health.on_new_session(now);
    }
}

/// Counts of each kind of decode failure. Separate counters, not one
/// "errors" total, so you can tell corruption from stray traffic.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DecodeErrorCounts {
    pub truncated: u64,
    pub trailing: u64,
    pub bad_magic: u64,
    pub bad_version: u64,
    pub bad_crc: u64,
    pub malformed: u64,
}

impl DecodeErrorCounts {
    fn count(&mut self, e: DecodeError) {
        let c = match e {
            DecodeError::Truncated { .. } => &mut self.truncated,
            DecodeError::TrailingBytes { .. } => &mut self.trailing,
            DecodeError::BadMagic(_) => &mut self.bad_magic,
            DecodeError::UnsupportedVersion(_) => &mut self.bad_version,
            DecodeError::BadCrc { .. } => &mut self.bad_crc,
            DecodeError::UnknownMsgType(_)
            | DecodeError::BadPayloadLen { .. }
            | DecodeError::BadSampleCount(_)
            | DecodeError::UnknownCommand(_)
            | DecodeError::UnknownAckStatus(_) => &mut self.malformed,
        };
        *c += 1;
    }

    pub fn total(&self) -> u64 {
        self.truncated
            + self.trailing
            + self.bad_magic
            + self.bad_version
            + self.bad_crc
            + self.malformed
    }
}

#[derive(Debug)]
pub struct Fleet {
    // BTreeMap so the report lists nodes in ID order.
    pub nodes: BTreeMap<u16, NodeTracker>,
    pub decode_errors: DecodeErrorCounts,
    health: HealthConfig,
    limits: Vec<Limits>,
    events: Vec<Event>,
}

impl Default for Fleet {
    fn default() -> Self {
        Self::new()
    }
}

impl Fleet {
    pub fn new() -> Self {
        Self::with_config(HealthConfig::default(), DEFAULT_LIMITS)
    }

    pub fn with_config(health: HealthConfig, limits: &[Limits]) -> Self {
        Self {
            nodes: BTreeMap::new(),
            decode_errors: DecodeErrorCounts::default(),
            health,
            limits: limits.to_vec(),
            events: Vec::new(),
        }
    }

    /// Events since the last call, oldest first.
    pub fn drain_events(&mut self) -> std::vec::Drain<'_, Event> {
        self.events.drain(..)
    }

    /// Records an event that didn't come from `ingest` or `tick` (the
    /// uplink's), so every event reaches the log in one ordered stream.
    pub fn push_event(&mut self, event: Event) {
        self.events.push(event);
    }

    /// Handles one received datagram.
    pub fn ingest(&mut self, bytes: &[u8], now: Instant) -> Result<Received, DecodeError> {
        let packet = decode(bytes).inspect_err(|e| self.decode_errors.count(*e))?;
        let h = packet.header;
        let id = h.node_id;

        // Destructure so the borrow of `nodes` and the push to `events` are
        // on separate fields; Rust allows that, but not two borrows of `self`.
        let Self {
            nodes,
            events,
            health,
            limits,
            ..
        } = self;

        let node = nodes.entry(id).or_insert_with(|| {
            events.push(Event::NodeSeen {
                node: id,
                session: h.session,
            });
            NodeTracker::new(h.session, now, *health, limits)
        });

        if h.session != node.session {
            if node.is_retired(h.session) {
                node.retired_session_packets += 1;
                return Ok(Received {
                    node: id,
                    status: Ingest::RetiredSession,
                    ack: None,
                });
            }
            // An unknown session can only come from a node that started
            // again: the CRC already proved the header wasn't corrupted.
            events.push(Event::Restarted {
                node: id,
                old: node.session,
                new: h.session,
            });
            node.start_session(h.session, now);
        }

        let status = node.window.observe(h.seq);
        // Duplicates and stale packets tell us nothing new: they don't count
        // as a sign of life (a stalled node's old packets can still be in
        // flight), and an old reading mustn't overwrite a newer one.
        let fresh = matches!(status, SeqStatus::First | SeqStatus::New { .. });

        node.last_seen = now;
        node.interval_packets += 1;
        let mut ack = None;
        match packet.body {
            Body::Telemetry(samples) => {
                node.telemetry_packets += 1;
                if fresh {
                    node.last_telemetry = samples;
                    node.health
                        .on_telemetry(now, samples.get(channel::LOOP_TIME_US));
                    for m in &mut node.alarms {
                        let Some(value) = samples.get(m.limits.channel) else {
                            continue;
                        };
                        if let Some((from, to)) = m.check(value) {
                            events.push(Event::Alarm {
                                node: id,
                                channel: m.limits.channel,
                                from,
                                to,
                                value,
                            });
                        }
                    }
                }
            }
            Body::Heartbeat => {
                node.heartbeats += 1;
                if fresh {
                    node.health.on_heartbeat(now);
                }
            }
            // Duplicated acks are passed on too: the uplink ignores acks for
            // commands it is no longer waiting for.
            Body::Ack { cmd_id, status } => ack = Some((cmd_id, status)),
            // Nodes don't send commands; one arriving here is ignored.
            Body::Command { .. } => {}
        }

        if let Some((from, to)) = node.health.update(now, node.window.stats()) {
            events.push(Event::Health { node: id, from, to });
        }
        Ok(Received {
            node: id,
            status: Ingest::Seq(status),
            ack,
        })
    }

    /// Re-evaluates every node's health. Call regularly even with no traffic:
    /// a node going silent produces no packets, only the passing of time.
    pub fn tick(&mut self, now: Instant) {
        for (&id, node) in &mut self.nodes {
            if let Some((from, to)) = node.health.update(now, node.window.stats()) {
                self.events.push(Event::Health { node: id, from, to });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use proto::{encode, Header, Packet, MAX_PACKET_LEN};
    use std::time::Duration;

    fn packet(node_id: u16, session: u32, seq: u32, body: Body) -> Vec<u8> {
        let p = Packet {
            header: Header {
                node_id,
                session,
                seq,
                timestamp_ns: 0,
            },
            body,
        };
        let mut buf = [0u8; MAX_PACKET_LEN];
        let n = encode(&p, &mut buf).unwrap();
        buf[..n].to_vec()
    }

    fn telemetry(node_id: u16, session: u32, seq: u32, ch: u16, value: f32) -> Vec<u8> {
        let mut s = Samples::new();
        s.push(ch, value);
        packet(node_id, session, seq, Body::Telemetry(s))
    }

    fn bytes(node_id: u16, seq: u32, alt: f32) -> Vec<u8> {
        telemetry(node_id, 0xA, seq, channel::ALTITUDE_M, alt)
    }

    fn health_events(f: &mut Fleet) -> Vec<(Health, Health)> {
        f.drain_events()
            .filter_map(|e| match e {
                Event::Health { from, to, .. } => Some((from, to)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn tracks_loss_per_node_independently() {
        let mut f = Fleet::new();
        let now = Instant::now();
        for seq in 0..100 {
            f.ingest(&bytes(1, seq, 0.0), now).unwrap();
            if seq % 10 != 5 {
                f.ingest(&bytes(2, seq, 0.0), now).unwrap(); // node 2 loses 10
            }
        }
        assert_eq!(f.nodes[&1].window.stats().lost(), 0);
        assert_eq!(f.nodes[&2].window.stats().lost(), 10);
    }

    #[test]
    fn five_nodes_are_tracked_separately() {
        let mut f = Fleet::new();
        let now = Instant::now();
        for seq in 0..50 {
            for id in 1..=5u16 {
                // Node k loses every packet whose seq is a multiple of 10 + k.
                if seq % 10 != u32::from(id) {
                    f.ingest(&bytes(id, seq, 0.0), now).unwrap();
                }
            }
        }
        assert_eq!(f.nodes.len(), 5);
        for id in 1..=5u16 {
            assert_eq!(f.nodes[&id].window.stats().lost(), 5, "node {id}");
        }
    }

    #[test]
    fn late_packet_does_not_overwrite_newer_reading() {
        let mut f = Fleet::new();
        let now = Instant::now();
        f.ingest(&bytes(1, 0, 10.0), now).unwrap();
        f.ingest(&bytes(1, 2, 30.0), now).unwrap();
        assert_eq!(
            f.ingest(&bytes(1, 1, 20.0), now).unwrap().status,
            Ingest::Seq(SeqStatus::Late)
        );
        assert_eq!(
            f.nodes[&1].last_telemetry.get(channel::ALTITUDE_M),
            Some(30.0)
        );
    }

    #[test]
    fn corrupt_and_stray_packets_are_counted_by_kind() {
        let mut f = Fleet::new();
        let now = Instant::now();
        let mut b = bytes(1, 0, 1.0);
        let last = b.len() - 1;
        b[last] ^= 0xff;
        assert!(f.ingest(&b, now).is_err());
        assert!(f
            .ingest(b"hello, is this the ground station?", now)
            .is_err());
        assert_eq!(f.decode_errors.bad_crc, 1);
        assert_eq!(f.decode_errors.bad_magic, 1);
        assert!(f.nodes.is_empty());
    }

    #[test]
    fn restart_is_a_new_session_not_a_flood_of_old_packets() {
        let mut f = Fleet::new();
        let now = Instant::now();
        for seq in 0..1000 {
            f.ingest(&bytes(1, seq, 0.0), now).unwrap();
        }
        // The node restarts: new session, seq back to 0. Week 2 read these
        // as TooOld and dropped them all.
        for seq in 0..100 {
            let r = f
                .ingest(&telemetry(1, 0xB, seq, channel::ALTITUDE_M, 0.0), now)
                .unwrap()
                .status;
            assert!(matches!(
                r,
                Ingest::Seq(SeqStatus::First | SeqStatus::New { .. })
            ));
        }
        let n = &f.nodes[&1];
        assert_eq!(n.restarts, 1);
        assert_eq!(n.session, 0xB);
        assert_eq!(n.window.stats().received, 100);
        assert_eq!(n.window.stats().too_old, 0);
        assert_eq!(n.total_stats().received, 1100);
        assert_eq!(n.total_stats().lost(), 0);
        let restarts: Vec<_> = f
            .drain_events()
            .filter(|e| matches!(e, Event::Restarted { .. }))
            .collect();
        assert_eq!(
            restarts,
            vec![Event::Restarted {
                node: 1,
                old: 0xA,
                new: 0xB
            }]
        );
    }

    #[test]
    fn straggler_from_old_session_does_not_flip_back() {
        let mut f = Fleet::new();
        let now = Instant::now();
        f.ingest(&bytes(1, 500, 0.0), now).unwrap();
        f.ingest(&telemetry(1, 0xB, 0, channel::ALTITUDE_M, 0.0), now)
            .unwrap();
        // A delayed packet from session A shows up after the restart.
        assert_eq!(
            f.ingest(&bytes(1, 501, 0.0), now).unwrap().status,
            Ingest::RetiredSession
        );
        let n = &f.nodes[&1];
        assert_eq!(n.session, 0xB);
        assert_eq!(n.restarts, 1);
        assert_eq!(n.retired_session_packets, 1);
    }

    #[test]
    fn killed_node_goes_stale_then_lost_on_tick() {
        let mut f = Fleet::new();
        let t0 = Instant::now();
        f.ingest(&bytes(1, 0, 0.0), t0).unwrap();
        f.ingest(&packet(1, 0xA, 1, Body::Heartbeat), t0).unwrap();
        // Ground polls every 100 ms while the node is dead.
        for step in 1..=40 {
            f.tick(t0 + Duration::from_millis(100 * step));
        }
        assert_eq!(
            health_events(&mut f),
            vec![
                (Health::Nominal, Health::Stale),
                (Health::Stale, Health::Lost)
            ]
        );
        assert_eq!(f.nodes[&1].health.state(), Health::Lost);
    }

    #[test]
    fn duplicate_heartbeat_is_not_a_sign_of_life() {
        let mut f = Fleet::new();
        let t0 = Instant::now();
        f.ingest(&packet(1, 0xA, 0, Body::Heartbeat), t0).unwrap();
        // The same heartbeat again, 4 s later (a network duplicate).
        let later = t0 + Duration::from_secs(4);
        f.ingest(&packet(1, 0xA, 0, Body::Heartbeat), later)
            .unwrap();
        assert_eq!(f.nodes[&1].health.state(), Health::Lost);
    }

    #[test]
    fn forced_overheat_raises_exactly_one_alarm() {
        let mut f = Fleet::new();
        let t0 = Instant::now();
        // 70 s at 100 Hz, temperature climbing 1.08 C/s from 22 C with noise.
        for seq in 0..7000u32 {
            let t = seq as f32 * 0.01;
            let noise = if seq % 2 == 0 { 0.1 } else { -0.1 };
            let temp = 22.0 + 1.08 * t + noise;
            let now = t0 + Duration::from_millis(u64::from(seq) * 10);
            f.ingest(&telemetry(1, 0xA, seq, channel::TEMPERATURE_C, temp), now)
                .unwrap();
        }
        let alarms: Vec<_> = f
            .drain_events()
            .filter_map(|e| match e {
                Event::Alarm {
                    channel, from, to, ..
                } => Some((channel, from, to)),
                _ => None,
            })
            .collect();
        let ch = channel::TEMPERATURE_C;
        assert_eq!(
            alarms,
            vec![
                (ch, Level::Normal, Level::YellowHigh),
                (ch, Level::YellowHigh, Level::RedHigh)
            ],
            "one alarm, escalated once, never flapping"
        );
    }

    #[test]
    fn alarms_are_independent_per_node() {
        let mut f = Fleet::new();
        let now = Instant::now();
        f.ingest(&telemetry(1, 0xA, 0, channel::TEMPERATURE_C, 70.0), now)
            .unwrap();
        f.ingest(&telemetry(2, 0xC, 0, channel::TEMPERATURE_C, 25.0), now)
            .unwrap();
        assert_eq!(f.nodes[&1].alarms[0].level, Level::RedHigh);
        assert_eq!(f.nodes[&2].alarms[0].level, Level::Normal);
    }
}
