use std::time::{Duration, Instant};

use proto::{AckStatus, Body, Command, Header, Packet};

use crate::fleet::Event;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UplinkConfig {
    /// Wait this long for an ack before resending.
    pub timeout: Duration,
    /// Resends after the first attempt.
    pub max_retries: u32,
}

impl Default for UplinkConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_millis(200),
            max_retries: 3,
        }
    }
}

#[derive(Debug, Clone)]
struct Pending {
    node: u16,
    cmd_id: u32,
    command: Command,
    first_sent: Instant,
    last_sent: Instant,
    attempts: u32,
}

/// A packet to put on the wire, and which node it's for.
#[derive(Debug, Clone, PartialEq)]
pub struct Outgoing {
    pub node: u16,
    pub packet: Packet,
}

#[derive(Debug)]
pub struct Uplink {
    cfg: UplinkConfig,
    /// This ground station run's session. Nodes remember (session, cmd_id)
    /// pairs, so a restarted ground whose IDs start over at 1 isn't mistaken
    /// for a stream of duplicates.
    session: u32,
    next_cmd_id: u32,
    /// Sequence number of the next uplink packet. Each resend is a new
    /// packet (new seq) carrying the same command ID.
    seq: u32,
    pending: Vec<Pending>,
    /// Acks for commands no longer pending (duplicates, or too late).
    pub stray_acks: u64,
}

impl Uplink {
    pub fn new(cfg: UplinkConfig, session: u32) -> Self {
        Self {
            cfg,
            session,
            next_cmd_id: 1,
            seq: 0,
            pending: Vec::new(),
            stray_acks: 0,
        }
    }

    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    fn packet(&mut self, node: u16, cmd_id: u32, command: Command, now_ns: u64) -> Outgoing {
        let header = Header {
            node_id: node,
            session: self.session,
            seq: self.seq,
            timestamp_ns: now_ns,
        };
        self.seq = self.seq.wrapping_add(1);
        Outgoing {
            node,
            packet: Packet {
                header,
                body: Body::Command { cmd_id, command },
            },
        }
    }

    /// Queues a new command and returns its first transmission.
    /// `now_ns` is the ground's clock for the packet header.
    pub fn submit(
        &mut self,
        node: u16,
        command: Command,
        now: Instant,
        now_ns: u64,
        events: &mut Vec<Event>,
    ) -> Outgoing {
        let cmd_id = self.next_cmd_id;
        // Skip 0 on wrap-around so an ID is never "unset"-looking.
        self.next_cmd_id = self.next_cmd_id.wrapping_add(1).max(1);
        self.pending.push(Pending {
            node,
            cmd_id,
            command,
            first_sent: now,
            last_sent: now,
            attempts: 1,
        });
        events.push(Event::CommandSent {
            node,
            cmd_id,
            command,
        });
        self.packet(node, cmd_id, command, now_ns)
    }

    /// Handles an ack from `node`. Acks for anything not pending (a
    /// duplicate, or one arriving after we gave up) are counted and ignored.
    pub fn on_ack(
        &mut self,
        node: u16,
        cmd_id: u32,
        status: AckStatus,
        now: Instant,
        events: &mut Vec<Event>,
    ) {
        let Some(i) = self
            .pending
            .iter()
            .position(|p| p.node == node && p.cmd_id == cmd_id)
        else {
            self.stray_acks += 1;
            return;
        };
        let p = self.pending.swap_remove(i);
        events.push(Event::CommandAcked {
            node,
            cmd_id,
            command: p.command,
            status,
            attempts: p.attempts,
            rtt_ms: now.saturating_duration_since(p.first_sent).as_secs_f64() * 1e3,
        });
    }

    /// Resends whatever has waited `timeout` without an ack, and gives up on
    /// commands out of retries. Call regularly.
    pub fn poll(&mut self, now: Instant, now_ns: u64, events: &mut Vec<Event>) -> Vec<Outgoing> {
        let mut resend = Vec::new();
        let cfg = self.cfg;
        // Commands out of retries, oldest first, so events come out in a
        // stable order (this order is what replay must reproduce).
        let mut i = 0;
        while i < self.pending.len() {
            let p = &mut self.pending[i];
            if now.saturating_duration_since(p.last_sent) < cfg.timeout {
                i += 1;
                continue;
            }
            if p.attempts > cfg.max_retries {
                let p = self.pending.remove(i);
                events.push(Event::CommandFailed {
                    node: p.node,
                    cmd_id: p.cmd_id,
                    command: p.command,
                    attempts: p.attempts,
                });
                continue;
            }
            p.attempts += 1;
            p.last_sent = now;
            let (node, cmd_id, command) = (p.node, p.cmd_id, p.command);
            resend.push((node, cmd_id, command));
            i += 1;
        }
        resend
            .into_iter()
            .map(|(node, cmd_id, command)| self.packet(node, cmd_id, command, now_ns))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn cmd_id(o: &Outgoing) -> u32 {
        match o.packet.body {
            Body::Command { cmd_id, .. } => cmd_id,
            _ => 0,
        }
    }

    #[test]
    fn acked_command_is_not_resent() {
        let t0 = Instant::now();
        let mut u = Uplink::new(UplinkConfig::default(), 7);
        let mut ev = Vec::new();
        let first = u.submit(3, Command::SetRate(50), t0, 0, &mut ev);
        assert_eq!(first.node, 3);
        assert_eq!(first.packet.header.session, 7);
        u.on_ack(3, cmd_id(&first), AckStatus::Accepted, t0 + ms(30), &mut ev);
        assert!(u.poll(t0 + ms(1000), 0, &mut ev).is_empty());
        assert_eq!(u.pending(), 0);
        assert!(matches!(
            ev.last(),
            Some(Event::CommandAcked { attempts: 1, rtt_ms, .. }) if (*rtt_ms - 30.0).abs() < 1e-9
        ));
    }

    #[test]
    fn unacked_command_is_resent_every_200ms_then_fails_after_3_retries() {
        let t0 = Instant::now();
        let mut u = Uplink::new(UplinkConfig::default(), 7);
        let mut ev = Vec::new();
        let first = u.submit(1, Command::SafeMode, t0, 0, &mut ev);
        assert!(u.poll(t0 + ms(199), 0, &mut ev).is_empty());
        let mut resends = Vec::new();
        for k in 1..=3 {
            let out = u.poll(t0 + ms(200 * k), 0, &mut ev);
            assert_eq!(out.len(), 1, "retry {k}");
            assert_eq!(cmd_id(&out[0]), cmd_id(&first), "same command ID");
            resends.push(out[0].packet.header.seq);
        }
        // Every resend is a new packet.
        assert_eq!(resends, vec![1, 2, 3]);
        // 200 ms after the third retry: give up.
        assert!(u.poll(t0 + ms(800), 0, &mut ev).is_empty());
        assert_eq!(u.pending(), 0);
        assert!(matches!(
            ev.last(),
            Some(Event::CommandFailed { attempts: 4, .. })
        ));
    }

    #[test]
    fn duplicate_and_late_acks_are_ignored() {
        let t0 = Instant::now();
        let mut u = Uplink::new(UplinkConfig::default(), 7);
        let mut ev = Vec::new();
        let c = u.submit(1, Command::SafeMode, t0, 0, &mut ev);
        u.on_ack(1, cmd_id(&c), AckStatus::Accepted, t0, &mut ev);
        u.on_ack(1, cmd_id(&c), AckStatus::Accepted, t0, &mut ev);
        u.on_ack(2, 99, AckStatus::Accepted, t0, &mut ev);
        assert_eq!(u.stray_acks, 2);
        let acked = ev
            .iter()
            .filter(|e| matches!(e, Event::CommandAcked { .. }))
            .count();
        assert_eq!(acked, 1);
    }

    #[test]
    fn ack_from_the_wrong_node_does_not_count() {
        let t0 = Instant::now();
        let mut u = Uplink::new(UplinkConfig::default(), 7);
        let mut ev = Vec::new();
        let c = u.submit(1, Command::SafeMode, t0, 0, &mut ev);
        u.on_ack(2, cmd_id(&c), AckStatus::Accepted, t0, &mut ev);
        assert_eq!(u.pending(), 1);
    }

    #[test]
    fn command_ids_are_unique_and_never_zero() {
        let t0 = Instant::now();
        let mut u = Uplink::new(UplinkConfig::default(), 7);
        u.next_cmd_id = u32::MAX;
        let mut ev = Vec::new();
        let a = u.submit(1, Command::SafeMode, t0, 0, &mut ev);
        let b = u.submit(1, Command::SafeMode, t0, 0, &mut ev);
        assert_eq!(cmd_id(&a), u32::MAX);
        assert_eq!(cmd_id(&b), 1);
    }
}
