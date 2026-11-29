use std::collections::BTreeMap;
use std::time::Instant;

use proto::{decode, Body, DecodeError, Samples, SeqStatus, SeqWindow};

/// Everything the ground knows about one node.
#[derive(Debug)]
pub struct NodeTracker {
    pub window: SeqWindow,
    pub last_seen: Instant,
    pub last_heartbeat: Option<Instant>,
    pub last_telemetry: Samples,
    pub telemetry_packets: u64,
    pub heartbeats: u64,
    /// Packets since the last report, for a packets-per-second figure.
    pub interval_packets: u64,
}

impl NodeTracker {
    fn new(now: Instant) -> Self {
        Self {
            window: SeqWindow::new(),
            last_seen: now,
            last_heartbeat: None,
            last_telemetry: Samples::new(),
            telemetry_packets: 0,
            heartbeats: 0,
            interval_packets: 0,
        }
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

#[derive(Debug, Default)]
pub struct Fleet {
    // BTreeMap so the report lists nodes in ID order.
    pub nodes: BTreeMap<u16, NodeTracker>,
    pub decode_errors: DecodeErrorCounts,
}

impl Fleet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Handles one received datagram.
    pub fn ingest(&mut self, bytes: &[u8], now: Instant) -> Result<SeqStatus, DecodeError> {
        let packet = decode(bytes).inspect_err(|e| self.decode_errors.count(*e))?;
        let node = self
            .nodes
            .entry(packet.header.node_id)
            .or_insert_with(|| NodeTracker::new(now));

        let status = node.window.observe(packet.header.seq);
        // Duplicates and stale packets tell us nothing new; don't let an old
        // reading overwrite a newer one.
        let fresh = matches!(status, SeqStatus::First | SeqStatus::New { .. });

        node.last_seen = now;
        node.interval_packets += 1;
        match packet.body {
            Body::Telemetry(samples) => {
                node.telemetry_packets += 1;
                if fresh {
                    node.last_telemetry = samples;
                }
            }
            Body::Heartbeat => {
                node.heartbeats += 1;
                node.last_heartbeat = Some(now);
            }
            // The uplink isn't built yet (week 5); acks are counted as packets only.
            Body::Command { .. } | Body::Ack { .. } => {}
        }
        Ok(status)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use proto::{channel, encode, Header, Packet, MAX_PACKET_LEN};

    fn bytes(node_id: u16, seq: u32, alt: f32) -> Vec<u8> {
        let mut s = Samples::new();
        s.push(channel::ALTITUDE_M, alt);
        let p = Packet {
            header: Header {
                node_id,
                seq,
                timestamp_ns: 0,
            },
            body: Body::Telemetry(s),
        };
        let mut buf = [0u8; MAX_PACKET_LEN];
        let n = encode(&p, &mut buf).unwrap();
        buf[..n].to_vec()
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
    fn late_packet_does_not_overwrite_newer_reading() {
        let mut f = Fleet::new();
        let now = Instant::now();
        f.ingest(&bytes(1, 0, 10.0), now).unwrap();
        f.ingest(&bytes(1, 2, 30.0), now).unwrap();
        assert_eq!(f.ingest(&bytes(1, 1, 20.0), now).unwrap(), SeqStatus::Late);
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
}
