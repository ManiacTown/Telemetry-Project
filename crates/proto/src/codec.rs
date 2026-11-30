use crate::packet::{AckStatus, Body, Command, Header, MsgType, Packet, Samples, MAX_SAMPLES};
use crate::{DecodeError, EncodeError, HEADER_LEN, MAGIC, PROTOCOL_VERSION};

const SAMPLE_LEN: usize = 6; // u16 channel + f32 value
const COMMAND_PAYLOAD_LEN: usize = 7; // u32 cmd_id + u8 code + u16 arg
const ACK_PAYLOAD_LEN: usize = 5; // u32 cmd_id + u8 status
const CRC_OFFSET: usize = 24;

const CMD_SET_RATE: u8 = 1;
const CMD_SAFE_MODE: u8 = 2;

fn payload_len(body: &Body) -> usize {
    match body {
        Body::Telemetry(s) => 1 + s.len() * SAMPLE_LEN,
        Body::Heartbeat => 0,
        Body::Command { .. } => COMMAND_PAYLOAD_LEN,
        Body::Ack { .. } => ACK_PAYLOAD_LEN,
    }
}

/// CRC-32 over the header (minus the CRC field itself) and the payload.
fn checksum(header_without_crc: &[u8], payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(header_without_crc);
    h.update(payload);
    h.finalize()
}

/// Writes `packet` into `out` and returns how many bytes it used
pub fn encode(packet: &Packet, out: &mut [u8]) -> Result<usize, EncodeError> {
    let plen = payload_len(&packet.body);
    let total = HEADER_LEN + plen;
    if out.len() < total {
        return Err(EncodeError::BufferTooSmall {
            needed: total,
            got: out.len(),
        });
    }
    let buf = &mut out[..total];
    let Header {
        node_id,
        session,
        seq,
        timestamp_ns,
    } = packet.header;

    buf[0..2].copy_from_slice(&MAGIC.to_le_bytes());
    buf[2] = PROTOCOL_VERSION;
    buf[3] = packet.body.msg_type() as u8;
    buf[4..6].copy_from_slice(&node_id.to_le_bytes());
    // plen is at most 1 + 64 * 6 = 385, so it always fits in a u16.
    buf[6..8].copy_from_slice(&(plen as u16).to_le_bytes());
    buf[8..12].copy_from_slice(&session.to_le_bytes());
    buf[12..16].copy_from_slice(&seq.to_le_bytes());
    buf[16..24].copy_from_slice(&timestamp_ns.to_le_bytes());

    let payload = &mut buf[HEADER_LEN..];
    match &packet.body {
        Body::Telemetry(samples) => {
            payload[0] = samples.len() as u8;
            for (i, s) in samples.as_slice().iter().enumerate() {
                let o = 1 + i * SAMPLE_LEN;
                payload[o..o + 2].copy_from_slice(&s.channel.to_le_bytes());
                payload[o + 2..o + 6].copy_from_slice(&s.value.to_le_bytes());
            }
        }
        Body::Heartbeat => {}
        Body::Command { cmd_id, command } => {
            let (code, arg) = match command {
                Command::SetRate(hz) => (CMD_SET_RATE, *hz),
                Command::SafeMode => (CMD_SAFE_MODE, 0),
            };
            payload[0..4].copy_from_slice(&cmd_id.to_le_bytes());
            payload[4] = code;
            payload[5..7].copy_from_slice(&arg.to_le_bytes());
        }
        Body::Ack { cmd_id, status } => {
            payload[0..4].copy_from_slice(&cmd_id.to_le_bytes());
            payload[4] = *status as u8;
        }
    }

    let crc = checksum(&buf[..CRC_OFFSET], &buf[HEADER_LEN..]);
    buf[CRC_OFFSET..HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
    Ok(total)
}

fn u16_at(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn u64_at(b: &[u8], o: usize) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[o..o + 8]);
    u64::from_le_bytes(a)
}

pub fn decode(buf: &[u8]) -> Result<Packet, DecodeError> {
    if buf.len() < HEADER_LEN {
        return Err(DecodeError::Truncated {
            needed: HEADER_LEN,
            got: buf.len(),
        });
    }
    let magic = u16_at(buf, 0);
    if magic != MAGIC {
        return Err(DecodeError::BadMagic(magic));
    }
    if buf[2] != PROTOCOL_VERSION {
        return Err(DecodeError::UnsupportedVersion(buf[2]));
    }
    let plen = u16_at(buf, 6) as usize;
    let total = HEADER_LEN + plen;
    if buf.len() < total {
        return Err(DecodeError::Truncated {
            needed: total,
            got: buf.len(),
        });
    }
    if buf.len() > total {
        return Err(DecodeError::TrailingBytes {
            expected: total,
            got: buf.len(),
        });
    }

    let expected = u32_at(buf, CRC_OFFSET);
    let computed = checksum(&buf[..CRC_OFFSET], &buf[HEADER_LEN..]);
    if expected != computed {
        return Err(DecodeError::BadCrc { expected, computed });
    }

    let type_byte = buf[3];
    let msg_type = MsgType::from_u8(type_byte).ok_or(DecodeError::UnknownMsgType(type_byte))?;
    let header = Header {
        node_id: u16_at(buf, 4),
        session: u32_at(buf, 8),
        seq: u32_at(buf, 12),
        timestamp_ns: u64_at(buf, 16),
    };
    let payload = &buf[HEADER_LEN..];
    let bad_len = DecodeError::BadPayloadLen {
        msg_type: type_byte,
        len: plen,
    };

    let body = match msg_type {
        MsgType::Telemetry => {
            let count = *payload.first().ok_or(bad_len)?;
            if count as usize > MAX_SAMPLES || plen != 1 + count as usize * SAMPLE_LEN {
                return Err(DecodeError::BadSampleCount(count));
            }
            let mut samples = Samples::new();
            for i in 0..count as usize {
                let o = 1 + i * SAMPLE_LEN;
                let value = f32::from_bits(u32_at(payload, o + 2));
                samples.push(u16_at(payload, o), value);
            }
            Body::Telemetry(samples)
        }
        MsgType::Heartbeat => {
            if plen != 0 {
                return Err(bad_len);
            }
            Body::Heartbeat
        }
        MsgType::Command => {
            if plen != COMMAND_PAYLOAD_LEN {
                return Err(bad_len);
            }
            let cmd_id = u32_at(payload, 0);
            let command = match payload[4] {
                CMD_SET_RATE => Command::SetRate(u16_at(payload, 5)),
                CMD_SAFE_MODE => Command::SafeMode,
                c => return Err(DecodeError::UnknownCommand(c)),
            };
            Body::Command { cmd_id, command }
        }
        MsgType::Ack => {
            if plen != ACK_PAYLOAD_LEN {
                return Err(bad_len);
            }
            let status = match payload[4] {
                0 => AckStatus::Accepted,
                1 => AckStatus::Rejected,
                s => return Err(DecodeError::UnknownAckStatus(s)),
            };
            Body::Ack {
                cmd_id: u32_at(payload, 0),
                status,
            }
        }
    };
    Ok(Packet { header, body })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::MAX_PACKET_LEN;

    fn header() -> Header {
        Header {
            node_id: 7,
            session: 0xDEAD_BEEF,
            seq: 42,
            timestamp_ns: 123_456_789,
        }
    }

    fn telemetry() -> Packet {
        let mut s = Samples::new();
        s.push(crate::channel::ALTITUDE_M, 1234.5);
        s.push(crate::channel::VELOCITY_MPS, -3.25);
        Packet {
            header: header(),
            body: Body::Telemetry(s),
        }
    }

    fn encoded(p: &Packet) -> Vec<u8> {
        let mut buf = [0u8; MAX_PACKET_LEN];
        let n = encode(p, &mut buf).unwrap();
        buf[..n].to_vec()
    }

    #[test]
    fn telemetry_round_trips() {
        let p = telemetry();
        assert_eq!(decode(&encoded(&p)).unwrap(), p);
    }

    #[test]
    fn every_body_type_round_trips() {
        let bodies = [
            Body::Heartbeat,
            Body::Command {
                cmd_id: 9,
                command: Command::SetRate(50),
            },
            Body::Command {
                cmd_id: 10,
                command: Command::SafeMode,
            },
            Body::Ack {
                cmd_id: 9,
                status: AckStatus::Accepted,
            },
            Body::Ack {
                cmd_id: 10,
                status: AckStatus::Rejected,
            },
        ];
        for body in bodies {
            let p = Packet {
                header: header(),
                body,
            };
            assert_eq!(decode(&encoded(&p)).unwrap(), p);
        }
    }

    #[test]
    fn header_is_28_bytes_and_layout_is_little_endian() {
        let b = encoded(&Packet {
            header: header(),
            body: Body::Heartbeat,
        });
        assert_eq!(b.len(), HEADER_LEN);
        assert_eq!(&b[0..2], &[0x58, 0x54]); // 0x5458 little-endian
        assert_eq!(b[3], MsgType::Heartbeat as u8);
        assert_eq!(&b[8..12], &0xDEAD_BEEFu32.to_le_bytes());
        assert_eq!(&b[12..16], &42u32.to_le_bytes());
        assert_eq!(&b[16..24], &123_456_789u64.to_le_bytes());
    }

    #[test]
    fn small_output_buffer_is_an_error_not_a_panic() {
        let mut buf = [0u8; 10];
        assert_eq!(
            encode(&telemetry(), &mut buf),
            Err(EncodeError::BufferTooSmall {
                needed: 41,
                got: 10
            })
        );
    }

    #[test]
    fn short_input_is_truncated() {
        assert_eq!(
            decode(&[0u8; 5]),
            Err(DecodeError::Truncated { needed: 28, got: 5 })
        );
        let b = encoded(&telemetry());
        assert!(matches!(
            decode(&b[..b.len() - 1]),
            Err(DecodeError::Truncated { .. })
        ));
    }

    #[test]
    fn extra_bytes_are_rejected() {
        let mut b = encoded(&telemetry());
        b.push(0);
        assert!(matches!(decode(&b), Err(DecodeError::TrailingBytes { .. })));
    }

    #[test]
    fn bad_magic_and_version_are_rejected() {
        let mut b = encoded(&telemetry());
        b[0] = 0;
        assert!(matches!(decode(&b), Err(DecodeError::BadMagic(_))));
        let mut b = encoded(&telemetry());
        b[2] = 99;
        assert_eq!(decode(&b), Err(DecodeError::UnsupportedVersion(99)));
    }

    #[test]
    fn any_single_flipped_bit_in_crc_covered_bytes_is_caught() {
        let clean = encoded(&telemetry());
        // Skips magic/version (rejected earlier) and payload_len (changes the
        // expected length, so it's caught as Truncated/TrailingBytes instead).
        for byte in (3..6).chain(8..CRC_OFFSET).chain(HEADER_LEN..clean.len()) {
            for bit in 0..8 {
                let mut b = clean.clone();
                b[byte] ^= 1 << bit;
                assert!(
                    matches!(decode(&b), Err(DecodeError::BadCrc { .. })),
                    "flip at byte {byte} bit {bit} was not caught"
                );
            }
        }
    }

    #[test]
    fn sample_count_must_match_length() {
        let mut b = encoded(&telemetry());
        b[HEADER_LEN] = 3; // claims 3 samples, carries 2
        let crc = checksum(&b[..CRC_OFFSET], &b[HEADER_LEN..]);
        b[CRC_OFFSET..HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(decode(&b), Err(DecodeError::BadSampleCount(3)));
    }
}
