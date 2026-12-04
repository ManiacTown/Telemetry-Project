use std::fmt;
use std::io::{self, Read, Write};
use std::time::Duration;

use proto::{Command, MAX_PACKET_LEN};

use crate::health::HealthConfig;
use crate::uplink::UplinkConfig;

const MAGIC: &[u8; 6] = b"TXLOG\0";
const VERSION: u8 = 1;

const KIND_PACKET: u8 = 1;
const KIND_TICK: u8 = 2;
const KIND_COMMAND: u8 = 3;

const CMD_SET_RATE: u8 = 1;
const CMD_SAFE_MODE: u8 = 2;

/// Largest datagram a packet record may hold: one byte more than a valid
/// packet, exactly like the receiver's buffer.
pub const MAX_DATAGRAM: usize = MAX_PACKET_LEN + 1;

/// The settings that change what the processor does. Stored in the file so a
/// replay can't accidentally use different thresholds than the live run.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Settings {
    pub health: HealthConfig,
    pub uplink: UplinkConfig,
    /// The ground station's session ID (in its command packets).
    pub session: u32,
}

// Clippy suggests boxing the 1.2 KB packet variant. Deliberately not done:
// that would be a heap allocation per received packet on the processor's hot
// path. Ticks are rare enough that the wasted space doesn't matter.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum Record {
    Packet {
        t_ns: u64,
        len: u16,
        /// Fixed-size so records pass through the recorder's ring buffer
        /// without a heap allocation each.
        bytes: [u8; MAX_DATAGRAM],
    },
    Tick {
        t_ns: u64,
    },
    Command {
        t_ns: u64,
        node: u16,
        command: Command,
    },
}

impl Record {
    /// A packet record, or `None` if `datagram` is too long to be one.
    pub fn packet(t_ns: u64, datagram: &[u8]) -> Option<Self> {
        let mut bytes = [0u8; MAX_DATAGRAM];
        bytes.get_mut(..datagram.len())?.copy_from_slice(datagram);
        Some(Record::Packet {
            t_ns,
            len: u16::try_from(datagram.len()).ok()?,
            bytes,
        })
    }

    pub fn t_ns(&self) -> u64 {
        match self {
            Record::Packet { t_ns, .. } | Record::Tick { t_ns } | Record::Command { t_ns, .. } => {
                *t_ns
            }
        }
    }
}

#[derive(Debug)]
pub enum RecordError {
    Io(io::Error),
    BadMagic,
    UnsupportedVersion(u8),
    UnknownKind(u8),
    BadLength(u16),
    UnknownCommand(u8),
    /// The file ends in the middle of a record (or of the header).
    Truncated,
}

impl fmt::Display for RecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::BadMagic => write!(f, "not a telemetry-rs recording"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported recording version {v}"),
            Self::UnknownKind(k) => write!(f, "unknown record kind {k}"),
            Self::BadLength(n) => write!(f, "packet record length {n} is too long"),
            Self::UnknownCommand(c) => write!(f, "unknown command code {c}"),
            Self::Truncated => write!(f, "recording ends in the middle of a record"),
        }
    }
}

impl std::error::Error for RecordError {}

impl From<io::Error> for RecordError {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            RecordError::Truncated
        } else {
            RecordError::Io(e)
        }
    }
}

pub struct Writer<W: Write> {
    out: W,
}

impl<W: Write> Writer<W> {
    pub fn new(mut out: W, settings: &Settings) -> io::Result<Self> {
        out.write_all(MAGIC)?;
        out.write_all(&[VERSION, 0])?;
        let h = &settings.health;
        for ms in [
            h.stale_after,
            h.lost_after,
            h.window,
            settings.uplink.timeout,
        ] {
            out.write_all(&duration_ms(ms).to_le_bytes())?;
        }
        for v in [h.loss_enter, h.loss_exit, h.late_enter, h.late_exit] {
            out.write_all(&v.to_le_bytes())?;
        }
        out.write_all(&h.max_late_us.to_le_bytes())?;
        out.write_all(&settings.uplink.max_retries.to_le_bytes())?;
        out.write_all(&settings.session.to_le_bytes())?;
        Ok(Self { out })
    }

    pub fn write(&mut self, r: &Record) -> io::Result<()> {
        match r {
            Record::Packet { t_ns, len, bytes } => {
                self.out.write_all(&[KIND_PACKET])?;
                self.out.write_all(&t_ns.to_le_bytes())?;
                self.out.write_all(&len.to_le_bytes())?;
                let n = usize::from(*len).min(MAX_DATAGRAM);
                self.out.write_all(&bytes[..n])
            }
            Record::Tick { t_ns } => {
                self.out.write_all(&[KIND_TICK])?;
                self.out.write_all(&t_ns.to_le_bytes())
            }
            Record::Command {
                t_ns,
                node,
                command,
            } => {
                let (code, arg) = match command {
                    Command::SetRate(hz) => (CMD_SET_RATE, *hz),
                    Command::SafeMode => (CMD_SAFE_MODE, 0),
                };
                self.out.write_all(&[KIND_COMMAND])?;
                self.out.write_all(&t_ns.to_le_bytes())?;
                self.out.write_all(&node.to_le_bytes())?;
                self.out.write_all(&[code])?;
                self.out.write_all(&arg.to_le_bytes())
            }
        }
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }

    pub fn into_inner(self) -> W {
        self.out
    }
}

fn duration_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

pub struct Reader<R: Read> {
    input: R,
    settings: Settings,
}

fn array<const N: usize>(r: &mut impl Read) -> Result<[u8; N], RecordError> {
    let mut b = [0u8; N];
    r.read_exact(&mut b)?;
    Ok(b)
}

impl<R: Read> Reader<R> {
    pub fn new(mut input: R) -> Result<Self, RecordError> {
        let magic: [u8; 6] = array(&mut input)?;
        if &magic != MAGIC {
            return Err(RecordError::BadMagic);
        }
        let [version, _reserved] = array(&mut input)?;
        if version != VERSION {
            return Err(RecordError::UnsupportedVersion(version));
        }
        let mut ms = [Duration::ZERO; 4];
        for d in &mut ms {
            *d = Duration::from_millis(u64::from_le_bytes(array(&mut input)?));
        }
        let mut f = [0f64; 4];
        for v in &mut f {
            *v = f64::from_le_bytes(array(&mut input)?);
        }
        let max_late_us = f32::from_le_bytes(array(&mut input)?);
        let max_retries = u32::from_le_bytes(array(&mut input)?);
        let session = u32::from_le_bytes(array(&mut input)?);
        let settings = Settings {
            health: HealthConfig {
                stale_after: ms[0],
                lost_after: ms[1],
                window: ms[2],
                loss_enter: f[0],
                loss_exit: f[1],
                late_enter: f[2],
                late_exit: f[3],
                max_late_us,
            },
            uplink: UplinkConfig {
                timeout: ms[3],
                max_retries,
            },
            session,
        };
        Ok(Self { input, settings })
    }

    pub fn settings(&self) -> Settings {
        self.settings
    }

    /// The next record; `Ok(None)` at a clean end of file.
    pub fn next_record(&mut self) -> Result<Option<Record>, RecordError> {
        let mut kind = [0u8; 1];
        // A clean end of file can only happen between records.
        if self.input.read(&mut kind)? == 0 {
            return Ok(None);
        }
        let t_ns = u64::from_le_bytes(array(&mut self.input)?);
        let record = match kind[0] {
            KIND_PACKET => {
                let len = u16::from_le_bytes(array(&mut self.input)?);
                let n = usize::from(len);
                if n > MAX_DATAGRAM {
                    return Err(RecordError::BadLength(len));
                }
                let mut bytes = [0u8; MAX_DATAGRAM];
                self.input.read_exact(&mut bytes[..n])?;
                Record::Packet { t_ns, len, bytes }
            }
            KIND_TICK => Record::Tick { t_ns },
            KIND_COMMAND => {
                let node = u16::from_le_bytes(array(&mut self.input)?);
                let [code] = array(&mut self.input)?;
                let arg = u16::from_le_bytes(array(&mut self.input)?);
                let command = match code {
                    CMD_SET_RATE => Command::SetRate(arg),
                    CMD_SAFE_MODE => Command::SafeMode,
                    c => return Err(RecordError::UnknownCommand(c)),
                };
                Record::Command {
                    t_ns,
                    node,
                    command,
                }
            }
            k => return Err(RecordError::UnknownKind(k)),
        };
        Ok(Some(record))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn settings() -> Settings {
        Settings {
            health: HealthConfig::default(),
            uplink: UplinkConfig::default(),
            session: 0xABCD_0123,
        }
    }

    fn sample() -> Vec<Record> {
        vec![
            Record::packet(5, &[1, 2, 3]).unwrap(),
            Record::Tick { t_ns: 10 },
            Record::Command {
                t_ns: 11,
                node: 4,
                command: Command::SetRate(50),
            },
            Record::Command {
                t_ns: 12,
                node: 4,
                command: Command::SafeMode,
            },
            Record::packet(20, &[0xFF; MAX_DATAGRAM]).unwrap(),
        ]
    }

    fn write_all(records: &[Record]) -> Vec<u8> {
        let mut w = Writer::new(Vec::new(), &settings()).unwrap();
        for r in records {
            w.write(r).unwrap();
        }
        w.into_inner()
    }

    fn read_all(bytes: &[u8]) -> (Settings, Vec<Record>, Option<RecordError>) {
        let mut r = match Reader::new(bytes) {
            Ok(r) => r,
            Err(e) => return (settings(), vec![], Some(e)),
        };
        let mut out = Vec::new();
        loop {
            match r.next_record() {
                Ok(Some(rec)) => out.push(rec),
                Ok(None) => return (r.settings(), out, None),
                Err(e) => return (r.settings(), out, Some(e)),
            }
        }
    }

    #[test]
    fn records_and_settings_round_trip() {
        let (s, got, err) = read_all(&write_all(&sample()));
        assert!(err.is_none());
        assert_eq!(s, settings());
        assert_eq!(got, sample());
    }

    #[test]
    fn too_long_datagram_is_not_a_record() {
        assert!(Record::packet(0, &[0; MAX_DATAGRAM + 1]).is_none());
    }

    #[test]
    fn truncated_last_record_keeps_the_whole_ones() {
        let bytes = write_all(&sample());
        let (_, got, err) = read_all(&bytes[..bytes.len() - 10]);
        assert_eq!(got.len(), 4);
        assert!(matches!(err, Some(RecordError::Truncated)));
    }

    #[test]
    fn garbage_is_an_error_not_a_panic() {
        assert!(matches!(read_all(b"hello").2, Some(RecordError::Truncated)));
        assert!(matches!(
            read_all(b"NOTALOG!xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx").2,
            Some(RecordError::BadMagic)
        ));
        let mut bad_kind = write_all(&[]);
        bad_kind.extend_from_slice(&[9; 9]);
        assert!(matches!(
            read_all(&bad_kind).2,
            Some(RecordError::UnknownKind(9))
        ));
        let mut bad_len = write_all(&[]);
        bad_len.push(KIND_PACKET);
        bad_len.extend_from_slice(&0u64.to_le_bytes());
        bad_len.extend_from_slice(&u16::MAX.to_le_bytes());
        assert!(matches!(
            read_all(&bad_len).2,
            Some(RecordError::BadLength(u16::MAX))
        ));
    }

    #[test]
    fn every_prefix_of_a_recording_reads_without_panicking() {
        let bytes = write_all(&sample());
        for n in 0..bytes.len() {
            let _ = read_all(&bytes[..n]);
        }
    }
}
