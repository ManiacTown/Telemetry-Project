use core::fmt;

// What a byte buffer cannot be decoded into a valid telemetry message
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    // Fewer bytes than what the header needs
    Truncated {
        needed: usize,
        got: usize,
    },

    //More bytes than what the header + payload needs
    TrailingBytes {
        expected: usize,
        got: usize,
    },
    
    BadMagic(u16),
    UnsupportedVersion(u8),
    BadCrc {
        expected: u32,
        computed: u32,
    },
    UnknownMsgType(u8),

    // Payload length is wrong for message type
    BadPayloadLen {
        msg_type: u8,
        len: usize,
    },

    BadSampleCount(u8),
    UnknownCommand(u8),
    UnknownAckStatus(u8),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated { needed, got } => {
                write!(f, "truncated: needed {needed} bytes, got {got}")
            }
            Self::TrailingBytes { expected, got } => {
                write!(f, "trailing bytes: expected {expected}, got {got}")
            }
            Self::BadMagic(m) => write!(f, "bad magic 0x{m:04x}"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported protocol version {v}"),
            Self::BadCrc { expected, computed } => {
                write!(
                    f,
                    "CRC mismatch: packet says 0x{expected:08x}, computed 0x{computed:08x}"
                )
            }
            Self::UnknownMsgType(t) => write!(f, "unknown message type {t}"),
            Self::BadPayloadLen { msg_type, len } => {
                write!(
                    f,
                    "payload length {len} is invalid for message type {msg_type}"
                )
            }
            Self::BadSampleCount(n) => write!(f, "bad sample count {n}"),
            Self::UnknownCommand(c) => write!(f, "unknown command code {c}"),
            Self::UnknownAckStatus(s) => write!(f, "unknown ack status {s}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncodeError {
    /// The output buffer can't hold the packet.
    BufferTooSmall { needed: usize, got: usize },
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BufferTooSmall { needed, got } => {
                write!(f, "buffer too small: needed {needed} bytes, got {got}")
            }
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for DecodeError {}
#[cfg(feature = "std")]
impl std::error::Error for EncodeError {}