pub const MAX_SAMPLES: usize = 64;

/// Message types for the telemetry protocol
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MsgType {
    Telemetry = 1,
    Heartbeat = 2,
    Command = 3,
    Ack = 4,
}

impl MsgType {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Telemetry),
            2 => Some(Self::Heartbeat),
            3 => Some(Self::Command),
            4 => Some(Self::Ack),
            _ => None,
        }
    }
}

/// Header for a telemetry packet
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    pub node_id: u16,
    pub session: u32,
    pub seq: u32,
    pub timestamp_ns: u64,
}

/// A single sample in a telemetry packet
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub channel: u16,
    pub value: f32,
}

/// A collection of samples in a telemetry packet
#[derive(Clone, Copy)]
pub struct Samples {
    len: u8,
    items: [Sample; MAX_SAMPLES],
}

/// A telemetry packet
impl Samples {
    pub const fn new() -> Self {
        Self {
            len: 0,
            items: [Sample {
                channel: 0,
                value: 0.0,
            }; MAX_SAMPLES],
        }
    }

    /// Adds a sample. Returns `false` (and adds nothing) when full.
    pub fn push(&mut self, channel: u16, value: f32) -> bool {
        let i = self.len as usize;
        if i >= MAX_SAMPLES {
            return false;
        }
        self.items[i] = Sample { channel, value };
        self.len += 1;
        true
    }

    pub fn as_slice(&self) -> &[Sample] {
        &self.items[..self.len as usize]
    }

    pub fn len(&self) -> usize {
        self.len as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Value of the first sample on `channel`, if present.
    pub fn get(&self, channel: u16) -> Option<f32> {
        self.as_slice()
            .iter()
            .find(|s| s.channel == channel)
            .map(|s| s.value)
    }
}

impl Default for Samples {
    fn default() -> Self {
        Self::new()
    }
}

// Compare only the filled part, so leftover slots don't matter
impl PartialEq for Samples {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice().len() == other.as_slice().len()
            && self
                .as_slice()
                .iter()
                .zip(other.as_slice())
                // Compare bits so NaN == NaN; we care that bytes round-trip
                .all(|(a, b)| a.channel == b.channel && a.value.to_bits() == b.value.to_bits())
    }
}

impl core::fmt::Debug for Samples {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_list().entries(self.as_slice()).finish()
    }
}

/// Commands the ground can send to a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    /// Change the telemetry rate, in Hz.
    SetRate(u16),
    /// Stop non-essential activity and hold.
    SafeMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum AckStatus {
    Accepted = 0,
    Rejected = 1,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum Body {
    Telemetry(Samples),
    Heartbeat,
    Command { cmd_id: u32, command: Command },
    Ack { cmd_id: u32, status: AckStatus },
}

impl Body {
    pub fn msg_type(&self) -> MsgType {
        match self {
            Body::Telemetry(_) => MsgType::Telemetry,
            Body::Heartbeat => MsgType::Heartbeat,
            Body::Command { .. } => MsgType::Command,
            Body::Ack { .. } => MsgType::Ack,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Packet {
    pub header: Header,
    pub body: Body,
}
