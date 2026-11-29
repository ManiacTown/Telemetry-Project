//! Every packet is a fixed 24-byte header followed by a small payload, all
//! little-endian. Decoding never allocates and never panics: any malformed
//! input comes back as a [`DecodeError`]. That matters because the decoder
//! runs on bytes straight off the network.
//!
//! ```text
//! offset  size  field
//!      0     2  magic         0x5458 ("TX")
//!      2     1  version       PROTOCOL_VERSION
//!      3     1  msg_type      1 Telemetry, 2 Heartbeat, 3 Command, 4 Ack
//!      4     2  node_id
//!      6     2  payload_len
//!      8     4  seq           per-node counter, wraps at 2^32
//!     12     8  timestamp_ns  sender's monotonic clock
//!     20     4  crc32         over bytes 0..20 and the payload
//!     24     n  payload

#![cfg_attr(not(feature = "std"), no_std)]

pub mod channel;
mod codec;
mod error;
mod packet;
pub mod seq;

pub use codec::{decode, encode};
pub use error::{DecodeError, EncodeError};
pub use packet::{AckStatus, Body, Command, Header, MsgType, Packet, Sample, Samples, MAX_SAMPLES};
pub use seq::{SeqStats, SeqStatus, SeqWindow};

/// First two bytes of every packet.
pub const MAGIC: u16 = 0x5458;
/// Bumped whenever the wire format changes
pub const PROTOCOL_VERSION: u8 = 1;
/// Size of the fixed header in bytes
pub const HEADER_LEN: usize = 24;
/// Largest packet we ever send. Staying under ~1,200 bytes keeps a packet
/// inside one Ethernet/Wi-Fi frame, so it is never fragmented
pub const MAX_PACKET_LEN: usize = 1200;
