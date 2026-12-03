use std::io::ErrorKind;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use proto::MAX_PACKET_LEN;
use ringbuf::Producer;

/// One received datagram, as the receiver saw it.
#[derive(Clone)]
pub struct Datagram {
    /// When it came off the socket. Health timing uses this, not the time
    /// the processor got to it, so a busy processor doesn't make nodes look
    /// late.
    pub at: Instant,
    pub from: SocketAddr,
    pub len: usize,
    /// One byte bigger than the largest valid packet, so an oversized
    /// datagram shows up as "trailing bytes" instead of being cut to size.
    pub bytes: [u8; MAX_PACKET_LEN + 1],
}

impl Datagram {
    pub fn payload(&self) -> &[u8] {
        // `len` comes from recv_from, which never returns more than the
        // buffer size, but `get` keeps this panic-free regardless.
        self.bytes.get(..self.len).unwrap_or(&[])
    }
}

/// Totals the receiver keeps for itself.
#[derive(Debug, Default, Clone, Copy)]
pub struct ReceiverStats {
    pub datagrams: u64,
    /// Socket errors that were survivable (see `run`).
    pub socket_errors: u64,
}

/// How often the receiver wakes up with no traffic, to check `stop`.
const POLL: Duration = Duration::from_millis(100);

/// Receives until `stop` is set. Runs on its own thread.
pub fn run(
    socket: UdpSocket,
    mut ring: Producer<Datagram>,
    stop: Arc<AtomicBool>,
) -> std::io::Result<ReceiverStats> {
    socket.set_read_timeout(Some(POLL))?;
    let mut stats = ReceiverStats::default();
    let unspecified = SocketAddr::from(([0, 0, 0, 0], 0));
    let mut d = Datagram {
        at: Instant::now(),
        from: unspecified,
        len: 0,
        bytes: [0; MAX_PACKET_LEN + 1],
    };

    // Relaxed: `stop` is a plain flag. Nothing else is published with it.
    while !stop.load(Ordering::Relaxed) {
        match socket.recv_from(&mut d.bytes) {
            Ok((n, from)) => {
                d.at = Instant::now();
                d.from = from;
                d.len = n;
                stats.datagrams += 1;
                // The ring counts its own drops; nothing to do with the result.
                let _ = ring.push(d.clone());
            }
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            // On Windows, if a datagram we *sent* (a command to a node that
            // has died) bounced with ICMP "port unreachable", the next
            // recv_from on this socket fails with ConnectionReset. That says
            // nothing about incoming traffic: count it and keep receiving.
            Err(e) if e.kind() == ErrorKind::ConnectionReset => stats.socket_errors += 1,
            Err(e) => return Err(e),
        }
    }
    Ok(stats)
}
