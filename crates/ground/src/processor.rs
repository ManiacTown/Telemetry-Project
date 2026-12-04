use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Instant;

use proto::{encode, Command, MAX_PACKET_LEN};

use crate::fleet::{Event, Fleet, Ingest};
use crate::limits::DEFAULT_LIMITS;
use crate::record::Settings;
use crate::uplink::{Outgoing, Uplink};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitError {
    /// No packet from this node yet, so there's no address to send to.
    UnknownNode(u16),
}

impl std::fmt::Display for SubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SubmitError::UnknownNode(n) => write!(f, "node {n} hasn't been heard from"),
        }
    }
}

#[derive(Debug)]
pub struct Processor {
    pub fleet: Fleet,
    pub uplink: Uplink,
    /// Where each node's packets come from, for sending commands back.
    addrs: BTreeMap<u16, SocketAddr>,
    /// Time zero for packet timestamps and recordings.
    start: Instant,
    pub settings: Settings,
}

impl Processor {
    pub fn new(settings: Settings, start: Instant) -> Self {
        Self {
            fleet: Fleet::with_config(settings.health, DEFAULT_LIMITS),
            uplink: Uplink::new(settings.uplink, settings.session),
            addrs: BTreeMap::new(),
            start,
            settings,
        }
    }

    /// Nanoseconds since `start`, the station's clock for headers and logs.
    pub fn ns(&self, t: Instant) -> u64 {
        u64::try_from(t.saturating_duration_since(self.start).as_nanos()).unwrap_or(u64::MAX)
    }

    pub fn start(&self) -> Instant {
        self.start
    }

    /// One received datagram. `from` is `None` in replay.
    pub fn on_packet(&mut self, at: Instant, from: Option<SocketAddr>, bytes: &[u8]) {
        // Decode errors are counted inside the fleet.
        let Ok(r) = self.fleet.ingest(bytes, at) else {
            return;
        };
        if let (Some(addr), Ingest::Seq(_)) = (from, r.status) {
            self.addrs.insert(r.node, addr);
        }
        if let Some((cmd_id, status)) = r.ack {
            let mut events = Vec::new();
            self.uplink.on_ack(r.node, cmd_id, status, at, &mut events);
            events.into_iter().for_each(|e| self.fleet.push_event(e));
        }
    }

    /// Periodic work: node health, and command retries.
    pub fn on_tick(&mut self, now: Instant, send: &mut impl FnMut(SocketAddr, &[u8])) {
        self.fleet.tick(now);
        let mut events = Vec::new();
        let resend = self.uplink.poll(now, self.ns(now), &mut events);
        events.into_iter().for_each(|e| self.fleet.push_event(e));
        for o in resend {
            self.transmit(&o, send);
        }
    }

    /// An operator command.
    pub fn submit(
        &mut self,
        node: u16,
        command: Command,
        now: Instant,
        send: &mut impl FnMut(SocketAddr, &[u8]),
    ) -> Result<(), SubmitError> {
        if !self.fleet.nodes.contains_key(&node) {
            return Err(SubmitError::UnknownNode(node));
        }
        let mut events = Vec::new();
        let first = self
            .uplink
            .submit(node, command, now, self.ns(now), &mut events);
        events.into_iter().for_each(|e| self.fleet.push_event(e));
        self.transmit(&first, send);
        Ok(())
    }

    pub fn drain_events(&mut self) -> Vec<Event> {
        self.fleet.drain_events().collect()
    }

    fn transmit(&self, o: &Outgoing, send: &mut impl FnMut(SocketAddr, &[u8])) {
        let Some(&addr) = self.addrs.get(&o.node) else {
            return;
        };
        let mut buf = [0u8; MAX_PACKET_LEN];
        // A command packet is 35 bytes; encoding it can't run out of room.
        if let Ok(n) = encode(&o.packet, &mut buf) {
            send(addr, &buf[..n]);
        }
    }
}
