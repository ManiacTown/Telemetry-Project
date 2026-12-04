use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use ground::fleet::Event;
use ground::uplink::{Uplink, UplinkConfig};
use node::commands::CommandHandler;
use proto::{AckStatus, Body, Command};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

const COMMANDS: u32 = 500;
const LOSS: f64 = 0.20;
const LATENCY: Duration = Duration::from_millis(5);

enum Msg {
    Command {
        session: u32,
        cmd_id: u32,
        command: Command,
    },
    Ack {
        cmd_id: u32,
        status: AckStatus,
    },
}

struct Network {
    rng: ChaCha8Rng,
    in_flight: Vec<(Instant, Msg)>,
    sent: u64,
    dropped: u64,
}

impl Network {
    fn send(&mut self, now: Instant, msg: Msg) {
        self.sent += 1;
        if self.rng.gen::<f64>() < LOSS {
            self.dropped += 1;
        } else {
            self.in_flight.push((now + LATENCY, msg));
        }
    }

    fn deliver(&mut self, now: Instant) -> Vec<Msg> {
        let (due, later) = std::mem::take(&mut self.in_flight)
            .into_iter()
            .partition(|(t, _)| *t <= now);
        self.in_flight = later;
        due.into_iter().map(|(_, m)| m).collect()
    }
}

#[test]
fn commands_get_through_at_20_percent_loss_and_never_run_twice() {
    let t0 = Instant::now();
    let session = 0x5E55_1011;
    let mut uplink = Uplink::new(UplinkConfig::default(), session);
    let mut node = CommandHandler::new();
    let mut net = Network {
        rng: ChaCha8Rng::seed_from_u64(2026),
        in_flight: Vec::new(),
        sent: 0,
        dropped: 0,
    };
    let mut events = Vec::new();
    let mut runs: BTreeMap<u32, u32> = BTreeMap::new();

    let to_wire = |o: ground::uplink::Outgoing| match o.packet.body {
        Body::Command { cmd_id, command } => Some(Msg::Command {
            session: o.packet.header.session,
            cmd_id,
            command,
        }),
        _ => None,
    };

    // One command every 50 ms, then time for the last one's retries.
    let total_ms = u64::from(COMMANDS) * 50 + 2_000;
    for ms in 0..total_ms {
        let now = t0 + Duration::from_millis(ms);
        if ms % 50 == 0 && ms / 50 < u64::from(COMMANDS) {
            let hz = 10 + (ms / 50 % 90) as u16;
            let o = uplink.submit(1, Command::SetRate(hz), now, ms, &mut events);
            if let Some(m) = to_wire(o) {
                net.send(now, m);
            }
        }
        for o in uplink.poll(now, ms, &mut events) {
            if let Some(m) = to_wire(o) {
                net.send(now, m);
            }
        }
        for msg in net.deliver(now) {
            match msg {
                Msg::Command {
                    session,
                    cmd_id,
                    command,
                } => {
                    let out = node.handle(session, cmd_id, command);
                    if out.action.is_some() {
                        *runs.entry(cmd_id).or_default() += 1;
                    }
                    net.send(
                        now,
                        Msg::Ack {
                            cmd_id,
                            status: out.status,
                        },
                    );
                }
                Msg::Ack { cmd_id, status } => uplink.on_ack(1, cmd_id, status, now, &mut events),
            }
        }
    }

    let acked: BTreeSet<u32> = events
        .iter()
        .filter_map(|e| match e {
            Event::CommandAcked { cmd_id, .. } => Some(*cmd_id),
            _ => None,
        })
        .collect();
    let failed: BTreeSet<u32> = events
        .iter()
        .filter_map(|e| match e {
            Event::CommandFailed { cmd_id, .. } => Some(*cmd_id),
            _ => None,
        })
        .collect();
    let ran_but_unconfirmed = failed.iter().filter(|id| runs.contains_key(id)).count();
    println!(
        "{COMMANDS} commands, {} packets sent, {} dropped ({:.1}%): {} acked, {} no ack \
         ({} of those did run: only their acks were lost), {} repeats suppressed",
        net.sent,
        net.dropped,
        100.0 * net.dropped as f64 / net.sent as f64,
        acked.len(),
        failed.len(),
        ran_but_unconfirmed,
        node.repeats
    );

    // Never run twice, however many copies arrived.
    assert!(runs.values().all(|&n| n == 1), "a command ran twice");
    assert!(node.repeats > 0, "the test should exercise repeats");
    // Every command was resolved one way or the other.
    assert_eq!(uplink.pending(), 0);
    assert_eq!(acked.len() + failed.len(), COMMANDS as usize);
    // Every ack means the command ran.
    assert!(acked.iter().all(|id| runs.contains_key(id)));
    // With 4 attempts and 20% loss each way, a command fails only if all 4
    // round trips fail: 0.36^4 = 1.7%. Allow up to 4%.
    assert!(
        failed.len() * 100 <= COMMANDS as usize * 4,
        "{} of {COMMANDS} failed",
        failed.len()
    );
}
