use std::net::SocketAddr;
use std::time::{Duration, Instant};

use ground::fleet::Event;
use ground::health::{Health, HealthConfig};
use ground::limits::Level;
use ground::processor::Processor;
use ground::record::{Record, Settings, Writer};
use ground::replay::replay;
use ground::uplink::UplinkConfig;
use proto::{channel, encode, AckStatus, Body, Command, Header, Packet, Samples, MAX_PACKET_LEN};

fn bytes(node: u16, seq: u32, body: Body) -> Vec<u8> {
    let p = Packet {
        header: Header {
            node_id: node,
            session: 0xC0FFEE,
            seq,
            timestamp_ns: 0,
        },
        body,
    };
    let mut buf = [0u8; MAX_PACKET_LEN];
    match encode(&p, &mut buf) {
        Ok(n) => buf[..n].to_vec(),
        Err(e) => panic!("{e}"),
    }
}

fn telemetry(temp: f32) -> Body {
    let mut s = Samples::new();
    s.push(channel::TEMPERATURE_C, temp);
    s.push(channel::LOOP_TIME_US, 200.0);
    Body::Telemetry(s)
}

#[test]
fn replay_reproduces_every_live_event() {
    let settings = Settings {
        health: HealthConfig::default(),
        uplink: UplinkConfig::default(),
        session: 77,
    };
    let start = Instant::now();
    let mut live = Processor::new(settings, start);
    let mut writer = match Writer::new(Vec::new(), &settings) {
        Ok(w) => w,
        Err(e) => panic!("{e}"),
    };
    let mut rec = |r: Record| {
        if let Err(e) = writer.write(&r) {
            panic!("{e}");
        }
    };
    let addr: SocketAddr = ([127, 0, 0, 1], 9).into();
    let mut sent_commands = 0;
    let mut send = |_: SocketAddr, _: &[u8]| sent_commands += 1;
    let mut live_events = Vec::new();

    // 60 s of two nodes at 100 Hz. Node 1 overheats; node 2 dies at 20 s.
    // At 5 s the operator sends node 1 a command, acked 30 ms later.
    let mut seq = [0u32; 3];
    for ms in (0..60_000u64).step_by(10) {
        let at = start + Duration::from_millis(ms);
        let t_ns = live.ns(at);
        let temp = 22.0 + 1.08 * ms as f32 / 1000.0 + if ms % 20 == 0 { 0.2 } else { -0.2 };
        let mut datagrams = vec![(1u16, telemetry(temp))];
        if ms < 20_000 {
            datagrams.push((2, telemetry(25.0)));
        }
        if ms % 1000 == 0 {
            datagrams.push((1, Body::Heartbeat));
            if ms < 20_000 {
                datagrams.push((2, Body::Heartbeat));
            }
        }
        if ms == 5_030 {
            datagrams.push((
                1,
                Body::Ack {
                    cmd_id: 1,
                    status: AckStatus::Accepted,
                },
            ));
        }
        for (node, body) in datagrams {
            let b = bytes(node, seq[usize::from(node)], body);
            seq[usize::from(node)] += 1;
            live.on_packet(at, Some(addr), &b);
            if let Some(r) = Record::packet(t_ns, &b) {
                rec(r);
            }
        }
        if ms == 5_000 {
            if let Err(e) = live.submit(1, Command::SetRate(50), at, &mut send) {
                panic!("{e}");
            }
            rec(Record::Command {
                t_ns,
                node: 1,
                command: Command::SetRate(50),
            });
        }
        live.on_tick(at, &mut send);
        rec(Record::Tick { t_ns });
        for e in live.drain_events() {
            live_events.push((t_ns, e));
        }
    }

    let log = writer.into_inner();
    let replayed = match replay(log.as_slice(), |_, _| {}) {
        Ok(r) => r,
        Err(e) => panic!("{e}"),
    };

    // The scenario really produced the interesting events...
    let has = |f: &dyn Fn(&Event) -> bool| live_events.iter().any(|(_, e)| f(e));
    assert!(has(&|e| matches!(
        e,
        Event::Alarm {
            to: Level::RedHigh,
            ..
        }
    )));
    assert!(has(&|e| matches!(
        e,
        Event::Health {
            node: 2,
            to: Health::Lost,
            ..
        }
    )));
    assert!(has(&|e| matches!(e, Event::CommandAcked { cmd_id: 1, .. })));
    assert_eq!(sent_commands, 1, "acked on the first try: no retries");
    // ...and replay reproduced every one of them, at the same times.
    assert_eq!(replayed.events, live_events);
    assert!(!replayed.truncated);
}

#[test]
fn replay_of_a_cut_off_recording_keeps_what_it_has() {
    let settings = Settings {
        health: HealthConfig::default(),
        uplink: UplinkConfig::default(),
        session: 1,
    };
    let mut w = match Writer::new(Vec::new(), &settings) {
        Ok(w) => w,
        Err(e) => panic!("{e}"),
    };
    for seq in 0..10 {
        let b = bytes(1, seq, telemetry(20.0));
        if let Some(r) = Record::packet(u64::from(seq) * 10_000_000, &b) {
            if let Err(e) = w.write(&r) {
                panic!("{e}");
            }
        }
    }
    let mut log = w.into_inner();
    log.truncate(log.len() - 5);
    let r = match replay(log.as_slice(), |_, _| {}) {
        Ok(r) => r,
        Err(e) => panic!("{e}"),
    };
    assert!(r.truncated);
    assert_eq!(r.records, 9);
}
