use std::io::Read;
use std::time::{Duration, Instant};

use crate::fleet::Event;
use crate::processor::Processor;
use crate::record::{Reader, Record, RecordError};

pub struct Replay {
    pub processor: Processor,
    /// Every event, with the time (ns since start) of the record that caused it.
    pub events: Vec<(u64, Event)>,
    pub records: u64,
    /// Time of the last record, ns since start.
    pub last_ns: u64,
    /// The recording ended mid-record (the live run was killed while
    /// writing). Everything before that point was replayed.
    pub truncated: bool,
}

/// Replays a whole recording. `on_event` sees each event as it happens.
pub fn replay<R: Read>(
    input: R,
    mut on_event: impl FnMut(u64, &Event),
) -> Result<Replay, RecordError> {
    let mut reader = Reader::new(input)?;
    let start = Instant::now();
    let mut processor = Processor::new(reader.settings(), start);
    let mut events = Vec::new();
    let mut records = 0;
    let mut last_ns = 0;
    let mut truncated = false;
    let mut no_send = |_: std::net::SocketAddr, _: &[u8]| {};

    loop {
        let record = match reader.next_record() {
            Ok(Some(r)) => r,
            Ok(None) => break,
            Err(RecordError::Truncated) => {
                truncated = true;
                break;
            }
            Err(e) => return Err(e),
        };
        records += 1;
        let t_ns = record.t_ns();
        last_ns = last_ns.max(t_ns);
        let at = start + Duration::from_nanos(t_ns);
        match record {
            Record::Packet { len, bytes, .. } => {
                let n = usize::from(len).min(bytes.len());
                processor.on_packet(at, None, &bytes[..n]);
            }
            Record::Tick { .. } => processor.on_tick(at, &mut no_send),
            Record::Command { node, command, .. } => {
                // Recorded commands were accepted live, so they are here too.
                let _ = processor.submit(node, command, at, &mut no_send);
            }
        }
        for e in processor.drain_events() {
            on_event(t_ns, &e);
            events.push((t_ns, e));
        }
    }
    Ok(Replay {
        processor,
        events,
        records,
        last_ns,
        truncated,
    })
}
