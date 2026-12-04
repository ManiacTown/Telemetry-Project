use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use ringbuf::Consumer;

use crate::record::{Record, Writer};

#[derive(Debug, Default, Clone, Copy)]
pub struct RecorderStats {
    pub records: u64,
}

/// How long to nap when there's nothing to write. Each nap starts with a
/// flush, so a killed station loses at most a few ms of recording.
const IDLE_NAP: Duration = Duration::from_millis(5);

/// Writes until `stop` is set and the ring is empty. Runs on its own thread.
pub fn run<W: Write>(
    mut writer: Writer<W>,
    mut ring: Consumer<Record>,
    stop: Arc<AtomicBool>,
) -> std::io::Result<RecorderStats> {
    let mut stats = RecorderStats::default();
    loop {
        match ring.pop() {
            Some(r) => {
                writer.write(&r)?;
                stats.records += 1;
            }
            None => {
                // Acquire pairs with the processor's Release store of `stop`,
                // which comes after its last push: once we see the flag, every
                // record is in the ring, so draining it now gets them all.
                if stop.load(Ordering::Acquire) {
                    while let Some(r) = ring.pop() {
                        writer.write(&r)?;
                        stats.records += 1;
                    }
                    break;
                }
                writer.flush()?;
                thread::sleep(IDLE_NAP);
            }
        }
    }
    writer.flush()?;
    Ok(stats)
}
