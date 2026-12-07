# telemetry-rs

Simulated vehicles stream 100 Hz sensor telemetry over UDP to a multithreaded
ground station. The station validates every packet, detects loss,
reordering, duplicates, restarts and dead links in real time, raises limit
alarms, sends commands with acknowledgements and retries, records everything
to disk for exact replay, and shows it all on a live terminal dashboard.
Written in Rust, with no async runtime and no serialization framework.

## Quick start

```sh
git clone <this repo> && cd telemetry-rs
cargo build --release
./target/release/ground --demo
```

`--demo` starts six simulated vehicles and runs a scripted scenario in under
a minute: a lossy link, a node killed and restarted, an overheating vehicle,
a stalled telemetry task, and commands (one retried over a bad link, one
rejected). Press `q` to quit. Type commands at the prompt:

```
rate 3 50        SET_RATE: node 3 to 50 Hz
safe 3           SAFE_MODE: node 3 cuts its engine, drops to 10 Hz
```

Running the pieces by hand:

```sh
./target/release/ground --record run.tlog          # terminal 1
./target/release/node --id 1                        # terminal 2
./target/release/node --id 2 --drop-rate 0.05       # terminal 3
./target/release/replay run.tlog                    # afterwards
```

With `--plain`, or when its output is redirected, the ground prints an event
log and a status table instead of the dashboard:

```
[   10.540s] node 3: NOMINAL -> STALE
[   12.011s] node 5: command #2 SET_RATE 20 sent
[   12.224s] node 5: command #2 SET_RATE 20 ACCEPTED after 2 attempt(s), 211.4 ms
[   13.046s] node 3: STALE -> LOST
[   20.035s] node 3: RESTARTED, session 84c91f0f -> 2a688802
[   27.785s] node 4: ALARM temperature_c NORMAL -> YELLOW HIGH (value 45.02)
[   35.032s] node 2: command #4 SET_RATE 5000 REJECTED after 1 attempt(s), 5.5 ms
[   43.045s] node 4: ALARM temperature_c YELLOW HIGH -> RED HIGH (value 60.04)
```

## Architecture

```
                         UDP (telemetry, heartbeats, acks)
 node 1 ─┐
 node 2 ─┼──────────────► receiver ──► ring ──► processor ──► ring ──► recorder ──► run.tlog
 node N ─┘                thread       buffer    thread       buffer    thread
    ▲                                          │   ▲   │
    │          UDP (commands, retried)         │   │   │ snapshot, 10 Hz
    └──────────────────────────────────────────┘   │   ▼
                                                  commands ◄── dashboard thread (ratatui)
```

| Crate | What it is |
| --- | --- |
| [`proto`](crates/proto) | Wire format: 28-byte header, CRC-32, sliding-window sequence tracking. `no_std`, no heap, never panics on input. |
| [`ringbuf`](crates/ringbuf) | Lock-free single-producer single-consumer queue that drops the oldest item when full. Verified with loom and Miri. |
| [`node`](crates/node) | Vehicle simulator: ascent physics with sensor noise, fixed-rate loop, heartbeat, fault injection, command handling. |
| [`ground`](crates/ground) | Ground station: receiver, processor, recorder and dashboard threads; health, alarms, uplink. |
| [`replay`](crates/replay) | Replays a recording through the ground station's own processing code. |

Each thread has one job. The receiver only moves bytes (`recv_from`, a
timestamp, a ring push), so it always keeps up with the socket. If the
processor falls behind, the ring drops the *oldest* datagrams and counts
them, instead of the kernel dropping packets silently. The recorder and the
dashboard can never slow the processor down: one has its own ring, the other
only copies a snapshot.

### Wire format

```
offset  size  field
     0     2  magic         0x5458
     2     1  version       2
     3     1  msg_type      1 Telemetry, 2 Heartbeat, 3 Command, 4 Ack
     4     2  node_id
     6     2  payload_len
     8     4  session       random per node start; new on restart
    12     4  seq           per session, wraps at 2^32
    16     8  timestamp_ns  sender's monotonic clock
    24     4  crc32         over bytes 0..24 + payload
    28     n  payload       telemetry: count, then (channel u16, value f32) pairs
```

### What the ground station detects

| State | Rule (default) |
| --- | --- |
| LOST | Nothing (heartbeat or telemetry) for 3 s |
| STALE | No fresh telemetry for 500 ms, but the node is still alive |
| DEGRADED | Last 5 s window: loss ≥ 1% (clears below 0.5%), or ≥ 5% of the node's loop wake-ups > 10 ms late (clears below 2.5%) |
| NOMINAL | None of the above |

| Channel | Yellow | Red | Hysteresis margin |
| --- | --- | --- | --- |
| temperature_c | > 45 | > 60 | 1.0 (10x sensor noise) |
| battery_v | < 14.0 | < 13.2 | 0.1 (10x sensor noise) |

### Fault injection (node flags)

Every fault has its own seeded random stream: the same `--seed` gives the
same faults, and turning one on never changes another's decisions.

| Flag | What it does | What the ground shows |
| --- | --- | --- |
| `--drop-rate p` | Drops packets | `lost` = the node's drop count, exactly |
| `--dup-rate p` | Sends packets twice | `dup` = the node's dup count |
| `--reorder-rate p` | Swaps a packet with the next | `late` = the node's reorder count, `lost` = 0 |
| `--corrupt-rate p` | Flips one random bit | decode errors = the node's corrupt count |
| `--delay-ms N` | Holds each packet 0..=N ms | `late`, and `old` beyond the 64-packet window |
| `--stall-after S [--stall-for D]` | Telemetry stops, heartbeats go on | STALE, never LOST |
| `--overheat-after S` | Temperature climbs 1 C/s | one alarm: yellow, escalated to red |
| `--uplink-drop-rate p` | Drops incoming commands | command retries |

Kill a node to see STALE then LOST; start it again to see a restart.

## Design decisions

**UDP, not TCP.** For live telemetry a fresh reading beats a complete
history. TCP would hold back every new packet while it retransmits a lost
one. Loss is detected and reported instead, and the one thing that must be
reliable (commands) gets its own acks and retries.

**Threads, not async (no tokio).** Five threads with fixed jobs have
predictable timing, which is what flight software prefers. An async runtime
adds a scheduler between the socket and the code, and it pays off with
thousands of mostly idle connections, not a handful of busy streams.

**Hand-written binary format (no serde).** Fixed maximum size, no
allocation, and the same `proto` crate builds without the standard library
for a microcontroller. Every malformed input gets a typed error; the ground
counts each kind separately. (Errors are written by hand rather than with
`thiserror` to keep `proto` free of dependencies beyond `crc32fast`.)

**Drop oldest, not newest.** A fresh reading is worth more than a stale one.
The ring is Dmitry Vyukov's bounded queue: per-slot sequence numbers, and a
compare-and-swap to claim a slot for reading. That is what makes drop-oldest
safe: the producer evicts by *reading* the oldest slot itself, rather than
overwriting a slot the consumer might be copying, which would be a data
race. In the rare case that the slot it needs is mid-copy, the producer
drops the new item instead of waiting, and counts it.

**Acquire/Release, not Relaxed.** The producer writes a slot, then publishes
it with a Release store of the slot's sequence number; a reader loads it
with Acquire, which guarantees it then sees the slot's bytes. With Relaxed,
a reader could see the new sequence number but the old bytes. The loom tests
catch exactly that when either Release is weakened (see Testing).

**Sequence window, not "last seq + 1".** A 64-bit bitmap behind the highest
sequence number tells new, late, duplicate and too-old packets apart, so
reordering never counts as loss. Wrapping arithmetic makes 4,294,967,295 → 0
a step forward.

**A session ID per node run.** A restarted node's sequence numbers start
again at 0, which looks exactly like a very late packet from its previous
run. A random session ID per run makes a restart unambiguous. Stragglers
from an old session are dropped and counted, not mistaken for another
restart.

**Health is a function of three facts**: time since the last sign of life,
time since the last fresh telemetry, and whether the last 5 s window was
lossy or late. Only the last needs hysteresis; silence only grows until a
packet arrives, so it can't flap. Duplicates and late packets don't count as
signs of life, because old packets can still arrive after a node has died.

**Hysteresis on alarms.** An alarm enters a level when the value crosses the
limit and leaves only once it is back past the limit by a margin, chosen at
10x the sensor noise. A value hovering at a limit raises one alarm, not
hundreds. NaN gets its own level, because every comparison with NaN is false
and it would otherwise never alarm.

**Commands run exactly once, and every copy is acked.** The ground resends a
command every 200 ms, up to 3 retries. The node remembers the last 64
`(ground session, command ID)` pairs and re-acks a repeat with the stored
answer without running it again. Re-acking matters: otherwise a lost ack
would make the ground retry until it gave up. When no ack ever comes, the
log says the command *may or may not* have run, because only the acks might
have been lost.

**Replay runs the real code.** The live station and `replay` both drive one
`Processor` type that never reads the clock and never touches a socket. A
recording holds the packets, the operator's commands *and* the processor's
periodic checks, each with its time, plus the run's thresholds. Health
transitions depend on when the processor checked, so recording those checks
is what makes every event reproduce, not just the alarms.

**Exact loss counts.** A dropped packet still uses up a sequence number, so
it shows as a gap. A node that exits cleanly sends a closing heartbeat around
the fault injector, so even drops at the very end are counted.

**Platform-aware thresholds.** Windows isn't a real-time OS: about 1% of a
healthy node's wake-ups land over 5 ms late, in machine-wide bursts. A strict
rule made every node flicker DEGRADED, so the jitter rule is a share of
wake-ups over a window (`--late-ms`, `--late-pct`), to be tightened on an
RTOS.

## Testing

```sh
cargo test --all                                           # unit, property, integration, end to end
cargo clippy --all-targets -- -D warnings
cargo build -p proto --no-default-features                 # no_std build
RUSTFLAGS="--cfg loom" cargo test -p ringbuf --test loom --release
cargo +nightly miri test -p ringbuf --lib
cd fuzz && python make_seeds.py && cargo +nightly fuzz run decode corpus/decode seeds/decode
```

| Layer | How | What it shows |
| --- | --- | --- |
| Protocol | proptest, 5,000 cases each | Encode/decode round-trips any packet; decode never panics on random bytes; a corrupted packet never decodes into a different one |
| Protocol | exhaustive | Every single-bit flip in a packet is caught |
| Protocol, recordings | cargo-fuzz (libFuzzer + AddressSanitizer) | Runs on every push in CI |
| Sequence window | unit + proptest | Duplicates, late packets, gaps and wraparound at 2^32 classified correctly; loss = packets dropped |
| Ring buffer | loom | Every interleaving (≤ 2 preemptions) keeps order, never duplicates, accounts for every item. Weakening either Release store to Relaxed fails with "Causality violation" |
| Ring buffer | Miri | No undefined behavior in the `unsafe` code, including under two threads |
| Health monitor | fake clock | A killed node goes STALE at exactly 500 ms and LOST at exactly 3 s; heartbeats alone stay STALE; hysteresis holds between thresholds |
| Limit alarms | unit | A forced overheat with noise raises exactly one alarm (yellow, escalated once to red) |
| Uplink | simulated 20% loss each way | Repeats suppressed, re-acked without rerunning; unacked commands reported as "may or may not have run" |
| Replay | integration | A recorded run replays to the identical event log, timestamps included |
| End to end | real `node` binary over localhost UDP | Fixed seed, 5% drop: the ground counts exactly the packets the node dropped |
| Dashboard | ratatui test backend | Renders states, alarms and footer; survives a 10x4 terminal |

## Benchmarks

<!-- TODO: fill in with your own numbers from `cargo bench -p proto`,
     `cargo bench -p ringbuf`, and
     `cargo run --release -p ground --example pipeline`. -->

| What | Result | How |
| --- | --- | --- |
| Encode, 71-byte telemetry packet | TBD | `cargo bench -p proto` |
| Decode + CRC check, 71 bytes | TBD | |
| Ring buffer throughput, 1 producer + 1 consumer | TBD | `cargo bench -p ringbuf` |
| Send → processor latency, processor busy-polls | TBD | `cargo run --release -p ground --example pipeline` |
| … processor naps 1 ms when idle (shipped) | TBD | |
| Sustained packets/s with zero drops, localhost | TBD | |

The ground ships with a 1 ms idle nap: it trades under a millisecond of
latency for an idle CPU.

## Known limitations and next steps

- **No cross-machine latency.** Node and ground clocks aren't synchronized;
  latency is measured in-process only. Next: estimate each node's clock
  offset from command round trips, as NTP does.
- **No authentication.** The CRC catches corruption, not forgery: anyone who
  can reach the port can send packets as any node, or commands to a node.
- **Session IDs are random 32-bit numbers.** A collision between two runs of
  one node (1 in 4 billion) would read as "no restart".
- **`--delay-ms` is only as precise as the node's loop period** (10 ms at
  100 Hz), because delayed packets are released once per tick.
- **A command retried after its node restarts runs on the new run.** The
  node's memory of command IDs doesn't survive a restart.

## Roadmap

- [x] Week 1: protocol crate and tests
- [x] Week 2: node simulator, single-threaded ground station
- [x] Week 3: many nodes, all fault-injection flags, health state machine, limit alarms
- [x] Week 4: lock-free SPSC ring buffer (loom + Miri), threaded ground station
- [x] Week 5: command uplink with ack/retry, recorder and replay
- [x] Week 6: ratatui dashboard, benchmarks, fuzzing, demo mode
