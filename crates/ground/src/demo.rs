use std::path::PathBuf;
use std::process::{Child, Command as Process, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use proto::Command;

use crate::operator::Order;

fn node_exe() -> std::io::Result<PathBuf> {
    let name = if cfg!(windows) { "node.exe" } else { "node" };
    let path = std::env::current_exe()?.with_file_name(name);
    if path.exists() {
        Ok(path)
    } else {
        Err(std::io::Error::other(format!(
            "{} not found: build everything first (cargo build --release)",
            path.display()
        )))
    }
}

fn spawn_node(exe: &PathBuf, ground: &str, id: u16, extra: &[&str]) -> std::io::Result<Child> {
    Process::new(exe)
        .args(["--id", &id.to_string(), "--ground", ground])
        .args(extra)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
}

enum Step {
    Order(u16, Command),
    Kill(u16),
    Restart(u16),
}

/// Starts the nodes now, and the scripted steps on a thread. Returns when
/// the nodes are running; the thread kills them when `stop` is set.
pub fn start(
    ground: String,
    start: Instant,
    orders: Sender<Order>,
    stop: Arc<AtomicBool>,
) -> std::io::Result<thread::JoinHandle<()>> {
    let exe = node_exe()?;
    let nodes: [(u16, &[&str]); 6] = [
        (1, &[]),
        (2, &["--drop-rate", "0.03"]),
        (3, &[]),
        (4, &["--overheat-after", "5"]),
        (
            5,
            &[
                "--drop-rate",
                "0.10",
                "--uplink-drop-rate",
                "0.30",
                "--dup-rate",
                "0.02",
                "--reorder-rate",
                "0.02",
                "--corrupt-rate",
                "0.01",
            ],
        ),
        (6, &["--stall-after", "15", "--stall-for", "6"]),
    ];
    let mut children: Vec<(u16, Child)> = Vec::new();
    for (id, extra) in nodes {
        children.push((id, spawn_node(&exe, &ground, id, extra)?));
    }

    let script = [
        (8.0, Step::Order(1, Command::SetRate(50))),
        (10.0, Step::Kill(3)),
        (12.0, Step::Order(5, Command::SetRate(20))),
        (20.0, Step::Restart(3)),
        (30.0, Step::Order(4, Command::SafeMode)),
        (35.0, Step::Order(2, Command::SetRate(5000))),
    ];

    thread::Builder::new().name("demo".into()).spawn(move || {
        let mut script = script.into_iter().peekable();
        while !stop.load(Ordering::Acquire) {
            let t = start.elapsed().as_secs_f64();
            while let Some((_, step)) = script.next_if(|(at, _)| *at <= t) {
                match step {
                    Step::Order(node, command) => {
                        let _ = orders.send(Order {
                            at: None,
                            node,
                            command,
                        });
                    }
                    Step::Kill(id) => {
                        for (_, c) in children.iter_mut().filter(|(n, _)| *n == id) {
                            let _ = c.kill();
                            let _ = c.wait();
                        }
                    }
                    Step::Restart(id) => {
                        if let Ok(c) = spawn_node(&exe, &ground, id, &[]) {
                            children.retain(|(n, _)| *n != id);
                            children.push((id, c));
                        }
                    }
                }
            }
            thread::sleep(Duration::from_millis(50));
        }
        for (_, c) in &mut children {
            let _ = c.kill();
            let _ = c.wait();
        }
    })
}
