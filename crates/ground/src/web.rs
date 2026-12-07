//! Browser dashboard: a tiny HTTP + WebSocket server, no async runtime.
//!
//! One listener thread accepts connections and hands each to its own
//! thread (there are at most a couple of browser tabs watching). Three
//! routes, told apart by the request's first line:
//!
//!   GET /            the static page (index.html, embedded in the binary)
//!   GET /demo/start  starts the demo scenario, once
//!   GET /ws          upgrades to a WebSocket and streams a Snapshot, as
//!                    JSON, ten times a second -- the same Snapshot the
//!                    terminal dashboard renders.
//!
//! No JSON crate: the few fields sent are built by hand with `format!`, in
//! keeping with the rest of this project's hand-written wire formats.

use std::io::{ErrorKind, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use tungstenite::Message;

use crate::dashboard::Snapshot;
use crate::demo;
use crate::operator::Order;

const INDEX_HTML: &str = include_str!("../web/index.html");

/// Starts the demo scenario at most once, however many callers ask --
/// the CLI flag and any number of browser clicks.
#[derive(Clone)]
pub struct DemoControl {
    ground: String,
    start: Instant,
    orders: Sender<Order>,
    stop: Arc<AtomicBool>,
    started: Arc<AtomicBool>,
    handle: Arc<Mutex<Option<thread::JoinHandle<()>>>>,
}

impl DemoControl {
    pub fn new(
        ground: String,
        start: Instant,
        orders: Sender<Order>,
        stop: Arc<AtomicBool>,
    ) -> Self {
        Self {
            ground,
            start,
            orders,
            stop,
            started: Arc::new(AtomicBool::new(false)),
            handle: Arc::new(Mutex::new(None)),
        }
    }

    /// Starts the demo's nodes if nobody has yet. Returns whether this call
    /// is the one that started them.
    pub fn try_start(&self) -> std::io::Result<bool> {
        if self.started.swap(true, Ordering::AcqRel) {
            return Ok(false);
        }
        let h = demo::start(
            self.ground.clone(),
            self.start,
            self.orders.clone(),
            Arc::clone(&self.stop),
        )?;
        *self.handle.lock().unwrap_or_else(|e| e.into_inner()) = Some(h);
        Ok(true)
    }

    /// Joins the demo thread, if it was ever started. Call once, after
    /// `stop` has already been set, so the thread is already on its way out.
    pub fn join_if_started(&self) {
        let h = self.handle.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(h) = h {
            if h.join().is_err() {
                eprintln!("demo thread panicked; its nodes may still be running");
            }
        }
    }
}

/// Accepts connections until `stop` is set. Each gets its own thread: a
/// slow or silent browser tab can only ever block itself.
pub fn run(
    addr: &str,
    shared: Arc<Mutex<Snapshot>>,
    demo: DemoControl,
    stop: Arc<AtomicBool>,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    println!("web dashboard: http://{addr}");
    listener.set_nonblocking(true)?;
    while !stop.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                let (shared, demo, stop) = (Arc::clone(&shared), demo.clone(), Arc::clone(&stop));
                thread::spawn(move || {
                    let _ = handle(stream, shared, demo, stop);
                });
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(50));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Routes on the request's first line, peeked so the WebSocket handshake
/// (which reads the request itself) still sees every byte.
fn handle(
    stream: TcpStream,
    shared: Arc<Mutex<Snapshot>>,
    demo: DemoControl,
    stop: Arc<AtomicBool>,
) -> std::io::Result<()> {
    let mut peeked = [0u8; 512];
    let n = stream.peek(&mut peeked)?;
    let head = String::from_utf8_lossy(&peeked[..n]);
    let line = head.lines().next().unwrap_or("");
    if line.starts_with("GET /ws") {
        serve_ws(stream, shared, stop)
    } else if line.starts_with("GET /demo/start") {
        serve_demo_start(stream, &demo)
    } else {
        serve_index(stream)
    }
}

fn respond(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &str,
) -> std::io::Result<()> {
    // One buffer, one write: `write!` would otherwise split the response
    // into several small writes, and closing the socket right after the
    // last one can race a graceful close on Windows, sending a reset that
    // truncates the response for some clients instead of a clean FIN.
    let mut response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len(),
    );
    response.push_str(body);
    stream.write_all(response.as_bytes())?;
    stream.flush()?;
    let _ = stream.shutdown(Shutdown::Write);
    Ok(())
}

fn serve_index(mut stream: TcpStream) -> std::io::Result<()> {
    respond(
        &mut stream,
        "200 OK",
        "text/html; charset=utf-8",
        INDEX_HTML,
    )
}

fn serve_demo_start(mut stream: TcpStream, demo: &DemoControl) -> std::io::Result<()> {
    let body = match demo.try_start() {
        Ok(true) => "started",
        Ok(false) => "already running",
        Err(_) => "failed to start (is the node binary built?)",
    };
    respond(&mut stream, "200 OK", "text/plain", body)
}

/// How often a connected browser gets a fresh snapshot.
const PUSH_EVERY: Duration = Duration::from_millis(100);

fn serve_ws(
    stream: TcpStream,
    shared: Arc<Mutex<Snapshot>>,
    stop: Arc<AtomicBool>,
) -> std::io::Result<()> {
    let mut ws = tungstenite::accept(stream).map_err(std::io::Error::other)?;
    while !stop.load(Ordering::Acquire) {
        let snapshot = match shared.lock() {
            Ok(s) => s.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        if ws.send(Message::text(to_json(&snapshot))).is_err() {
            break; // the tab closed; this thread's only job is done
        }
        thread::sleep(PUSH_EVERY);
    }
    Ok(())
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            c if (c as u32) < 0x20 => {}
            c => out.push(c),
        }
    }
    out
}

/// Builds the one JSON object the page needs, by hand.
fn to_json(s: &Snapshot) -> String {
    let nodes: Vec<String> = s
        .nodes
        .iter()
        .map(|n| {
            format!(
                "{{\"id\":{},\"state\":\"{}\",\"altitude_m\":{},\"velocity_mps\":{},\
                 \"temperature_c\":{},\"loss_pct\":{},\"alarms\":[{}]}}",
                n.id,
                n.state,
                finite_or_null(n.altitude_m),
                finite_or_null(n.velocity_mps),
                finite_or_null(n.temperature_c),
                n.loss_pct,
                n.alarms
                    .iter()
                    .map(|a| format!("\"{}\"", json_escape(a)))
                    .collect::<Vec<_>>()
                    .join(","),
            )
        })
        .collect();
    let events: Vec<String> = s
        .events
        .iter()
        .rev()
        .take(20)
        .rev()
        .map(|e| format!("\"{}\"", json_escape(e)))
        .collect();
    format!(
        "{{\"elapsed_s\":{:.3},\"nodes\":[{}],\"events\":[{}]}}",
        s.elapsed.as_secs_f64(),
        nodes.join(","),
        events.join(","),
    )
}

/// `f32::NAN` (an unread channel) has no JSON spelling; `null` reads
/// cleanly on the other end.
fn finite_or_null(v: f32) -> String {
    if v.is_finite() {
        format!("{v}")
    } else {
        "null".to_string()
    }
}
