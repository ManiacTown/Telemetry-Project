use std::io::BufRead;
use std::sync::mpsc::Sender;
use std::thread;
use std::time::{Duration, Instant};

use proto::Command;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Order {
    /// Not before this long after the station started.
    pub at: Option<Duration>,
    pub node: u16,
    pub command: Command,
}

/// Parses one line. `Ok(None)` for blank lines and comments.
pub fn parse(line: &str) -> Result<Option<Order>, String> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return Ok(None);
    }
    let mut words = line.split_whitespace().peekable();
    let at = match words.peek() {
        Some(w) if w.starts_with('@') => {
            let secs: f64 = w[1..].parse().map_err(|_| format!("bad time {w:?}"))?;
            let at = Duration::try_from_secs_f64(secs).map_err(|_| format!("bad time {w:?}"))?;
            words.next();
            Some(at)
        }
        _ => None,
    };
    let verb = words.next().unwrap_or_default();
    let node: u16 = words
        .next()
        .ok_or("missing node ID")?
        .parse()
        .map_err(|_| "node ID must be 0-65535".to_string())?;
    let command = match verb {
        "rate" | "set-rate" => {
            let hz: u16 = words
                .next()
                .ok_or("missing rate in Hz")?
                .parse()
                .map_err(|_| "rate must be 0-65535 Hz".to_string())?;
            Command::SetRate(hz)
        }
        "safe" | "safe-mode" => Command::SafeMode,
        other => {
            return Err(format!(
                "unknown command {other:?} (try: rate N HZ, safe N)"
            ))
        }
    };
    if let Some(extra) = words.next() {
        return Err(format!("unexpected {extra:?}"));
    }
    Ok(Some(Order { at, node, command }))
}

/// Reads orders from stdin on its own thread and sends each one when its
/// time comes. Ends at end of input.
pub fn spawn_stdin(start: Instant, tx: Sender<Order>) -> std::io::Result<thread::JoinHandle<()>> {
    thread::Builder::new()
        .name("operator".into())
        .spawn(move || {
            for line in std::io::stdin().lock().lines() {
                let Ok(line) = line else { return };
                match parse(&line) {
                    Ok(Some(order)) => {
                        if let Some(at) = order.at {
                            let wait = (start + at).saturating_duration_since(Instant::now());
                            thread::sleep(wait);
                        }
                        if tx.send(order).is_err() {
                            return; // the station has shut down
                        }
                    }
                    Ok(None) => {}
                    Err(e) => eprintln!("operator: {e}: {line:?}"),
                }
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_commands() {
        assert_eq!(
            parse("rate 3 50"),
            Ok(Some(Order {
                at: None,
                node: 3,
                command: Command::SetRate(50)
            }))
        );
        assert_eq!(
            parse("  @12.5   safe-mode 7 "),
            Ok(Some(Order {
                at: Some(Duration::from_millis(12_500)),
                node: 7,
                command: Command::SafeMode
            }))
        );
        assert_eq!(parse(""), Ok(None));
        assert_eq!(parse("# hi"), Ok(None));
    }

    #[test]
    fn rejects_bad_input_without_panicking() {
        for bad in [
            "rate",
            "rate x 5",
            "rate 3",
            "rate 3 99999",
            "safe 3 extra",
            "launch 1",
            "@-1 safe 1",
            "@ safe 1",
            "@nan safe 1",
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
    }
}
