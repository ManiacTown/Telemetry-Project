use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ratatui::crossterm::event::{self, Event as TermEvent, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Cell, Paragraph, Row, Table};
use ratatui::Frame;

use crate::fleet::Fleet;
use crate::health::Health;
use crate::operator::{self, Order};
use crate::report::active_alarms;
use proto::channel;
use std::collections::BTreeMap;

/// One table row per node. `interval` is the time since the last call, for
/// packets per second; the per-interval counters are reset.
pub fn rows(fleet: &mut Fleet, interval: Duration, rtt_ms: &BTreeMap<u16, f64>) -> Vec<NodeRow> {
    let secs = interval.as_secs_f64();
    fleet
        .nodes
        .iter_mut()
        .map(|(&id, n)| {
            let s = n.total_stats();
            let t = &n.last_telemetry;
            let pkt_per_s = if secs > 0.0 {
                n.interval_packets as f64 / secs
            } else {
                0.0
            };
            n.interval_packets = 0;
            NodeRow {
                id,
                state: n.health.state(),
                restarts: n.restarts,
                pkt_per_s,
                received: s.received,
                lost: s.lost(),
                loss_pct: s.loss_ratio() * 100.0,
                duplicates: s.duplicates,
                late: s.late,
                altitude_m: t.get(channel::ALTITUDE_M).unwrap_or(f32::NAN),
                velocity_mps: t.get(channel::VELOCITY_MPS).unwrap_or(f32::NAN),
                temperature_c: t.get(channel::TEMPERATURE_C).unwrap_or(f32::NAN),
                command_rtt_ms: rtt_ms.get(&id).copied(),
                alarms: active_alarms(n),
            }
        })
        .collect()
}

/// Lines of event log kept for the dashboard.
pub const EVENT_LOG_LINES: usize = 500;

/// How often the dashboard redraws.
const FRAME: Duration = Duration::from_millis(100);

#[derive(Debug, Clone, PartialEq)]
pub struct NodeRow {
    pub id: u16,
    pub state: Health,
    pub restarts: u32,
    pub pkt_per_s: f64,
    pub received: u64,
    pub lost: u64,
    pub loss_pct: f64,
    pub duplicates: u64,
    pub late: u64,
    pub altitude_m: f32,
    pub velocity_mps: f32,
    pub temperature_c: f32,
    /// Round trip of the last acknowledged command, if any.
    pub command_rtt_ms: Option<f64>,
    pub alarms: Vec<String>,
}

/// Everything the dashboard shows, copied out of the processor.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub elapsed: Duration,
    pub nodes: Vec<NodeRow>,
    /// Newest last.
    pub events: VecDeque<String>,
    pub ring: Option<ringbuf::Stats>,
    pub decode_errors: u64,
    pub commands_pending: usize,
    /// (records written so far isn't known here; records dropped)
    pub recording: Option<String>,
    pub recorder_dropped: u64,
}

impl Snapshot {
    pub fn push_event(&mut self, line: String) {
        if self.events.len() == EVENT_LOG_LINES {
            self.events.pop_front();
        }
        self.events.push_back(line);
    }
}

fn state_style(h: Health) -> Style {
    let color = match h {
        Health::Nominal => Color::Green,
        Health::Degraded => Color::Yellow,
        Health::Stale => Color::LightRed,
        Health::Lost => Color::Red,
    };
    let style = Style::new().fg(color);
    if h == Health::Lost {
        style.add_modifier(Modifier::BOLD)
    } else {
        style
    }
}

/// Colors an event log line by what it's about.
fn event_style(line: &str) -> Style {
    if line.contains("ALARM") || line.contains("-> LOST") || line.contains("NO ACK") {
        Style::new().fg(Color::Red)
    } else if line.contains("-> STALE") || line.contains("-> DEGRADED") || line.contains("REJECTED")
    {
        Style::new().fg(Color::Yellow)
    } else if line.contains("RESTARTED") {
        Style::new().fg(Color::Magenta)
    } else if line.contains("command") {
        Style::new().fg(Color::Cyan)
    } else if line.contains("clear") || line.contains("-> NOMINAL") {
        Style::new().fg(Color::Green)
    } else {
        Style::new()
    }
}

/// What the operator is typing, and the reply to the last command line.
#[derive(Debug, Default)]
pub struct Input {
    pub text: String,
    pub reply: Option<(String, bool)>,
}

/// Draws one frame. Pure function of its inputs, so it can be tested
/// against ratatui's in-memory backend.
pub fn draw(f: &mut Frame, s: &Snapshot, input: &Input) {
    let table_height = u16::try_from(s.nodes.len())
        .unwrap_or(u16::MAX)
        .saturating_add(3);
    let [title, table, events, footer, prompt] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(table_height.min(20)),
        Constraint::Min(5),
        Constraint::Length(1),
        Constraint::Length(3),
    ])
    .areas(f.area());

    let title_text = format!(
        " telemetry-rs ground station   t={:.1}s   {} node(s){}",
        s.elapsed.as_secs_f64(),
        s.nodes.len(),
        s.recording
            .as_ref()
            .map(|p| format!("   recording to {p}"))
            .unwrap_or_default()
    );
    f.render_widget(
        Paragraph::new(title_text).style(Style::new().add_modifier(Modifier::BOLD)),
        title,
    );

    let header = Row::new([
        "node", "state", "rst", "pkt/s", "received", "lost", "loss%", "dup", "late", "alt m",
        "vel m/s", "temp C", "cmd rtt", "alarms",
    ])
    .style(Style::new().add_modifier(Modifier::BOLD | Modifier::UNDERLINED));
    let rows = s.nodes.iter().map(|n| {
        let alarms = n.alarms.join(", ");
        Row::new([
            Cell::from(n.id.to_string()),
            Cell::from(n.state.to_string()).style(state_style(n.state)),
            Cell::from(n.restarts.to_string()),
            Cell::from(format!("{:.0}", n.pkt_per_s)),
            Cell::from(n.received.to_string()),
            Cell::from(n.lost.to_string()),
            Cell::from(format!("{:.2}", n.loss_pct)),
            Cell::from(n.duplicates.to_string()),
            Cell::from(n.late.to_string()),
            Cell::from(format!("{:.0}", n.altitude_m)),
            Cell::from(format!("{:.1}", n.velocity_mps)),
            Cell::from(format!("{:.1}", n.temperature_c)),
            Cell::from(
                n.command_rtt_ms
                    .map(|r| format!("{r:.0} ms"))
                    .unwrap_or_else(|| "-".into()),
            ),
            Cell::from(alarms.clone()).style(if alarms.contains("RED") {
                Style::new().fg(Color::Red).add_modifier(Modifier::BOLD)
            } else {
                Style::new().fg(Color::Yellow)
            }),
        ])
    });
    let widths = [
        Constraint::Length(4),
        Constraint::Length(9),
        Constraint::Length(3),
        Constraint::Length(6),
        Constraint::Length(9),
        Constraint::Length(6),
        Constraint::Length(6),
        Constraint::Length(5),
        Constraint::Length(5),
        Constraint::Length(8),
        Constraint::Length(8),
        Constraint::Length(7),
        Constraint::Length(8),
        Constraint::Min(10),
    ];
    f.render_widget(
        Table::new(rows, widths)
            .header(header)
            .block(Block::bordered().title(" nodes ")),
        table,
    );

    // As many of the newest events as fit.
    let visible = usize::from(events.height.saturating_sub(2));
    let skip = s.events.len().saturating_sub(visible);
    let lines: Vec<Line> = s
        .events
        .iter()
        .skip(skip)
        .map(|l| Line::styled(l.clone(), event_style(l)))
        .collect();
    f.render_widget(
        Paragraph::new(lines).block(Block::bordered().title(" events ")),
        events,
    );

    let ring = s
        .ring
        .map(|r| {
            format!(
                "ring {}/{} · {} oldest dropped · {} newest dropped",
                r.len, r.capacity, r.evicted, r.rejected
            )
        })
        .unwrap_or_default();
    let mut footer_text = format!(
        " {ring} · decode errors {} · commands pending {}",
        s.decode_errors, s.commands_pending
    );
    if s.recorder_dropped > 0 {
        footer_text.push_str(&format!(
            " · RECORDER BEHIND: {} dropped",
            s.recorder_dropped
        ));
    }
    let footer_style =
        if s.ring.is_some_and(|r| r.evicted + r.rejected > 0) || s.recorder_dropped > 0 {
            Style::new().fg(Color::Red)
        } else {
            Style::new().fg(Color::DarkGray)
        };
    f.render_widget(Paragraph::new(footer_text).style(footer_style), footer);

    let mut spans = vec![Span::raw("> "), Span::raw(input.text.clone())];
    if input.text.is_empty() {
        spans.push(Span::styled(
            "rate N HZ · safe N · q quits",
            Style::new().fg(Color::DarkGray),
        ));
    }
    let reply = input
        .reply
        .as_ref()
        .map(|(text, ok)| {
            Line::styled(
                text.clone(),
                Style::new().fg(if *ok { Color::Green } else { Color::Red }),
            )
        })
        .unwrap_or_default();
    f.render_widget(
        Paragraph::new(vec![Line::from(spans), reply]).block(Block::bordered().title(" command ")),
        prompt,
    );
}

/// Runs the dashboard until the operator quits (`q`, Esc on an empty line,
/// or Ctrl-C) or `stop` is set. Quitting sets `stop` for everyone.
pub fn run(
    shared: Arc<Mutex<Snapshot>>,
    orders: Sender<Order>,
    stop: Arc<AtomicBool>,
) -> std::io::Result<()> {
    let mut terminal = ratatui::try_init()?;
    let mut input = Input::default();
    let result = (|| -> std::io::Result<()> {
        while !stop.load(Ordering::Acquire) {
            // Copy and release the lock right away; draw from the copy.
            let snapshot = match shared.lock() {
                Ok(s) => s.clone(),
                // The processor panicked while publishing. Show the last
                // state anyway; the station is shutting down.
                Err(poisoned) => poisoned.into_inner().clone(),
            };
            terminal.draw(|f| draw(f, &snapshot, &input))?;

            if !event::poll(FRAME)? {
                continue;
            }
            let TermEvent::Key(key) = event::read()? else {
                continue;
            };
            // Windows reports key releases too; act on presses only.
            if key.kind != KeyEventKind::Press {
                continue;
            }
            match key.code {
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => break,
                KeyCode::Char('q') | KeyCode::Esc if input.text.is_empty() => break,
                KeyCode::Esc => input.text.clear(),
                KeyCode::Backspace => {
                    input.text.pop();
                }
                KeyCode::Enter => {
                    let line = std::mem::take(&mut input.text);
                    input.reply = match operator::parse(&line) {
                        Ok(Some(order)) => {
                            let _ = orders.send(order);
                            Some((format!("sent: {line}"), true))
                        }
                        Ok(None) => None,
                        Err(e) => Some((e, false)),
                    };
                }
                KeyCode::Char(c) => input.text.push(c),
                _ => {}
            }
        }
        Ok(())
    })();
    // Release: the processor's loop checks `stop` and then shuts down.
    stop.store(true, Ordering::Release);
    // Always give the terminal back, even after an error.
    let restored = ratatui::try_restore();
    result.and(restored)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    fn screen(s: &Snapshot) -> String {
        let mut t = match Terminal::new(TestBackend::new(140, 24)) {
            Ok(t) => t,
            Err(e) => panic!("{e}"),
        };
        if let Err(e) = t.draw(|f| draw(f, s, &Input::default())) {
            panic!("{e}");
        }
        t.backend()
            .buffer()
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect()
    }

    fn row(id: u16, state: Health) -> NodeRow {
        NodeRow {
            id,
            state,
            restarts: 0,
            pkt_per_s: 100.0,
            received: 1000,
            lost: 0,
            loss_pct: 0.0,
            duplicates: 0,
            late: 0,
            altitude_m: 500.0,
            velocity_mps: 100.0,
            temperature_c: 61.5,
            command_rtt_ms: Some(12.0),
            alarms: vec!["temperature_c RED HIGH".into()],
        }
    }

    #[test]
    fn shows_nodes_events_and_footer() {
        let mut s = Snapshot {
            nodes: vec![row(1, Health::Nominal), row(2, Health::Lost)],
            ring: Some(ringbuf::Stats {
                len: 3,
                capacity: 4096,
                evicted: 0,
                rejected: 0,
            }),
            ..Snapshot::default()
        };
        s.push_event("node 2: STALE -> LOST".into());
        let text = screen(&s);
        for want in [
            "NOMINAL",
            "LOST",
            "RED HIGH",
            "12 ms",
            "STALE -> LOST",
            "ring 3/4096",
        ] {
            assert!(text.contains(want), "{want:?} missing");
        }
    }

    #[test]
    fn event_log_keeps_only_the_newest_lines() {
        let mut s = Snapshot::default();
        for i in 0..(EVENT_LOG_LINES + 10) {
            s.push_event(format!("event {i}"));
        }
        assert_eq!(s.events.len(), EVENT_LOG_LINES);
        assert_eq!(s.events.front().map(String::as_str), Some("event 10"));
    }

    #[test]
    fn draws_in_a_tiny_terminal_without_panicking() {
        let mut t = match Terminal::new(TestBackend::new(10, 4)) {
            Ok(t) => t,
            Err(e) => panic!("{e}"),
        };
        let s = Snapshot {
            nodes: vec![row(1, Health::Nominal)],
            ..Snapshot::default()
        };
        assert!(t.draw(|f| draw(f, &s, &Input::default())).is_ok());
    }
}
