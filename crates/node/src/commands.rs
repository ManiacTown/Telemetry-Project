use proto::{AckStatus, Command};

/// How many recent commands to remember. The ground gives up on a command
/// after 4 attempts over 800 ms, so a repeat can only come from the last
/// few commands; 64 is far more than enough.
const MEMORY: usize = 64;

/// What the node must do for a command it hasn't seen before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    SetRate(u32),
    SafeMode,
}

/// The outcome of one received command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Outcome {
    pub status: AckStatus,
    /// Run this now. `None` for repeats and rejected commands.
    pub action: Option<Action>,
}

#[derive(Debug, Clone, Copy)]
struct Seen {
    ground_session: u32,
    cmd_id: u32,
    status: AckStatus,
}

/// Fixed-size memory of recent commands: no allocation per command, like the
/// rest of the node's loop.
#[derive(Debug)]
pub struct CommandHandler {
    seen: [Option<Seen>; MEMORY],
    /// Where the next remembered command goes (oldest is overwritten).
    next: usize,
    pub executed: u64,
    pub repeats: u64,
    pub rejected: u64,
}

impl Default for CommandHandler {
    fn default() -> Self {
        Self::new()
    }
}

/// Telemetry rates the node accepts, in Hz.
pub const RATE_RANGE: core::ops::RangeInclusive<u32> = 1..=1000;

impl CommandHandler {
    pub fn new() -> Self {
        Self {
            seen: [None; MEMORY],
            next: 0,
            executed: 0,
            repeats: 0,
            rejected: 0,
        }
    }

    pub fn handle(&mut self, ground_session: u32, cmd_id: u32, command: Command) -> Outcome {
        if let Some(s) = self
            .seen
            .iter()
            .flatten()
            .find(|s| s.ground_session == ground_session && s.cmd_id == cmd_id)
        {
            self.repeats += 1;
            return Outcome {
                status: s.status,
                action: None,
            };
        }

        let action = match command {
            Command::SetRate(hz) if RATE_RANGE.contains(&u32::from(hz)) => {
                Some(Action::SetRate(u32::from(hz)))
            }
            Command::SetRate(_) => None,
            Command::SafeMode => Some(Action::SafeMode),
        };
        let status = if action.is_some() {
            self.executed += 1;
            AckStatus::Accepted
        } else {
            self.rejected += 1;
            AckStatus::Rejected
        };
        // Rejections are remembered too: a repeat must get the same answer.
        self.seen[self.next] = Some(Seen {
            ground_session,
            cmd_id,
            status,
        });
        self.next = (self.next + 1) % MEMORY;
        Outcome { status, action }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_copy_runs_repeats_are_only_acked() {
        let mut h = CommandHandler::new();
        let first = h.handle(9, 1, Command::SetRate(50));
        assert_eq!(first.action, Some(Action::SetRate(50)));
        assert_eq!(first.status, AckStatus::Accepted);
        for _ in 0..3 {
            let again = h.handle(9, 1, Command::SetRate(50));
            assert_eq!(again.action, None);
            assert_eq!(again.status, AckStatus::Accepted);
        }
        assert_eq!((h.executed, h.repeats), (1, 3));
    }

    #[test]
    fn out_of_range_rate_is_rejected_consistently() {
        let mut h = CommandHandler::new();
        assert_eq!(
            h.handle(9, 1, Command::SetRate(0)).status,
            AckStatus::Rejected
        );
        assert_eq!(
            h.handle(9, 1, Command::SetRate(0)).status,
            AckStatus::Rejected
        );
        assert_eq!(
            h.handle(9, 2, Command::SetRate(5000)).status,
            AckStatus::Rejected
        );
        assert_eq!(h.executed, 0);
    }

    #[test]
    fn same_id_from_a_restarted_ground_is_new() {
        let mut h = CommandHandler::new();
        h.handle(9, 1, Command::SafeMode);
        let after_restart = h.handle(10, 1, Command::SafeMode);
        assert_eq!(after_restart.action, Some(Action::SafeMode));
    }

    #[test]
    fn memory_is_bounded_and_forgets_the_oldest() {
        let mut h = CommandHandler::new();
        for id in 0..(MEMORY as u32 + 1) {
            h.handle(9, id, Command::SafeMode);
        }
        // ID 0 was pushed out by the 65th command, so it would run again.
        // The ground never resends that long after: see MEMORY.
        assert!(h.handle(9, 0, Command::SafeMode).action.is_some());
        assert!(h
            .handle(9, MEMORY as u32, Command::SafeMode)
            .action
            .is_none());
    }
}
