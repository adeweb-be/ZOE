//! The wait and the log lines of an accept loop whose accepts fail.
//!
//! An accept fails at once each time while the process has no free file
//! descriptor, and the client stays in the queue of the socket. So the loop
//! waits before it accepts again: [`FIRST_PAUSE`], twice as long after each
//! failure in a row, and at most [`LONGEST_PAUSE`]. It logs at most one line
//! in [`LOG_PAUSE`], with the count of the failures since the last line.
//!
//! The accept loops of the ZEO port, of the admin port, of the MCP listener
//! and of the replication port share this code.

use std::io;
use std::time::Duration;

use crate::runtime::{BoxFuture, Runtime, Tokio};

/// The wait after the first accept that fails.
const FIRST_PAUSE: Duration = Duration::from_millis(100);

/// The longest wait after an accept that fails.
const LONGEST_PAUSE: Duration = Duration::from_secs(1);

/// The shortest time between two lines of a [`Sparse`].
const LOG_PAUSE: Duration = Duration::from_secs(5);

/// A log line that events in a row ask for. It is due at the first event,
/// then at most once in [`LOG_PAUSE`].
#[derive(Debug, Default)]
pub(crate) struct Sparse {
    /// The time of the last line.
    last: Option<Duration>,
    /// The events since the last line.
    events: u64,
}

impl Sparse {
    /// Count an event at the time `now` of a clock that never goes back.
    /// When a line is due, return the count of the events since the last
    /// line, this one included.
    pub(crate) fn event(&mut self, now: Duration) -> Option<u64> {
        self.events += 1;
        let due = self
            .last
            .is_none_or(|last| now.saturating_sub(last) >= LOG_PAUSE);
        due.then(|| {
            self.last = Some(now);
            std::mem::take(&mut self.events)
        })
    }
}

/// The failures of one accept loop.
pub(crate) struct AcceptFailures {
    /// The port of the loop, as the log lines name it.
    port: &'static str,
    /// The wait after the next failure.
    pause: Duration,
    lines: Sparse,
}

impl AcceptFailures {
    /// Return the state of the accept loop of `port`, with no failure.
    pub(crate) fn new(port: &'static str) -> Self {
        Self {
            port,
            pause: FIRST_PAUSE,
            lines: Sparse::default(),
        }
    }

    /// An accept passed: the next failure waits for the first pause again.
    pub(crate) fn passed(&mut self) {
        self.pause = FIRST_PAUSE;
    }

    /// An accept failed with `error`. Log it when a line is due. Return the
    /// wait before the next accept.
    pub(crate) fn failed(&mut self, error: &io::Error) -> BoxFuture<()> {
        if let Some(failures) = self.lines.event(Tokio.now()) {
            tracing::warn!(port = self.port, failures, "accept failed: {error}");
        }
        Tokio.sleep(self.next_pause())
    }

    /// Return the wait after a failure, and double the next one.
    fn next_pause(&mut self) -> Duration {
        let pause = self.pause;
        self.pause = (pause * 2).min(LONGEST_PAUSE);
        pause
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wait_doubles_up_to_one_second_until_an_accept_passes() {
        let mut failures = AcceptFailures::new("test");
        let mut pauses =
            |n: usize| -> Vec<u128> { (0..n).map(|_| failures.next_pause().as_millis()).collect() };
        assert_eq!(pauses(6), [100, 200, 400, 800, 1000, 1000]);
        failures.passed();
        assert_eq!(failures.next_pause(), FIRST_PAUSE);
    }

    #[test]
    fn the_failures_in_a_row_give_one_line_in_five_seconds_with_their_count() {
        let mut lines = Sparse::default();
        let at = Duration::from_millis;
        assert_eq!(lines.event(at(7_000)), Some(1));
        for n in 1..50 {
            assert_eq!(lines.event(at(7_000 + n * 100)), None);
        }
        assert_eq!(lines.event(at(12_000)), Some(50));
        assert_eq!(lines.event(at(12_001)), None);
        assert_eq!(lines.event(at(60_000)), Some(2));
    }
}
