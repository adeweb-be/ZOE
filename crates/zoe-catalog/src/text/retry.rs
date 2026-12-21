//! The wait of an index that failed, before its next try. The index holder
//! of `zoe-vectors` follows the same rule in its own copy, because a build
//! with the text index alone does not link that crate.

use std::time::{Duration, Instant};

/// The wait after the first failure. It doubles after each failure, up to
/// `LAST`.
const FIRST: Duration = Duration::from_secs(1);

/// The bound of the wait that doubles.
const LAST: Duration = Duration::from_secs(30);

/// The least wait, as a multiple of the time that the try took. A rebuild
/// that fails at its end takes at most a fifth of the time of its thread.
const SHARE: u32 = 4;

/// The tries of one index since it last worked.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Retry {
    /// When the next try starts. `None` when no try waits.
    at: Option<Instant>,
    /// The wait that the last failure gave, before the share of the time.
    /// `None` for an index that did not fail.
    delay: Option<Duration>,
    /// The time of the opens that worked since the last failure.
    opened: Duration,
}

impl Retry {
    /// Record at `now` a failure after `took` of work. Return the wait
    /// before the next try.
    pub(super) fn fail(&mut self, now: Instant, took: Duration) -> Duration {
        let delay = self.delay.map_or(FIRST, |last| (last * 2).min(LAST));
        let wait = delay.max((self.opened + took) * SHARE);
        *self = Retry {
            at: Some(now + wait),
            delay: Some(delay),
            opened: Duration::ZERO,
        };
        wait
    }

    /// Record an open that worked after `took`. The open is a part of the
    /// try: a failure before the index takes a new tid counts its time.
    /// Tell if the index failed before.
    pub(super) fn opened(&mut self, took: Duration) -> bool {
        if self.failed() {
            self.opened += took;
        }
        self.failed()
    }

    /// Tell if the index failed since it last worked.
    pub(super) fn failed(&self) -> bool {
        self.delay.is_some()
    }

    /// Tell if the wait ended at `now`. It tells it once for each failure.
    pub(super) fn due(&mut self, now: Instant) -> bool {
        self.at.take_if(|at| *at <= now).is_some()
    }

    /// The rest of the wait at `now`, zero when no try waits.
    pub(super) fn rest(&self, now: Instant) -> Duration {
        self.at
            .map_or(Duration::ZERO, |at| at.saturating_duration_since(now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NONE: Duration = Duration::ZERO;

    fn seconds(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    #[test]
    fn the_wait_doubles_up_to_its_bound_and_ends_once() {
        let mut now = Instant::now();
        let mut retry = Retry::default();
        assert!(
            !retry.due(now),
            "an index that did not fail waits for no try"
        );
        for wait in [1, 2, 4, 8, 16, 30, 30] {
            assert_eq!(retry.fail(now, NONE), seconds(wait));
            assert_eq!(retry.rest(now), seconds(wait));
            now += seconds(wait) - Duration::from_nanos(1);
            assert!(!retry.due(now), "before the end of {wait} s");
            now += Duration::from_nanos(1);
            assert_eq!(retry.rest(now), NONE);
            assert!(retry.due(now), "at the end of {wait} s");
            assert!(!retry.due(now), "one try for each failure");
        }
        assert!(retry.opened(NONE), "the index failed before");
        assert_eq!(retry.fail(now, NONE), seconds(30), "an open is no success");
        retry = Retry::default();
        assert!(!retry.opened(NONE));
        assert_eq!(retry.fail(now, NONE), seconds(1));
    }

    #[test]
    fn a_long_try_waits_four_times_its_time() {
        let now = Instant::now();
        let mut retry = Retry::default();
        assert_eq!(retry.fail(now, seconds(60)), seconds(240));
        assert_eq!(retry.fail(now, NONE), seconds(2));
        // The open worked, then the first commit failed.
        assert!(retry.opened(seconds(10)));
        assert_eq!(retry.fail(now, seconds(5)), seconds(60));
        assert_eq!(retry.fail(now, NONE), seconds(8));
    }
}
