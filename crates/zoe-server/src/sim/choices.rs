//! The choices of a run: what the driver runs next, each number of a
//! generator and each sync of the disk of a server.
//!
//! The trace shows what the servers and the clients did. Two runs of one
//! seed can part long before their traces show it, for example when a sync
//! writes other bytes. So a test that runs a seed twice keeps the choices of
//! both runs, and names the first one that differs (`difference`). To keep
//! them draws no number and takes no simulated time.

use std::fmt;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use super::executor::Picked;

/// The choices that `difference` shows before the first one that differs.
const BEFORE: usize = 15;

/// One choice of a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Choice {
    /// At the time `now`, the driver runs `picked`, one of `among`.
    Runs {
        now: Duration,
        picked: Picked,
        among: usize,
    },
    /// A generator gives `number`, below `bound` or without a bound.
    Draws { number: u64, bound: Option<u64> },
    /// The thread `thread` syncs `file` after `writes` writes to it. `hash`
    /// is the hash of these writes.
    Syncs {
        thread: u64,
        file: String,
        writes: usize,
        hash: u64,
    },
}

impl Choice {
    /// Tell if `other` is the same choice, whatever a sync writes.
    fn is(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Syncs { thread, file, .. },
                Self::Syncs {
                    thread: other,
                    file: with,
                    ..
                },
            ) => thread == other && file == with,
            _ => self == other,
        }
    }
}

impl fmt::Display for Choice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Runs { now, picked, among } => {
                write!(f, "{} runs {picked:?}, one of {among}", now.as_micros())
            }
            Self::Draws {
                number,
                bound: Some(bound),
            } => write!(f, "draws {number} below {bound}"),
            Self::Draws {
                number,
                bound: None,
            } => write!(f, "draws {number:#x}"),
            Self::Syncs {
                thread,
                file,
                writes,
                hash,
            } => write!(
                f,
                "the thread {thread} syncs {file} after {writes} writes, {hash:016x}"
            ),
        }
    }
}

/// The choices of a run so far, in their order. The mutex is held with no
/// other lock taken under it.
#[derive(Debug, Default)]
pub(crate) struct Choices(Mutex<Vec<Choice>>);

impl Choices {
    pub(crate) fn note(&self, choice: Choice) {
        let mut choices = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        choices.push(choice);
    }

    pub(crate) fn take(&self) -> Vec<Choice> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// Return where the choices of two runs of one seed part, with the choices
/// before that place in both runs. When a sync before it writes other bytes,
/// show that sync first.
pub(crate) fn difference(first: &[Choice], second: &[Choice]) -> String {
    let runs = [first, second];
    let parts = position(runs, Choice::is);
    let bytes = position(runs, Choice::eq).filter(|at| parts.is_none_or(|parts| *at < parts));
    let mut text = String::new();
    if let Some(at) = bytes {
        text += &format!(
            "a sync writes other bytes at the choice {at}{}",
            shown(runs, at)
        );
    }
    match parts {
        Some(at) => text += &format!("the runs part at the choice {at}{}", shown(runs, at)),
        None => text += "both runs make the same choices",
    }
    text
}

/// Return the place of the first choice that is not the `same` in both
/// runs, or the end of the shorter run.
fn position(
    [first, second]: [&[Choice]; 2],
    same: impl Fn(&Choice, &Choice) -> bool,
) -> Option<usize> {
    let mut both = first.iter().zip(second);
    both.position(|(first, second)| !same(first, second))
        .or_else(|| (first.len() != second.len()).then(|| first.len().min(second.len())))
}

/// Return the choice `at` of each run, after the choices before it.
fn shown(runs: [&[Choice]; 2], at: usize) -> String {
    let mut text = String::new();
    for (run, choices) in ["first", "second"].into_iter().zip(runs) {
        text += &format!("\n  the {run} run:\n");
        for (place, choice) in choices.iter().enumerate().take(at + 1) {
            if place + BEFORE >= at {
                text += &format!("    {place}: {choice}\n");
            }
        }
        if choices.len() <= at {
            text += "    the run ends\n";
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draws(number: u64) -> Choice {
        Choice::Draws {
            number,
            bound: Some(100),
        }
    }

    fn syncs(hash: u64) -> Choice {
        Choice::Syncs {
            thread: 3,
            file: "zoe.redb".to_owned(),
            writes: 2,
            hash,
        }
    }

    #[test]
    fn the_difference_shows_the_choices_before_it_in_both_runs() {
        let first: Vec<Choice> = (0..40).map(draws).collect();
        let mut second = first.clone();
        second[30] = draws(99);
        let text = difference(&first, &second);
        assert!(text.starts_with("the runs part at the choice 30"), "{text}");
        assert!(text.contains("30: draws 30 below 100"), "{text}");
        assert!(text.contains("30: draws 99 below 100"), "{text}");
        assert_eq!(text.matches("    15: draws 15 below 100").count(), 2);
        assert!(!text.contains("    14: "), "{text}");
        assert!(!text.contains("    31: "), "{text}");
    }

    #[test]
    fn a_sync_with_other_bytes_comes_before_the_place_where_the_runs_part() {
        let first = [draws(1), syncs(7), draws(2), draws(3)];
        let second = [draws(1), syncs(8), draws(2), draws(4)];
        let text = difference(&first, &second);
        assert!(
            text.starts_with("a sync writes other bytes at the choice 1"),
            "{text}"
        );
        assert!(text.contains("the runs part at the choice 3"), "{text}");
    }

    #[test]
    fn a_run_that_ends_first_parts_at_its_end() {
        let first = [draws(1), draws(2)];
        assert_eq!(
            difference(&first, &first),
            "both runs make the same choices"
        );
        let text = difference(&first, &first[..1]);
        assert!(text.starts_with("the runs part at the choice 1"), "{text}");
        assert!(text.contains("the run ends"), "{text}");
    }
}
