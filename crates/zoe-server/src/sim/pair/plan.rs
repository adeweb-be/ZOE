//! What a run of a pair does to its servers: the settings of the stores and
//! the steps of each round.
//!
//! A new kind of step is a variant of `Step`. `Driver::perform` runs it, and
//! `round` puts it into the rounds.

use std::collections::VecDeque;
use std::time::Duration;

use zoe_core::{Options, WriteLog};

use super::super::rng::Rng;
use super::{FIRST, SECOND};

/// The kinds of steps that `round` knows. The first round of the seed `n`
/// has the kind `n % KINDS`, so a few seeds run each of them.
const KINDS: u64 = 12;

/// The settings of the two stores of a run. Both servers have the same
/// ones, as ADR 0075 asks.
#[derive(Clone, Debug)]
pub(super) struct Settings {
    /// The packs of the leader collect garbage.
    pack_gc: bool,
    /// The rows of one step of a pack, and the pause after it.
    pack_step: usize,
    pack_pause: Duration,
    /// The log folds early and holds little, so a commit can wait for the
    /// fold.
    small_log: bool,
    /// The bytes that a catch-up holds, and those of a write of a copy
    /// (`zoe_core::testing::with_catch_up`).
    pub(super) catch_up: (usize, usize),
}

impl Settings {
    /// Return the settings of `seed`.
    pub(super) fn new(seed: u64, rng: &mut Rng) -> Self {
        // A long catch-up needs more than a store of a run holds with the
        // bound of production.
        let long = seed % KINDS == 2 || rng.chance(0.5);
        Self {
            pack_gc: rng.chance(0.6),
            pack_step: 1 + rng.below(4) as usize,
            pack_pause: rng.between(Duration::from_millis(1), Duration::from_millis(20)),
            small_log: rng.chance(0.5),
            catch_up: (if long { 2 << 10 } else { 64 << 20 }, 6 << 10),
        }
    }

    /// Return the options of a store of the run. A record of 4 KiB makes a
    /// direct batch.
    pub(super) fn options(&self) -> Options {
        let small = WriteLog {
            segment_bytes: 32 << 10,
            fold_bytes: 8 << 10,
            slice_bytes: 4 << 10,
            backlog_bytes: 32 << 10,
            ..WriteLog::default()
        };
        let log = if self.small_log {
            small
        } else {
            WriteLog::default()
        };
        Options {
            pack_gc: self.pack_gc,
            pack_step: self.pack_step,
            pack_pause: self.pack_pause,
            open_standby: true,
            write_log: WriteLog {
                large_record: 4 << 10,
                ..log
            },
            ..Options::default()
        }
    }
}

/// What a server does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stage {
    /// It serves clients.
    Leads,
    /// It copies a store for the first time.
    Copies,
    /// It is not whole, in a catch-up that is too long for one write.
    CatchesUp,
    /// It copies the store again, after a pack removed what it missed.
    CopiesAgain,
    /// It is whole, and its leader has a confirmation of its stream.
    Live,
    /// It is whole, without a stream that it follows.
    Away,
    /// A pack runs on it.
    Packs,
}

/// The moment of a stop: once the server was in `stage` for `steps` steps
/// of the driver. Without a stage, any one counts.
#[derive(Clone, Copy, Debug)]
pub(super) struct Moment {
    pub(super) stage: Option<Stage>,
    pub(super) steps: u64,
}

/// A step of a round.
#[derive(Clone, Copy, Debug)]
pub(super) enum Step {
    /// Stop the server `node` at the next `at`, and start it again after
    /// `down`. With `power`, its host loses its power: the disk keeps what
    /// was synced, and the peers see nothing for a while. Else the process
    /// is killed.
    Stop {
        node: usize,
        power: bool,
        at: Moment,
        down: Duration,
    },
    /// Cut the link between the servers (`net::cut`).
    Cut { length: Duration, silent: bool },
    /// Give the link this longest delay, until the end of the round.
    SlowLink { delay: Duration },
    /// Let each sync of `node` take up to `sync`, until the end of the
    /// round.
    SlowDisk { node: usize, sync: Duration },
    /// Set the wall clock of `node` this many milliseconds off, until the
    /// end of the round.
    Clock { node: usize, off: i64 },
    /// Pack the leader. `back` is the time from the pack to its last
    /// transactions. Without it, the pack is at the last tid.
    Pack { back: Option<Duration> },
}

/// A step that starts once the clients saw `after` commits of the round
/// acknowledged.
#[derive(Clone, Copy, Debug)]
pub(super) struct Planned {
    pub(super) after: usize,
    pub(super) step: Step,
}

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Return the steps of the round `round` of `seed`, in their order. The
/// clients commit about `commits` transactions in it.
pub(super) fn round(seed: u64, round: usize, commits: usize, rng: &mut Rng) -> VecDeque<Planned> {
    let mut steps = Vec::new();
    let first = if round == 0 {
        seed % KINDS
    } else {
        rng.below(KINDS)
    };
    add(first, commits, rng, &mut steps);
    for _ in 0..1 + rng.below(2) {
        let kind = rng.below(KINDS);
        add(kind, commits, rng, &mut steps);
    }
    // The sort keeps the order of the steps of one kind.
    steps.sort_by_key(|planned: &Planned| planned.after);
    steps.into()
}

/// Add the steps of `kind` to `steps`.
fn add(kind: u64, commits: usize, rng: &mut Rng, steps: &mut Vec<Planned>) {
    let after = rng.below(commits as u64 / 2) as usize;
    let mut plan = |after, step| steps.push(Planned { after, step });
    let stop = |rng: &mut Rng, node, stage, most, down| Step::Stop {
        node,
        power: rng.chance(0.5),
        at: Moment {
            stage,
            steps: rng.below(most),
        },
        down,
    };
    let leader = FIRST;
    let standby = SECOND;
    let short = rng.between(ms(50), ms(3_000));
    let now = Step::Pack { back: None };
    match kind {
        // During the first copy.
        0 => plan(0, stop(rng, standby, Some(Stage::Copies), 30, short)),
        1 => plan(after, stop(rng, standby, Some(Stage::Live), 300, short)),
        // During a long catch-up, after a stop that let the standby miss
        // commits.
        2 => {
            let away = rng.between(ms(2_000), ms(5_000));
            plan(after, stop(rng, standby, Some(Stage::Live), 20, away));
            plan(after, stop(rng, standby, Some(Stage::CatchesUp), 8, short));
        }
        3 => {
            plan(after, now);
            plan(after, stop(rng, standby, Some(Stage::Packs), 4, short));
        }
        // During a new copy: the standby misses commits, and a pack of the
        // leader removes them meanwhile.
        4 => {
            let away = rng.between(ms(5_000), ms(8_000));
            plan(after, stop(rng, standby, Some(Stage::Live), 20, away));
            plan(after + 4, now);
            plan(after + 6, now);
            plan(
                after,
                stop(rng, standby, Some(Stage::CopiesAgain), 30, short),
            );
        }
        5 => plan(after, stop(rng, leader, Some(Stage::Leads), 300, short)),
        6 => {
            plan(after, now);
            plan(after, stop(rng, leader, Some(Stage::Packs), 4, short));
        }
        7 => {
            let long = rng.chance(0.5);
            let (low, high) = if long { (5_000, 90_000) } else { (50, 3_000) };
            let length = rng.between(ms(low), ms(high));
            let silent = rng.chance(0.3);
            plan(after, Step::Cut { length, silent });
        }
        8 => {
            let delay = rng.between(ms(20), ms(800));
            plan(after, Step::SlowLink { delay });
            let sync = rng.between(ms(10), ms(300));
            plan(
                after,
                Step::SlowDisk {
                    node: standby,
                    sync,
                },
            );
        }
        9 => {
            let sync = rng.between(ms(5), ms(100));
            plan(after, Step::SlowDisk { node: leader, sync });
            let back = Some(rng.between(ms(0), ms(4_000)));
            plan(after + 3, Step::Pack { back });
        }
        // The clocks jump forward and back, by up to two hours.
        10 => {
            for later in [0, 3, 6] {
                let node = rng.below(2) as usize;
                let off = rng.below(14_400_000) as i64 - 7_200_000;
                plan(after + later, Step::Clock { node, off });
            }
        }
        // Both servers stop twice: the second stop can come while the store
        // opens.
        _ => {
            for node in [leader, standby, leader, standby] {
                let down = rng.between(ms(50), ms(3_000));
                plan(after, stop(rng, node, None, 100, down));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_round_of_the_seeds_has_each_kind() {
        let stages: Vec<_> = (0..KINDS)
            .flat_map(|seed| round(seed, 0, 20, &mut Rng::new(seed)))
            .filter_map(|planned| match planned.step {
                Step::Stop { at, .. } => at.stage,
                _ => None,
            })
            .collect();
        for stage in [
            Stage::Leads,
            Stage::Copies,
            Stage::CatchesUp,
            Stage::CopiesAgain,
            Stage::Live,
            Stage::Packs,
        ] {
            assert!(stages.contains(&stage), "{stage:?} in {stages:?}");
        }
    }

    #[test]
    fn the_steps_come_in_the_order_of_their_commits() {
        for seed in 0..50 {
            let steps = round(seed, 1, 20, &mut Rng::new(seed));
            assert!(!steps.is_empty());
            let after: Vec<_> = steps.iter().map(|planned| planned.after).collect();
            assert!(after.is_sorted(), "{after:?}");
        }
    }
}
