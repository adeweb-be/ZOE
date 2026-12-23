//! What a run of a pair does to its servers: the settings of the stores and
//! the steps of each round.
//!
//! The first round has the faults of a pair that keeps its leader (`add`),
//! and the second one changes the leader (`change`). A step names a server
//! by its role at the moment at which the step runs (`Who`).
//!
//! A new kind of step is a variant of `Step`. `Driver::perform` runs it, and
//! `round` puts it into the rounds.

use std::collections::VecDeque;
use std::time::Duration;

use zoe_core::{Options, WriteLog};

use super::super::rng::Rng;

/// The kinds of steps that `add` knows. The first round of the seed `n` has
/// the kind `n % KINDS`, so a few seeds run each of them.
const KINDS: u64 = 12;

/// The kinds of steps that `change` knows. The second round of the seed `n`
/// has the kind `n % CHANGES`.
const CHANGES: u64 = 9;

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

    /// Return the options of the store of a server: a commit waits for the
    /// confirmation of the standby.
    pub(super) fn served(&self) -> Options {
        Options {
            await_standby: true,
            ..self.options()
        }
    }

    /// Return the options of a store that no server runs. A record of 4 KiB
    /// makes a direct batch.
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

    /// Return the options of the store that the driver fills. Its log folds
    /// only at the close: the fold is a thread of the system here, so a fold
    /// beside the commits gives a disk that depends on the real time.
    pub(super) fn filled(&self) -> Options {
        let options = Self {
            small_log: false,
            ..self.clone()
        }
        .options();
        Options {
            write_log: WriteLog {
                fold_age: Duration::MAX,
                ..options.write_log
            },
            ..options
        }
    }
}

/// What a server does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stage {
    /// It serves clients.
    Leads,
    /// It leads, and gives its place to its standby now: it stops its
    /// clients and sends them away.
    Gives,
    /// It waits for its peer or for a person.
    Waits,
    /// It stopped with a word: its store cannot follow the peer.
    Stopped,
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

/// A server, by its role when a step runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Who {
    /// The server that served clients last.
    Leader,
    /// The other one.
    Standby,
}

/// The moment of a step: once the server was in `stage` for `steps` steps of
/// the driver. Without a stage, any one counts.
#[derive(Clone, Copy, Debug)]
pub(super) struct Moment {
    pub(super) stage: Option<Stage>,
    pub(super) steps: u64,
}

/// The people who act when a server stops. They repair the link at once.
#[derive(Clone, Copy, Debug)]
pub(super) struct People {
    /// The time from the stop to the promotion of the other server.
    pub(super) after: Duration,
    /// A second person promotes the stopped server as soon as it starts.
    pub(super) both: bool,
}

/// A step of a round.
#[derive(Clone, Copy, Debug)]
pub(super) enum Step {
    /// Stop the server at the next `at` of the server `of`, or of its own
    /// without `of`, and start it again after `down`.
    /// With `power`, its host loses its power: the disk keeps what was
    /// synced, and the peers see nothing for a while. Else the process is
    /// killed.
    Stop {
        who: Who,
        power: bool,
        of: Option<Who>,
        at: Moment,
        down: Duration,
        people: Option<People>,
    },
    /// Cut the link between the servers (`net::cut`), or only the
    /// connections that the server `from` opens. With `at`, the cut waits
    /// for that moment of the leader.
    Cut {
        length: Duration,
        silent: bool,
        from: Option<Who>,
        at: Option<Moment>,
    },
    /// Give the link this longest delay, until the end of the round.
    SlowLink { delay: Duration },
    /// Let each sync of the server take up to `sync`, until the end of the
    /// round.
    SlowDisk { who: Who, sync: Duration },
    /// Set the wall clock of `node` this many milliseconds off, until the
    /// end of the round.
    Clock { node: usize, off: i64 },
    /// Pack the leader. `back` is the time from the pack to its last
    /// transactions. Without it, the pack is at the last tid.
    Pack { back: Option<Duration> },
    /// Give the command of a person `commands` times at the same moment, to
    /// the server or, without `who`, to both servers.
    Promote { who: Option<Who>, commands: usize },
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
    if round == 0 {
        add(seed % KINDS, commits, rng, &mut steps);
        for _ in 0..1 + rng.below(2) {
            let kind = rng.below(KINDS);
            add(kind, commits, rng, &mut steps);
        }
    } else {
        change(seed % CHANGES, commits, rng, &mut steps);
        if rng.chance(0.4) {
            let kind = rng.below(CHANGES);
            change(kind, commits, rng, &mut steps);
        }
        if rng.chance(0.5) {
            let kind = rng.below(KINDS);
            add(kind, commits, rng, &mut steps);
        }
    }
    // The sort keeps the order of the steps of one kind.
    steps.sort_by_key(|planned: &Planned| planned.after);
    steps.into()
}

/// Return a stop of `who`, within `most` steps after it comes to `stage`.
fn stop(rng: &mut Rng, who: Who, stage: Option<Stage>, most: u64, down: Duration) -> Step {
    Step::Stop {
        who,
        power: rng.chance(0.5),
        of: None,
        at: Moment {
            stage,
            steps: rng.below(most),
        },
        down,
        people: None,
    }
}

/// Return a cut of the link, or only of the connections that `from` opens.
fn cut(length: Duration, silent: bool, from: Option<Who>) -> Step {
    Step::Cut {
        length,
        silent,
        from,
        at: None,
    }
}

/// Add to `steps` the steps of `kind` for a pair that keeps its leader.
fn add(kind: u64, commits: usize, rng: &mut Rng, steps: &mut Vec<Planned>) {
    let after = rng.below(commits as u64 / 2) as usize;
    let mut plan = |after, step| steps.push(Planned { after, step });
    let leader = Who::Leader;
    let standby = Who::Standby;
    let short = rng.between(ms(50), ms(3_000));
    let now = Step::Pack { back: None };
    match kind {
        // During the first copy.
        0 => plan(0, stop(rng, standby, Some(Stage::Copies), 30, short)),
        1 => plan(after, stop(rng, standby, Some(Stage::Live), 300, short)),
        // During a long catch-up, after a stop that let the standby miss
        // commits. The leader acknowledges alone only after its timeout, so
        // the standby stays away for longer.
        2 => {
            let away = rng.between(ms(9_000), ms(12_000));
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
            let away = rng.between(ms(9_000), ms(12_000));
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
            plan(after, cut(length, rng.chance(0.3), None));
        }
        8 => {
            let delay = rng.between(ms(20), ms(800));
            plan(after, Step::SlowLink { delay });
            let sync = rng.between(ms(10), ms(300));
            plan(after, Step::SlowDisk { who: standby, sync });
        }
        9 => {
            let sync = rng.between(ms(5), ms(100));
            plan(after, Step::SlowDisk { who: leader, sync });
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
            for who in [leader, standby, leader, standby] {
                let down = rng.between(ms(50), ms(3_000));
                plan(after, stop(rng, who, None, 100, down));
            }
        }
    }
}

/// Add to `steps` the steps of `kind` that change the leader.
fn change(kind: u64, commits: usize, rng: &mut Rng, steps: &mut Vec<Planned>) {
    let half = commits as u64 / 2;
    let after = rng.below(half / 2) as usize;
    // The clients see each commit acknowledged only while a server leads, so
    // a later step waits for the change before it.
    let later = after + 4 + rng.below(half) as usize;
    let mut plan = |after, step| steps.push(Planned { after, step });
    let leader = Who::Leader;
    let standby = Who::Standby;
    let promote = |who, commands| Step::Promote { who, commands };
    let fails = |rng: &mut Rng, down, after, both| Step::Stop {
        who: leader,
        power: rng.chance(0.5),
        of: None,
        at: Moment {
            stage: Some(Stage::Leads),
            steps: rng.below(100),
        },
        down,
        people: Some(People { after, both }),
    };
    match kind {
        // There and back.
        0 => {
            plan(after, promote(Some(standby), 1));
            plan(later, promote(Some(standby), 1));
        }
        // A server stops while the leader gives its place away. When it is
        // the standby, both servers can be standbys then. Two people promote
        // both of them at the moment at which the second one is back.
        1 => {
            let who = if rng.chance(0.4) { leader } else { standby };
            let down = rng.between(ms(50), ms(8_000));
            let people = People {
                after: down,
                both: true,
            };
            plan(after, promote(Some(standby), 1));
            plan(
                after,
                Step::Stop {
                    who,
                    power: rng.chance(0.5),
                    of: Some(leader),
                    at: Moment {
                        stage: Some(Stage::Gives),
                        steps: rng.below(80),
                    },
                    down,
                    people: (who == standby).then_some(people),
                },
            );
        }
        // The link ends in the middle of the change.
        2 => {
            plan(after, promote(Some(standby), 1));
            let at = Moment {
                stage: Some(Stage::Gives),
                steps: rng.below(60),
            };
            plan(
                after,
                Step::Cut {
                    length: rng.between(ms(1_000), ms(20_000)),
                    silent: rng.chance(0.3),
                    from: None,
                    at: Some(at),
                },
            );
        }
        // The leader fails, and returns when the other server leads.
        3 => {
            let down = rng.between(ms(8_000), ms(20_000));
            let person = rng.between(ms(0), ms(3_000));
            plan(after, fails(rng, down, person, false));
        }
        // The leader acknowledges alone, stops, and starts again at the
        // moment at which a person promotes the other server. A second
        // person can promote the first server at that moment too.
        4 => {
            let sync = rng.between(ms(50), ms(300));
            plan(after, Step::SlowDisk { who: standby, sync });
            plan(after, cut(ms(120_000), false, None));
            let down = rng.between(ms(1_000), ms(4_000));
            let person = down - rng.between(ms(0), ms(300));
            let both = rng.chance(0.5);
            plan(after + 3, fails(rng, down, person, both));
        }
        // Two people give a command at the same moment: first both to the
        // standby, then one to each server.
        5 => {
            plan(after, promote(Some(standby), 2));
            plan(later, promote(None, 1));
        }
        // Both hosts lose their power, and a person promotes the standby
        // while its peer starts too.
        6 => {
            let people = People {
                after: rng.between(ms(0), ms(5_000)),
                both: rng.chance(0.5),
            };
            for (who, people) in [(standby, None), (leader, Some(people))] {
                let down = rng.between(ms(100), ms(3_000));
                let stage = (who == leader).then_some(Stage::Leads);
                plan(
                    after,
                    Step::Stop {
                        who,
                        power: true,
                        of: None,
                        at: Moment { stage, steps: 0 },
                        down,
                        people,
                    },
                );
            }
        }
        // The leader does not reach the standby, and starts again. Only the
        // hello of the standby gives it its role.
        7 => {
            let length = rng.between(ms(15_000), ms(40_000));
            plan(after, cut(length, rng.chance(0.3), Some(leader)));
            let down = rng.between(ms(50), ms(2_000));
            plan(after, stop(rng, leader, Some(Stage::Leads), 100, down));
        }
        // The standby does not reach the leader, which still reaches it.
        _ => {
            let length = rng.between(ms(8_000), ms(40_000));
            plan(after, cut(length, rng.chance(0.3), Some(standby)));
            plan(later, promote(Some(standby), 1));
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
    fn the_second_round_of_the_seeds_changes_the_leader() {
        for seed in 0..CHANGES {
            let steps = round(seed, 1, 24, &mut Rng::new(seed));
            let changes = steps.iter().any(|planned| match planned.step {
                Step::Promote { .. } => true,
                Step::Stop { people, .. } => people.is_some(),
                Step::Cut { from, .. } => from.is_some(),
                _ => false,
            });
            assert!(changes, "{seed}: {steps:?}");
        }
    }

    #[test]
    fn the_steps_come_in_the_order_of_their_commits() {
        for seed in 0..50 {
            let steps = round(seed, 1, 24, &mut Rng::new(seed));
            assert!(!steps.is_empty());
            let after: Vec<_> = steps.iter().map(|planned| planned.after).collect();
            assert!(after.is_sorted(), "{after:?}");
        }
    }
}
