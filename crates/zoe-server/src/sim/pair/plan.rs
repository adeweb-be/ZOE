//! What a run of a pair does to its servers: the settings of the stores and
//! the steps of each round.
//!
//! The first round has the faults of a pair that keeps its leader (`add`),
//! and the second one changes the leader (`change`), in some seeds beside a
//! pack. The one round of a run with an election has the faults of `elect`. A
//! step names a server by its role at the moment at which the step runs
//! (`Who`).
//!
//! A new kind of step is a variant of `Step`. `Driver::perform` runs it, and
//! `round` or `elected` puts it into the rounds.

use std::collections::VecDeque;
use std::time::Duration;

use zoe_core::{Options, WriteLog};

use super::super::rng::Rng;

/// The kinds of steps that `add` knows. The first round of the seed `n` has
/// the kind `n % KINDS`, so a few seeds run each of them.
const KINDS: u64 = 12;

/// The kinds of steps that `change` knows. The second round of the seed `n`
/// has the kind `n % CHANGES`.
const CHANGES: u64 = 13;

/// The first kind of `change` with a pack beside the change. The kinds after
/// it have one too.
const PACKED: u64 = 9;

/// The kind of `change` in which a client links an object again while the
/// link is slow. Its packs are short.
const LINKED: u64 = 12;

/// The kinds of steps that `elect` knows. The run of the seed `n` has the kind
/// `n % ELECTIONS`.
const ELECTIONS: u64 = 15;

/// The kind of `elect` with a pack beside the loss of the leader.
const ELECTED_PACK: u64 = 14;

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
    /// Return the settings of `seed`, in a pair with an election when `elects`
    /// says so.
    pub(super) fn new(seed: u64, elects: bool, rng: &mut Rng) -> Self {
        // A long catch-up needs more than a store of a run holds with the
        // bound of production.
        let long = seed % KINDS == 2 || rng.chance(0.5);
        let settings = Self {
            pack_gc: rng.chance(0.6),
            pack_step: 1 + rng.below(4) as usize,
            pack_pause: rng.between(ms(1), ms(20)),
            small_log: rng.chance(0.5),
            catch_up: (if long { 2 << 10 } else { 64 << 20 }, 6 << 10),
        };
        let packs = if elects {
            seed % ELECTIONS == ELECTED_PACK
        } else {
            seed % CHANGES >= PACKED
        };
        if !packs {
            return settings;
        }
        if !elects && seed % CHANGES == LINKED {
            // The standby removes an object before the next commit reaches it.
            return Self {
                pack_gc: true,
                pack_step: 8,
                ..settings
            };
        }
        // A person and a leader need more than 100 ms for a command, and it
        // must come in the pack.
        Self {
            pack_gc: true,
            pack_step: 1 + settings.pack_step,
            pack_pause: ms(200) + 10 * settings.pack_pause,
            ..settings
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
    /// can make a direct batch.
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
    /// beside the commits gives a disk that depends on the real time. No
    /// record counts as large, because a large one can ask for a fold.
    pub(super) fn filled(&self) -> Options {
        let options = Self {
            small_log: false,
            ..self.clone()
        }
        .options();
        Options {
            write_log: WriteLog {
                fold_age: Duration::MAX,
                large_record: u64::MAX,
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
    /// The Lease names it as the leader, and it does not lead yet.
    Takes,
    /// It leads, and closed the ports of its clients.
    Closed,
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
    /// A pack runs on it, and removed an object that a client unlinked and can
    /// link again by an undo. Only a `Moment` has this stage: `Packs` is the
    /// one of the server.
    Removed,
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
    /// the server or, without `who`, to both servers. With `at`, the command
    /// waits for that moment of that server.
    Promote {
        who: Option<Who>,
        commands: usize,
        at: Option<(Who, Moment)>,
    },
    /// Hold the server back for `length` at the next `at`: no task and no
    /// thread of it runs, and its connections stay open. With `stands`, its
    /// monotonic clock stands still meanwhile, else it jumps at the end.
    Pause {
        who: Who,
        at: Moment,
        length: Duration,
        stands: bool,
    },
    /// Take the API server of the Lease away from the server or, without
    /// `who`, from both servers.
    NoLease { who: Option<Who>, length: Duration },
    /// Let each request for the Lease take up to `way` to the API server, and
    /// its answer up to `way` back, for `length`.
    SlowLease { way: Duration, length: Duration },
    /// Delete the Lease.
    DeleteLease,
}

impl Step {
    /// Tell if the step touches only the Lease and the wall clocks. Then a
    /// pair in sync keeps its leader.
    pub(super) fn is_lone(&self) -> bool {
        matches!(
            self,
            Self::NoLease { .. } | Self::SlowLease { .. } | Self::DeleteLease | Self::Clock { .. }
        )
    }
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
        let kind = seed % CHANGES;
        change(kind, commits, rng, &mut steps);
        // Another pack hides that one server packed more than the other.
        if kind < PACKED {
            if rng.chance(0.4) {
                let kind = rng.below(CHANGES);
                change(kind, commits, rng, &mut steps);
            }
            if rng.chance(0.5) {
                let kind = rng.below(KINDS);
                add(kind, commits, rng, &mut steps);
            }
        }
    }
    // The sort keeps the order of the steps of one kind.
    steps.sort_by_key(|planned: &Planned| planned.after);
    steps.into()
}

/// Return the steps of the round of `seed` with an election, in their order.
/// The clients commit about `commits` transactions in it.
pub(super) fn elected(seed: u64, commits: usize, rng: &mut Rng) -> VecDeque<Planned> {
    let mut steps = Vec::new();
    let kind = seed % ELECTIONS;
    elect(kind, commits, rng, &mut steps);
    // A round in which only the Lease fails stays so. Another pack hides that
    // one server packed more than the other.
    let lone = steps.iter().all(|planned| planned.step.is_lone());
    if !lone && kind != ELECTED_PACK {
        if rng.chance(0.4) {
            let kind = rng.below(ELECTIONS);
            elect(kind, commits, rng, &mut steps);
        }
        if rng.chance(0.4) {
            let kind = rng.below(KINDS);
            add(kind, commits, rng, &mut steps);
        }
    }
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

/// Return the loss of the leader once its pack removed an object that a client
/// can link again by an undo. A loss of the power can lose the removals too,
/// so the process is killed.
fn stop_in_pack(down: Duration, people: Option<People>) -> Step {
    Step::Stop {
        who: Who::Leader,
        power: false,
        of: None,
        at: REMOVED,
        down,
        people,
    }
}

/// The moment at which a pack removed an object that a client unlinked.
const REMOVED: Moment = Moment {
    stage: Some(Stage::Removed),
    steps: 0,
};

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
        // the standby stays away for longer. It is back before the clients
        // end, and the slow link brings the catch-up in more than one part.
        2 => {
            let after = after / 2;
            let away = rng.between(ms(6_500), ms(8_500));
            plan(after, stop(rng, standby, Some(Stage::Live), 20, away));
            let delay = rng.between(ms(20), ms(200));
            plan(after, Step::SlowLink { delay });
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
    let promote = |who, commands| Step::Promote {
        who,
        commands,
        at: None,
    };
    let pack = Step::Pack { back: None };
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
        // The leader is lost in its pack, and returns when the other server
        // leads. That one packed less, so it takes an undo that links an object
        // which the old leader lacks.
        9 => {
            plan(after + 4, pack);
            let down = rng.between(ms(8_000), ms(20_000));
            let people = People {
                after: rng.between(ms(0), ms(3_000)),
                both: false,
            };
            plan(after + 4, stop_in_pack(down, Some(people)));
        }
        // A person promotes the standby while a pack runs, on the leader or on
        // the standby.
        10 | 11 => {
            plan(after + 4, pack);
            let packs = Moment {
                stage: Some(Stage::Packs),
                steps: rng.below(8),
            };
            let of = if kind == 10 { leader } else { standby };
            let promote = Step::Promote {
                who: Some(standby),
                commands: 1,
                at: Some((of, packs)),
            };
            plan(after + 4, promote);
        }
        // A commit links an object again during a pack, and waits for its
        // confirmation on a slow link. The link ends for a moment, so the
        // standby hears of the pack in a catch-up. Then it leads.
        LINKED => {
            let delay = rng.between(ms(300), ms(600));
            plan(after, Step::SlowLink { delay });
            plan(after + 4, pack);
            let cut = Step::Cut {
                length: rng.between(ms(200), ms(1_000)),
                silent: false,
                from: None,
                at: Some(REMOVED),
            };
            plan(after + 4, cut);
            plan(later + 2, promote(Some(standby), 1));
        }
        // The standby does not reach the leader, which still reaches it.
        _ => {
            let length = rng.between(ms(8_000), ms(40_000));
            plan(after, cut(length, rng.chance(0.3), Some(standby)));
            plan(later, promote(Some(standby), 1));
        }
    }
}

/// Return a pause of `who`, within `most` steps after it comes to `stage`.
fn pause(rng: &mut Rng, who: Who, stage: Stage, most: u64, length: Duration) -> Step {
    Step::Pause {
        who,
        at: Moment {
            stage: Some(stage),
            steps: rng.below(most),
        },
        length,
        stands: rng.chance(0.5),
    }
}

/// Return a jump of the wall clock of `node`, by up to two hours.
fn clock(rng: &mut Rng, node: usize) -> Step {
    let off = rng.below(14_400_000) as i64 - 7_200_000;
    Step::Clock { node, off }
}

/// Add to `steps` the steps of `kind` for a pair with an election. A Lease
/// ends 5 seconds after its last renewal, and a server goes on without its
/// standby after 5 seconds too.
fn elect(kind: u64, commits: usize, rng: &mut Rng, steps: &mut Vec<Planned>) {
    let half = commits as u64 / 2;
    // The first leader acknowledges alone until the other server has its first
    // copy. Some commits later, most seeds have a standby in sync.
    let after = 4 + rng.below(half / 2) as usize;
    let later = after + 4 + rng.below(half) as usize;
    let mut plan = |after, step| steps.push(Planned { after, step });
    let leader = Who::Leader;
    let standby = Who::Standby;
    let gone = |who, length| Step::NoLease { who, length };
    let long = rng.between(ms(15_000), ms(60_000));
    match kind {
        // The leader fails for longer than its Lease, then the next one does.
        0 => {
            for after in [after, later] {
                let down = rng.between(ms(8_000), ms(20_000));
                plan(after, stop(rng, leader, Some(Stage::Leads), 100, down));
            }
        }
        // The leader is back at about the end of its Lease.
        1 => {
            for after in [after, later] {
                let down = rng.between(ms(500), ms(8_000));
                plan(after, stop(rng, leader, Some(Stage::Leads), 100, down));
            }
        }
        // The leader pauses for longer than its Lease, then the next one does.
        2 => {
            for after in [after, later] {
                let length = rng.between(ms(8_000), ms(40_000));
                plan(after, pause(rng, leader, Stage::Leads, 100, length));
            }
        }
        // Each server pauses for about the time of a Lease.
        3 => {
            for (after, who) in [(after, leader), (after + 3, standby), (later, leader)] {
                let length = rng.between(ms(3_000), ms(8_000));
                let stage = if who == leader {
                    Stage::Leads
                } else {
                    Stage::Live
                };
                plan(after, pause(rng, who, stage, 100, length));
            }
        }
        // Only the API server fails, for both servers or for one of them, and
        // the wall clocks jump.
        4 => {
            plan(after, gone(None, long));
            plan(after + 2, clock(rng, 0));
            plan(after + 4, clock(rng, 1));
        }
        5 => {
            let who = if rng.chance(0.5) { leader } else { standby };
            plan(after, gone(Some(who), long));
            let way = rng.between(ms(500), ms(4_000));
            plan(later, Step::SlowLease { way, length: long });
        }
        // The leader loses its standby and the API server, which the standby
        // still has. So the standby takes the lead. The host of the old leader
        // can start again before it reaches the others: a commit that no
        // client saw is on its disk then.
        6 | 7 => {
            let after = after + 4;
            plan(after, gone(Some(leader), long));
            plan(after, cut(long, rng.chance(0.3), None));
            if kind == 7 {
                let down = rng.between(ms(500), ms(20_000));
                plan(after, stop(rng, leader, Some(Stage::Closed), 400, down));
            }
        }
        // Both servers lose each other and the API server.
        8 => {
            plan(after, gone(None, long));
            plan(after, cut(long, rng.chance(0.3), None));
        }
        // The leader acknowledges alone, then it fails or pauses. It must come
        // back itself: its standby lacks commits.
        9 => {
            let away = rng.between(ms(12_000), ms(25_000));
            plan(after, stop(rng, standby, Some(Stage::Live), 20, away));
            let length = rng.between(ms(1_000), ms(20_000));
            let fails = if rng.chance(0.5) {
                stop(rng, leader, Some(Stage::Leads), 100, length)
            } else {
                pause(rng, leader, Stage::Leads, 100, length)
            };
            plan(after + 6, fails);
        }
        // The writes of the Lease land late and out of their order, while the
        // standby goes and comes back, and the leader fails. A write lands late
        // when its way is longer than `REQUEST_TIMEOUT`.
        10 => {
            let way = rng.between(ms(3_000), ms(6_000));
            plan(after, Step::SlowLease { way, length: long });
            let away = rng.between(ms(5_000), ms(14_000));
            plan(after, stop(rng, standby, Some(Stage::Live), 50, away));
            let down = rng.between(ms(500), ms(12_000));
            plan(later, stop(rng, leader, Some(Stage::Leads), 100, down));
        }
        // A person deletes the Lease, and the leader fails or pauses just
        // after it.
        11 => {
            plan(after, Step::DeleteLease);
            let length = rng.between(ms(500), ms(12_000));
            let fails = if rng.chance(0.5) {
                stop(rng, leader, Some(Stage::Leads), 100, length)
            } else {
                pause(rng, leader, Stage::Leads, 100, length)
            };
            plan(after, fails);
            plan(later, Step::DeleteLease);
        }
        // The next leader fails or pauses between its write of the Lease and
        // its first client.
        12 => {
            let down = rng.between(ms(8_000), ms(30_000));
            plan(after, stop(rng, leader, Some(Stage::Leads), 100, down));
            let length = rng.between(ms(500), ms(20_000));
            let fails = if rng.chance(0.5) {
                stop(rng, standby, Some(Stage::Takes), 25, length)
            } else {
                pause(rng, standby, Stage::Takes, 25, length)
            };
            plan(after, fails);
        }
        // The leader is lost in its pack, and returns when the other server
        // took the Lease and leads. That one packed less.
        ELECTED_PACK => {
            plan(after + 4, Step::Pack { back: None });
            let down = rng.between(ms(12_000), ms(25_000));
            plan(after + 4, stop_in_pack(down, None));
        }
        // The wall clocks jump while the leader fails or pauses.
        _ => {
            for later in [0, 2, 5, 8] {
                let node = rng.below(2) as usize;
                plan(after + later, clock(rng, node));
            }
            let length = rng.between(ms(4_000), ms(15_000));
            let (first, next) = (after + 1, after + 6);
            plan(first, stop(rng, leader, Some(Stage::Leads), 100, length));
            plan(next, pause(rng, leader, Stage::Leads, 100, length));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_seeds_with_an_election_have_each_fault_and_no_person() {
        let steps: Vec<_> = (0..ELECTIONS)
            .flat_map(|seed| elected(seed, 36, &mut Rng::new(seed)))
            .map(|planned| planned.step)
            .collect();
        let has = |of: &dyn Fn(&Step) -> bool| steps.iter().any(of);
        assert!(has(&|step| matches!(step, Step::Pause { .. })));
        assert!(has(&|step| matches!(step, Step::NoLease { who: None, .. })));
        assert!(has(&|step| matches!(
            step,
            Step::NoLease { who: Some(_), .. }
        )));
        assert!(has(&|step| matches!(step, Step::SlowLease { .. })));
        assert!(has(&|step| matches!(step, Step::DeleteLease)));
        assert!(has(&|step| matches!(step, Step::Clock { .. })));
        assert!(!has(&|step| matches!(
            step,
            Step::Promote { .. }
                | Step::Stop {
                    people: Some(_),
                    ..
                }
        )));
    }

    #[test]
    fn the_lease_fails_alone_in_some_seeds() {
        for seed in 0..ELECTIONS {
            let steps = elected(seed, 36, &mut Rng::new(seed));
            let lone = steps.iter().all(|planned| planned.step.is_lone());
            assert_eq!(lone, [4, 5].contains(&seed), "{seed}: {steps:?}");
            // A step that waits for no commit comes before the first leader.
            assert!(!lone || steps[0].after > 0, "{seed}: {steps:?}");
        }
    }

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

    /// Each seed of these kinds has one pack, and no other step can hide what
    /// it does.
    #[test]
    fn some_seeds_have_a_pack_beside_a_change_of_the_leader() {
        let at = |seed, elects: bool| {
            let mut rng = Rng::new(seed);
            let settings = Settings::new(seed, elects, &mut rng);
            let steps = if elects {
                elected(seed, 36, &mut rng)
            } else {
                round(seed, 1, 24, &mut rng)
            };
            let packs = |planned: &&Planned| matches!(planned.step, Step::Pack { .. });
            assert_eq!(steps.iter().filter(packs).count(), 1, "{seed}: {steps:?}");
            assert!(settings.pack_gc, "{seed}: {settings:?}");
            let moments = steps.iter().filter_map(|planned| match planned.step {
                Step::Stop { at, .. } => at.stage,
                Step::Cut { at, .. } => at?.stage,
                Step::Promote { at, .. } => at?.1.stage,
                _ => None,
            });
            moments.collect::<Vec<_>>()
        };
        for (kind, stage) in [
            (PACKED, Stage::Removed),
            (10, Stage::Packs),
            (11, Stage::Packs),
            (LINKED, Stage::Removed),
        ] {
            for seed in [kind, kind + CHANGES, kind + 2 * CHANGES] {
                assert_eq!(at(seed, false), [stage], "{seed}");
            }
        }
        for seed in [ELECTED_PACK, ELECTED_PACK + ELECTIONS] {
            assert_eq!(at(seed, true), [Stage::Removed], "{seed}");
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
