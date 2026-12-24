//! A pair of servers in the simulator: a leader and its standby, which
//! change their roles (ADR 0075).
//!
//! Each server has its own disk and its own clock. The two servers and the
//! clients share one network. The servers run the production code: the
//! sessions of the ZEO port, and `replication::Role`, which asks the peer,
//! follows it or leads (`node`). The clients run `zoe-client`. A person
//! promotes a server (`person`), or the servers elect their leader with a
//! Lease (`lease`).
//!
//! A run has two rounds. In each one, the clients commit, and the steps of
//! the seed (`plan`) stop servers, cut the link, make things slow, move
//! clocks and pack. In the second round, they also change the leader. Then
//! everything gets normal again, and the run waits until the pair is even:
//! one server leads, the other one is whole and live, no store has the row
//! `solo`, and both have the same last tid. A pair that does not get there
//! within `SETTLE` fails the run. Then the run compares both stores, row by
//! row.
//!
//! **The packs.** A pack removes rows without a transaction, so two stores
//! with the same last tid can lack different objects. Two clients unlink
//! objects and link them again (`client::Linker`). Once both stores hold the
//! same transactions, the run checks that each one holds every object that its
//! root reaches. This check comes before the pack that repairs what a pack
//! that stopped left: that pack hides which store packed more.
//!
//! At each stop, and at the end of each round, the run reads what the disk
//! of a server holds (`oracle::Snapshot`). At its end, it checks each of
//! these against the commits that the clients saw.
//!
//! **The people.** When no server leads for `NOBODY`, a person promotes one,
//! or two people promote both. A server that stops with a word keeps its
//! commits. The person then moves its directory away, once nothing disturbs
//! the pair, and the run checks that this directory holds the commits that
//! the other server lacks. A server may stop so only after a person said
//! that it is stopped.
//!
//! **The election** (`Pair::elected`). The run has one round, with steps of
//! its own: a server pauses, the API server is gone for one server or for
//! both, or slow, and a person deletes the Lease. No person promotes a server
//! or moves a directory away, so a pair that does not get even alone fails
//! the run. It is even once the Lease names the leader and its standby. The
//! rules on the leaders are others than with a person:
//!
//! - a leader that lost its lead can serve clients beside the new one, but
//!   not for longer than `REPLACED`, and it acknowledges nothing that the new
//!   one lacks;
//! - a pair in which only the Lease fails keeps its leader and its clients.
//!
//! **A new event** is a `plan::Step`, and `Driver::perform` runs it. A rule on
//! what a store may hold is a check of `oracle`, and a rule on the leaders is
//! one of `opens`.
//!
//! **Turns.** The core holds mutexes of the system while it waits for a sync
//! or for the fold, so the threads of each process take turns
//! (`Turns::OneWriter`). So no two commits of a run share a batch. The runs
//! of one server cover the batches.
//!
//! **No run hangs.** `MOST_TIME` and `MOST_STEPS` bound a run, and
//! `Executor` bounds the time of one step. A run at a bound fails with the
//! state of both servers and the end of its trace.

mod client;
mod lease;
mod node;
mod oracle;
mod person;
mod plan;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Weak, mpsc};
use std::time::Duration;

use zoe_core::vfs::MemVfs;
use zoe_core::{Identity, Oid, Standby, Store, Tid, ZoeError};

use super::Faults;
use super::choices::{self, Choice};
use super::common::ADDR;
use super::disk::{Caches, START, SimVfs, StillClock};
use super::executor::{Executor, Picked, Turns};
use super::net;
use super::rng::Rng;
use super::server::Closing;
use super::world::{Owner, Resume, Shared, State, Task, Timer, Wait, Why};
use crate::protocol::{Storages, metrics::Exported};
use crate::replication::{Port, Promotions, Shown};
use client::{Actor, Again, Consumer, HOLDER, Linker, MOST_TRIES, OWN, Writer};
use lease::Cluster;
pub(crate) use lease::Mail;
use node::Server;
use oracle::{History, Leads, Seen, Snapshot};
use person::Person;
use plan::{Moment, People, Planned, Settings, Stage, Step, Who};

/// The servers of a pair.
const NODES: usize = 2;

/// The server whose store has transactions at the start: it leads first.
const FIRST: usize = 0;

/// The server whose store is empty at the start: it follows first.
const SECOND: usize = 1;

/// The rounds of a run, the writers of a round and their transactions.
const ROUNDS: usize = 2;
const WRITERS: usize = 3;
const TRANSACTIONS: usize = 8;

/// The transactions of a writer in the round of a run with an election.
const ELECTED_TRANSACTIONS: usize = 12;

/// The records that the store of the first server holds at the start, and
/// the size of each. The first copy takes several writes.
const OLD: u64 = 40;
const OLD_SIZE: usize = 1_000;

/// The oid of the first of them.
const OLD_OID: u64 = 100;

/// The longest time of a sync of a normal disk.
const SYNC: Duration = Duration::from_micros(800);

/// The time for which the pair must stay even.
const EVEN: Duration = Duration::from_secs(5);

/// The longest time that the pair runs without a client before the check of
/// a round. The rounds of the sweep come each minute.
const QUIET: Duration = Duration::from_secs(80);

/// The longest time that the pair takes to get even once nothing disturbs
/// it. It is longer than each wait of the stream together: the silence of a
/// link, the write to a reader that does not read, and the pauses between
/// two tries.
const SETTLE: Duration = Duration::from_secs(600);

/// The time without a leader after which a person promotes a server that
/// runs. It is longer than each wait of a server that finds its role alone.
const NOBODY: Duration = Duration::from_secs(20);

/// The time after which a person believes that a server that stopped with a
/// word stays so.
const STOPPED: Duration = Duration::from_secs(15);

/// The longest time for which a leader that another one replaced serves
/// clients. A leader with neither its standby nor the Lease closes them after
/// the timeout of the confirmations, once a commit waits.
const REPLACED: Duration = Duration::from_secs(30);

/// The longest simulated time of a run.
const MOST_TIME: Duration = Duration::from_secs(7_200);

/// The most steps of a run.
const MOST_STEPS: u64 = 3_000_000;

/// Return the name of the server `node` in the trace.
pub(crate) fn name(node: usize) -> String {
    format!("n{node}")
}

/// What a server process does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Does {
    /// It reads its store, and asks its peer.
    Starts,
    /// It waits for its peer or for a person.
    Waits,
    /// Its store cannot follow the peer without a person.
    Stopped,
    Follows,
    Leads,
    /// It leads, and closed the ports of its clients.
    Closed,
}

/// The ZEO port of a server that leads.
struct Ports {
    storages: Arc<Storages>,
    closing: Closing,
}

/// The lead of a server, from the start of its clients to their stop.
struct Lead {
    term: u64,
    /// The ZEO port, once it is open.
    ports: Option<Ports>,
    /// The state of the storage. It holds no store.
    exported: Exported,
    /// The newest commit of the lead that a client saw acknowledged.
    acked: u64,
}

/// A server of the pair.
struct Node {
    /// The process that runs, or `None` while the server is down.
    generation: Option<u32>,
    /// The replication port of the process, and the way to promote it.
    port: Option<Arc<Port>>,
    promotions: Option<Promotions>,
    lead: Option<Lead>,
    /// The term of a server that leads and closed its clients, and the
    /// newest commit of it that a client saw acknowledged.
    closed: Option<(u64, u64)>,
    /// The time from which the server serves clients after another one took
    /// the lead.
    old: Option<Duration>,
    /// What the process shows to a person while it does not lead, and the
    /// time from which it does.
    shown: Option<(Shown, Duration)>,
    /// The commands that promote the server with the word that its leader is
    /// stopped, and that can still take effect. The next higher term of the
    /// server takes them all.
    words: usize,
    /// The other server leads by such a word about this one.
    told: bool,
    /// The disk had the row `solo` at the last stop of the process.
    alone: bool,
    /// The last term that the server followed or led.
    followed: u64,
    /// The open store of the process.
    store: Weak<Store>,
    /// The time by which its wall clock is wrong, in milliseconds.
    clock_off: i64,
    /// The longest time of a sync of its disk.
    sync: Duration,
    /// The store was whole once, and then its place was not taken by a new
    /// copy.
    was_whole: bool,
    /// A new copy took the place of the store and is not whole yet.
    renewed: bool,
    /// Why the run cannot go on with the server.
    halted: Option<String>,
}

impl Default for Node {
    fn default() -> Self {
        Self {
            generation: None,
            port: None,
            promotions: None,
            lead: None,
            closed: None,
            old: None,
            shown: None,
            words: 0,
            told: false,
            alone: false,
            followed: 0,
            store: Weak::new(),
            clock_off: 0,
            sync: SYNC,
            was_whole: false,
            renewed: false,
            halted: None,
        }
    }
}

impl Node {
    fn does(&self) -> Does {
        match &self.shown {
            _ if self.lead.is_some() => Does::Leads,
            None => Does::Starts,
            Some((Shown::Standby, _)) => Does::Follows,
            Some((Shown::Waiting(_), _)) => Does::Waits,
            Some((Shown::Stopped(_), _)) => Does::Stopped,
            Some((Shown::Closed(_), _)) => Does::Closed,
        }
    }

    /// Tell if the server serves clients. A leader that gives its place away
    /// keeps its port for a moment, and refuses each call.
    fn serves(&self) -> bool {
        let lead = self.lead.as_ref();
        lead.is_some_and(|lead| lead.ports.is_some() && lead.exported.maintenance.serves())
    }

    /// Return why the server cannot follow its peer without a person, and
    /// the time from which it says so. Two servers with one term both wait
    /// for a person.
    fn stopped(&self) -> Option<(&str, Duration)> {
        match self.shown.as_ref().filter(|_| self.lead.is_none())? {
            (Shown::Stopped(reason), since) => Some((reason, *since)),
            (Shown::Waiting(reason), since) if reason.contains("in the same term") => {
                Some((reason, *since))
            }
            _ => None,
        }
    }
}

/// A server process of a run.
struct Process {
    node: usize,
    pause: Option<Pause>,
    /// The time for which its monotonic clock stood still in its pauses.
    behind: Duration,
}

/// A pause that holds a process back now.
#[derive(Clone, Copy)]
struct Pause {
    from: Duration,
    /// The monotonic clock of the process stands still, as the one of a
    /// virtual machine can. Else it jumps at the end of the pause.
    stands: bool,
}

impl Pause {
    /// Return the time for which the clock stood still until `now`.
    fn stood(self, now: Duration) -> Duration {
        if self.stands {
            now.saturating_sub(self.from)
        } else {
            Duration::ZERO
        }
    }
}

/// The part of the state of a run that a pair needs. A run without a pair
/// has no nodes.
#[derive(Default)]
pub(crate) struct World {
    nodes: Vec<Node>,
    /// The server that served clients last.
    leader: usize,
    /// The server and the term that each client connected to last.
    served: BTreeMap<usize, Leads>,
    /// The process of each generation, from the generation 1 on.
    processes: Vec<Process>,
    /// The Lease, when the pair has an election.
    lease: Option<Cluster>,
    /// The longest one-way delay of the link, when it is slow.
    pub(crate) link_delay: Option<Duration>,
    /// The latest wall-clock time that a server read, since the epoch.
    latest: Duration,
    seen: Seen,
    /// The tries of the transactions so far.
    tries: u64,
    /// The writers that run, and the clients that run. A person is a client.
    writing: usize,
    running: usize,
    /// The people who promote a server.
    persons: usize,
    /// The clients that pack.
    packers: BTreeSet<usize>,
    /// The calls of a pack that wait for their reply, and those that ended,
    /// with an error too.
    packs: usize,
    packed: usize,
    /// The last pack of the leader stopped before its end.
    cut_pack: bool,
    /// The objects that a client unlinked and can link again by an undo.
    unlinked: BTreeSet<u64>,
    /// Those of them that the pack of a leader removed before a fault of the
    /// plan.
    gone: BTreeSet<u64>,
    /// A client took a link back that came too late for a pack, or that can
    /// have. One store can have the object, and the other one not.
    late: bool,
    /// How often each kind of event came.
    events: BTreeMap<String, usize>,
}

impl World {
    /// Return the server at the address `addr`, when the run is one of a
    /// pair.
    pub(crate) fn at(&self, addr: SocketAddr) -> Option<usize> {
        let node = usize::from(addr.port().checked_sub(ADDR.port())?);
        (node < self.nodes.len()).then_some(node)
    }

    /// Return the index of the process `generation`.
    fn index(generation: u32) -> Option<usize> {
        usize::try_from(generation).ok()?.checked_sub(1)
    }

    fn process(&self, generation: u32) -> Option<&Process> {
        self.processes.get(Self::index(generation)?)
    }

    /// Return the server of the process `generation`.
    pub(crate) fn of(&self, generation: u32) -> Option<usize> {
        self.process(generation).map(|process| process.node)
    }

    /// Tell if a pause holds the process `generation` back.
    pub(crate) fn is_paused(&self, generation: u32) -> bool {
        let process = self.process(generation);
        process.is_some_and(|process| process.pause.is_some())
    }

    /// Tell if a pause holds the process of the server `node` back.
    fn is_held(&self, node: usize) -> bool {
        let generation = self.nodes[node].generation;
        generation.is_some_and(|generation| self.is_paused(generation))
    }

    /// Return the time by which the monotonic clock of the process
    /// `generation` is behind at `now`.
    pub(crate) fn behind(&self, generation: u32, now: Duration) -> Duration {
        self.process(generation).map_or(Duration::ZERO, |process| {
            let stood = process.pause.map(|pause| pause.stood(now));
            process.behind + stood.unwrap_or_default()
        })
    }

    /// End the pause of the process `generation`. Return the time for which
    /// its clock stood still, or `None` when no pause holds it.
    pub(crate) fn goes_on(&mut self, generation: u32, now: Duration) -> Option<Duration> {
        let process = self.processes.get_mut(Self::index(generation)?)?;
        let stood = process.pause.take()?.stood(now);
        process.behind += stood;
        Some(stood)
    }

    /// Connect `client` to the ZEO port of the server `node`, when it is
    /// open. Return the process, the port and its close.
    pub(crate) fn zeo_port(
        &mut self,
        client: usize,
        node: usize,
    ) -> Option<(u32, Arc<Storages>, Closing)> {
        let server = &self.nodes[node];
        let lead = server.lead.as_ref()?;
        let ports = lead.ports.as_ref()?;
        self.served.insert(client, (node, lead.term));
        Some((
            server.generation?,
            Arc::clone(&ports.storages),
            ports.closing.clone(),
        ))
    }

    /// Return the process of the server `node` and its replication port,
    /// which is open while the process runs.
    pub(crate) fn replication_port(&self, node: usize) -> Option<(u32, Arc<Port>)> {
        let server = &self.nodes[node];
        Some((server.generation?, Arc::clone(server.port.as_ref()?)))
    }

    /// Return the right wall-clock time at `now`, since the epoch.
    fn right(&self, now: Duration) -> Duration {
        START + now
    }

    /// Return the wall-clock time that the server `node` reads at `now`,
    /// since the epoch.
    pub(crate) fn wall(&mut self, node: usize, now: Duration) -> Duration {
        let wall = self.reads(node, now);
        self.latest = self.latest.max(wall);
        wall
    }

    /// Return the time of the wall clock of the server `node` at `now`, for a
    /// use outside its store.
    fn reads(&self, node: usize, now: Duration) -> Duration {
        let off = self.nodes[node].clock_off;
        let by = Duration::from_millis(off.unsigned_abs());
        let right = self.right(now);
        if off < 0 { right - by } else { right + by }
    }

    /// Count an event of the kind `what`.
    fn count(&mut self, what: &str) {
        *self.events.entry(what.to_owned()).or_default() += 1;
    }

    /// Tell if a person says now that a server is stopped. That server can
    /// start again before the promotion ends. The question of its peer must
    /// reach it then, else the word of the person is wrong and two servers
    /// lead. So nothing disturbs the link meanwhile.
    pub(crate) fn has_word(&self) -> bool {
        self.nodes.iter().any(|node| node.words > 0)
    }

    /// Return the last term in which a server served clients.
    fn last_term(&self) -> u64 {
        self.seen.terms.keys().next_back().copied().unwrap_or(0)
    }

    /// Return the server that is `who` now.
    fn who(&self, who: Who) -> usize {
        match who {
            Who::Leader => self.leader,
            Who::Standby => (self.leader + 1) % NODES,
        }
    }

    /// Note that a client saw at `now` that the server and the term of `by`
    /// acknowledged a commit with `tid`. The history of the run has the commit
    /// when it has a `label`.
    fn acknowledge(&mut self, label: Option<&str>, tid: u64, by: Leads, now: Duration) {
        match label {
            Some(label) => self.seen.acknowledge(label, tid, by),
            None => self.seen.saw(tid, by),
        }
        let (node, term) = by;
        let server = &mut self.nodes[node];
        let lead = server
            .lead
            .as_mut()
            .map(|lead| (lead.term, &mut lead.acked));
        // A reply can come after the close.
        let closed = server.closed.as_mut().map(|(term, acked)| (*term, acked));
        if let Some((_, acked)) = lead.or(closed).filter(|(of, _)| *of == term) {
            *acked = tid.max(*acked);
        }
        let lease = self.lease.as_ref();
        if lease.is_some_and(|cluster| cluster.is_gone_for_all(now)) {
            self.count("a commit without the API server");
        }
    }

    /// Return the time from which the server `node` serves clients after
    /// another one took the lead, or `None` when it does not. The count starts
    /// again after a pause.
    fn is_old(&mut self, node: usize, now: Duration) -> Option<Duration> {
        let last = self.last_term();
        let held = self.is_held(node);
        let server = &mut self.nodes[node];
        let old =
            !held && server.lead.as_ref().is_some_and(|lead| lead.term < last) && server.serves();
        server.old = old.then(|| server.old.unwrap_or(now));
        server.old
    }
}

/// Open the ZEO port `ports` of the server `node`, which leads.
///
/// Without an election, two servers serve clients at no moment. A server that
/// a person promoted without its leader can lack the commits that this leader
/// acknowledged alone. So the clients forget what they saw then. Such a server
/// can lead in the term of that leader, when it never heard of this term
/// (ADR 0075, section 5).
///
/// With an election, the old leader can serve clients for some more seconds
/// (`World::is_old`), and it can open its port again just before it finds the
/// new leader.
fn opens(state: &mut State, node: usize, ports: Ports) {
    let now = state.now;
    let other = (node + 1) % NODES;
    let pair = &mut state.pair;
    let last = pair.last_term();
    let Some(lead) = &mut pair.nodes[node].lead else {
        return;
    };
    let term = lead.term;
    lead.ports = Some(ports);
    let elects = pair.lease.is_some();
    let leader = pair.leader;
    if term >= last || !elects {
        pair.leader = node;
    }
    let server = &mut pair.nodes[node];
    server.followed = server.followed.max(term);
    let same_term = term == last && leader != node;
    let word = (term > last || same_term) && std::mem::take(&mut server.words) > 0;
    let mut faults = Vec::new();
    if elects {
        if term > last && last > 0 {
            pair.count("a standby takes the lead alone");
            // The promotion can end a pack of the standby in its middle.
            pair.cut_pack = true;
        }
    } else if pair.nodes[other].serves() {
        faults.push(format!(
            "at {} ms, {} serves clients in the term {term} while {} serves them too",
            now.as_millis(),
            name(node),
            name(other)
        ));
    }
    if term < last && !elects {
        faults.push(format!(
            "at {} ms, {} serves clients in the term {term}, after the term {last}",
            now.as_millis(),
            name(node)
        ));
    }
    if word && same_term {
        pair.count("a term of two servers by the word of a person");
        pair.seen.terms.insert(term, node);
    }
    pair.seen.leads((node, term));
    if word {
        pair.nodes[other].told = true;
        if pair.nodes[other].alone {
            pair.seen.give_up(other, term);
        }
    }
    state.trace(format!(
        "{} opens its ZEO port in the term {term}",
        name(node)
    ));
    for fault in faults {
        state.trace(format!("fault: {fault}"));
        state.pair.seen.faults.push(fault);
    }
}

/// What a run of a pair gives.
#[derive(Clone, Debug, Default)]
pub struct PairReport {
    /// Each break of a rule, as text: an acknowledged commit that is lost, a
    /// store that is no prefix of the leader or that does not hold what its
    /// transactions wrote, two servers that lead at once or in one term, two
    /// stores that differ at the end of a round, a client that reads an older
    /// state than one that a client saw, and a finding of `zoe verify`.
    pub faults: Vec<String>,
    /// How often each kind of event came: the steps of the plan, the stage
    /// of a server at its stop, the packs, the new copies and the promotions.
    pub events: BTreeMap<String, usize>,
    /// The commits that a client saw acknowledged.
    pub acknowledged: usize,
    /// The states of a store that the run checked.
    pub checked: usize,
    /// The events of the run, in order, as `Report::trace` gives them.
    pub trace: Vec<String>,
    /// The simulated time of the run.
    pub elapsed: Duration,
    /// The choices of the run, after `Pair::keep_choices`.
    choices: Vec<Choice>,
}

impl PairReport {
    /// Return where the choices of this run and of `other`, a run of the
    /// same seed, part, for a failure. Both runs kept their choices.
    pub fn difference(&self, other: &PairReport) -> String {
        choices::difference(&self.choices, &other.choices)
    }
}

/// A run of a pair with a seed.
#[derive(Clone, Copy, Debug)]
pub struct Pair {
    seed: u64,
    elects: bool,
    keeps_choices: bool,
}

impl Pair {
    /// Return the run of `seed`, in which people promote the servers. The
    /// seed decides each event of it.
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            elects: false,
            keeps_choices: false,
        }
    }

    /// Return the run of `seed` in which the servers elect their leader with
    /// a Lease, and no person promotes one.
    pub fn elected(seed: u64) -> Self {
        Self {
            elects: true,
            ..Self::new(seed)
        }
    }

    /// Keep the choices of the run for `PairReport::difference`. The run
    /// stays the same.
    pub fn keep_choices(mut self) -> Self {
        self.keeps_choices = true;
        self
    }

    /// Run the pair. The call panics when the run does not end, with the
    /// state of both servers.
    pub fn run(self) -> PairReport {
        let mut driver = Driver::new(self.seed, self.elects);
        if self.keeps_choices {
            let choices = Arc::default();
            driver.rng.keep(&choices);
            driver.shared.lock().rng.keep(&choices);
        }
        driver.run()
    }
}

/// The disk of a server.
struct Disk {
    files: MemVfs,
    caches: Arc<Caches>,
}

impl Disk {
    fn new(files: MemVfs) -> Self {
        Self {
            files,
            caches: Arc::default(),
        }
    }

    fn vfs(&self) -> SimVfs {
        SimVfs {
            disk: self.files.clone(),
            caches: Arc::clone(&self.caches),
        }
    }

    /// Return what the disk holds when the process is killed now, or when
    /// its host loses its power. The disk stays as it is.
    fn image(&self, power: bool, rng: &mut Rng) -> MemVfs {
        let draw = rng.next_u64();
        let image = self.files.crash_now(|pending| {
            if power {
                (draw % (pending as u64 + 1)) as usize
            } else {
                pending
            }
        });
        let caches = self.caches.copy();
        let landed = caches.crash(&image, power, rng);
        landed.expect("an image takes the cached writes");
        image.durable_copy()
    }
}

/// What waits for its moment.
struct Armed {
    /// The server whose stage gives the moment.
    node: usize,
    at: Moment,
    what: What,
}

enum What {
    /// Stop the server `node`.
    Stop {
        node: usize,
        power: bool,
        down: Duration,
        people: Option<People>,
    },
    /// Cut the link, or only the connections that the server `from` opens.
    Cut {
        length: Duration,
        silent: bool,
        from: Option<usize>,
    },
    /// Hold the server `node` back for a time.
    Pause {
        node: usize,
        length: Duration,
        stands: bool,
    },
    /// Give the command of a person to the server `node`, or to both servers.
    Promote {
        node: Option<usize>,
        commands: usize,
    },
}

/// Let a person promote the server `node`, or without it both servers,
/// `commands` times at this moment.
fn promote(state: &mut State, node: Option<usize>, commands: usize) {
    let now = state.now;
    for node in (0..NODES).filter(|&of| node.is_none_or(|node| node == of)) {
        for _ in 0..commands {
            state.at(now, Timer::Promote { node });
        }
    }
    if node.is_none() || commands > 1 {
        state.pair.count("two commands at once");
    }
}

/// Hold the server `node` back for `length`. Its monotonic clock can stand
/// still meanwhile. Its connections stay open.
fn pause(state: &mut State, node: usize, length: Duration, stands: bool) {
    let now = state.now;
    let pair = &mut state.pair;
    let Some(generation) = pair.nodes[node].generation else {
        return;
    };
    let index = World::index(generation).expect("a process of the pair");
    let process = &mut pair.processes[index];
    if process.pause.is_some() {
        return;
    }
    process.pause = Some(Pause { from: now, stands });
    pair.count(if pair.nodes[node].lead.is_some() {
        "a pause of a leader"
    } else {
        "a pause of a standby"
    });
    let clock = if stands {
        pair.count("a clock that stands still");
        ", and its clock stands still"
    } else {
        ""
    };
    state.trace(format!(
        "{} pauses for {} ms{clock}",
        name(node),
        length.as_millis()
    ));
    state.after(length, Timer::GoesOn { generation });
}

/// Delete the Lease, when the clients have a leader that the other server
/// follows. Without the Lease, a server that led before the last term could
/// lead again with its old state: the guide of the deployment tells people
/// not to delete it. A server that follows the last term cannot.
fn delete_lease(state: &mut State) {
    let pair = &mut state.pair;
    let last = pair.last_term();
    let (leader, standby) = (pair.who(Who::Leader), pair.who(Who::Standby));
    let leads = pair.nodes[leader].lead.as_ref();
    let safe = leads.is_some_and(|lead| lead.term == last)
        && pair.nodes[leader].serves()
        && pair.nodes[standby].followed >= last;
    if let Some(cluster) = pair.lease.as_mut().filter(|_| safe) {
        cluster.delete();
        pair.count("a deleted Lease");
        state.trace("a person deletes the Lease");
    }
}

/// Cut the link between the servers, or only the connections that the
/// server `from` opens.
fn cut(state: &mut State, length: Duration, silent: bool, from: Option<usize>) {
    if state.pair.has_word() {
        return;
    }
    for node in (0..NODES).filter(|&node| from.is_none_or(|from| from == node)) {
        net::cut(state, net::link(node), length, silent);
    }
    state.pair.count(match (from, silent) {
        (Some(_), _) => "a cut in one direction",
        (None, true) => "a silent cut",
        (None, false) => "a cut",
    });
}

/// The driver of a run.
struct Driver {
    seed: u64,
    /// The servers elect their leader, and no person promotes one.
    elects: bool,
    shared: Arc<Shared>,
    executor: Executor,
    settings: Arc<Settings>,
    /// The numbers of the plan, and those of the images.
    rng: Rng,
    disks: Vec<Disk>,
    plan: VecDeque<Planned>,
    armed: Vec<Armed>,
    /// The commits that clients saw acknowledged before the round.
    before: usize,
    /// Only the Lease fails in the round. So the leader of the first step
    /// stays.
    lone: bool,
    stays: Option<Leads>,
    /// The last known stage of each server.
    stages: [Option<Stage>; NODES],
    /// The time from which both servers run and none leads.
    nobody: Option<Duration>,
    /// The server that the next lone person promotes when none leads.
    turn: usize,
    /// The clients so far.
    clients: usize,
    steps: u64,
    snapshots: Vec<Snapshot>,
    /// The transactions of the leader at the end of the last round.
    history: History,
    faults: Vec<String>,
}

impl Driver {
    fn new(seed: u64, elects: bool) -> Self {
        let mut rng = Rng::new(seed);
        // The network, the schedule and the plan have numbers of their own.
        let network = rng.next_u64();
        let settings = Arc::new(Settings::new(seed, elects, &mut rng));
        let (sender, yields) = mpsc::channel();
        let faults = Faults {
            loss: 0.0,
            ..Faults::default()
        };
        let shared = Shared::new(network, faults, BTreeMap::new(), Vec::new(), sender);
        {
            let mut state = shared.lock();
            state.live.clear();
            state.pair.nodes = (0..NODES).map(|_| Node::default()).collect();
            state.pair.lease = elects.then(Cluster::default);
            state.pair.seen.elects = elects;
            state.trace(format!("the settings are {settings:?}"));
        }
        Self {
            seed,
            elects,
            executor: Executor::new(&shared, yields, Turns::OneWriter),
            shared,
            settings,
            rng,
            disks: (0..NODES).map(|_| Disk::new(MemVfs::new())).collect(),
            plan: VecDeque::new(),
            armed: Vec::new(),
            before: 0,
            lone: false,
            stays: None,
            stages: [None; NODES],
            nobody: None,
            turn: SECOND,
            clients: 0,
            steps: 0,
            snapshots: Vec::new(),
            history: History::new(),
            faults: Vec::new(),
        }
    }

    fn run(mut self) -> PairReport {
        self.fill();
        self.start(FIRST);
        self.start(SECOND);
        let rounds = if self.elects { 1 } else { ROUNDS };
        for round in 0..rounds {
            self.before = self.shared.lock().pair.seen.acked.len();
            let commits = WRITERS * self.transactions();
            self.plan = if self.elects {
                plan::elected(self.seed, commits, &mut self.rng)
            } else {
                plan::round(self.seed, round, commits, &mut self.rng)
            };
            self.lone = self.elects && self.plan.iter().all(|planned| planned.step.is_lone());
            self.start_clients();
            while self.shared.lock().pair.running > 0 {
                self.drive();
            }
            self.calm();
            self.settle();
            self.stayed();
            self.compare(round);
        }
        self.finish()
    }

    /// Return the transactions of a writer in a round.
    fn transactions(&self) -> usize {
        if self.elects {
            ELECTED_TRANSACTIONS
        } else {
            TRANSACTIONS
        }
    }

    /// Check that a leader kept its lead and its clients in a round in which
    /// only the Lease failed.
    fn stayed(&mut self) {
        let Some((node, term)) = self.stays.take() else {
            return;
        };
        let state = self.shared.lock();
        let pair = &state.pair;
        let closes = pair.events.contains_key("a leader closes its clients");
        if (pair.leader, pair.last_term()) != (node, term) || closes {
            self.faults.push(format!(
                "only the Lease failed, and {} did not keep its clients in the term {term}",
                name(node)
            ));
        }
    }

    /// Put the root and some old records into the store of the first server.
    fn fill(&self) {
        let disk = self.disks[FIRST].files.clone();
        // No process of the run has this number.
        let identity = Identity::from_bytes([u8::MAX; 16]);
        let (clock, options) = (StillClock(START), self.settings.filled());
        let store =
            zoe_core::testing::with_identity(identity, || Store::open_full(disk, clock, options));
        let store = store.expect("a new store opens");
        let old = OLD_OID..OLD_OID + OLD;
        let pairs = client::pairs();
        let named = (1..HOLDER)
            .chain(pairs.iter().map(|(holder, _)| *holder))
            .chain(old.clone())
            .chain(OWN..OWN + MOST_TRIES);
        let mut writes = vec![(0, client::names(named))];
        writes.extend(old.map(|oid| (oid, client::mapping(&[oid as u8; OLD_SIZE]))));
        for (holder, object) in pairs {
            writes.push((holder, client::names([object].into_iter())));
            writes.push((object, client::mapping(&object.to_be_bytes())));
        }
        for part in writes.chunks(2) {
            let mut txn = store
                .tpc_begin(b"", b"", b"")
                .expect("a transaction begins");
            for (oid, data) in part {
                let stored = txn.store(Oid(*oid), Tid::ZERO, data);
                stored.expect("a record is stored");
            }
            txn.vote().expect("a new store votes");
            txn.finish().expect("a new store commits");
        }
    }

    /// Start the server `node` on its disk.
    fn start(&mut self, node: usize) {
        let mut state = self.shared.lock();
        state.pair.processes.push(Process {
            node,
            pause: None,
            behind: Duration::ZERO,
        });
        let generation = u32::try_from(state.pair.processes.len()).expect("few processes");
        state.live.insert(generation);
        state.pair.nodes[node].generation = Some(generation);
        state.trace(format!("{} starts", name(node)));
        drop(state);
        let server = Server {
            shared: Arc::clone(&self.shared),
            node,
            generation,
            vfs: self.disks[node].vfs(),
            settings: Arc::clone(&self.settings),
        };
        server.start();
        self.executor.adopt();
    }

    /// Stop the server `node` as `Step::Stop` says, and read its disk. Start
    /// it again after `down`.
    fn stop(&mut self, node: usize, power: bool, down: Option<Duration>) {
        let stage = self.stages[node].take();
        let mut state = self.shared.lock();
        let Some(generation) = state.pair.nodes[node].generation.take() else {
            return;
        };
        let image = self.disks[node].image(power, &mut self.rng);
        let how = if power {
            "loses its power"
        } else {
            "is killed"
        };
        let stage = stage.map_or_else(|| "Starts".to_owned(), |stage| format!("{stage:?}"));
        state.trace(format!("{} {how} in the stage {stage}", name(node)));
        // The stop at the end of a run is no event of the plan.
        if down.is_some() {
            let stops = format!("{} stops in {stage}", name(node));
            state.pair.count(&stops);
            state.pair.count(&format!("{} {how}", name(node)));
        }
        state.live.remove(&generation);
        // A process that ends has no pause.
        let now = state.now;
        let _ = state.pair.goes_on(generation, now);
        let server = &mut state.pair.nodes[node];
        let store = std::mem::take(&mut server.store);
        let (lead, closed) = (server.lead.take(), server.closed.take());
        let closed = closed.map_or(0, |(_, acked)| acked);
        let acked = lead.as_ref().map_or(closed, |lead| lead.acked);
        let process = (server.port.take(), server.promotions.take(), lead);
        server.shown = None;
        // The system of a killed process closes its connections. A host
        // without power tells nothing: a peer finds out later.
        let silence = match down {
            Some(down) if power => down.min(zoe_client::liveness::BOUND),
            _ => Duration::ZERO,
        };
        let conns = state
            .conns
            .iter()
            .filter(|(_, conn)| conn.is_of(generation));
        for conn in conns.map(|(id, _)| *id).collect::<Vec<_>>() {
            state.after(silence, Timer::Reset { conn });
        }
        if let Some(down) = down {
            state.after(down, Timer::Start { node });
        }
        drop(state);
        // A commit that waits for its confirmation holds the fold back, and
        // the end of the process waits for the fold. The disk has its image
        // already, so this changes nothing that the run reads.
        if let Some(store) = store.upgrade() {
            store.confirm(Tid::MAX);
        }
        self.executor.end(generation, Box::new(process));
        self.disks[node] = Disk::new(image);
        self.read(node, acked);
    }

    /// Start the clients of a round.
    fn start_clients(&mut self) {
        {
            let mut state = self.shared.lock();
            state.pair.writing = WRITERS;
            // A lost frame breaks its connection.
            let loses = self.rng.chance(0.5) && !self.lone;
            state.faults.loss = if loses { 0.002 } else { 0.0 };
            if let Some(cluster) = &mut state.pair.lease {
                cluster.loss = if self.rng.chance(0.5) { 0.05 } else { 0.0 };
            }
        }
        for _ in 0..WRITERS {
            let writer = Writer {
                actor: self.actor(),
                transactions: self.transactions(),
            };
            self.spawn(writer.actor.id, Box::pin(writer.run()));
        }
        let consumer = Consumer {
            actor: self.actor(),
            at: None,
        };
        self.spawn(consumer.actor.id, Box::pin(consumer.run()));
        for again in [Again::Undo, Again::Link] {
            let linker = Linker::new(self.actor(), again);
            self.spawn(linker.actor.id, Box::pin(linker.run()));
        }
        self.executor.adopt();
    }

    /// Return a new client.
    fn actor(&mut self) -> Actor {
        self.clients += 1;
        Actor {
            shared: Arc::clone(&self.shared),
            id: self.clients,
            rng: self.rng.fork(),
            node: self.rng.below(NODES as u64) as usize,
        }
    }

    fn spawn(&self, client: usize, task: Task) {
        let mut state = self.shared.lock();
        state.pair.running += 1;
        state.spawn(&self.shared.ready, Owner::Client(client), task);
    }

    /// Start a client that packs.
    fn pack(&mut self, back: Option<Duration>) {
        let actor = self.actor();
        let id = actor.id;
        self.shared.lock().pair.packers.insert(id);
        self.spawn(id, Box::pin(client::pack(actor, back)));
        self.executor.adopt();
    }

    /// Start a person who promotes the server `node`.
    fn person(&mut self, node: usize) {
        self.clients += 1;
        let person = Person {
            shared: Arc::clone(&self.shared),
            rng: self.rng.fork(),
            node,
        };
        self.shared.lock().pair.persons += 1;
        self.spawn(self.clients, Box::pin(person.run()));
        self.executor.adopt();
    }

    /// Note which term the standby follows. When no server leads for
    /// `NOBODY`, let a person promote one of them, or two people both at the
    /// same moment. With an election, nobody helps, and an old leader must
    /// close its clients.
    fn tend(&mut self) {
        let mut state = self.shared.lock();
        let state = &mut *state;
        let now = state.now;
        for node in 0..NODES {
            let peer = &state.pair.nodes[(node + 1) % NODES];
            let Some(lead) = &peer.lead else { continue };
            let (term, leader) = (lead.term, peer.generation);
            let server = &mut state.pair.nodes[node];
            let known = server.followed >= term && !server.told && server.words == 0;
            if known || server.generation.is_none() {
                continue;
            }
            // The first confirmation comes after the write of the terms.
            let confirms = state.conns.values().any(|conn| {
                Some(conn.generation) == leader
                    && conn.dialer == server.generation
                    && conn.frames_to_server() > 1
            });
            if confirms {
                server.followed = term;
                (server.told, server.words) = (false, 0);
            }
        }
        if self.elects {
            for node in 0..NODES {
                let since = state.pair.is_old(node, now);
                if since.is_some_and(|since| now - since > REPLACED) {
                    state.pair.nodes[node].old = Some(now);
                    self.faults.push(format!(
                        "at {} ms, {} serves clients for {} s after another server took the lead",
                        now.as_millis(),
                        name(node),
                        REPLACED.as_secs()
                    ));
                }
            }
            return;
        }
        let nodes = &state.pair.nodes;
        let leads = nodes.iter().any(|server| server.lead.is_some());
        let down = nodes.iter().any(|server| server.generation.is_none());
        if leads || down || state.pair.persons > 0 {
            self.nobody = None;
            return;
        }
        if now.saturating_sub(*self.nobody.get_or_insert(now)) < NOBODY {
            return;
        }
        self.nobody = None;
        let both = self.rng.chance(0.5);
        for node in 0..NODES {
            if both || node == self.turn {
                state.at(now, Timer::Promote { node });
            }
        }
        if !both {
            self.turn = (self.turn + 1) % NODES;
        }
        state.trace("no server leads");
        state.pair.count(if both {
            "no leader, and two people"
        } else {
            "no leader, and one person"
        });
    }

    /// Run one step: the timers and the events that are due, then one task
    /// or one thread. When none can run, move the clock.
    fn drive(&mut self) {
        self.steps += 1;
        if self.steps > MOST_STEPS || self.shared.now() > MOST_TIME {
            self.fail("the run does not end");
        }
        loop {
            let timer = self.shared.lock().due();
            let Some(timer) = timer else { break };
            self.fire(timer);
        }
        self.follow_plan();
        self.tend();
        match self.executor.pick() {
            Some(Picked::Task(id)) => self.executor.poll(id),
            Some(Picked::Thread(id)) => self.run_thread(id),
            None if self.executor.advance() => {}
            None => self.fail("nothing can run and nothing waits"),
        }
        self.executor.adopt();
        let state = self.shared.lock();
        let halted = state.pair.nodes.iter().find_map(|node| node.halted.clone());
        drop(state);
        if let Some(halted) = halted {
            self.fail(&halted);
        }
    }

    fn fire(&mut self, timer: Timer) {
        let mut state = self.shared.lock();
        let fired = net::fire(&mut state, timer);
        drop(state);
        match fired {
            Ok(wakers) => wakers.into_iter().for_each(|waker| waker.wake()),
            Err(Timer::Start { node }) => self.start(node),
            Err(Timer::Promote { node }) => self.person(node),
            Err(Timer::GoesOn { generation }) => {
                let mut state = self.shared.lock();
                if state.goes_on(generation) {
                    let name = state.server_name(generation);
                    state.trace(format!("the pause of {name} ends"));
                }
            }
            Err(Timer::Lease(mail)) => lease::arrives(&mut self.shared.lock(), *mail),
            Err(_) => unreachable!("the timer of a run without a pair"),
        }
    }

    /// Hand the baton to the thread `id` until it waits. A sync takes some
    /// time on the disk of its server.
    fn run_thread(&mut self, id: u64) {
        let mut how = self.executor.turn(id);
        loop {
            match self.executor.resume(id, how) {
                Why::Sync { grows: true } => how = Resume::Go,
                Why::Sync { grows: false } => {
                    let mut state = self.shared.lock();
                    let generation = state.threads[&id].generation;
                    let node = state.pair.of(generation).expect("a process of the pair");
                    let most = state.pair.nodes[node].sync;
                    let time = state.rng.between(most / 8, most);
                    let until = state.now + time;
                    let thread = state.threads.get_mut(&id);
                    thread.expect("the thread syncs").wait = Wait::Syncing {
                        until,
                        resume: Resume::Go,
                    };
                    return;
                }
                Why::Parked { .. } | Why::Exited => return,
            }
        }
    }

    /// Perform the steps of the plan that are due, and what waited for a
    /// moment that came.
    fn follow_plan(&mut self) {
        let acked = self.shared.lock().pair.seen.acked.len() - self.before;
        while let Some(planned) = self.plan.pop_front_if(|planned| planned.after <= acked) {
            self.perform(planned.step);
        }
        for node in 0..NODES {
            if !self.armed.iter().any(|armed| armed.node == node) {
                continue;
            }
            if self.shared.lock().pair.nodes[node].generation.is_none() {
                continue;
            }
            let stage = self.stage(node);
            let mut stages = self.armed.iter().map(|armed| armed.at.stage);
            let looks = stages.any(|at| at == Some(Stage::Removed));
            let removed = match stage {
                Some(Stage::Packs) if looks => self.removed(node),
                _ => BTreeSet::new(),
            };
            let due = self.armed.iter_mut().position(|armed| {
                let counts = match armed.at.stage {
                    None => true,
                    Some(Stage::Removed) => !removed.is_empty(),
                    at => at == stage,
                };
                if armed.node != node || !counts {
                    return false;
                }
                let due = armed.at.steps == 0;
                armed.at.steps = armed.at.steps.saturating_sub(1);
                due
            });
            let Some(due) = due else { continue };
            let armed = self.armed.remove(due);
            if armed.at.stage == Some(Stage::Takes) {
                let pair = &mut self.shared.lock().pair;
                pair.count("a fault just after the Lease names a new leader");
            }
            if armed.at.stage == Some(Stage::Removed) {
                let pair = &mut self.shared.lock().pair;
                pair.count("a fault after a pack removed an unlinked object");
                pair.gone.extend(removed);
            }
            match armed.what {
                What::Stop {
                    node,
                    power,
                    down,
                    people,
                } => {
                    self.stop(node, power, Some(down));
                    if let Some(people) = people {
                        self.react(node, down, people);
                    }
                }
                What::Cut {
                    length,
                    silent,
                    from,
                } => cut(&mut self.shared.lock(), length, silent, from),
                What::Pause {
                    node,
                    length,
                    stands,
                } => pause(&mut self.shared.lock(), node, length, stands),
                What::Promote { node, commands } => {
                    promote(&mut self.shared.lock(), node, commands);
                }
            }
        }
    }

    /// Return the objects that a client can link again by an undo and that the
    /// store of the server `node` lacks: a pack of it removed them. While a
    /// thread can hold a mutex of the store, it is none.
    fn removed(&self, node: usize) -> BTreeSet<u64> {
        let (generation, store, mut unlinked) = {
            let pair = &self.shared.lock().pair;
            let server = &pair.nodes[node];
            (
                server.generation,
                server.store.clone(),
                pair.unlinked.clone(),
            )
        };
        if !generation.is_some_and(|generation| self.executor.is_free(generation)) {
            return BTreeSet::new();
        }
        let Some(store) = store.upgrade() else {
            return BTreeSet::new();
        };
        unlinked.retain(|&oid| matches!(store.load(Oid(oid)), Err(ZoeError::NotFound { .. })));
        unlinked
    }

    /// Let `people` act on the stop of the server `node`, which starts again
    /// after `down`.
    fn react(&self, node: usize, down: Duration, people: People) {
        let mut state = self.shared.lock();
        for node in 0..NODES {
            state.partitions.remove(&net::link(node));
        }
        state.pair.link_delay = None;
        let other = (node + 1) % NODES;
        state.after(people.after, Timer::Promote { node: other });
        if people.both {
            // The start of the server has the same time, and comes first.
            state.after(down, Timer::Promote { node });
            state.pair.count("a command to each server");
        }
    }

    /// Perform `step`.
    fn perform(&mut self, step: Step) {
        let mut state = self.shared.lock();
        state.trace(format!("step {step:?}"));
        if self.lone && self.stays.is_none() {
            self.stays = Some((state.pair.leader, state.pair.last_term()));
        }
        match step {
            Step::Stop {
                who,
                power,
                of,
                at,
                down,
                people,
            } => self.armed.push(Armed {
                node: state.pair.who(of.unwrap_or(who)),
                at,
                what: What::Stop {
                    node: state.pair.who(who),
                    power,
                    down,
                    people,
                },
            }),
            Step::Cut {
                length,
                silent,
                from,
                at,
            } => {
                let from = from.map(|who| state.pair.who(who));
                match at {
                    None => cut(&mut state, length, silent, from),
                    Some(at) => self.armed.push(Armed {
                        node: state.pair.who(Who::Leader),
                        at,
                        what: What::Cut {
                            length,
                            silent,
                            from,
                        },
                    }),
                }
            }
            Step::SlowLink { delay } => {
                if !state.pair.has_word() {
                    state.pair.link_delay = Some(delay);
                    state.pair.count("a slow link");
                }
            }
            Step::SlowDisk { who, sync } => {
                let node = state.pair.who(who);
                state.pair.nodes[node].sync = sync;
                state.pair.count("a slow disk");
            }
            Step::Clock { node, off } => {
                state.pair.nodes[node].clock_off = off;
                state.pair.count("a jump of a clock");
            }
            Step::Pack { back } => {
                drop(state);
                self.pack(back);
            }
            Step::Promote { who, commands, at } => {
                let node = who.map(|who| state.pair.who(who));
                match at {
                    None => promote(&mut state, node, commands),
                    Some((of, at)) => self.armed.push(Armed {
                        node: state.pair.who(of),
                        at,
                        what: What::Promote { node, commands },
                    }),
                }
            }
            Step::Pause {
                who,
                at,
                length,
                stands,
            } => {
                let node = state.pair.who(who);
                self.armed.push(Armed {
                    node,
                    at,
                    what: What::Pause {
                        node,
                        length,
                        stands,
                    },
                });
            }
            Step::NoLease { who, length } => {
                let one = who.map(|who| state.pair.who(who));
                let until = state.now + length;
                if let Some(cluster) = &mut state.pair.lease {
                    for node in (0..NODES).filter(|&node| one.is_none_or(|one| one == node)) {
                        cluster.takes_away(node, until);
                    }
                    state.pair.count(match one {
                        None => "no API server",
                        Some(_) => "no API server for one server",
                    });
                }
            }
            Step::SlowLease { way, length } => {
                let until = state.now + length;
                if let Some(cluster) = &mut state.pair.lease {
                    cluster.slows(way, until);
                    state.pair.count("a slow API server");
                }
            }
            Step::DeleteLease => delete_lease(&mut state),
        }
    }

    /// End what disturbs the pair. A server that is down still starts at its
    /// time, and a pause ends at its time.
    fn calm(&mut self) {
        self.plan.clear();
        self.armed.clear();
        let mut state = self.shared.lock();
        state.trace("the round is over: nothing disturbs the pair");
        for node in 0..NODES {
            state.partitions.remove(&net::link(node));
        }
        state.faults.loss = 0.0;
        state.pair.link_delay = None;
        if let Some(cluster) = &mut state.pair.lease {
            cluster.calm();
        }
        for node in &mut state.pair.nodes {
            node.clock_off = 0;
            node.sync = SYNC;
        }
    }

    /// Run until the pair is even. A server that stopped with a word starts
    /// again with an empty directory. Once both stores hold the same
    /// transactions, look at what they lack. Only then, a pack that stopped
    /// before its end runs again.
    fn settle(&mut self) {
        let start = self.shared.now();
        let quiet = start + self.rng.between(Duration::ZERO, QUIET);
        let mut since = None;
        let mut looked = false;
        loop {
            self.drive();
            if !looked && self.level().is_ok() {
                self.look();
                looked = true;
            }
            let (now, packs) = {
                let state = self.shared.lock();
                let pair = &state.pair;
                let differs = pair.cut_pack || pair.late;
                (state.now, looked && differs && pair.packers.is_empty())
            };
            if packs {
                self.shared.lock().pair.late = false;
                self.pack(None);
            }
            self.moves_away();
            match self.even() {
                Ok(()) => {
                    let since = *since.get_or_insert(now);
                    if now >= quiet && now - since >= EVEN {
                        return;
                    }
                }
                // A standby takes the `beat` of each second on a thread, and
                // with an election it looks at its own store there too. Such
                // a call says nothing. A call that does not end fails the run.
                Err(_) if self.calls() && now - start <= SETTLE => {}
                Err(reason) => {
                    since = None;
                    if now - start > SETTLE {
                        self.fail(&format!("the pair does not get even: {reason}"));
                    }
                }
            }
        }
    }

    /// Tell if a call runs on a thread of a server.
    fn calls(&self) -> bool {
        let state = self.shared.lock();
        state.threads.values().any(|thread| thread.name.is_none())
    }

    /// Let a person move away the directory of a server that stopped with a
    /// word, once the other server serves the clients. The run keeps what
    /// the directory holds.
    fn moves_away(&mut self) {
        let mut found = None;
        {
            let state = self.shared.lock();
            for node in 0..NODES {
                let stopped = state.pair.nodes[node].stopped();
                let Some((reason, since)) = stopped else {
                    continue;
                };
                let other = &state.pair.nodes[(node + 1) % NODES];
                if state.now.saturating_sub(since) >= STOPPED && other.serves() {
                    let told = state.pair.nodes[node].told;
                    found = Some((node, reason.to_owned(), told));
                }
            }
        }
        let Some((node, reason, told)) = found else {
            return;
        };
        let name = name(node);
        if !told {
            self.fail(&format!(
                "{name} stopped, and no person said that it is stopped: {reason}"
            ));
        }
        self.stop(node, false, None);
        self.disks[node] = Disk::new(MemVfs::new());
        let mut state = self.shared.lock();
        if let Some(snapshot) = self.snapshots.last() {
            state.pair.seen.keeps(&snapshot.rows);
        }
        state.trace(format!("a person moves the directory of {name} away"));
        state.pair.count("a directory that a person moved away");
        let server = &mut state.pair.nodes[node];
        (server.was_whole, server.renewed) = (false, false);
        (server.told, server.followed) = (false, 0);
        state.after(Duration::from_secs(1), Timer::Start { node });
    }

    /// Tell if the pair is even, or why it is not.
    fn even(&mut self) -> Result<(), String> {
        let packed = self.level()?;
        if packed[FIRST] == packed[SECOND] {
            Ok(())
        } else {
            Err(format!("the pack watermarks are {packed:x?}"))
        }
    }

    /// Return the pack watermark of each store when one server leads, the
    /// other one follows it, and both stores hold the same transactions. Else
    /// tell why not.
    fn level(&mut self) -> Result<[Tid; NODES], String> {
        let leader = {
            let state = self.shared.lock();
            if state.pair.running > 0 {
                return Err("a client runs".to_owned());
            }
            let nodes = &state.pair.nodes;
            let leader = nodes.iter().position(Node::serves);
            let leader = leader.ok_or("no server serves clients")?;
            if let Some(node) = (0..NODES).find(|&node| state.pair.is_held(node)) {
                return Err(format!("{} pauses", name(node)));
            }
            if let Some(cluster) = &state.pair.lease {
                let term = nodes[leader].lead.as_ref().map_or(0, |lead| lead.term);
                cluster.names(leader, term)?;
            }
            leader
        };
        let mut last = [Tid::ZERO; NODES];
        let mut packed = [Tid::ZERO; NODES];
        for node in 0..NODES {
            let stage = self.stage(node);
            let state = self.shared.lock();
            let server = &state.pair.nodes[node];
            let generation = server.generation;
            let generation = generation.ok_or_else(|| format!("{} is down", name(node)))?;
            let wanted = if node == leader {
                Stage::Leads
            } else {
                Stage::Live
            };
            if stage != Some(wanted) {
                return Err(format!("{} is in the stage {stage:?}", name(node)));
            }
            let mut calls = state.threads.values();
            if calls.any(|call| call.generation == generation && call.name.is_none()) {
                return Err(format!("a thread of {} runs", name(node)));
            }
            let store = server.store.clone();
            drop(state);
            if !self.executor.is_free(generation) {
                return Err(format!("{} syncs", name(node)));
            }
            let store = store.upgrade();
            let store = store.ok_or_else(|| format!("{} has no open store", name(node)))?;
            if store.solo().is_some() {
                return Err(format!("{} has the row solo", name(node)));
            }
            packed[node] = store.pack_watermark().map_err(|error| error.to_string())?;
            last[node] = store.last_transaction();
        }
        if last[FIRST] == last[SECOND] {
            Ok(packed)
        } else {
            Err(format!("the last tids are {last:x?}"))
        }
    }

    /// Check that the store of each server holds every object that its root
    /// reaches.
    fn look(&mut self) {
        let at = self.shared.now().as_millis();
        for node in 0..NODES {
            let image = self.disks[node].image(false, &mut self.rng);
            let (store, _) = self.open(node, &image);
            let name = name(node);
            match oracle::lacks(&store) {
                Ok(found) => {
                    let found = found.into_iter();
                    let found = found.map(|text| format!("at {at} ms, {name} lacks {text}"));
                    self.faults.extend(found);
                }
                Err(error) => self
                    .faults
                    .push(format!("at {at} ms, {name} does not read: {error}")),
            }
        }
    }

    /// Return the stage of the server `node`, or `None` while it is down or
    /// reads its store at its start. While a thread can hold a mutex of the
    /// store, the stage is the last known one.
    fn stage(&mut self, node: usize) -> Option<Stage> {
        let state = self.shared.lock();
        let server = &state.pair.nodes[node];
        let generation = server.generation?;
        let does = server.does();
        let gives = server
            .lead
            .as_ref()
            .is_some_and(|lead| !lead.exported.maintenance.serves());
        let lease = state.pair.lease.as_ref();
        let named = lease.is_some_and(|cluster| cluster.leader() == Some(node));
        let known = match does {
            Does::Starts => return None,
            Does::Closed => Some(Stage::Closed),
            Does::Waits | Does::Follows if named => Some(Stage::Takes),
            Does::Waits => Some(Stage::Waits),
            Does::Stopped => Some(Stage::Stopped),
            Does::Leads if gives => Some(Stage::Gives),
            Does::Leads | Does::Follows => None,
        };
        if known.is_some() {
            self.stages[node] = known;
            return known;
        }
        let packs = state.threads.values().any(|thread| {
            // A finite wait in the core is the pause of a pack. A vote that
            // waits for a lock belongs to another client.
            let pauses = matches!(
                thread.wait,
                Wait::Parked { waiter, deadline }
                    if waiter != thread.own && deadline != Duration::MAX
            );
            let packer = match does {
                Does::Leads => thread
                    .client
                    .is_some_and(|c| state.pair.packers.contains(&c)),
                _ => true,
            };
            thread.generation == generation && thread.name.is_none() && pauses && packer
        });
        let live = state.conns.values().any(|conn| {
            conn.dialer == Some(generation) && conn.open() && conn.frames_to_server() > 1
        });
        let store = server.store.clone();
        drop(state);
        if self.executor.is_free(generation) {
            let store = store.upgrade();
            let standby = store.as_ref().and_then(|store| store.standby());
            let mut state = self.shared.lock();
            let server = &mut state.pair.nodes[node];
            let stage = match (does, standby) {
                _ if packs => Stage::Packs,
                (Does::Leads, _) => {
                    server.was_whole = true;
                    Stage::Leads
                }
                (_, Some(Standby::Complete)) => {
                    (server.was_whole, server.renewed) = (true, false);
                    if live { Stage::Live } else { Stage::Away }
                }
                (_, Some(Standby::Copying)) if server.renewed => Stage::CopiesAgain,
                (_, Some(Standby::Copying)) if server.was_whole => Stage::CatchesUp,
                (_, Some(Standby::Copying)) => Stage::Copies,
                // The store is empty, or closed for a moment.
                (_, None) => Stage::Away,
            };
            self.stages[node] = Some(stage);
        }
        self.stages[node]
    }

    /// Return a clock at the latest time that a server read. A key that a
    /// server removed is expired at that time.
    fn latest(&self) -> StillClock {
        StillClock(self.shared.lock().pair.latest)
    }

    /// Open `files`, an image of the disk of the server `node`. The open
    /// changes a copy.
    fn open(&self, node: usize, files: &MemVfs) -> (Store, MemVfs) {
        let copy = files.durable_copy();
        let options = self.settings.options();
        let opened = Store::open_full(copy.clone(), self.latest(), options);
        match opened {
            Ok(store) => (store, copy),
            Err(error) => {
                let server = name(node);
                self.fail(&format!(
                    "an image of the store of {server} does not open: {error}"
                ))
            }
        }
    }

    /// Read what the disk of the server `node` holds after a stop, for the
    /// checks at the end of the run. A client saw the server acknowledge the
    /// commit `acked`, unless it is 0.
    fn read(&mut self, node: usize, acked: u64) {
        let (store, _) = self.open(node, &self.disks[node].files);
        let at = self.shared.now().as_millis();
        let name = format!("{} at {at} ms, after a stop", name(node));
        match Snapshot::read(name.clone(), &store, acked) {
            Ok(snapshot) => {
                self.shared.lock().pair.nodes[node].alone = snapshot.alone;
                self.snapshots.push(snapshot);
            }
            Err(error) => self
                .faults
                .push(format!("{name}: the store does not read: {error}")),
        }
    }

    /// Compare the two stores at the end of the round `round`.
    fn compare(&mut self, round: usize) {
        let (newest, leader) = {
            let state = self.shared.lock();
            let newest = state.pair.seen.newest.values().max();
            (newest.copied().unwrap_or(0), state.pair.leader)
        };
        let mut stores = Vec::new();
        for node in [leader, (leader + 1) % NODES] {
            let image = self.disks[node].image(false, &mut self.rng);
            let (store, files) = self.open(node, &image);
            let name = format!("{} at the end of the round {round}", name(node));
            // Both stores hold each acknowledged commit now.
            match Snapshot::read(name.clone(), &store, newest) {
                Ok(snapshot) => {
                    if node == leader {
                        self.history.clone_from(&snapshot.rows);
                    }
                    self.snapshots.push(snapshot);
                }
                Err(error) => self
                    .faults
                    .push(format!("{name}: the store does not read: {error}")),
            }
            let found = oracle::findings(&store, &files);
            let found = found.into_iter().map(|text| format!("{name}: {text}"));
            self.faults.extend(found);
            stores.push(store);
        }
        match oracle::compare(&stores[0], &stores[1]) {
            Ok(found) => {
                let rows = found.iter().take(10);
                let rows =
                    rows.map(|row| format!("the stores differ after the round {round}: {row}"));
                self.faults.extend(rows);
            }
            Err(error) => self
                .faults
                .push(format!("the stores do not compare: {error}")),
        }
    }

    /// Stop both servers, and check what the run read.
    fn finish(mut self) -> PairReport {
        for node in 0..NODES {
            self.stop(node, false, None);
        }
        let mut state = self.shared.lock();
        let seen = std::mem::take(&mut state.pair.seen);
        let mut faults = std::mem::take(&mut self.faults);
        faults.extend(seen.faults.iter().cloned());
        if state.stale_reads > 0 {
            let reads = state.stale_reads;
            faults.push(format!(
                "{reads} loads gave an older record than a load before"
            ));
        }
        faults.extend(seen.check(&self.history));
        for snapshot in &self.snapshots {
            faults.extend(seen.check_snapshot(snapshot, &self.history));
        }
        PairReport {
            faults,
            events: std::mem::take(&mut state.pair.events),
            acknowledged: seen.acked.len(),
            checked: self.snapshots.len(),
            trace: std::mem::take(&mut state.trace),
            elapsed: state.now,
            choices: self.rng.choices().map_or_else(Vec::new, |kept| kept.take()),
        }
    }

    /// Return the end of the trace of each client that runs. It shows what a
    /// client waits for, also when the others went on for a long time.
    fn waiting(&self) -> String {
        const LINES: usize = 25;
        let state = self.shared.lock();
        let mut text = format!("{} clients run", state.pair.running);
        for client in 1..=self.clients {
            let name = format!("c{client}");
            let of = |line: &&String| {
                let mut words = line.split([' ', '>', ':', ',']);
                words.any(|word| word == name)
            };
            let lines: Vec<&String> = state.trace.iter().filter(of).collect();
            if lines.last().is_some_and(|line| !line.ends_with("is done")) {
                for line in &lines[lines.len().saturating_sub(LINES)..] {
                    text += &format!("\n{line}");
                }
            }
        }
        text
    }

    /// Fail the run with `why`, the state of both servers and the end of the
    /// trace.
    fn fail(&self, why: &str) -> ! {
        let mut text = format!(
            "ZOE_SIM_SEED={}: {why}, after {} steps and {} ms of simulated time\n",
            self.seed,
            self.steps,
            self.shared.now().as_millis()
        );
        if let Some(cluster) = &self.shared.lock().pair.lease {
            text += &format!("{}\n", cluster.text());
        }
        for node in 0..NODES {
            let state = self.shared.lock();
            let server = &state.pair.nodes[node];
            let (generation, does) = (server.generation, server.does());
            let store = server.store.clone();
            let term = server.lead.as_ref().map(|lead| lead.term);
            let serves = server.serves();
            text += &format!(
                "{} {does:?} in the stage {:?}, term {term:?}, serves clients: {serves}, shows {:?}",
                name(node),
                self.stages[node],
                server.shown
            );
            if state.pair.is_held(node) {
                text += ", in a pause";
            }
            drop(state);
            match generation {
                None => text += ", down",
                Some(generation) if self.executor.is_free(generation) => {
                    if let Some(store) = store.upgrade() {
                        let (last, standby) = (store.last_transaction(), store.standby());
                        let (terms, solo) = (store.terms(), store.solo());
                        let watermark = store.pack_watermark();
                        text += &format!(
                            ", last tid {last:x?}, standby {standby:?}, solo {solo:x?}, \
                             packed {watermark:x?}, {terms:x?}"
                        );
                    }
                }
                Some(_) => text += ", its store syncs or folds",
            }
            text += "\n";
        }
        panic!("{text}{}\n{}", self.waiting(), self.executor.tail());
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use zoe_core::vfs::Vfs;

    use super::super::world::sleep_of;
    use super::*;

    /// One second.
    const ONE: Duration = Duration::from_secs(1);

    /// The driver of a run in which the server `n0` runs as the process 1. No
    /// task of the server exists yet.
    fn driver() -> Driver {
        let driver = Driver::new(1, true);
        let mut state = driver.shared.lock();
        state.pair.processes.push(Process {
            node: 0,
            pause: None,
            behind: Duration::ZERO,
        });
        state.pair.nodes[0].generation = Some(1);
        drop(state);
        driver
    }

    #[test]
    fn a_pause_holds_one_server_back() {
        let mut driver = driver();
        let shared = Arc::clone(&driver.shared);
        pause(&mut shared.lock(), 0, ONE, false);
        let done = || Box::pin(std::future::ready(()));
        for owner in [Owner::Server(1), Owner::Client(3)] {
            shared.lock().spawn(&shared.ready, owner, done());
        }
        driver.executor.adopt();
        // The task of the client has the number 2.
        assert_eq!(driver.executor.pick(), Some(Picked::Task(2)));
        driver.executor.poll(2);
        assert_eq!(driver.executor.pick(), None);
        // The end of the pause is the only timer.
        assert!(driver.executor.advance());
        assert_eq!(shared.now(), ONE);
        let timer = shared.lock().due().expect("the end of the pause");
        driver.fire(timer);
        assert_eq!(driver.executor.pick(), Some(Picked::Task(1)));
    }

    #[test]
    fn a_clock_jumps_or_stands_still_in_a_pause() {
        for stands in [false, true] {
            let driver = driver();
            let shared = Arc::clone(&driver.shared);
            let mut slept = pin!(sleep_of(&shared, Some(1), 3 * ONE));
            let mut right = pin!(sleep_of(&shared, None, 3 * ONE));
            let mut cx = Context::from_waker(Waker::noop());
            let mut ready = |now: Duration| {
                shared.lock().now = now;
                let slept = slept.as_mut().poll(&mut cx) == Poll::Ready(());
                (slept, right.as_mut().poll(&mut cx) == Poll::Ready(()))
            };
            assert_eq!(ready(ONE), (false, false));
            pause(&mut shared.lock(), 0, 10 * ONE, stands);
            let passed = |now: Duration| if stands { now - 10 * ONE } else { now };
            shared.lock().now = 11 * ONE;
            assert_eq!(shared.lock().clock_of(1), passed(11 * ONE));
            assert!(shared.lock().goes_on(1));
            assert!(!shared.lock().goes_on(1), "the pause ended");
            assert_eq!(shared.lock().clock_of(1), passed(11 * ONE));
            assert_eq!(ready(12 * ONE), (!stands, true));
            shared.lock().now = 13 * ONE;
            assert_eq!(shared.lock().clock_of(1), passed(13 * ONE));
        }
    }

    /// Return each file of the disk of the first server of `seed` before the
    /// run, and the number of the operations that a power loss can lose.
    fn filled(seed: u64) -> (BTreeMap<String, Vec<u8>>, usize) {
        let driver = Driver::new(seed, false);
        driver.fill();
        let disk = &driver.disks[FIRST].files;
        let mut waiting = 0;
        disk.crash_now(|pending| {
            waiting = pending;
            pending
        });
        let read = |name: String| {
            let mut bytes = Vec::new();
            let mut file = Vfs::read_file(disk, &name).unwrap();
            file.read_to_end(&mut bytes).unwrap();
            (name, bytes)
        };
        (disk.names().into_iter().map(read).collect(), waiting)
    }

    /// The seeds 1 and 3 have a small log.
    #[test]
    fn a_seed_fills_the_first_store_with_the_same_bytes() {
        for seed in 0..4 {
            let (first, second) = (filled(seed), filled(seed));
            assert!(first.0.keys().eq(second.0.keys()), "seed {seed}: the files");
            for (name, bytes) in &first.0 {
                assert!(*bytes == second.0[name], "seed {seed}: the bytes of {name}");
            }
            assert_eq!(first.1, second.1, "seed {seed}: what waits for a sync");
        }
    }
}
