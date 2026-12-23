//! A pair of servers in the simulator: a leader and its standby (ADR 0075).
//!
//! Each server has its own disk and its own clock. The two servers and the
//! clients share one network. The servers run the production code: the
//! sessions of the ZEO port, `replication::serve` for the leader, and
//! `replication::Standby`. The clients run `zoe-client`.
//!
//! A run has rounds. In a round, the clients commit, and the steps of the
//! seed (`plan`) stop servers, cut the link, make things slow, move clocks
//! and pack. Then everything gets normal again, and the run waits until the
//! pair is even: the standby is whole and live, and both stores have the
//! same last tid. A pair that does not get there within `SETTLE` fails the
//! run. Then the run compares both stores, row by row.
//!
//! At each stop, and at the end of each round, the run reads what the disk
//! of a server holds (`oracle::Snapshot`). At its end, it checks each of
//! these against the commits that the clients saw.
//!
//! **What comes next.** A new event is a `plan::Step`, and `Driver::perform`
//! runs it. A new role of a process is a branch of `node::Process::run`. A
//! rule on what a store may hold is a check of `oracle`. The clients already
//! look for the server that serves them.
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
mod node;
mod oracle;
mod plan;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Weak, mpsc};
use std::time::Duration;

use zoe_core::vfs::MemVfs;
use zoe_core::{Identity, Oid, Standby, Store, Tid};

use super::Faults;
use super::common::{ADDR, OIDS};
use super::disk::{Caches, START, SimVfs, StillClock};
use super::executor::{Executor, Picked, Turns};
use super::net::{self, LINK};
use super::rng::Rng;
use super::world::{self, Owner, Resume, Shared, Task, Timer, Wait, Why};
use crate::protocol::Storages;
use crate::replication::Leader;
use client::{Actor, Consumer, MOST_TRIES, OWN, Writer};
use node::Process;
use oracle::{History, Seen, Snapshot};
use plan::{Moment, Planned, Settings, Stage, Step};

/// The servers of a pair.
const NODES: usize = 2;

/// The server whose store has transactions at the start: it leads.
const FIRST: usize = 0;

/// The server whose store is empty at the start: it follows.
const SECOND: usize = 1;

/// The rounds of a run, the writers of a round and their transactions.
const ROUNDS: usize = 2;
const WRITERS: usize = 3;
const TRANSACTIONS: usize = 8;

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

/// The longest simulated time of a run.
const MOST_TIME: Duration = Duration::from_secs(7_200);

/// The most steps of a run.
const MOST_STEPS: u64 = 3_000_000;

/// Return the name of the server `node` in the trace.
pub(crate) fn name(node: usize) -> String {
    format!("n{node}")
}

/// What a server process does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Role {
    /// It opens its store.
    #[default]
    Starts,
    Leads,
    Follows,
}

/// The ports of a server that leads.
struct Ports {
    /// The ZEO port.
    storages: Arc<Storages>,
    /// The replication port.
    leader: Arc<Leader>,
}

/// A server of the pair.
struct Node {
    /// The process that runs, or `None` while the server is down.
    generation: Option<u32>,
    role: Role,
    ports: Option<Ports>,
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
    /// Why the server does not run.
    halted: Option<String>,
}

impl Default for Node {
    fn default() -> Self {
        Self {
            generation: None,
            role: Role::Starts,
            ports: None,
            store: Weak::new(),
            clock_off: 0,
            sync: SYNC,
            was_whole: false,
            renewed: false,
            halted: None,
        }
    }
}

/// The part of the state of a run that a pair needs. A run without a pair
/// has no nodes.
#[derive(Default)]
pub(crate) struct World {
    nodes: Vec<Node>,
    /// The server of each generation, from the generation 1 on.
    processes: Vec<usize>,
    /// The longest one-way delay of the link, when it is slow.
    pub(crate) link_delay: Option<Duration>,
    /// The latest wall-clock time that a server read, since the epoch.
    latest: Duration,
    seen: Seen,
    /// The tries of the transactions so far.
    tries: u64,
    /// The writers that run, and the clients that run.
    writing: usize,
    running: usize,
    /// The clients that pack.
    packers: BTreeSet<usize>,
    /// The last pack of the leader stopped before its end.
    cut_pack: bool,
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

    /// Return the server of the process `generation`.
    pub(crate) fn of(&self, generation: u32) -> Option<usize> {
        let index = usize::try_from(generation).ok()?.checked_sub(1)?;
        self.processes.get(index).copied()
    }

    /// Return the process of the server `node` and its ZEO port, when it
    /// serves clients.
    pub(crate) fn zeo_port(&self, node: usize) -> Option<(u32, Arc<Storages>)> {
        let node = &self.nodes[node];
        let ports = node.ports.as_ref()?;
        Some((node.generation?, Arc::clone(&ports.storages)))
    }

    /// Return the process of the server `node` and its replication port,
    /// when it serves streams.
    pub(crate) fn replication_port(&self, node: usize) -> Option<(u32, Arc<Leader>)> {
        let node = &self.nodes[node];
        let ports = node.ports.as_ref()?;
        Some((node.generation?, Arc::clone(&ports.leader)))
    }

    /// Return the right wall-clock time at `now`, since the epoch.
    fn right(&self, now: Duration) -> Duration {
        START + now
    }

    /// Return the wall-clock time that the server `node` reads at `now`,
    /// since the epoch.
    pub(crate) fn wall(&mut self, node: usize, now: Duration) -> Duration {
        let off = self.nodes[node].clock_off;
        let by = Duration::from_millis(off.unsigned_abs());
        let right = self.right(now);
        let wall = if off < 0 { right - by } else { right + by };
        self.latest = self.latest.max(wall);
        wall
    }

    /// Count an event of the kind `what`.
    fn count(&mut self, what: &str) {
        *self.events.entry(what.to_owned()).or_default() += 1;
    }
}

/// What a run of a pair gives.
#[derive(Clone, Debug, Default)]
pub struct PairReport {
    /// Each break of a rule, as text: an acknowledged commit that is lost, a
    /// store that is no prefix of the leader or that does not hold what its
    /// transactions wrote, two stores that differ at the end of a round, a
    /// client that reads an older state than one that a client saw, and a
    /// finding of `zoe verify`.
    pub faults: Vec<String>,
    /// How often each kind of event came: the steps of the plan, the stage
    /// of a server at its stop, the packs, and the new copies.
    pub events: BTreeMap<String, usize>,
    /// The commits that a client saw acknowledged.
    pub acknowledged: usize,
    /// The states of a store that the run checked.
    pub checked: usize,
    /// The events of the run, in order, as `Report::trace` gives them.
    pub trace: Vec<String>,
    /// The simulated time of the run.
    pub elapsed: Duration,
}

/// A run of a pair with a seed.
#[derive(Clone, Copy, Debug)]
pub struct Pair {
    seed: u64,
}

impl Pair {
    /// Return the run of `seed`. The seed decides each event of it.
    pub fn new(seed: u64) -> Self {
        Self { seed }
    }

    /// Run the pair. The call panics when the run does not end, with the
    /// state of both servers.
    pub fn run(self) -> PairReport {
        Driver::new(self.seed).run()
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

/// A stop that waits for its moment.
struct Armed {
    node: usize,
    power: bool,
    at: Moment,
    down: Duration,
}

/// The driver of a run.
struct Driver {
    seed: u64,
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
    /// The last known stage of each server.
    stages: [Option<Stage>; NODES],
    /// The clients so far.
    clients: usize,
    steps: u64,
    snapshots: Vec<Snapshot>,
    /// The transactions of the leader at the end of the last round.
    history: History,
    faults: Vec<String>,
}

impl Driver {
    fn new(seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        // The network, the schedule and the plan have numbers of their own.
        let network = rng.next_u64();
        let settings = Arc::new(Settings::new(seed, &mut rng));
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
            state.trace(format!("the settings are {settings:?}"));
        }
        Self {
            seed,
            executor: Executor::new(&shared, yields, Turns::OneWriter),
            shared,
            settings,
            rng,
            disks: (0..NODES).map(|_| Disk::new(MemVfs::new())).collect(),
            plan: VecDeque::new(),
            armed: Vec::new(),
            before: 0,
            stages: [None; NODES],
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
        for round in 0..ROUNDS {
            self.before = self.shared.lock().pair.seen.acked.len();
            self.plan = plan::round(self.seed, round, WRITERS * TRANSACTIONS, &mut self.rng);
            self.start_clients();
            while self.shared.lock().pair.running > 0 {
                self.drive();
            }
            self.calm();
            self.settle();
            self.compare(round);
        }
        self.finish()
    }

    /// Put the root and some old records into the store of the first server.
    fn fill(&self) {
        let disk = self.disks[FIRST].files.clone();
        let identity = Identity::from_bytes([FIRST as u8 + 1; 16]);
        let (clock, options) = (StillClock(START), self.settings.options());
        let store =
            zoe_core::testing::with_identity(identity, || Store::open_full(disk, clock, options));
        let store = store.expect("a new store opens");
        let old = OLD_OID..OLD_OID + OLD;
        let named = (1..=OIDS + 4)
            .chain(old.clone())
            .chain(OWN..OWN + MOST_TRIES);
        let mut writes = vec![(0, client::root(named))];
        writes.extend(old.map(|oid| (oid, client::mapping(&[oid as u8; OLD_SIZE]))));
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
        state.pair.processes.push(node);
        let generation = u32::try_from(state.pair.processes.len()).expect("few processes");
        state.live.insert(generation);
        let server = &mut state.pair.nodes[node];
        server.generation = Some(generation);
        server.role = Role::Starts;
        state.trace(format!("{} starts", name(node)));
        drop(state);
        let process = Process {
            shared: Arc::clone(&self.shared),
            node,
            generation,
            vfs: self.disks[node].vfs(),
            settings: Arc::clone(&self.settings),
        };
        let work = Box::new(move || process.run());
        world::spawn_thread(&self.shared, generation, None, None, work);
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
        let server = &mut state.pair.nodes[node];
        let leads = server.role == Role::Leads;
        server.store = Weak::new();
        let ports = server.ports.take();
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
        self.executor.end(generation, Box::new(ports));
        self.disks[node] = Disk::new(image);
        self.read(node, leads, "after a stop");
    }

    /// Start the clients of a round.
    fn start_clients(&mut self) {
        {
            let mut state = self.shared.lock();
            state.pair.writing = WRITERS;
            // A lost frame breaks its connection.
            state.faults.loss = if self.rng.chance(0.5) { 0.002 } else { 0.0 };
        }
        for _ in 0..WRITERS {
            let writer = Writer {
                actor: self.actor(),
                transactions: TRANSACTIONS,
            };
            self.spawn(writer.actor.id, Box::pin(writer.run()));
        }
        let consumer = Consumer {
            actor: self.actor(),
        };
        self.spawn(consumer.actor.id, Box::pin(consumer.run()));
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

    /// Perform the steps of the plan that are due, and the stops whose
    /// moment came.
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
            let due = self.armed.iter_mut().position(|armed| {
                let counts = armed.at.stage.is_none_or(|at| Some(at) == stage);
                if armed.node != node || !counts {
                    return false;
                }
                let due = armed.at.steps == 0;
                armed.at.steps = armed.at.steps.saturating_sub(1);
                due
            });
            if let Some(due) = due {
                let armed = self.armed.remove(due);
                self.stop(armed.node, armed.power, Some(armed.down));
            }
        }
    }

    /// Perform `step`.
    fn perform(&mut self, step: Step) {
        let mut state = self.shared.lock();
        state.trace(format!("step {step:?}"));
        match step {
            Step::Stop {
                node,
                power,
                at,
                down,
            } => self.armed.push(Armed {
                node,
                power,
                at,
                down,
            }),
            Step::Cut { length, silent } => {
                net::cut(&mut state, LINK, length, silent);
                state
                    .pair
                    .count(if silent { "a silent cut" } else { "a cut" });
            }
            Step::SlowLink { delay } => {
                state.pair.link_delay = Some(delay);
                state.pair.count("a slow link");
            }
            Step::SlowDisk { node, sync } => {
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
        }
    }

    /// End what disturbs the pair. A server that is down still starts at its
    /// time.
    fn calm(&mut self) {
        self.plan.clear();
        self.armed.clear();
        let mut state = self.shared.lock();
        state.trace("the round is over: nothing disturbs the pair");
        state.partitions.remove(&LINK);
        state.faults.loss = 0.0;
        state.pair.link_delay = None;
        for node in &mut state.pair.nodes {
            node.clock_off = 0;
            node.sync = SYNC;
        }
    }

    /// Run until the pair is even. A pack that stopped before its end runs
    /// again.
    fn settle(&mut self) {
        let start = self.shared.now();
        let quiet = start + self.rng.between(Duration::ZERO, QUIET);
        let mut since = None;
        loop {
            self.drive();
            let (now, packs) = {
                let state = self.shared.lock();
                (
                    state.now,
                    state.pair.cut_pack && state.pair.packers.is_empty(),
                )
            };
            if packs {
                self.pack(None);
            }
            match self.even() {
                Ok(()) => {
                    let since = *since.get_or_insert(now);
                    if now >= quiet && now - since >= EVEN {
                        return;
                    }
                }
                Err(reason) => {
                    since = None;
                    if now - start > SETTLE {
                        self.fail(&format!("the pair does not get even: {reason}"));
                    }
                }
            }
        }
    }

    /// Tell if the pair is even, or why it is not.
    fn even(&mut self) -> Result<(), String> {
        let mut last = Vec::new();
        for node in 0..NODES {
            let stage = self.stage(node);
            let state = self.shared.lock();
            let server = &state.pair.nodes[node];
            let generation = server.generation;
            let generation = generation.ok_or_else(|| format!("{} is down", name(node)))?;
            let wanted = match server.role {
                Role::Leads => Stage::Leads,
                Role::Starts | Role::Follows => Stage::Live,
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
            let watermark = store.pack_watermark().map_err(|error| error.to_string())?;
            last.push((store.last_transaction(), watermark));
        }
        if self.shared.lock().pair.running > 0 {
            return Err("a client runs".to_owned());
        }
        if last[FIRST] == last[SECOND] {
            Ok(())
        } else {
            Err(format!("the last tids and the watermarks are {last:x?}"))
        }
    }

    /// Return the stage of the server `node`, or `None` while it is down or
    /// opens its store. While a thread can hold a mutex of the store, the
    /// stage is the last known one.
    fn stage(&mut self, node: usize) -> Option<Stage> {
        let state = self.shared.lock();
        let server = &state.pair.nodes[node];
        let generation = server.generation?;
        let role = server.role;
        if role == Role::Starts {
            return None;
        }
        let packs = state.threads.values().any(|thread| {
            // A finite wait in the core is the pause of a pack. A vote that
            // waits for a lock belongs to another client.
            let pauses = matches!(
                thread.wait,
                Wait::Parked { waiter, deadline }
                    if waiter != thread.own && deadline != Duration::MAX
            );
            let packer = match role {
                Role::Leads => thread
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
            let stage = match (role, standby) {
                _ if packs => Stage::Packs,
                (Role::Leads, _) => Stage::Leads,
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

    /// Read what the disk of the server `node` holds, for the checks at the
    /// end of the run.
    fn read(&mut self, node: usize, leads: bool, when: &str) {
        let (store, _) = self.open(node, &self.disks[node].files);
        let (at, acked) = {
            let state = self.shared.lock();
            (state.now.as_millis(), state.pair.seen.newest)
        };
        let name = format!("{} at {at} ms, {when}", name(node));
        match Snapshot::read(name.clone(), &store, if leads { acked } else { 0 }) {
            Ok(snapshot) => self.snapshots.push(snapshot),
            Err(error) => self
                .faults
                .push(format!("{name}: the store does not read: {error}")),
        }
    }

    /// Compare the two stores at the end of the round `round`.
    fn compare(&mut self, round: usize) {
        let newest = self.shared.lock().pair.seen.newest;
        let mut stores = Vec::new();
        for node in 0..NODES {
            let image = self.disks[node].image(false, &mut self.rng);
            let (store, files) = self.open(node, &image);
            let name = format!("{} at the end of the round {round}", name(node));
            // Both stores hold each acknowledged commit now.
            match Snapshot::read(name.clone(), &store, newest) {
                Ok(snapshot) => {
                    if node == FIRST {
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
        match oracle::compare(&stores[FIRST], &stores[SECOND]) {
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
        }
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
        for node in 0..NODES {
            let state = self.shared.lock();
            let server = &state.pair.nodes[node];
            let (generation, role) = (server.generation, server.role);
            let store = server.store.clone();
            drop(state);
            let stage = self.stages[node];
            text += &format!("{} {role:?} in the stage {stage:?}", name(node));
            match generation {
                None => text += ", down",
                Some(generation) if self.executor.is_free(generation) => {
                    if let Some(store) = store.upgrade() {
                        let (last, standby) = (store.last_transaction(), store.standby());
                        let watermark = store.pack_watermark();
                        text += &format!(
                            ", last tid {last:x?}, standby {standby:?}, packed {watermark:x?}"
                        );
                    }
                }
                Some(_) => text += ", its store syncs or folds",
            }
            text += "\n";
        }
        let running = self.shared.lock().pair.running;
        panic!("{text}{running} clients run\n{}", self.executor.tail());
    }
}
