//! Two servers with an election: their stores and the Lease in memory, and
//! no socket. Each server has its own clock and its own way to the Lease, and
//! the test cuts the connections between the servers.
//!
//! - **The API server is gone** and the standby confirms: the pair goes on.
//! - **A leader with neither** its standby nor the Lease publishes nothing
//!   and closes its clients. Its standby takes the lead. The old leader
//!   follows it, also when its process ended meanwhile.
//! - **An idle leader on a dead connection** goes on with the Lease, and
//!   closes its clients without it.
//! - **A paused leader** acknowledges nothing after the promotion of the
//!   other one.
//! - **A leader that is alone** goes on without the API server, and the
//!   standby that the Lease does not name never leads.
//! - **An empty server** waits for its peer, and a server with data does not.
//! - **Two empty servers** come to one leader.
//!
//! Each step checks that no two servers serve clients in the same term, and
//! that no leader has the row `solo` while the Lease names its standby.

use std::io::ErrorKind;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;

use zoe_core::ZoeError;

use super::*;
use crate::election::testing::{Shared, Way};
use crate::election::{LEASE_DURATION, Record};

/// The names of the two servers in the Lease.
const NAMES: [&str; 2] = ["zoe-0", "zoe-1"];

/// The step of the clocks. It is near the real time, so that no slow thread
/// makes a peer silent.
const TICK: Duration = Duration::from_millis(20);

/// The longest wait for a state, on the clocks of the servers.
const LONG: Duration = Duration::from_secs(120);

const TIMEOUT: Duration = Duration::from_secs(5);

/// The connections between the two servers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    Up,
    /// The connections stay. A new one gets no answer.
    Silent,
    /// The connections stay, and give nothing more, as behind a proxy that
    /// lost one side. No new one comes.
    Dead,
    /// Each connection ends, and no new one comes.
    Down,
}

/// What a server does with its store.
#[derive(Default)]
struct Seen {
    /// What it shows. `None` before the first role.
    shown: Mutex<Option<Shown>>,
    /// The storage of a server that leads, and the gate of its clients.
    leads: Mutex<Option<(Weak<NamedStorage>, watch::Receiver<bool>)>>,
    /// True while the ports of the clients exist.
    serves: AtomicBool,
}

/// The clients of a leader.
struct Clients(Arc<Seen>);

impl Serving for Clients {
    fn stop(self: Box<Self>) {
        self.0.serves.store(false, SeqCst);
    }

    fn close(self: Box<Self>) {
        self.0.serves.store(false, SeqCst);
    }
}

/// The store of a server.
struct Machine {
    vfs: MemVfs,
    seen: Arc<Seen>,
}

impl Machine {
    fn tried<T>(result: zoe_core::Result<T>) -> Result<T, String> {
        result.map_err(|error| error.to_string())
    }

    fn store(&self) -> Result<Store, String> {
        let options = Memory::options();
        Self::tried(Store::open_full(self.vfs.clone(), SystemClock, options))
    }
}

impl Stores for Machine {
    fn standing(&self, _: usize) -> Result<Option<Standing>, String> {
        match Store::standing_in(self.vfs.clone(), &Memory::options()) {
            Ok(standing) => Ok(Some(standing)),
            Err(ZoeError::Io(error)) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }

    fn cut(&self, _: usize, after: Tid, terms: &[Term]) -> Result<(), String> {
        let options = Memory::options();
        Self::tried(Store::cut_in(self.vfs.clone(), &options, after, terms))
    }

    fn open(&self, _: usize, how: Opens) -> Result<Opened, String> {
        let store = match how {
            Opens::Kept => self.store()?,
            Opens::Copies => {
                let store = self.store()?;
                if store.standby().is_none() {
                    let (identity, terms) = (store.identity(), store.terms());
                    Self::tried(store.set_standby(Row::Copying, identity, &terms))?;
                }
                drop(store);
                let (vfs, options) = (self.vfs.clone(), Memory::options());
                Self::tried(Store::renew_standby_in(vfs, SystemClock, options))?
            }
            Opens::Leads { term } => {
                let store = self.store()?;
                if store.terms().last().is_none_or(|last| last.term < term) {
                    Self::tried(store.promote(term))?;
                }
                store
            }
        };
        let store = Arc::new(store);
        let storage = NamedStorage::new("1", Path::new("store"), store, Queues::DEFAULT);
        Ok(Opened::new(storage, None))
    }

    fn shows(&self, _: usize, shown: Shown) {
        *self.seen.shown.lock().unwrap() = Some(shown);
    }
}

impl Host for Machine {
    fn serve(
        &self,
        storages: &[Arc<NamedStorage>],
        gate: watch::Receiver<bool>,
    ) -> Result<Box<dyn Serving>, String> {
        *self.seen.leads.lock().unwrap() = Some((Arc::downgrade(&storages[0]), gate));
        self.seen.serves.store(true, SeqCst);
        Ok(Box::new(Clients(Arc::clone(&self.seen))))
    }
}

/// One server of the pair.
struct Side {
    vfs: MemVfs,
    seen: Arc<Seen>,
    promotions: Promotions,
    stop: watch::Sender<bool>,
    task: JoinHandle<Vec<Arc<NamedStorage>>>,
}

/// The two places of a pair: what stays when no server runs there.
struct World {
    lease: Arc<Shared>,
    link: watch::Sender<Link>,
    clocks: [Clock; 2],
    ways: [Arc<Way>; 2],
    ports: [Arc<Port>; 2],
    /// The server whose clock stands still.
    paused: Mutex<Option<usize>>,
    sides: [Option<Side>; 2],
}

impl World {
    fn new() -> Self {
        let lease = Arc::new(Shared::default());
        Self {
            link: watch::Sender::new(Link::Up),
            clocks: [Clock::new(), Clock::new()],
            ways: [Way::new(&lease), Way::new(&lease)],
            ports: [port(), port()],
            paused: Mutex::new(None),
            sides: [None, None],
            lease,
        }
    }

    /// Return the world with the leader `0` and its standby `1` in sync.
    async fn in_sync() -> Self {
        let mut world = Self::new();
        let (leader, standby) = pair();
        world.start(0, leader);
        world.start(1, standby);
        world
            .until("a standby in sync", |w| w.record() == ("zoe-0", 1, "zoe-1"))
            .await;
        world.until("clients", |w| w.serves(0)).await;
        world
    }

    /// Start the server `n` with the store in `vfs`.
    fn start(&mut self, n: usize, vfs: MemVfs) {
        let other = 1 - n;
        let dial = {
            let (link, clock) = (self.link.clone(), self.clocks[other].clone());
            let port = Arc::clone(&self.ports[other]);
            move || {
                let mut link = link.subscribe();
                if *link.borrow() != Link::Up {
                    let none: BoxFuture<_> = Box::pin(async { Err("no route".to_owned()) });
                    return none;
                }
                let (near, mut inner) = tokio::io::duplex(1 << 16);
                let (mut outer, far) = tokio::io::duplex(1 << 16);
                let (_, stopping) = Stopping::new();
                let newcomers = Arc::new(Newcomers::default());
                let serving = serve(
                    far,
                    "the peer".to_owned(),
                    Security::Plain,
                    Arc::clone(&port),
                    newcomers.accept(clock.now(), stopping.clone()),
                    stopping,
                    Arc::new(clock.clone()),
                );
                tokio::spawn(serving);
                tokio::spawn(async move {
                    let ends = |link: &Link| matches!(link, Link::Dead | Link::Down);
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut inner, &mut outer) => return,
                        _ = link.wait_for(ends) => {}
                    }
                    // Both servers keep a dead connection.
                    let _ = link.wait_for(|link| *link == Link::Down).await;
                });
                let near: Box<dyn Stream> = Box::new(near);
                let connected: BoxFuture<_> = Box::pin(async { Ok(near) });
                connected
            }
        };
        let settings = Settings {
            names: vec!["1".to_owned()],
            peer: format!("{}.zoe:8103", NAMES[other]),
            timeout: TIMEOUT,
            drain: TIMEOUT,
        };
        let seen = Arc::new(Seen::default());
        let machine = Machine {
            vfs: vfs.clone(),
            seen: Arc::clone(&seen),
        };
        let (stop, stopping) = Stopping::new();
        let (mut role, promotions) = Role::new(
            settings,
            Arc::new(dial),
            Arc::new(machine),
            Arc::clone(&self.ports[n]),
            Arc::new(self.clocks[n].clone()),
            stopping,
        );
        role.elects(self.ways[n].elects(NAMES[n], NAMES[other]));
        self.sides[n] = Some(Side {
            vfs,
            seen,
            promotions,
            stop,
            task: tokio::spawn(role.run()),
        });
    }

    fn side(&self, n: usize) -> &Side {
        self.sides[n].as_ref().unwrap()
    }

    /// Return the leader, the term and the standby in sync of the Lease.
    /// Each is empty without a Lease.
    fn record(&self) -> (&'static str, u64, &'static str) {
        let known = |name: &str| NAMES.into_iter().find(|n| *n == name).unwrap_or("");
        let Some(record) = self.lease.record() else {
            return ("", 0, "");
        };
        let Record {
            leader,
            term,
            in_sync,
        } = record;
        let in_sync = in_sync.map_or("", |name| known(&name));
        (known(&leader), term, in_sync)
    }

    fn says(&self, n: usize) -> &'static str {
        code(&self.ports[n])
    }

    /// Tell if the server `n` takes clients.
    fn serves(&self, n: usize) -> bool {
        let Some(side) = &self.sides[n] else {
            return false;
        };
        let leads = side.seen.leads.lock().unwrap();
        side.seen.serves.load(SeqCst) && leads.as_ref().is_some_and(|(_, gate)| *gate.borrow())
    }

    /// Run `read` on the store of the server `n` when it leads.
    fn led<T>(&self, n: usize, read: impl FnOnce(&Store) -> T) -> Option<T> {
        let leads = self.side(n).seen.leads.lock().unwrap();
        let storage = leads.as_ref()?.0.upgrade()?;
        Some(read(storage.store()))
    }

    /// Commit an object on the leader `n`. Return its tid.
    fn commit(&self, n: usize) -> Tid {
        let commits = |store: &Store| commit(store, new_oid(store), Tid::ZERO, b"data");
        self.led(n, commits).expect("the server leads")
    }

    /// Tell if a client of the leader `n` can see the transaction `tid`.
    fn shows(&self, n: usize, tid: Tid) -> bool {
        self.led(n, |store| store.last_transaction() >= tid) == Some(true)
    }

    /// Let the server `n` lose the API server, or find it again.
    fn cut_lease(&self, n: usize, cut: bool) {
        self.ways[n].cut.store(cut, SeqCst);
    }

    fn links(&self, link: Link) {
        self.link.send_replace(link);
    }

    /// Let the time of the servers that run go one step.
    async fn tick(&self) {
        if self.serves(0) && self.serves(1) {
            let term = |store: &Store| last_term(&store.terms());
            assert_ne!(self.led(0, term), self.led(1, term), "two leaders");
        }
        for n in [0, 1] {
            // The record can change beside the read of the row.
            let record = self.record();
            let row = self.sides[n].is_some() && self.led(n, Store::solo).flatten().is_some();
            let named = !record.2.is_empty() && self.record() == record;
            assert!(!(row && named), "{n} has the row solo beside {record:?}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        let paused = *self.paused.lock().unwrap();
        for (n, clock) in self.clocks.iter().enumerate() {
            if paused != Some(n) {
                clock.advance(TICK);
            }
        }
    }

    /// Wait until `done`. Fail after [`LONG`].
    async fn until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        let mut time = Duration::ZERO;
        while !done(self) {
            let states = [0, 1].map(|n| self.says(n));
            assert!(time < LONG, "not {what}: {states:?}, {:?}", self.record());
            self.tick().await;
            time += TICK;
        }
    }

    /// Let `time` go by, and check `holds` after each step.
    async fn during(&self, time: Duration, what: &str, holds: impl Fn(&Self) -> bool) {
        let mut now = Duration::ZERO;
        while now < time {
            let states = [0, 1].map(|n| self.says(n));
            assert!(holds(self), "not {what}: {states:?}, {:?}", self.record());
            self.tick().await;
            now += TICK;
        }
    }

    /// Stop the server `n`, and return its store once it is closed.
    async fn stops(&mut self, n: usize) -> MemVfs {
        let side = self.sides[n].take().unwrap();
        side.stop.send(true).unwrap();
        self.until("the end", |_| side.task.is_finished()).await;
        let mut storages = side.task.await.unwrap();
        let storage = storages.pop().expect("the store was open");
        let store = Arc::clone(storage.store());
        drop(storage);
        // A stream can hold the store for a moment. A store in memory has no
        // lock against a second open.
        self.until("a closed store", |_| Arc::strong_count(&store) == 1)
            .await;
        side.vfs
    }

    /// Stop each server, the standby first. Check that the two stores end at
    /// the same transaction, and return the numbers of their terms.
    async fn ends(mut self) -> Vec<u64> {
        let order = if self.says(0) == LEADS {
            [1, 0]
        } else {
            [0, 1]
        };
        let mut last = Vec::new();
        for n in order {
            let machine = Machine {
                vfs: self.stops(n).await,
                seen: Arc::default(),
            };
            let store = machine.store().unwrap();
            let terms = store.terms().iter().map(|term| term.term).collect();
            last.push((store.last_committed(), terms));
        }
        assert_eq!(last[0], last[1]);
        let (_, terms): (Tid, Vec<u64>) = last.remove(0);
        terms
    }
}

#[tokio::test]
async fn a_pair_goes_on_without_the_api_server() {
    let world = World::in_sync().await;
    let tid = world.commit(0);
    world.until("a commit", |w| w.shows(0, tid)).await;
    world
        .until("a standby that can lead", |w| {
            w.side(1).promotions.can_take_over()
        })
        .await;
    assert!(!world.side(0).promotions.can_take_over());
    let refused = world.side(1).promotions.promote(true).await.unwrap_err();
    assert_eq!(refused.code, "election");

    // The Lease ends, and the standby still hears its leader.
    world.cut_lease(0, true);
    let record = world.record();
    world
        .during(3 * LEASE_DURATION, "a leader that serves", |w| {
            w.serves(0) && w.says(1) == STANDBY && w.record() == record
        })
        .await;
    let tid = world.commit(0);
    world.until("a commit", |w| w.shows(0, tid)).await;
    assert_eq!(world.led(0, Store::solo), Some(None));

    // The standby cannot know what the Lease says now.
    world.cut_lease(1, true);
    world
        .until("a standby that knows no Lease", |w| {
            !w.side(1).promotions.can_take_over()
        })
        .await;
    world.cut_lease(0, false);
    world.cut_lease(1, false);
    world
        .until("a standby that can lead", |w| {
            w.side(1).promotions.can_take_over()
        })
        .await;
    assert_eq!(world.ends().await, [1]);
}

#[tokio::test]
async fn a_leader_with_neither_closes_its_clients_and_its_standby_leads() {
    let world = World::in_sync().await;
    let first = world.commit(0);
    world.until("a commit", |w| w.shows(0, first)).await;
    world.cut_lease(0, true);
    world.links(Link::Down);
    let lost = world.commit(0);
    assert!(world.serves(0));
    // It serves its clients for the whole timeout, and publishes nothing.
    world
        .during(TIMEOUT - Duration::from_secs(1), "a leader", |w| {
            w.serves(0) && !w.shows(0, lost)
        })
        .await;
    let closed = |w: &World| !w.serves(0) && !w.shows(0, lost);
    world.until("no clients", closed).await;
    let shown = world.side(0).seen.shown.lock().unwrap().clone();
    assert!(matches!(shown, Some(Shown::Closed(_))), "{shown:?}");
    world
        .until("a new leader", |w| w.serves(1) && !w.shows(0, lost))
        .await;
    assert_eq!(world.record(), ("zoe-1", 2, ""));
    let second = world.commit(1);
    world.until("a commit", |w| w.shows(1, second)).await;
    world
        .during(2 * LEASE_DURATION, "one leader", |w| {
            closed(w) && w.serves(1) && w.record() == ("zoe-1", 2, "")
        })
        .await;

    // The old leader reaches its peer again, and not the API server yet. It
    // follows, and its lost commit goes.
    world.links(Link::Up);
    world
        .until("the old leader in sync", |w| {
            !w.serves(0) && w.record() == ("zoe-1", 2, "zoe-0")
        })
        .await;
    assert_eq!(world.says(0), STANDBY);
    assert!(!world.side(0).promotions.can_take_over());
    world.cut_lease(0, false);
    world
        .until("a standby that can lead", |w| {
            w.side(0).promotions.can_take_over()
        })
        .await;
    assert_eq!(world.ends().await, [1, 2]);
}

#[tokio::test]
async fn a_leader_that_ended_with_neither_follows_when_it_starts_again() {
    let mut world = World::in_sync().await;
    let first = world.commit(0);
    world.until("a commit", |w| w.shows(0, first)).await;
    world.cut_lease(0, true);
    world.links(Link::Down);
    let lost = world.commit(0);
    world.until("no clients", |w| !w.serves(0)).await;
    world.until("a new leader", |w| w.serves(1)).await;
    // The standby led while the commit waited. No client saw the commit, so
    // no row says it.
    world
        .during(TIMEOUT, "no row solo", |w| {
            !w.shows(0, lost) && w.led(0, Store::solo) == Some(None)
        })
        .await;
    let second = world.commit(1);
    world.until("a commit", |w| w.shows(1, second)).await;

    // The old leader is killed. Its disk holds the lost commit.
    let disk = world.side(0).vfs.durable_copy();
    world.stops(0).await;
    let machine = Machine {
        vfs: disk.clone(),
        seen: Arc::default(),
    };
    let standing = machine.standing(0).unwrap().unwrap();
    assert_eq!((standing.last, standing.solo), (lost, None));

    // It starts again, and follows without a person.
    world.ports[0] = port();
    world.cut_lease(0, false);
    world.links(Link::Up);
    world.start(0, disk);
    world
        .until("the old leader in sync", |w| {
            w.record() == ("zoe-1", 2, "zoe-0")
        })
        .await;
    assert_eq!(world.says(0), STANDBY);
    assert_eq!(world.ends().await, [1, 2]);
}

#[tokio::test]
async fn an_idle_leader_on_a_dead_connection_closes_its_clients_without_the_lease() {
    let world = World::in_sync().await;
    let first = world.commit(0);
    world.until("a commit", |w| w.shows(0, first)).await;
    // No commit waits from here on. With the Lease, nobody can lead.
    world.links(Link::Dead);
    world
        .during(2 * TIMEOUT, "a leader that serves", |w| {
            w.serves(0) && w.record() == ("zoe-0", 1, "zoe-1")
        })
        .await;
    world.cut_lease(0, true);
    world.until("no clients", |w| !w.serves(0)).await;
    world.until("a new leader", |w| w.serves(1)).await;
    assert_eq!(world.record(), ("zoe-1", 2, ""));
    let second = world.commit(1);
    world.until("a commit", |w| w.shows(1, second)).await;

    // The dead connection stays. The old leader finds its peer on a new one.
    world.links(Link::Up);
    world
        .until("the old leader in sync", |w| {
            w.record() == ("zoe-1", 2, "zoe-0")
        })
        .await;
    assert_eq!(world.says(0), STANDBY);
    assert_eq!(world.ends().await, [1, 2]);
}

#[tokio::test]
async fn a_leader_opens_again_when_its_standby_is_back() {
    let world = World::in_sync().await;
    // The standby loses the API server too, so it does not take the lead.
    world.cut_lease(0, true);
    world.cut_lease(1, true);
    world.links(Link::Down);
    let tid = world.commit(0);
    world
        .until("no clients", |w| !w.serves(0) && !w.shows(0, tid))
        .await;
    world.links(Link::Up);
    world.until("clients", |w| w.serves(0)).await;
    world.until("the commit", |w| w.shows(0, tid)).await;
    assert_eq!(world.record(), ("zoe-0", 1, "zoe-1"));
    world.cut_lease(0, false);
    world.cut_lease(1, false);
    let tid = world.commit(0);
    world.until("a commit", |w| w.shows(0, tid)).await;
    assert_eq!(world.ends().await, [1]);
}

#[tokio::test]
async fn a_paused_leader_acknowledges_nothing_after_a_promotion() {
    // The clock of the leader is right when it wakes, or a day ahead.
    for ahead in [Duration::ZERO, Duration::from_secs(86_400)] {
        let world = World::in_sync().await;
        *world.paused.lock().unwrap() = Some(0);
        world.links(Link::Silent);
        world.until("a new leader", |w| w.serves(1)).await;
        assert_eq!(world.record(), ("zoe-1", 2, ""));
        assert!(world.serves(0), "the old leader knows nothing");
        let second = world.commit(1);
        world.until("a commit", |w| w.shows(1, second)).await;

        world.clocks[0].advance(ahead);
        *world.paused.lock().unwrap() = None;
        world.links(Link::Up);
        let lost = world.commit(0);
        world
            .until("the old leader in sync", |w| {
                assert!(!w.shows(0, lost), "a commit that the new leader lacks");
                w.record() == ("zoe-1", 2, "zoe-0")
            })
            .await;
        assert!(!world.serves(0));
        assert_eq!(world.ends().await, [1, 2]);
    }
}

#[tokio::test]
async fn a_leader_that_is_alone_goes_on_without_the_api_server() {
    let world = World::in_sync().await;
    world.links(Link::Down);
    let first = world.commit(0);
    // The record in the Lease comes before the commit goes out.
    world
        .until("a leader that is alone", |w| {
            let alone = w.shows(0, first);
            assert!(!alone || w.record() == ("zoe-0", 1, ""));
            alone
        })
        .await;
    world.cut_lease(0, true);
    world
        .during(3 * LEASE_DURATION, "one leader", |w| {
            w.serves(0) && w.says(1) != LEADS && w.record() == ("zoe-0", 1, "")
        })
        .await;
    assert!(!world.side(1).promotions.can_take_over());
    let second = world.commit(0);
    world.until("a commit", |w| w.shows(0, second)).await;

    world.cut_lease(0, false);
    world.links(Link::Up);
    world
        .until("a standby in sync", |w| w.record() == ("zoe-0", 1, "zoe-1"))
        .await;
    world
        .until("no row solo", |w| w.led(0, Store::solo) == Some(None))
        .await;
    assert_eq!(world.ends().await, [1]);
}

#[tokio::test]
async fn an_empty_server_waits_and_a_server_with_data_leads() {
    let mut world = World::new();
    world.links(Link::Down);
    world.start(1, MemVfs::new());
    world
        .during(2 * LEASE_DURATION, "a server that waits", |w| {
            w.says(1) != LEADS && w.record() == ("", 0, "")
        })
        .await;
    world.start(0, single());
    world.until("a leader", |w| w.serves(0)).await;
    assert_eq!(world.record(), ("zoe-0", 1, ""));
    let tid = world.commit(0);
    world.until("a commit", |w| w.shows(0, tid)).await;
    world.links(Link::Up);
    world
        .until("a standby in sync", |w| w.record() == ("zoe-0", 1, "zoe-1"))
        .await;
    assert_eq!(world.ends().await, [1]);
}

#[tokio::test]
async fn two_empty_servers_come_to_one_leader() {
    let mut world = World::new();
    world.start(0, MemVfs::new());
    world.start(1, MemVfs::new());
    world
        .until(
            "one leader and its standby",
            |w| matches!(w.record(), (_, 1, in_sync) if !in_sync.is_empty()),
        )
        .await;
    let leader = usize::from(world.record().0 == NAMES[1]);
    let tid = world.commit(leader);
    world.until("a commit", |w| w.shows(leader, tid)).await;
    assert_eq!(world.ends().await, [1]);
}

#[tokio::test]
async fn a_standby_leads_after_a_leader_that_stops() {
    let mut world = World::in_sync().await;
    let tid = world.commit(0);
    world.until("a commit", |w| w.shows(0, tid)).await;
    let old = world.stops(0).await;
    // Nothing answers in the place of the old leader.
    world.links(Link::Down);
    world.until("a new leader", |w| w.serves(1)).await;
    assert!(world.shows(1, tid));
    assert_eq!(world.record(), ("zoe-1", 2, ""));

    world.ports[0] = port();
    world.links(Link::Up);
    world.start(0, old);
    world
        .until("the old leader in sync", |w| {
            w.record() == ("zoe-1", 2, "zoe-0")
        })
        .await;
    assert_eq!(world.ends().await, [1, 2]);
}
