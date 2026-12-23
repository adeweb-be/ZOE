//! The leader of a pair (ADR 0075, sections 3 and 4): it publishes a commit
//! only after its standby confirmed it, and goes on alone when the standby
//! is gone.
//!
//! `Confirmations` holds the waits of one storage. The connection of the
//! standby (`Standby`) tells it which message ends a commit, a block of a
//! sequence or a state, and which message the standby confirmed. A
//! confirmation goes to the store first (`Store::confirm`), then to the hub,
//! which publishes the commits up to it. No thread waits for a confirmation:
//! the hub keeps the commits that wait, and `Confirmations` keeps the
//! replies of the sequences.
//!
//! **In sync.** The standby is in sync when it holds a whole state and each
//! commit that this server published. A standby that copies or catches up
//! is not in sync. A connection that comes back within the timeout changes
//! nothing.
//!
//! **Solo.** `Leading` holds the state of the whole server, because a server
//! leads all its storages or none: one standby takes over all of them, so
//! one store without its standby puts all of them alone. Each store has its
//! own row `solo`. The steps are in this order:
//!
//! 1. `write_solo`: each store holds the row `solo`, with a sync.
//! 2. `go_alone`: the waiting commits go out, and each later one at once.
//! 3. `wait_for_standby`: the later commits wait again. The row stays.
//! 4. `remove_solo`: the standby holds each commit that a client saw, so
//!    the row goes.
//!
//! On a host, `drive` takes these steps by itself. With an election, the
//! rules of the Lease give each step (`role::elected`): the Lease says that
//! no standby is in sync before step 1, and names the standby only after
//! step 4. A crash between two steps leaves the row `solo` in each store
//! whose commits the standby can lack.
//!
//! **A silent standby.** The standby confirms each `beat` too, so an idle
//! leader knows that its standby still follows (`silent`). Only the rules of
//! the Lease use it. `drive` goes alone only when something waits.
//!
//! **The start.** The server opens its ports for the clients when the
//! standby is in sync or the server is alone (`opened`), so after the
//! timeout at the latest. A store that holds the row `solo` is alone at
//! once, and the other stores of the server too.
//!
//! **The lead goes to the standby** (section 6). The standby asks for the
//! lead on the connection of each storage. The role of the server first ends
//! the work of its clients. Then `give_away` checks that the standby holds
//! each commit and that each pack ended, and writes the row `standby` into
//! each store, in one piece of work on the thread of the steps. So no step
//! puts the server alone between the check and the row. After the row, no
//! step can: a standby takes no row `solo`. The answer (`Word`) goes to the
//! standby after that.
//!
//! The code reaches its tasks, its threads and the time only through
//! `Runtime`.

use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use tokio::sync::{Notify, watch};
use zoe_core::{OpenPack, Standby as Row, Store, Tid, ZoeError};

use crate::protocol::invalidation::Invalidations;
use crate::protocol::metrics::Metrics;
use crate::protocol::sending::Room;
use crate::protocol::{NamedStorage, Pool, Stopping};
use crate::runtime::Runtime;

/// The time between two looks at the standby.
const LOOK: Duration = Duration::from_millis(100);

/// The time that a standby has to confirm what the leader had published at a
/// look, before the leader waits for it again.
const NEAR: Duration = Duration::from_secs(1);

/// The pause after a step that failed.
const RETRY: Duration = Duration::from_secs(1);

/// What a message of the stream ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum What {
    /// A transaction of the live part, with each of its writes.
    Commit(Tid),
    /// A state as of a tid. The standby is whole from here.
    State(Tid),
    /// The new end of a sequence.
    Sequence { name: String, end: u64 },
    /// The stream goes back to the tables: the standby is not whole until
    /// the end of the next state.
    Back,
}

/// The answer to a standby that asked for the lead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Word {
    /// The store is a standby now, and ends at this tid.
    Yours(Tid),
    /// The server keeps the lead, for this reason.
    Stays(String),
}

/// Why a server does not give the lead away.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Kept {
    /// The standby lacks something. No store changed, so the server leads.
    Leads(String),
    /// A store did not take the row `standby`, and another one can hold it.
    /// So the server leads no more.
    Halted(String),
}

/// Return why a pack of `store` keeps the lead at this server, or `None`. The
/// standby hears of a pack at its end only, so it would lead with a lower
/// pack watermark, and this server would take a new copy.
pub(super) fn open_pack(store: &Store) -> Option<String> {
    Some(match store.open_pack()? {
        OpenPack::Runs => "a pack runs: run the command again after its end".to_owned(),
        OpenPack::Stopped(tid) => format!(
            "the pack at {} did not end: pack the storage again, then run the command again",
            tid.repr()
        ),
    })
}

/// A message that waits for its confirmation.
struct Sent {
    number: u64,
    what: What,
    /// The end of its write.
    at: Option<Duration>,
}

/// The connection of the standby.
struct Link {
    /// The number of the connection. A newer one takes its place.
    id: u64,
    /// The messages that wait for their confirmation, in their order.
    sent: VecDeque<Sent>,
    /// The number of the last message that the connection began to write.
    number: u64,
    /// The last number that the standby confirmed.
    answered: u64,
    /// The time from which the standby owes an answer. `None` when it
    /// confirmed the last message.
    owes: Option<Duration>,
    /// The end of the last write.
    wrote: Duration,
    /// The last transaction that the connection wrote.
    given: Tid,
    /// The standby holds a whole state.
    whole: bool,
    /// The standby holds each transaction up to this tid.
    confirmed: Tid,
    /// The confirmed end of each sequence that the connection gave.
    ends: HashMap<String, u64>,
    /// The standby asked for the lead, and has no answer yet.
    wants_lead: bool,
    /// The answer that the connection did not write yet.
    word: Option<Word>,
}

impl Link {
    fn holds(&self, name: &str, end: u64) -> bool {
        self.ends.get(name).is_some_and(|&held| held >= end)
    }

    /// Apply the confirmation of the messages up to the last confirmed
    /// number. Return the new confirmed tid.
    fn settle(&mut self, now: Duration, metrics: &Metrics) -> Option<Tid> {
        let mut confirmed = None;
        while let Some(sent) = self.sent.pop_front_if(|sent| sent.number <= self.answered) {
            match sent.what {
                What::Commit(tid) if self.whole => {
                    let took = now.saturating_sub(sent.at.unwrap_or(now));
                    metrics.replication_confirm.observe_duration(took);
                    confirmed = Some(tid);
                }
                What::Commit(_) => {}
                What::State(tid) => {
                    self.whole = true;
                    confirmed = Some(tid);
                }
                What::Sequence { name, end } => {
                    let held = self.ends.entry(name).or_default();
                    *held = end.max(*held);
                }
                What::Back => self.whole = false,
            }
        }
        let confirmed = confirmed.filter(|&tid| tid > self.confirmed)?;
        self.confirmed = confirmed;
        Some(confirmed)
    }
}

/// The reply of a call that took a value of a sequence.
struct Held {
    name: String,
    /// The end of the block of the value.
    end: u64,
    room: Room,
    frame: Vec<u8>,
}

struct State {
    /// The standby must hold each commit up to this tid to be in sync: the
    /// last tid that a client saw before the commits waited. `None` while
    /// the server is alone, and then nothing waits.
    visible: Option<Tid>,
    /// The ends of the sequences that gave a value while the server was
    /// alone.
    alone: HashMap<String, u64>,
    /// The store can hold the row `solo`.
    row: bool,
    /// The time from which no standby is in sync. `None` while one is.
    out: Option<Duration>,
    /// The time of the first look that found something to write.
    unsent: Option<Duration>,
    /// What the hub had published at a look while the server was alone.
    seen: Option<(Tid, Duration)>,
    link: Option<Link>,
    links: u64,
    held: Vec<Held>,
}

impl State {
    /// Tell if the standby holds a whole state and each commit and each
    /// value that a client saw.
    fn in_sync(&self) -> bool {
        let (Some(visible), Some(link)) = (self.visible, &self.link) else {
            return false;
        };
        let alone = |(name, &end): (&String, &u64)| link.holds(name, end);
        link.whole && link.confirmed >= visible && self.alone.iter().all(alone)
    }

    /// Return the time from which something waits for the connected standby,
    /// as of the last look.
    fn waiting(&self) -> Option<Duration> {
        let link = self.link.as_ref()?;
        let written = link.sent.front().and_then(|sent| sent.at);
        // A large blob takes its time. Each part counts from the last.
        let unsent = self.unsent.map(|since| since.max(link.wrote));
        written.into_iter().chain(unsent).min()
    }

    /// Forget the connection of the standby. What waits for it keeps its
    /// time: a commit waits for the timeout at most, also when the
    /// connection ends in that time.
    fn unlink(&mut self) {
        self.out = self.out.or(self.waiting());
        self.unsent = None;
        self.link = None;
    }
}

/// The confirmations of the standby of one storage. It holds no store.
pub(crate) struct Confirmations {
    name: String,
    store: Weak<Store>,
    hub: Arc<Invalidations>,
    metrics: Arc<Metrics>,
    runtime: Arc<dyn Runtime>,
    state: Mutex<State>,
    /// Gets a permit when the standby is in sync.
    changed: Arc<Notify>,
    /// True while a standby is in sync or the server is alone.
    steady: watch::Sender<bool>,
    /// Wakes the connection that waits for an answer to its standby.
    said: Notify,
}

impl Confirmations {
    /// Return the confirmations of the storage `name`, whose store is open
    /// with `Options::await_standby`. The hub publishes nothing after its
    /// last tid from now on, unless the store holds the row `solo`.
    /// `changed` gets a permit when the standby is in sync.
    pub(crate) fn new(
        name: &str,
        store: &Arc<Store>,
        hub: Arc<Invalidations>,
        metrics: Arc<Metrics>,
        runtime: Arc<dyn Runtime>,
        changed: Arc<Notify>,
    ) -> Self {
        let visible = store.awaits_standby().then(|| {
            hub.hold(Tid::ZERO);
            store.last_committed()
        });
        let this = Self {
            name: name.to_owned(),
            store: Arc::downgrade(store),
            hub,
            metrics,
            state: Mutex::new(State {
                visible,
                alone: HashMap::new(),
                row: store.solo().is_some(),
                out: Some(runtime.now()),
                unsent: None,
                seen: None,
                link: None,
                links: 0,
                held: Vec::new(),
            }),
            runtime,
            changed,
            steady: watch::Sender::new(false),
            said: Notify::new(),
        };
        this.look(&mut this.lock());
        this
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Look at the standby after a change of `state`.
    fn look(&self, state: &mut State) {
        let in_sync = state.in_sync();
        if in_sync {
            if state.out.take().is_some() {
                self.changed.notify_one();
            }
        } else if state.out.is_none() {
            state.out = Some(self.runtime.now());
        }
        self.metrics.standby_in_sync(in_sync && !state.row);
        let now = in_sync || state.visible.is_none();
        self.steady.send_if_modified(|steady| {
            let changes = *steady != now;
            *steady = now;
            changes
        });
    }

    /// Wait until a standby is in sync, or the server is alone. A pack waits
    /// for it before it takes its place: a standby that comes back needs a
    /// share of that place, and the pack needs the confirmations of the
    /// standby.
    pub(crate) fn steady(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut steady = self.steady.subscribe();
        async move {
            // The storage holds the sender, so the wait cannot fail.
            let _ = steady.wait_for(|steady| *steady).await;
        }
    }

    /// Put `frame`, the reply of a call that took a value of the sequence
    /// `name`, with `room` when the standby holds the block of the value,
    /// which ends at `end`. Until then, keep it. Return false when the
    /// connection is closed.
    pub(crate) fn reply(&self, name: &str, end: u64, room: Room, frame: Vec<u8>) -> bool {
        let mut state = self.lock();
        if state.visible.is_none() {
            let given = state.alone.entry(name.to_owned()).or_default();
            *given = end.max(*given);
        } else if !state
            .link
            .as_ref()
            .is_some_and(|link| link.holds(name, end))
        {
            state.held.push(Held {
                name: name.to_owned(),
                end,
                room,
                frame,
            });
            return true;
        }
        drop(state);
        room.put(Some(frame))
    }

    /// Take the place of the connection of the standby. It holds each
    /// transaction up to `last`, `Tid::ZERO` for a new copy.
    pub(super) fn join(self: &Arc<Self>, last: Tid) -> Standby {
        let id = {
            let mut state = self.lock();
            state.unlink();
            state.links += 1;
            state.link = Some(Link {
                id: state.links,
                sent: VecDeque::new(),
                number: 0,
                answered: 0,
                owes: None,
                wrote: self.runtime.now(),
                given: last,
                whole: false,
                confirmed: last,
                ends: HashMap::new(),
                wants_lead: false,
                word: None,
            });
            self.look(&mut state);
            state.links
        };
        self.confirmed(last);
        Standby {
            storage: Arc::clone(self),
            id,
        }
    }

    /// Give the confirmation of each transaction up to `tid` to the store,
    /// then to the hub.
    fn confirmed(&self, tid: Tid) {
        if let Some(store) = self.store.upgrade() {
            store.confirm(tid);
            self.hub.allow(tid);
        }
    }

    /// Return the time since something waits for the standby, and why.
    fn waits(&self, store: &Store) -> Option<(Duration, &'static str)> {
        let now = self.runtime.now();
        let mut state = self.lock();
        if state.visible.is_none() {
            // A store that is alone puts the others alone at once.
            return Some((Duration::MAX, "a store holds the row solo"));
        }
        if let Some(out) = state.out {
            let why = match &state.link {
                None => "no standby is connected",
                Some(_) => "the standby copies the store or catches up",
            };
            return Some((now.saturating_sub(out), why));
        }
        let given = state.link.as_ref()?.given;
        if store.last_committed() > given || !state.held.is_empty() {
            state.unsent.get_or_insert(now);
        } else {
            state.unsent = None;
        }
        let since = state.waiting()?;
        Some((now.saturating_sub(since), "the standby does not confirm"))
    }

    /// Tell if the standby confirms the commits of the time alone about as
    /// fast as the hub publishes them.
    fn near(&self) -> bool {
        let now = self.runtime.now();
        let mut state = self.lock();
        let (seen, at) = *state
            .seen
            .get_or_insert_with(|| (self.hub.published(), now));
        let near = (state.link.as_ref()).is_some_and(|link| link.whole && link.confirmed >= seen);
        if near || now.saturating_sub(at) >= NEAR {
            state.seen = None;
        }
        near
    }

    fn write_solo(&self, store: &Store) -> Result<(), ZoeError> {
        if store.solo().is_none() {
            store.set_solo(Some(self.hub.published()))?;
        }
        let mut state = self.lock();
        state.row = true;
        self.look(&mut state);
        Ok(())
    }

    fn go_alone(&self, store: &Store) -> Result<(), ZoeError> {
        if store.solo().is_none() {
            // The store halted before the write of the row. Its commits wait.
            return Ok(());
        }
        store.go_alone()?;
        self.hub.allow(Tid::MAX);
        let held = {
            let mut state = self.lock();
            state.visible = None;
            state.seen = None;
            let held = std::mem::take(&mut state.held);
            for reply in &held {
                let given = state.alone.entry(reply.name.clone()).or_default();
                *given = reply.end.max(*given);
            }
            self.look(&mut state);
            held
        };
        put(held);
        Ok(())
    }

    fn wait_for_standby(&self, store: &Store) -> Result<(), ZoeError> {
        // The hub stops first. So it publishes no commit that the store
        // hides, and a client reads what an invalidation names.
        self.hub.hold(Tid::ZERO);
        let waits = store.await_standby();
        // A failure leaves the store alone, and the hub too. A client can
        // see each commit up to `last` already, so it waits for nothing. One
        // of them can still be on its way to the hub.
        self.hub.allow(*waits.as_ref().unwrap_or(&Tid::MAX));
        let last = waits?;
        let confirmed = {
            let mut state = self.lock();
            state.visible = Some(last);
            // The standby has the whole timeout from here.
            state.out = Some(self.runtime.now());
            self.look(&mut state);
            state.link.as_ref().map(|link| link.confirmed)
        };
        // A confirmation can come before the limit, for a commit that the
        // hub gets after it.
        if let Some(confirmed) = confirmed {
            self.confirmed(confirmed);
        }
        Ok(())
    }

    /// Return why the standby cannot take the lead: it lacks something that
    /// a client saw, or that waits.
    fn lacks(&self, store: &Store) -> Option<&'static str> {
        let state = self.lock();
        let holds = |link: &Link| link.whole && link.confirmed >= store.last_committed();
        if state.row || state.visible.is_none() {
            Some("the server acknowledges alone")
        } else if state.link.is_none() {
            Some("the standby is gone")
        } else if !state.link.as_ref().is_some_and(holds) || !state.held.is_empty() {
            Some("the standby did not confirm the last commit in time")
        } else {
            None
        }
    }

    /// Tell if a standby is connected.
    fn has_link(&self) -> bool {
        self.lock().link.is_some()
    }

    fn remove_solo(&self, store: &Store) -> Result<(), ZoeError> {
        store.set_solo(None)?;
        let mut state = self.lock();
        state.row = false;
        state.alone.clear();
        self.look(&mut state);
        Ok(())
    }
}

/// Put the replies `held` in the queues of their connections.
fn put(held: Vec<Held>) {
    for reply in held {
        // A connection that is closed gets no reply.
        let _ = reply.room.put(Some(reply.frame));
    }
}

/// The connection of the standby of a storage. Its drop ends the wait for
/// the confirmations of this connection.
pub(super) struct Standby {
    storage: Arc<Confirmations>,
    id: u64,
}

impl Standby {
    /// Run `change` on the link of this connection. Return `None` when a
    /// newer connection took its place.
    fn change<T>(&self, change: impl FnOnce(&mut Link) -> T) -> Option<T> {
        let mut state = self.storage.lock();
        let link = state.link.as_mut().filter(|link| link.id == self.id)?;
        Some(change(link))
    }

    /// Mark the start of the write of the message `number`, which ends
    /// `what`.
    pub(super) fn writes(&self, number: u64, what: Option<What>) {
        let now = self.storage.runtime.now();
        self.change(|link| {
            link.number = number;
            link.owes.get_or_insert(now);
            if let Some(what) = what {
                let at = None;
                link.sent.push_back(Sent { number, what, at });
            }
        });
    }

    /// Mark the end of the write of the message `number`.
    pub(super) fn wrote(&self, number: u64) {
        let now = self.storage.runtime.now();
        self.change(|link| {
            link.wrote = now;
            if let Some(sent) = link.sent.back_mut()
                && sent.number == number
            {
                sent.at = Some(now);
            }
        });
    }

    /// Mark that the connection wrote each transaction up to `tid`.
    pub(super) fn gave(&self, tid: Tid) {
        self.change(|link| link.given = tid);
    }

    /// Mark that the stream went back to the tables.
    pub(super) fn went_back(&self) {
        let now = self.storage.runtime.now();
        self.change(|link| {
            // It counts after the last message that waits.
            let last = link.sent.back().map(|sent| sent.number);
            link.sent.push_back(Sent {
                number: last.unwrap_or(link.answered),
                what: What::Back,
                at: Some(now),
            });
        });
        self.settle();
    }

    /// Take the confirmation of each message up to `number`. Return false
    /// for a number that the connection did not write.
    pub(super) fn confirm(&self, number: u64) -> bool {
        let now = self.storage.runtime.now();
        let known = self.change(|link| {
            link.answered = link.answered.max(number.min(link.number));
            link.owes = (link.answered < link.number).then_some(now);
            number <= link.number
        });
        self.settle();
        known.unwrap_or(true)
    }

    fn settle(&self) {
        let storage = &*self.storage;
        let now = storage.runtime.now();
        let settled = self.change(|link| link.settle(now, &storage.metrics));
        if let Some(Some(tid)) = settled {
            storage.confirmed(tid);
        }
        let ready = {
            let mut state = storage.lock();
            let state = &mut *state;
            let link = state.link.as_ref().filter(|link| link.id == self.id);
            let ready: Vec<_> = link.map_or_else(Vec::new, |link| {
                let holds = |reply: &mut Held| link.holds(&reply.name, reply.end);
                state.held.extract_if(.., holds).collect()
            });
            storage.look(state);
            ready
        };
        put(ready);
    }

    /// Mark that the standby asked for the lead.
    pub(super) fn asks_lead(&self) {
        self.change(|link| link.wants_lead = true);
    }

    /// Wait for the answer to a standby that asked for the lead.
    pub(super) async fn word(&self) -> Word {
        loop {
            let mut said = pin!(self.storage.said.notified());
            // An answer that comes after this line wakes the wait.
            said.as_mut().enable();
            if let Some(word) = self.change(|link| link.word.take()).flatten() {
                return word;
            }
            said.await;
        }
    }

    /// End the connection.
    pub(super) fn leave(&self) {
        let mut state = self.storage.lock();
        if state.link.as_ref().is_some_and(|link| link.id == self.id) {
            state.unlink();
            self.storage.look(&mut state);
        }
    }
}

impl Drop for Standby {
    fn drop(&mut self) {
        self.leave();
    }
}

/// Where the server stands between its standby and the row `solo`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Solo {
    /// Each commit waits for the standby. No store needs the row.
    No,
    /// Each store holds the row, and each commit waits for the standby.
    Row,
    /// Each store holds the row, and the commits wait for nothing.
    Alone,
}

/// A step that failed on the store of a storage.
struct Failed {
    storage: String,
    error: ZoeError,
}

/// The leader of a pair: the confirmations of each of its storages.
pub(crate) struct Leading {
    storages: Vec<Arc<Confirmations>>,
    timeout: Duration,
    runtime: Arc<dyn Runtime>,
    /// The thread of the steps.
    pool: Pool,
    changed: Arc<Notify>,
    solo: Mutex<Solo>,
    opened: watch::Sender<bool>,
    /// True while the server ends its work to give the lead away. `drive`
    /// takes no step then.
    gives: AtomicBool,
}

impl Leading {
    /// The blocking threads of a leader.
    pub(crate) const THREADS: usize = 1;

    /// Return the leader of `storages`, which all have their confirmations
    /// (`NamedStorage::leads`). `changed` is the one of the confirmations. The leader
    /// goes alone when it waits `timeout` for its standby.
    pub(crate) fn new(
        storages: &[Arc<NamedStorage>],
        timeout: Duration,
        runtime: Arc<dyn Runtime>,
        changed: Arc<Notify>,
    ) -> Arc<Self> {
        let storages = storages.iter();
        let storages = storages.filter_map(|storage| storage.confirmations().cloned());
        Arc::new(Self {
            storages: storages.collect(),
            timeout,
            runtime,
            pool: Pool::new(NonZeroUsize::MIN),
            changed,
            solo: Mutex::new(Solo::No),
            opened: watch::Sender::new(false),
            gives: AtomicBool::new(false),
        })
    }

    /// Return true once the server can take clients: its standby is in
    /// sync, or the server is alone.
    pub(crate) fn opened(&self) -> watch::Receiver<bool> {
        self.opened.subscribe()
    }

    /// Return the state of the server.
    pub(crate) fn solo(&self) -> Solo {
        *self.solo.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn reached(&self, solo: Solo) {
        *self.solo.lock().unwrap_or_else(PoisonError::into_inner) = solo;
    }

    /// Tell if the standby is in sync in each storage.
    pub(crate) fn in_sync(&self) -> bool {
        (self.storages.iter()).all(|storage| storage.lock().in_sync())
    }

    /// Tell if a standby is connected to each storage.
    pub(crate) fn connected(&self) -> bool {
        self.storages.iter().all(|storage| storage.has_link())
    }

    /// Tell if no standby is connected to a storage.
    pub(crate) fn left(&self) -> bool {
        !self.storages.iter().any(|storage| storage.has_link())
    }

    /// Tell if the standby of each storage asked for the lead.
    pub(crate) fn wants_lead(&self) -> bool {
        self.storages.iter().all(|storage| {
            let state = storage.lock();
            state.link.as_ref().is_some_and(|link| link.wants_lead)
        })
    }

    /// Take no step of `drive` while the server ends the work of its
    /// clients. With false, take them again.
    pub(crate) fn gives(&self, gives: bool) {
        self.gives.store(gives, Ordering::Relaxed);
    }

    /// Write the row `standby` into each store, when the standby holds each
    /// commit of each storage and each pack of the server ended, and return
    /// the last tid of each store. The caller ended the work of the clients,
    /// so no commit comes meanwhile.
    pub(crate) async fn give_away(&self) -> Result<Vec<Tid>, Kept> {
        let storages = self.storages.clone();
        let work = move || {
            let mut stores = Vec::with_capacity(storages.len());
            for storage in &storages {
                let failed = |why: &str| format!("storage {}: {why}", storage.name);
                let store = storage.store.upgrade();
                let store = store.ok_or_else(|| Kept::Halted(failed("the store closed")))?;
                if let Some(why) = storage.lacks(&store) {
                    return Err(Kept::Leads(failed(why)));
                }
                // The end of the clients can have stopped a pack.
                if let Some(why) = open_pack(&store) {
                    return Err(Kept::Leads(failed(&why)));
                }
                stores.push((storage.name.clone(), store));
            }
            let mut last = Vec::with_capacity(stores.len());
            for (name, store) in stores {
                let row = store.set_standby(Row::Complete, store.identity(), &store.terms());
                row.map_err(|error| Kept::Halted(format!("storage {name}: {error}")))?;
                last.push(store.last_transaction());
            }
            Ok(last)
        };
        let done = self.pool.run(&*self.runtime, work).await;
        done.unwrap_or_else(|| Err(Kept::Halted("the thread of the step ended".to_owned())))
    }

    /// Answer the standby of each storage that asked for the lead. `word`
    /// gives the answer for the storage of that number.
    pub(crate) fn answer(&self, word: impl Fn(usize) -> Word) {
        for (n, storage) in self.storages.iter().enumerate() {
            if let Some(link) = storage.lock().link.as_mut()
                && std::mem::take(&mut link.wants_lead)
            {
                link.word = Some(word(n));
            }
            storage.said.notify_waiters();
        }
    }

    /// Return why the server cannot wait longer for its standby, and the
    /// storage that waits: something waited for the timeout.
    pub(crate) fn late(&self) -> Option<(&str, &'static str)> {
        self.storages.iter().find_map(|storage| {
            let store = storage.store.upgrade()?;
            let (time, why) = storage.waits(&store)?;
            (time >= self.timeout).then_some((storage.name.as_str(), why))
        })
    }

    /// Return the longest time that something waits for the standby, or zero.
    pub(crate) fn waited(&self) -> Duration {
        let waits = self.storages.iter().filter_map(|storage| {
            let store = storage.store.upgrade()?;
            storage.waits(&store).map(|(time, _)| time)
        });
        waits.max().unwrap_or_default()
    }

    /// Return the longest time that a connected standby owes an answer, or
    /// zero. The leader writes a `beat` each second, so an idle leader has an
    /// answer each second too.
    pub(crate) fn silent(&self) -> Duration {
        let now = self.runtime.now();
        let owes = self.storages.iter().filter_map(|storage| {
            let state = storage.lock();
            state.link.as_ref().and_then(|link| link.owes)
        });
        let silent = owes.map(|since| now.saturating_sub(since)).max();
        silent.unwrap_or_default()
    }

    /// Tell if a store waits for no standby.
    pub(crate) fn alone(&self) -> bool {
        (self.storages.iter()).any(|storage| storage.lock().visible.is_none())
    }

    /// Let each store wait for the standby again, with the row `solo`.
    pub(crate) async fn waits_again(&self) -> Result<(), String> {
        self.write_solo().await?;
        self.wait_for_standby().await
    }

    /// Tell if a standby is connected to each storage and holds a whole
    /// state.
    pub(crate) fn whole(&self) -> bool {
        self.storages.iter().all(|storage| {
            let state = storage.lock();
            state.link.as_ref().is_some_and(|link| link.whole)
        })
    }

    /// Tell if the standby of each storage confirms the commits of the time
    /// alone about as fast as the server publishes them.
    pub(crate) fn near(&self) -> bool {
        // Each storage looks, so no storage waits for the look of another.
        let far = self.storages.iter().filter(|storage| !storage.near());
        far.count() == 0
    }

    /// Step 1: write the row `solo` into each store, with a sync. The
    /// commits still wait.
    pub(crate) async fn write_solo(&self) -> Result<(), String> {
        self.each(Confirmations::write_solo).await?;
        self.reached(Solo::Row);
        Ok(())
    }

    /// Step 2, after the row is in each store: publish the commits that
    /// wait, and wait for no standby from now on.
    pub(crate) async fn go_alone(&self) -> Result<(), String> {
        self.each(Confirmations::go_alone).await?;
        self.reached(Solo::Alone);
        Ok(())
    }

    /// Step 3: wait for the standby again. The row stays. The standby is in
    /// sync (`in_sync`) once it holds each commit that a client saw.
    pub(crate) async fn wait_for_standby(&self) -> Result<(), String> {
        // A failure leaves a part of the stores alone. `late` then tells
        // it, and `go_alone` puts the others alone again.
        self.reached(Solo::Row);
        self.each(Confirmations::wait_for_standby).await
    }

    /// Step 4, when the standby is in sync: remove the row of each store.
    pub(crate) async fn remove_solo(&self) -> Result<(), String> {
        self.each(Confirmations::remove_solo).await?;
        self.reached(Solo::No);
        Ok(())
    }

    /// Run `step` for each storage on the thread of the steps. A store that
    /// halted takes no commit, so it does not hold the others back.
    async fn each(
        &self,
        step: fn(&Confirmations, &Store) -> Result<(), ZoeError>,
    ) -> Result<(), String> {
        let storages = self.storages.clone();
        let work = move || {
            for storage in &storages {
                let Some(store) = storage.store.upgrade() else {
                    continue;
                };
                match step(storage, &store) {
                    Ok(()) | Err(ZoeError::Halted) => {}
                    Err(error) => {
                        let storage = storage.name.clone();
                        return Err(Failed { storage, error });
                    }
                }
            }
            Ok(())
        };
        match self.pool.run(&*self.runtime, work).await {
            Some(Ok(())) => Ok(()),
            Some(Err(Failed { storage, error })) => Err(format!("storage {storage}: {error}")),
            None => Err("the thread of the step ended".to_owned()),
        }
    }

    /// Let the server take clients. The hubs then publish the commits that
    /// the open of the stores found.
    pub(crate) fn open(&self) {
        if *self.opened.borrow() {
            return;
        }
        for storage in &self.storages {
            if let Some(store) = storage.store.upgrade() {
                storage.hub.start_at(store.last_transaction());
            }
        }
        self.opened.send_replace(true);
    }

    /// Take the steps of a server on a host until `stopping`: go alone when
    /// the standby does not confirm for the timeout, and wait for it again
    /// when it is back.
    pub(crate) async fn drive(self: Arc<Self>, mut stopping: Stopping) {
        let steps = async {
            loop {
                if let Err(error) = self.step().await {
                    tracing::error!(
                        "the leader cannot change between its standby and the row solo, and \
                         tries again: {error}"
                    );
                    self.runtime.sleep(RETRY).await;
                }
                tokio::select! {
                    biased;
                    () = self.changed.notified() => {}
                    () = self.runtime.sleep(LOOK) => {}
                }
            }
        };
        tokio::select! {
            biased;
            () = stopping.wait() => {}
            () = steps => {}
        }
    }

    /// Take the step that is due, if any.
    async fn step(&self) -> Result<(), String> {
        if self.gives.load(Ordering::Relaxed) {
            return Ok(());
        }
        let solo = self.solo();
        if solo == Solo::Alone {
            if self.near() {
                self.wait_for_standby().await?;
            }
        } else if let Some((storage, why)) = self.late() {
            if solo == Solo::No {
                self.write_solo().await?;
            }
            self.go_alone().await?;
            tracing::error!(
                storage,
                "the server acknowledges the commits alone: {why}. A loss of this server loses \
                 the commits from now on"
            );
            self.open();
        } else if self.in_sync() {
            if solo == Solo::Row {
                self.remove_solo().await?;
            }
            if solo == Solo::Row || !*self.opened.borrow() {
                tracing::info!("the standby is in sync: each commit waits for its confirmation");
            }
            self.open();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use zoe_core::testing::{commit, new_oid};
    use zoe_core::vfs::{CrashImage, MemVfs};
    use zoe_core::{Oid, Options, SystemClock, WriteLog};

    use super::*;
    use crate::protocol::Queues;
    use crate::protocol::invalidation::{Commit, Others};
    use crate::protocol::sending::Sending;
    use crate::protocol::testing::Clock;

    const TIMEOUT: Duration = Duration::from_secs(5);

    fn open(vfs: &MemVfs) -> Arc<Store> {
        // No fold starts by itself.
        let write_log = WriteLog {
            fold_bytes: 1 << 40,
            fold_age: Duration::from_secs(3600),
            backlog_bytes: 1 << 41,
            ..WriteLog::default()
        };
        let options = Options {
            await_standby: true,
            write_log,
            ..Options::default()
        };
        Arc::new(Store::open_full(vfs.clone(), SystemClock, options).unwrap())
    }

    /// A storage of the leader.
    struct Side {
        store: Arc<Store>,
        confirmations: Arc<Confirmations>,
    }

    impl Side {
        /// Commit an object, and give the commit to the hub as a session
        /// does. Return its tid.
        fn commit(&self) -> Tid {
            let previous = self.store.last_committed();
            let tid = commit(&self.store, new_oid(&self.store), Tid::ZERO, b"data");
            self.confirmations.hub.publish(Commit {
                previous,
                tid,
                origin: None,
                sending: Sending::new(1, 1).0,
                own: Vec::new(),
                others: Others::Send(Vec::new()),
            });
            tid
        }

        fn published(&self) -> Tid {
            self.confirmations.hub.published()
        }
    }

    /// Return the leader of `stores` and its storages.
    fn lead(stores: &[Arc<Store>], clock: &Clock) -> (Arc<Leading>, Vec<Side>) {
        let changed = Arc::new(Notify::new());
        let runtime: Arc<dyn Runtime> = Arc::new(clock.clone());
        let named = stores.iter().enumerate().map(|(n, store)| {
            let store = Arc::clone(store);
            let named =
                NamedStorage::new(&n.to_string(), Path::new("store"), store, Queues::DEFAULT);
            named.leads(Arc::clone(&runtime), Arc::clone(&changed));
            Arc::new(named)
        });
        let named: Vec<_> = named.collect();
        let leading = Leading::new(&named, TIMEOUT, runtime, changed);
        let sides = stores.iter().zip(&leading.storages);
        let sides = sides.map(|(store, confirmations)| Side {
            store: Arc::clone(store),
            confirmations: Arc::clone(confirmations),
        });
        let sides = sides.collect();
        (leading, sides)
    }

    /// The connection of a standby that the test plays.
    struct Wire {
        standby: Standby,
        number: u64,
    }

    impl Wire {
        fn join(side: &Side, last: Tid) -> Self {
            Self {
                standby: side.confirmations.join(last),
                number: 0,
            }
        }

        /// Connect, and confirm the whole state of `side`.
        fn whole(side: &Side, last: Tid) -> Self {
            let mut wire = Self::join(side, last);
            wire.state(side.store.last_transaction());
            wire.confirm();
            wire
        }

        fn write(&mut self, what: What) {
            self.number += 1;
            self.standby.writes(self.number, Some(what));
            self.standby.wrote(self.number);
        }

        fn state(&mut self, tid: Tid) {
            self.write(What::State(tid));
            self.standby.gave(tid);
        }

        fn commit(&mut self, tid: Tid) {
            self.write(What::Commit(tid));
            self.standby.gave(tid);
        }

        /// Confirm each message.
        fn confirm(&self) {
            assert!(self.standby.confirm(self.number));
        }
    }

    #[tokio::test]
    async fn a_leader_goes_alone_after_the_timeout_and_waits_for_its_standby_again() {
        let clock = Clock::new();
        let (leading, sides) = lead(&[open(&MemVfs::new())], &clock);
        let side = &sides[0];
        leading.step().await.unwrap();
        assert!(!*leading.opened().borrow(), "no standby is in sync yet");
        let mut wire = Wire::join(side, Tid::ZERO);
        wire.state(Tid::ZERO);
        leading.step().await.unwrap();
        assert!(!*leading.opened().borrow(), "the state waits");
        wire.confirm();
        leading.step().await.unwrap();
        assert!(*leading.opened().borrow());

        // Each commit waits for its confirmation.
        let first = side.commit();
        wire.commit(first);
        clock.advance(TIMEOUT - LOOK);
        leading.step().await.unwrap();
        assert_eq!((side.published(), leading.solo()), (Tid::ZERO, Solo::No));
        wire.confirm();
        assert_eq!(side.published(), first);
        assert_eq!(side.store.last_transaction(), first);

        // The standby stops: the row comes before the commit goes out.
        let second = side.commit();
        wire.commit(second);
        clock.advance(TIMEOUT);
        assert!(leading.late().is_some());
        leading.write_solo().await.unwrap();
        assert_eq!(side.store.solo(), Some(first));
        assert_eq!((side.published(), leading.solo()), (first, Solo::Row));
        leading.step().await.unwrap();
        assert_eq!((side.published(), leading.solo()), (second, Solo::Alone));
        let third = side.commit();
        assert_eq!(side.published(), third);
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::Alone);

        // The standby is back: the commits wait again before the row goes.
        wire.commit(third);
        wire.confirm();
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::Row);
        assert_eq!(side.store.solo(), Some(first));
        let fourth = side.commit();
        assert_eq!(side.published(), third);
        assert!(leading.in_sync());
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::No);
        assert_eq!(side.store.solo(), None);
        wire.commit(fourth);
        wire.confirm();
        assert_eq!(side.published(), fourth);
    }

    /// Return true when the store shows each commit that the hub published.
    fn shows_what_it_published(side: &Side) -> bool {
        let published = side.published();
        side.store.last_transaction() >= published
    }

    #[test]
    fn the_store_shows_each_commit_that_goes_out_during_the_way_back() {
        const COMMITS: usize = 2000;
        let clock = Clock::new();
        let (_leading, sides) = lead(&[open(&MemVfs::new())], &clock);
        let side = &sides[0];
        let confirmations = &side.confirmations;
        confirmations.write_solo(&side.store).unwrap();
        confirmations.go_alone(&side.store).unwrap();
        let last = std::thread::scope(|scope| {
            let commits = scope.spawn(|| {
                let mut last = Tid::ZERO;
                for _ in 0..COMMITS {
                    last = side.commit();
                    assert!(shows_what_it_published(side), "a client reads an old state");
                }
                last
            });
            while !commits.is_finished() {
                confirmations.wait_for_standby(&side.store).unwrap();
                assert!(shows_what_it_published(side), "a client reads an old state");
                confirmations.go_alone(&side.store).unwrap();
            }
            commits.join().unwrap()
        });
        assert_eq!(
            (side.published(), side.store.last_transaction()),
            (last, last)
        );
    }

    #[tokio::test]
    async fn an_idle_server_does_not_go_alone_when_its_standby_is_silent() {
        let clock = Clock::new();
        let (leading, sides) = lead(&[open(&MemVfs::new())], &clock);
        let mut wire = Wire::whole(&sides[0], Tid::ZERO);
        leading.step().await.unwrap();
        clock.advance(TIMEOUT);
        assert_eq!(leading.silent(), Duration::ZERO, "the standby owes nothing");
        // The beats of an idle leader.
        for _ in 0..2 {
            wire.number += 1;
            wire.standby.writes(wire.number, None);
            clock.advance(TIMEOUT);
        }
        assert_eq!(leading.silent(), 2 * TIMEOUT);
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::No);
        // An answer to the first beat shows that the standby still follows.
        assert!(wire.standby.confirm(wire.number - 1));
        assert_eq!(leading.silent(), Duration::ZERO);
        clock.advance(LOOK);
        assert_eq!(leading.silent(), LOOK);
        wire.confirm();
        clock.advance(LOOK);
        assert_eq!(leading.silent(), Duration::ZERO);
    }

    #[tokio::test]
    async fn no_commit_goes_out_alone_without_the_row() {
        let clock = Clock::new();
        let (leading, sides) = lead(&[open(&MemVfs::new())], &clock);
        let side = &sides[0];
        let _wire = Wire::whole(side, Tid::ZERO);
        let tid = side.commit();
        leading.go_alone().await.unwrap();
        assert_eq!(side.published(), Tid::ZERO);
        leading.write_solo().await.unwrap();
        leading.go_alone().await.unwrap();
        assert_eq!(side.published(), tid);
    }

    #[tokio::test]
    async fn a_storage_without_its_standby_puts_each_storage_alone() {
        let clock = Clock::new();
        let stores = [open(&MemVfs::new()), open(&MemVfs::new())];
        let (leading, sides) = lead(&stores, &clock);
        let mut wire = Wire::whole(&sides[0], Tid::ZERO);
        let tid = sides[0].commit();
        wire.commit(tid);
        wire.confirm();
        leading.step().await.unwrap();
        assert!(!leading.in_sync() && !*leading.opened().borrow());
        clock.advance(TIMEOUT);
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::Alone);
        assert!(*leading.opened().borrow());
        assert_eq!(stores[0].solo(), Some(tid));
        assert_eq!(stores[1].solo(), Some(Tid::ZERO));

        // One standby in sync is not enough for the way back.
        let _wire = Wire::whole(&sides[0], tid);
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::Alone);
        let _other = Wire::whole(&sides[1], Tid::ZERO);
        leading.step().await.unwrap();
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::No);
        assert_eq!((stores[0].solo(), stores[1].solo()), (None, None));
    }

    /// The end of the work of the clients can stop a pack after the first
    /// look of the server.
    #[tokio::test]
    async fn a_server_gives_the_lead_away_only_after_the_end_of_its_packs() {
        let clock = Clock::new();
        let stores = [open(&MemVfs::new()), open(&MemVfs::new())];
        let ends = stores.each_ref().map(|store| {
            let root = Oid(0);
            let first = commit(store, root, Tid::ZERO, b"one");
            let last = commit(store, root, first, b"two");
            store.confirm(last);
            last
        });
        let (leading, sides) = lead(&stores, &clock);
        let _wires = [0, 1].map(|n| Wire::whole(&sides[n], ends[n]));
        // The pack without garbage collection needs no root object.
        let stopped = stores[1].pack_as(ends[1], false, || true);
        assert!(matches!(stopped, Err(ZoeError::Closed)), "{stopped:?}");
        let Err(Kept::Leads(reason)) = leading.give_away().await else {
            panic!("the server gives the lead away with an open pack");
        };
        assert!(reason.contains("did not end"), "{reason}");
        assert!(stores.iter().all(|store| store.standby().is_none()));

        stores[1].pack_as(ends[1], false, || false).unwrap();
        assert_eq!(leading.give_away().await, Ok(ends.to_vec()));
        let rows = stores.each_ref().map(|store| store.standby());
        assert_eq!(rows, [Some(Row::Complete); 2]);
    }

    #[tokio::test]
    async fn a_store_with_the_row_solo_puts_the_server_alone_at_once() {
        let vfs = MemVfs::new();
        let store = open(&vfs);
        store.set_solo(Some(Tid::ZERO)).unwrap();
        drop(store);
        let clock = Clock::new();
        let stores = [open(&MemVfs::new()), open(&vfs)];
        let (leading, sides) = lead(&stores, &clock);
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::Alone);
        assert!(*leading.opened().borrow());
        assert_eq!(stores[0].solo(), Some(Tid::ZERO));
        for side in &sides {
            assert_eq!(side.commit(), side.published());
        }
    }

    #[tokio::test]
    async fn a_connection_that_comes_back_in_time_changes_nothing() {
        let clock = Clock::new();
        let (leading, sides) = lead(&[open(&MemVfs::new())], &clock);
        let side = &sides[0];
        let mut old = Wire::whole(side, Tid::ZERO);
        leading.step().await.unwrap();
        // The standby got the commit, and the connection ends before the
        // confirmation. The next hello confirms the commit.
        let first = side.commit();
        old.commit(first);
        clock.advance(TIMEOUT - LOOK);
        let mut wire = Wire::join(side, first);
        assert_eq!(side.published(), first);
        assert!(!leading.in_sync(), "the standby has no whole state yet");
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::No);
        wire.state(first);
        wire.confirm();
        assert!(leading.in_sync());

        // The end of the old connection does not count any more.
        let second = side.commit();
        old.commit(second);
        old.confirm();
        drop(old);
        assert_eq!(side.published(), first);
        assert!(leading.in_sync());
        clock.advance(LOOK * 2);
        leading.step().await.unwrap();
        assert_eq!((leading.solo(), side.store.solo()), (Solo::No, None));
        wire.commit(second);
        wire.confirm();
        assert_eq!(side.published(), second);
        // The end of the connection of the standby does.
        drop(wire);
        assert!(!leading.in_sync());
    }

    #[tokio::test]
    async fn a_commit_waits_for_the_timeout_at_most_when_the_connection_ends_in_it() {
        let clock = Clock::new();
        let (leading, sides) = lead(&[open(&MemVfs::new())], &clock);
        let side = &sides[0];
        let mut wire = Wire::whole(side, Tid::ZERO);
        leading.step().await.unwrap();
        let first = side.commit();
        wire.commit(first);
        clock.advance(TIMEOUT - 2 * LOOK);
        drop(wire);
        assert_eq!(leading.waited(), TIMEOUT - 2 * LOOK);
        // A connection that brings no state does not start the wait again.
        let mut wire = Wire::join(side, Tid::ZERO);
        clock.advance(LOOK);
        leading.step().await.unwrap();
        assert_eq!((side.published(), leading.solo()), (Tid::ZERO, Solo::No));
        clock.advance(LOOK);
        leading.step().await.unwrap();
        assert_eq!((side.published(), leading.solo()), (first, Solo::Alone));

        // Nothing waits when this connection ends, so the whole time is left.
        wire.state(first);
        wire.confirm();
        leading.step().await.unwrap();
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::No);
        clock.advance(TIMEOUT);
        assert_eq!(leading.waited(), Duration::ZERO);
        drop(wire);
        assert_eq!(leading.waited(), Duration::ZERO);
        clock.advance(TIMEOUT - LOOK);
        assert!(leading.late().is_none());
        clock.advance(LOOK);
        assert!(leading.late().is_some());
    }

    #[tokio::test]
    async fn a_stream_that_goes_back_to_the_tables_confirms_with_its_next_state() {
        let clock = Clock::new();
        let (leading, sides) = lead(&[open(&MemVfs::new())], &clock);
        let side = &sides[0];
        let mut wire = Wire::whole(side, Tid::ZERO);
        let first = side.commit();
        wire.commit(first);
        wire.standby.went_back();
        assert!(leading.in_sync(), "the commit waits before that");
        wire.confirm();
        assert_eq!(side.published(), first);
        assert!(!leading.in_sync());
        // A transaction of the catch-up has a part of its writes only.
        let second = side.commit();
        wire.commit(second);
        wire.confirm();
        assert_eq!(side.published(), first);
        wire.state(second);
        wire.confirm();
        assert_eq!(side.published(), second);
        assert!(leading.in_sync());
        // A message that the connection did not write has no confirmation.
        assert!(!wire.standby.confirm(wire.number + 1));
    }

    #[tokio::test]
    async fn a_value_of_a_sequence_waits_for_its_block() {
        let clock = Clock::new();
        let (leading, sides) = lead(&[open(&MemVfs::new())], &clock);
        let side = &sides[0];
        let (sending, mut replies, _closing) = Sending::new(10, 10);
        let reply = |name: &str, end: u64| {
            let room = sending.blocking_room();
            let frame = format!("{name} {end}").into_bytes();
            assert!(side.confirmations.reply(name, end, room, frame));
        };
        let mut next = || replies.try_recv().map(|frame| frame.to_vec());
        let mut wire = Wire::whole(side, Tid::ZERO);
        let block = |name: &str, end: u64| What::Sequence {
            name: name.to_owned(),
            end,
        };
        reply("ids", 101);
        wire.write(block("other", 101));
        wire.confirm();
        assert_eq!(next(), None);
        wire.write(block("ids", 101));
        assert_eq!(next(), None);
        wire.confirm();
        assert_eq!(next().as_deref(), Some(&b"ids 101"[..]));
        reply("ids", 101);
        assert_eq!(next().as_deref(), Some(&b"ids 101"[..]));

        // A value that waits puts the server alone, as a commit does.
        reply("ids", 201);
        leading.step().await.unwrap();
        clock.advance(TIMEOUT);
        leading.step().await.unwrap();
        assert_eq!(leading.solo(), Solo::Alone);
        assert_eq!(next().as_deref(), Some(&b"ids 201"[..]));
        reply("ids", 301);
        assert_eq!(next().as_deref(), Some(&b"ids 301"[..]));

        // The standby must hold the values of the time alone too.
        leading.wait_for_standby().await.unwrap();
        wire.write(block("ids", 201));
        wire.confirm();
        assert!(!leading.in_sync());
        wire.write(block("ids", 301));
        wire.confirm();
        assert!(leading.in_sync());
    }

    /// The last of the points `what 0`, `what 1` and so on that the crash
    /// came after.
    fn highest(image: &CrashImage, what: &str, points: usize) -> Option<usize> {
        let mut points = (0..points).rev();
        points.find(|n| image.is_after(&format!("{what} {n}")))
    }

    #[tokio::test]
    async fn a_crash_at_each_step_leaves_the_row_when_a_client_saw_more_than_the_standby() {
        let first = MemVfs::new();
        drop(open(&first));
        let vfs = first.durable_copy();
        let clock = Clock::new();
        let (leading, sides) = lead(&[open(&vfs)], &clock);
        let side = &sides[0];
        let mut wire = Wire::whole(side, Tid::ZERO);
        leading.step().await.unwrap();
        let mut tids = Vec::new();
        // The points say what a client saw and what the standby holds.
        let mut commit = || {
            tids.push(side.commit());
            tids[tids.len() - 1]
        };
        let saw = |n: usize| vfs.mark(&format!("a client saw {n}"));
        let holds = |n: usize| vfs.mark(&format!("the standby holds {n}"));

        wire.commit(commit());
        holds(0);
        wire.confirm();
        saw(0);
        wire.commit(commit());
        clock.advance(TIMEOUT);
        leading.write_solo().await.unwrap();
        leading.go_alone().await.unwrap();
        saw(1);
        wire.commit(commit());
        saw(2);
        side.store.fold().unwrap();
        holds(2);
        wire.confirm();
        leading.wait_for_standby().await.unwrap();
        wire.commit(commit());
        assert!(leading.in_sync());
        leading.remove_solo().await.unwrap();
        side.store.fold().unwrap();
        holds(3);
        wire.confirm();
        saw(3);
        assert_eq!(side.published(), tids[3]);
        let images = vfs.crash_images();
        drop((wire, leading, sides));

        let mut alone = 0;
        for image in &images {
            let store = open(&image.vfs());
            let saw = highest(image, "a client saw", tids.len());
            let held = highest(image, "the standby holds", tids.len());
            if let Some(saw) = saw {
                assert!(store.last_committed() >= tids[saw], "{image:?}");
            }
            if saw > held {
                assert_eq!(store.solo(), Some(tids[0]), "{image:?}");
                alone += 1;
            }
            // Without the row, no reader sees more than the standby holds.
            if store.solo().is_none() {
                let held = held.map_or(Tid::ZERO, |n| tids[n]);
                assert!(store.last_transaction() <= held, "{image:?}");
            }
        }
        assert!(alone > 0, "no image is from the time alone");
    }
}
