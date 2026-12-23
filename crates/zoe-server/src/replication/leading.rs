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
//! On a host, `drive` takes these steps by itself. A crash between two
//! steps leaves the row `solo` in each store whose commits the standby can
//! lack.
//!
//! **The start.** The server opens its ports for the clients when the
//! standby is in sync or the server is alone (`opened`), so after the
//! timeout at the latest. A store that holds the row `solo` is alone at
//! once, and the other stores of the server too.
//!
//! The code reaches its tasks, its threads and the time only through
//! `Runtime`.

use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use tokio::sync::{Notify, watch};
use zoe_core::{Store, Tid, ZoeError};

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
            state.links += 1;
            state.link = Some(Link {
                id: state.links,
                sent: VecDeque::new(),
                number: 0,
                answered: 0,
                wrote: self.runtime.now(),
                given: last,
                whole: false,
                confirmed: last,
                ends: HashMap::new(),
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
        let link = state.link.as_ref()?;
        let written = link.sent.front().and_then(|sent| sent.at);
        let (given, wrote) = (link.given, link.wrote);
        let unsent = if store.last_committed() > given || !state.held.is_empty() {
            let since = *state.unsent.get_or_insert(now);
            // A large blob takes its time. Each part counts from the last.
            Some(since.max(wrote))
        } else {
            state.unsent = None;
            None
        };
        let since = written.into_iter().chain(unsent).min()?;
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
        let last = store.await_standby()?;
        // A commit after `last` can be on its way to the hub, which had no
        // limit. The standby must hold it too.
        let last = self.hub.hold(last);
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
        self.change(|link| {
            link.number = number;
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
        let known = self.change(|link| {
            link.answered = link.answered.max(number.min(link.number));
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

    /// End the connection.
    pub(super) fn leave(&self) {
        let mut state = self.storage.lock();
        if state.link.as_ref().is_some_and(|link| link.id == self.id) {
            state.link = None;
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
}

impl Leading {
    /// The blocking threads of a leader.
    pub(crate) const THREADS: usize = 1;

    /// Return the leader of `storages`, or `None` when none of them waits
    /// for a standby. `changed` is the one of the confirmations. The leader
    /// goes alone when it waits `timeout` for its standby.
    pub(crate) fn new(
        storages: &[Arc<NamedStorage>],
        timeout: Duration,
        runtime: Arc<dyn Runtime>,
        changed: Arc<Notify>,
    ) -> Option<Arc<Self>> {
        let storages: Vec<_> = (storages.iter())
            .filter_map(|storage| storage.confirmations().cloned())
            .collect();
        (!storages.is_empty()).then(|| {
            Arc::new(Self {
                storages,
                timeout,
                runtime,
                pool: Pool::new(NonZeroUsize::MIN),
                changed,
                solo: Mutex::new(Solo::No),
                opened: watch::Sender::new(false),
            })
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

    /// Return why the server cannot wait longer for its standby, and the
    /// storage that waits: something waited for the timeout.
    pub(crate) fn late(&self) -> Option<(&str, &'static str)> {
        self.storages.iter().find_map(|storage| {
            let store = storage.store.upgrade()?;
            let (time, why) = storage.waits(&store)?;
            (time >= self.timeout).then_some((storage.name.as_str(), why))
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
    fn open(&self) {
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
