//! The maintenance mode of a storage (F27): a drain and a resume.
//!
//! A storage serves, drains or is drained. From the start of a drain, the
//! storage refuses each `register` and each new transaction: a
//! `tpc_begin`, and the first vote of a transaction that began before the
//! drain, fail with `StorageError`. A transaction whose first vote passed
//! before the drain may finish until the deadline of the drain. Then the
//! drain closes each connection of the storage as a stop of the server
//! closes it: the connection reads no more calls, the calls that it read
//! run, and the client gets its last frame, then a FIN. The open
//! transactions abort. A connection that did not end `GRACE` after its
//! close drops, as at the stop of the runtime.
//!
//! The storage is quiet when it has no connection. Then it has no open
//! transaction and no lock. The drain folds the log of the store, checks
//! that the lock table is empty, reads the last tid, and gives its report.
//! A drained storage keeps its store open and its lock held, and refuses
//! `register` until a resume.
//!
//! The waits of a drain run on a `Runtime`, so the simulator runs them.
//! A drain takes no lock that a vote, a finish or the hub takes: only the
//! mutex of the maintenance state, for a few steps.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use tokio::sync::watch;
use zoe_core::{PackWaker, Store, Tid};

use crate::protocol::{Pool, Stopping};
use crate::runtime::Runtime;

/// The time that a connection has to end after the drain closed it. Then
/// its task drops. A client that reads its frames ends at once: only a
/// client that reads nothing waits this long.
const GRACE: Duration = Duration::from_secs(1);

/// The pause between two checks of the lock table of a quiet store.
const LOCK_PAUSE: Duration = Duration::from_millis(10);

/// The maintenance state of one storage. All the connections of the
/// storage share it.
pub(crate) struct Maintenance {
    state: Mutex<State>,
    /// A new value at each change of `state` that a drain waits for.
    changed: watch::Sender<()>,
    /// The waker of the pauses of the packs of the store. The close of the
    /// connections wakes it, so a pack of a closed connection ends at
    /// once, not at the end of its pause.
    pack: Option<PackWaker>,
}

/// The state of a storage, as the admin port shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Phase {
    /// The storage serves.
    Serving,
    /// A drain runs.
    Draining,
    /// The storage is drained, with the report of its drain.
    Drained(Report),
}

/// The report of a drain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Report {
    /// The connections that the drain closed.
    pub(crate) connections_closed: usize,
    /// The transactions that committed during the drain.
    pub(crate) transactions_finished: usize,
    /// The transactions that ended without a commit during the drain: a
    /// vote that the drain refused, an abort, a close.
    pub(crate) transactions_aborted: usize,
    /// The last tid of the store when it was quiet.
    pub(crate) last_tid: Tid,
}

/// Why a drain gives no report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Unsettled {
    /// The server stops.
    Stopping,
    /// The check of the store failed. The storage stays in the drain, and
    /// a new drain tries again.
    Unavailable(String),
}

/// The storage does not take a resume while a drain runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Busy;

#[derive(Default)]
struct State {
    mode: Mode,
    /// The transactions whose first vote passed and that did not end.
    voted: usize,
    /// The registered connections of the storage, by their place, each
    /// with the signal that closes it.
    sessions: BTreeMap<u64, Stopping>,
    /// The place of the next connection.
    next: u64,
}

#[derive(Default)]
enum Mode {
    #[default]
    Serving,
    Draining(Drain),
    Drained(Report),
}

/// A drain that runs.
struct Drain {
    /// The time of the runtime at which the voted transactions stop
    /// finishing.
    deadline: Duration,
    /// The time of the close of the connections, or `None` before it.
    closed_at: Option<Duration>,
    connections_closed: usize,
    transactions_finished: usize,
    transactions_aborted: usize,
}

impl Maintenance {
    /// Return the state of a storage that serves.
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::default(),
            changed: watch::Sender::new(()),
            pack: None,
        }
    }

    /// Wake `pack` when a drain closes the connections.
    pub(crate) fn waking(self, pack: PackWaker) -> Self {
        Self {
            pack: Some(pack),
            ..self
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wake the waits of the drains.
    fn notify(&self) {
        self.changed.send_replace(());
    }

    /// Return the phase of the storage.
    pub(crate) fn phase(&self) -> Phase {
        match &self.lock().mode {
            Mode::Serving => Phase::Serving,
            Mode::Draining(_) => Phase::Draining,
            Mode::Drained(report) => Phase::Drained(report.clone()),
        }
    }

    /// Tell if the storage serves: no drain runs, and it is not drained.
    pub(crate) fn serves(&self) -> bool {
        matches!(self.lock().mode, Mode::Serving)
    }

    /// Add a registered connection, which `stopping` closes. Return its
    /// place, whose drop takes it out. Return `None` when the storage
    /// does not serve: the `register` fails.
    pub(crate) fn join(self: &Arc<Self>, stopping: &Stopping) -> Option<Joined> {
        let mut state = self.lock();
        if !matches!(state.mode, Mode::Serving) {
            return None;
        }
        let place = state.next;
        state.next += 1;
        state.sessions.insert(place, stopping.clone());
        Some(Joined {
            maintenance: Arc::clone(self),
            place,
        })
    }

    /// Mark a transaction that begins. Return `None` when the storage does
    /// not serve: the transaction fails at its vote.
    pub(crate) fn begin(self: &Arc<Self>) -> Option<Mark> {
        self.serves().then(|| Mark {
            maintenance: Arc::clone(self),
            voted: false,
            committed: false,
        })
    }

    /// Start a drain at the time `now` of the runtime: the voted
    /// transactions may finish until `now + timeout`. Return the report of
    /// a storage that is drained already. A drain that runs keeps its
    /// deadline.
    pub(crate) fn enter(&self, now: Duration, timeout: Duration) -> Option<Report> {
        let mut state = self.lock();
        match &state.mode {
            Mode::Drained(report) => return Some(report.clone()),
            Mode::Draining(_) => return None,
            Mode::Serving => {}
        }
        state.mode = Mode::Draining(Drain {
            deadline: now.saturating_add(timeout),
            closed_at: None,
            connections_closed: 0,
            transactions_finished: 0,
            transactions_aborted: 0,
        });
        drop(state);
        self.notify();
        None
    }

    /// End the maintenance mode of a drained storage. A storage that
    /// serves stays so. A drain that runs refuses it.
    pub(crate) fn resume(&self) -> Result<(), Busy> {
        let mut state = self.lock();
        match state.mode {
            Mode::Draining(_) => return Err(Busy),
            Mode::Drained(_) => state.mode = Mode::Serving,
            Mode::Serving => return Ok(()),
        }
        drop(state);
        self.notify();
        Ok(())
    }

    /// Run the drain that `enter` started to its end: wait for the voted
    /// transactions, close the connections, wait until no connection is
    /// left, and check the store. Return the report. `store` is the store
    /// of the storage, which `pool` reads on `runtime`. `stop` is the stop
    /// signal of the server: from it on, the drain gives no report.
    ///
    /// The steps change nothing that is done already, so concurrent calls
    /// share one drain, and the first report stays.
    pub(crate) async fn settle(
        &self,
        store: &Weak<Store>,
        pool: &Pool,
        runtime: &dyn Runtime,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<Report, Unsettled> {
        let mut changes = self.changed.subscribe();
        // The voted transactions finish, until the deadline.
        let deadline = match &self.lock().mode {
            Mode::Draining(drain) => drain.deadline,
            Mode::Drained(report) => return Ok(report.clone()),
            Mode::Serving => return Err(Unsettled::Unavailable("the storage serves".to_owned())),
        };
        let voted = |state: &State| state.voted == 0 || closed_at(state).is_some();
        self.wait(&mut changes, runtime, stop, voted, Some(deadline))
            .await?;
        // Each connection closes as at a stop. A connection that did not end
        // after `GRACE` drops. A pack of a closed connection ends after its
        // step: the wake ends its pause.
        let closed_at = self.close(runtime.now());
        if let Some(pack) = &self.pack {
            pack.wake();
        }
        let ended = |state: &State| state.sessions.is_empty();
        if !self
            .wait(&mut changes, runtime, stop, ended, Some(closed_at + GRACE))
            .await?
        {
            self.drop_tasks();
            self.wait(&mut changes, runtime, stop, ended, None).await?;
        }
        let last_tid = loop {
            let store = store.clone();
            let checked = pool.run(runtime, move || quiet(&store)).await;
            match checked {
                Some(Ok(Some(last_tid))) => break last_tid,
                Some(Ok(None)) => {
                    // A lock of a transaction that ended goes at once. Wait
                    // for it.
                    tokio::select! {
                        biased;
                        () = stopped(stop) => return Err(Unsettled::Stopping),
                        () = runtime.sleep(LOCK_PAUSE) => {}
                    }
                }
                Some(Err(error)) => return Err(Unsettled::Unavailable(error)),
                None => {
                    return Err(Unsettled::Unavailable(
                        "the check of the store did not run".to_owned(),
                    ));
                }
            }
        };
        // The stop can come while the store is checked. The drain then
        // gives no report.
        if *stop.borrow() {
            return Err(Unsettled::Stopping);
        }
        Ok(self.drained(last_tid))
    }

    /// Wait until `done` holds for the state, until the time `until` of
    /// `runtime`, or forever without it. Return whether `done` holds.
    async fn wait(
        &self,
        changes: &mut watch::Receiver<()>,
        runtime: &dyn Runtime,
        stop: &mut watch::Receiver<bool>,
        done: impl Fn(&State) -> bool,
        until: Option<Duration>,
    ) -> Result<bool, Unsettled> {
        loop {
            // The stop comes first. The stop of the server aborts the
            // transactions and closes the connections, and so it can also
            // make `done` hold.
            if *stop.borrow() {
                return Err(Unsettled::Stopping);
            }
            changes.borrow_and_update();
            if done(&self.lock()) {
                return Ok(true);
            }
            let left = until.map(|until| until.saturating_sub(runtime.now()));
            if left.is_some_and(|left| left.is_zero()) {
                return Ok(false);
            }
            let timer = async {
                match left {
                    Some(left) => runtime.sleep(left).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                () = stopped(stop) => return Err(Unsettled::Stopping),
                _ = changes.changed() => {}
                () = timer => {}
            }
        }
    }

    /// Close each connection of the storage as at a stop, once. Return the
    /// time of the close.
    fn close(&self, now: Duration) -> Duration {
        let mut guard = self.lock();
        let state = &mut *guard;
        let Mode::Draining(drain) = &mut state.mode else {
            return now;
        };
        if let Some(closed_at) = drain.closed_at {
            return closed_at;
        }
        drain.closed_at = Some(now);
        drain.connections_closed = state.sessions.len();
        for stopping in state.sessions.values() {
            stopping.close();
        }
        now
    }

    /// Drop the task of each connection that is left.
    fn drop_tasks(&self) {
        for stopping in self.lock().sessions.values() {
            stopping.drop_task();
        }
    }

    /// Mark the storage as drained, with the last tid `last_tid` of its
    /// store. Return its report. The first report stays.
    fn drained(&self, last_tid: Tid) -> Report {
        let mut state = self.lock();
        let report = match &state.mode {
            Mode::Drained(report) => return report.clone(),
            Mode::Draining(drain) => Report {
                connections_closed: drain.connections_closed,
                transactions_finished: drain.transactions_finished,
                transactions_aborted: drain.transactions_aborted,
                last_tid,
            },
            Mode::Serving => Report {
                connections_closed: 0,
                transactions_finished: 0,
                transactions_aborted: 0,
                last_tid,
            },
        };
        state.mode = Mode::Drained(report.clone());
        drop(state);
        self.notify();
        report
    }
}

impl Default for Maintenance {
    fn default() -> Self {
        Self::new()
    }
}

/// Return the time of the close of the connections of the drain that
/// runs, or `None`.
fn closed_at(state: &State) -> Option<Duration> {
    match &state.mode {
        Mode::Draining(drain) => drain.closed_at,
        _ => None,
    }
}

/// Wait until the server stops. When the sender of the signal drops and
/// sent no stop, the stop never comes.
async fn stopped(stop: &mut watch::Receiver<bool>) {
    if stop.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Fold the log of `store` and read its lock table. Return its last tid
/// when the table is empty, `None` when a lock is held, or the error of a
/// store that closed or whose fold failed.
fn quiet(store: &Weak<Store>) -> Result<Option<Tid>, String> {
    let store = store.upgrade().ok_or("the store closed")?;
    store
        .fold()
        .map_err(|error| format!("the fold of the log failed: {error}"))?;
    Ok(store
        .lock_table_is_empty()
        .then(|| store.last_transaction()))
}

/// The place of a registered connection. Its drop takes the connection
/// out of the storage.
pub(crate) struct Joined {
    maintenance: Arc<Maintenance>,
    place: u64,
}

impl Drop for Joined {
    fn drop(&mut self) {
        self.maintenance.lock().sessions.remove(&self.place);
        self.maintenance.notify();
    }
}

/// The mark of a transaction that began while the storage served. A drain
/// waits for each marked transaction whose first vote passed, and counts
/// each marked transaction that ends during it.
pub(crate) struct Mark {
    maintenance: Arc<Maintenance>,
    voted: bool,
    committed: bool,
}

impl Mark {
    /// Mark the first vote of the transaction, before it takes its locks.
    /// Return false when the storage does not serve: the vote fails. A
    /// later vote passes.
    pub(crate) fn vote(&mut self) -> bool {
        if self.voted {
            return true;
        }
        let mut state = self.maintenance.lock();
        if !matches!(state.mode, Mode::Serving) {
            return false;
        }
        state.voted += 1;
        self.voted = true;
        true
    }

    /// Mark the commit of the transaction.
    pub(crate) fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for Mark {
    /// The end of the transaction: leave the voted transactions, and count
    /// the end in the drain that runs.
    fn drop(&mut self) {
        let mut state = self.maintenance.lock();
        if self.voted {
            state.voted -= 1;
        }
        if let Mode::Draining(drain) = &mut state.mode {
            if self.committed {
                drain.transactions_finished += 1;
            } else {
                drain.transactions_aborted += 1;
            }
        }
        drop(state);
        self.maintenance.notify();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::Tokio;

    #[test]
    fn a_drain_refuses_new_connections_and_new_transactions_and_lets_a_voted_one_finish() {
        let maintenance = Arc::new(Maintenance::new());
        let (_stop, stopping) = Stopping::new();
        let joined = maintenance.join(&stopping.connection()).unwrap();
        let mut voted = maintenance.begin().unwrap();
        assert!(voted.vote());
        let mut late = maintenance.begin().unwrap();

        assert_eq!(
            maintenance.enter(Duration::ZERO, Duration::from_secs(5)),
            None
        );
        assert_eq!(maintenance.phase(), Phase::Draining);
        assert!(maintenance.join(&stopping.connection()).is_none());
        assert!(maintenance.begin().is_none());
        // A vote after the start of the drain fails, and a second vote of a
        // voted transaction passes.
        assert!(!late.vote());
        assert!(voted.vote());
        assert_eq!(maintenance.resume(), Err(Busy));

        voted.commit();
        drop(voted);
        drop(late);
        drop(joined);
        let report = maintenance.drained(Tid(7));
        assert_eq!(
            report,
            Report {
                connections_closed: 0,
                transactions_finished: 1,
                transactions_aborted: 1,
                last_tid: Tid(7),
            }
        );
        // A second drain gives the same report.
        assert_eq!(
            maintenance.enter(Duration::ZERO, Duration::ZERO),
            Some(report.clone())
        );
        assert!(maintenance.join(&stopping.connection()).is_none());
        assert_eq!(maintenance.resume(), Ok(()));
        assert_eq!(maintenance.phase(), Phase::Serving);
        assert!(maintenance.join(&stopping.connection()).is_some());
        // A resume of a storage that serves changes nothing.
        assert_eq!(maintenance.resume(), Ok(()));
    }

    /// Run `settle` of `maintenance` to its end on a new store, with the
    /// stop signal of the server set when `stopped` is true.
    fn settle_on_new_store(
        maintenance: &Maintenance,
        name: &str,
        stopped: bool,
    ) -> Result<Report, Unsettled> {
        let dir = crate::protocol::testing::fresh_dir(name);
        let store = Arc::new(Store::open(&dir).unwrap());
        let weak = Arc::downgrade(&store);
        let pool = Pool::new(std::num::NonZeroUsize::MIN);
        let (_stop, mut stop) = watch::channel(stopped);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(maintenance.settle(&weak, &pool, &Tokio, &mut stop))
    }

    #[test]
    fn a_drain_that_waits_when_the_stop_comes_ends_with_stopping() {
        let maintenance = Arc::new(Maintenance::new());
        let (_stop, stopping) = Stopping::new();
        let joined = maintenance.join(&stopping.connection()).unwrap();
        let mut voted = maintenance.begin().unwrap();
        assert!(voted.vote());
        assert_eq!(
            maintenance.enter(Tokio.now(), Duration::from_secs(60)),
            None
        );
        // The stop comes before the drain checks its first wait. The stop
        // of the server aborts the voted transaction and ends the
        // connection, so each wait of the drain is over already.
        drop(voted);
        drop(joined);
        let settled = settle_on_new_store(&maintenance, "stop-before-wait", true);
        assert_eq!(settled, Err(Unsettled::Stopping));
        assert_eq!(maintenance.phase(), Phase::Draining);
    }

    #[test]
    fn a_drain_that_ended_before_the_stop_keeps_its_report() {
        let maintenance = Maintenance::new();
        maintenance.enter(Duration::ZERO, Duration::ZERO);
        let report = maintenance.drained(Tid(7));
        let settled = settle_on_new_store(&maintenance, "drained-then-stop", true);
        assert_eq!(settled, Ok(report));
    }

    #[test]
    fn the_close_reaches_each_connection_once_and_counts_it() {
        let maintenance = Arc::new(Maintenance::new());
        let (_stop, stopping) = Stopping::new();
        let (one, two) = (stopping.connection(), stopping.connection());
        let _joined = [
            maintenance.join(&one).unwrap(),
            maintenance.join(&two).unwrap(),
        ];
        assert!(!one.is_set() && !two.is_set());
        maintenance.enter(Duration::ZERO, Duration::ZERO);
        let closed_at = maintenance.close(Duration::from_secs(3));
        assert_eq!(closed_at, Duration::from_secs(3));
        assert!(one.is_set() && two.is_set());
        // A second close keeps the time and the count of the first.
        assert_eq!(maintenance.close(Duration::from_secs(9)), closed_at);
        assert_eq!(maintenance.drained(Tid(1)).connections_closed, 2);
        // The signal of the server does not stop.
        assert!(!stopping.is_set());
    }
}
