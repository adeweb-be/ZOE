//! The maintenance mode of a storage (F27): a drain and a resume.
//!
//! A storage serves, drains or is drained. From the start of a drain, the
//! storage refuses each `register` and each new transaction: a
//! `tpc_begin`, and the first vote of a transaction that began before the
//! drain, fail with `StorageError`. A transaction whose first vote started
//! before the drain may finish until the deadline of the drain, also when
//! that vote still waits for a lock. Then the drain closes each connection
//! of the storage as a stop of the server closes it: the connection reads
//! no more calls, the calls that it read run, and the client gets its last
//! frame, then a FIN. The open transactions abort. A connection that did
//! not end `GRACE` after its close drops, as at the stop of the runtime.
//!
//! The storage is quiet when it has no connection. Then it has no open
//! transaction and no lock. The drain folds the log of the store, checks
//! that the lock table is empty, reads the last tid, and gives its report.
//! A drained storage keeps its store open and its lock held, and refuses
//! `register` until a resume.
//!
//! Several calls can run one drain (`Drain`). They share its steps, and the
//! first that ends it writes the report. A resume can come while another
//! call still runs a step. So each step that changes the storage checks,
//! under the mutex, that the storage is still in the drain of its call.
//!
//! The waits of a drain run on a `Runtime`, so the simulator runs them.
//! A drain takes no lock that a vote, a finish or the hub takes: only the
//! mutex of the maintenance state, for a few steps.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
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

/// One drain of a storage. Each call that runs the drain holds it.
#[derive(Debug, Clone)]
pub(crate) struct Drain {
    /// The number of the drain. Each drain of the storage has a higher
    /// number than the drains before it.
    number: u64,
    /// The report, from the end of the drain on. A resume keeps it.
    report: Arc<OnceLock<Report>>,
}

impl Drain {
    /// Return the report of the drain, or `None` while the drain runs.
    pub(crate) fn report(&self) -> Option<Report> {
        self.report.get().cloned()
    }

    /// Return the report of a drain that does not run. Without a report,
    /// fail: the storage serves.
    fn outcome(&self) -> Result<Report, Unsettled> {
        self.report()
            .ok_or_else(|| Unsettled::Unavailable("the storage serves".to_owned()))
    }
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
    /// The number of the last drain. It only goes forward.
    drains: u64,
    /// The server gives its lead away, or closes its clients: only the server
    /// ends the mode.
    gives: bool,
    /// An operator asked for the mode.
    wanted: bool,
    /// The transactions whose first vote started and that did not end.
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
    Draining(Running),
    Drained(Drain, Report),
}

/// A drain that runs.
struct Running {
    drain: Drain,
    /// The time of the runtime at which the voted transactions stop
    /// finishing.
    deadline: Duration,
    /// The time of the close of the connections, or `None` before it.
    closed_at: Option<Duration>,
    connections_closed: usize,
    transactions_finished: usize,
    transactions_aborted: usize,
}

impl State {
    /// Return the state of `drain` while it runs, or `None` after its end.
    fn running(&self, drain: &Drain) -> Option<&Running> {
        match &self.mode {
            Mode::Draining(running) if running.drain.number == drain.number => Some(running),
            _ => None,
        }
    }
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
            Mode::Drained(_, report) => Phase::Drained(report.clone()),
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
    /// transactions may finish until `now + timeout`. Return the drain. A
    /// storage that is drained already gives its last drain, which has its
    /// report. A drain that runs keeps its deadline.
    pub(crate) fn enter(&self, now: Duration, timeout: Duration) -> Drain {
        let mut state = self.lock();
        state.wanted = true;
        self.start(state, now, timeout)
    }

    /// Start a drain as `enter` does, for a server that gives its lead away,
    /// or that closes its clients (ADR 0075, section 6). A transaction after
    /// the row `standby` would be in no other store. So no resume ends the
    /// mode, until `keep`.
    pub(crate) fn give(&self, now: Duration, timeout: Duration) -> Drain {
        let mut state = self.lock();
        state.gives = true;
        self.start(state, now, timeout)
    }

    fn start(&self, mut state: MutexGuard<'_, State>, now: Duration, timeout: Duration) -> Drain {
        match &state.mode {
            Mode::Drained(drain, _) => return drain.clone(),
            Mode::Draining(running) => return running.drain.clone(),
            Mode::Serving => {}
        }
        state.drains += 1;
        let drain = Drain {
            number: state.drains,
            report: Arc::default(),
        };
        state.mode = Mode::Draining(Running {
            drain: drain.clone(),
            deadline: now.saturating_add(timeout),
            closed_at: None,
            connections_closed: 0,
            transactions_finished: 0,
            transactions_aborted: 0,
        });
        drop(state);
        self.notify();
        drain
    }

    /// End the maintenance mode of a drained storage. A storage that
    /// serves stays so. A drain that runs refuses it, and so does a server
    /// that gives its lead away.
    pub(crate) fn resume(&self) -> Result<(), Busy> {
        let mut state = self.lock();
        if state.gives {
            return Err(Busy);
        }
        state.wanted = false;
        match state.mode {
            Mode::Draining(_) => return Err(Busy),
            Mode::Drained(..) => state.mode = Mode::Serving,
            Mode::Serving => return Ok(()),
        }
        drop(state);
        self.notify();
        Ok(())
    }

    /// Serve again after `give`, also when that drain runs: the server keeps
    /// its lead, or closed the ports. The drain then ends without a report.
    /// A mode that an operator asked for stays.
    pub(crate) fn keep(&self) {
        let mut state = self.lock();
        state.gives = false;
        if !state.wanted {
            state.mode = Mode::Serving;
        }
        drop(state);
        self.notify();
    }

    /// Run `drain` of `enter` to its end: wait for the voted transactions,
    /// close the connections, wait until no connection is left, and check
    /// the store. Return the report. `store` is the store of the storage,
    /// which `pool` reads on `runtime`. `stop` is the stop signal of the
    /// server: from it on, the drain gives no report.
    ///
    /// The steps change nothing that is done already, so concurrent calls
    /// share one drain, and the first report stays. When another call ended
    /// the drain, this call changes nothing more and returns that report,
    /// also after a resume and during a later drain.
    pub(crate) async fn settle(
        &self,
        drain: &Drain,
        store: &Weak<Store>,
        pool: &Pool,
        runtime: &dyn Runtime,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<Report, Unsettled> {
        let mut changes = self.changed.subscribe();
        // The voted transactions finish, until the deadline.
        let deadline = self.lock().running(drain).map(|running| running.deadline);
        let Some(deadline) = deadline else {
            return drain.outcome();
        };
        let voted =
            |state: &State, running: &Running| state.voted == 0 || running.closed_at.is_some();
        self.wait(drain, &mut changes, runtime, stop, voted, Some(deadline))
            .await?;
        // The clients of the leader of a pair get their replies after the
        // confirmations of the standby, until the deadline.
        while drain.report().is_none() && runtime.now() < deadline && waits_for_standby(store) {
            tokio::select! {
                biased;
                () = stopped(stop) => return Err(Unsettled::Stopping),
                () = runtime.sleep(LOCK_PAUSE) => {}
            }
        }
        // Each connection closes as at a stop. A connection that did not end
        // after `GRACE` drops. A pack of a closed connection ends after its
        // step: the wake ends its pause.
        let Some(closed_at) = self.close(drain, runtime.now()) else {
            return drain.outcome();
        };
        if let Some(pack) = &self.pack {
            pack.wake();
        }
        let ended = |state: &State, _: &Running| state.sessions.is_empty();
        let grace = Some(closed_at + GRACE);
        if !self
            .wait(drain, &mut changes, runtime, stop, ended, grace)
            .await?
        {
            self.drop_tasks(drain);
            self.wait(drain, &mut changes, runtime, stop, ended, None)
                .await?;
        }
        let last_tid = loop {
            // Another call can end the drain. After a resume, the lock table
            // can hold locks for ever.
            if let Some(report) = drain.report() {
                return Ok(report);
            }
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
                Some(Err(error)) => {
                    return drain.report().ok_or(Unsettled::Unavailable(error));
                }
                None => {
                    let error = "the check of the store did not run".to_owned();
                    return drain.report().ok_or(Unsettled::Unavailable(error));
                }
            }
        };
        // The stop can come while the store is checked. The drain then
        // gives no report.
        if *stop.borrow() {
            return Err(Unsettled::Stopping);
        }
        self.drained(drain, last_tid)
    }

    /// Wait until `done` holds for the state while `drain` runs, until the
    /// end of `drain`, until the time `until` of `runtime`, or forever
    /// without it. Return false when the time passed first.
    async fn wait(
        &self,
        drain: &Drain,
        changes: &mut watch::Receiver<()>,
        runtime: &dyn Runtime,
        stop: &mut watch::Receiver<bool>,
        done: impl Fn(&State, &Running) -> bool,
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
            {
                let state = self.lock();
                if state
                    .running(drain)
                    .is_none_or(|running| done(&state, running))
                {
                    return Ok(true);
                }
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
    /// time of the close, or `None` when `drain` ended.
    fn close(&self, drain: &Drain, now: Duration) -> Option<Duration> {
        let mut guard = self.lock();
        let state = &mut *guard;
        let running = match &mut state.mode {
            Mode::Draining(running) if running.drain.number == drain.number => running,
            _ => return None,
        };
        if running.closed_at.is_some() {
            return running.closed_at;
        }
        running.closed_at = Some(now);
        running.connections_closed = state.sessions.len();
        for stopping in state.sessions.values() {
            stopping.close();
        }
        Some(now)
    }

    /// Drop the task of each connection that is left, while `drain` runs.
    fn drop_tasks(&self, drain: &Drain) {
        let state = self.lock();
        if state.running(drain).is_some() {
            for stopping in state.sessions.values() {
                stopping.drop_task();
            }
        }
    }

    /// Mark the storage as drained by `drain`, with the last tid `last_tid`
    /// of its store. Return the report. When `drain` ended, change nothing
    /// and return its first report.
    fn drained(&self, drain: &Drain, last_tid: Tid) -> Result<Report, Unsettled> {
        let mut state = self.lock();
        let Some(running) = state.running(drain) else {
            return drain.outcome();
        };
        let report = Report {
            connections_closed: running.connections_closed,
            transactions_finished: running.transactions_finished,
            transactions_aborted: running.transactions_aborted,
            last_tid,
        };
        let report = drain.report.get_or_init(|| report).clone();
        state.mode = Mode::Drained(drain.clone(), report.clone());
        drop(state);
        self.notify();
        Ok(report)
    }
}

impl Default for Maintenance {
    fn default() -> Self {
        Self::new()
    }
}

/// Wait until the server stops. When the sender of the signal drops and
/// sent no stop, the stop never comes.
async fn stopped(stop: &mut watch::Receiver<bool>) {
    if stop.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Tell if a commit of `store` waits for the confirmation of a standby.
fn waits_for_standby(store: &Weak<Store>) -> bool {
    store
        .upgrade()
        .is_some_and(|store| store.last_transaction() < store.last_committed())
}

/// Fold the log of `store` and read its lock table. Return its last tid
/// when the table is empty, `None` when a lock is held or a commit waits for
/// the confirmation of a standby, or the error of a store that closed or
/// whose fold failed.
fn quiet(store: &Weak<Store>) -> Result<Option<Tid>, String> {
    if waits_for_standby(store) {
        return Ok(None);
    }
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
/// waits for each marked transaction whose first vote started, and counts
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
        if let Mode::Draining(running) = &mut state.mode {
            if self.committed {
                running.transactions_finished += 1;
            } else {
                running.transactions_aborted += 1;
            }
        }
        drop(state);
        self.maintenance.notify();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::future::Future;
    use std::num::NonZeroUsize;
    use std::pin::pin;
    use std::task::Poll;

    use super::*;
    use crate::protocol::testing::{Fresh, fresh_dir, poll};
    use crate::runtime::{BoxFuture, Tokio};

    #[test]
    fn a_drain_refuses_new_connections_and_new_transactions_and_lets_a_voted_one_finish() {
        let maintenance = Arc::new(Maintenance::new());
        let (_stop, stopping) = Stopping::new();
        let joined = maintenance.join(&stopping.connection()).unwrap();
        let mut voted = maintenance.begin().unwrap();
        assert!(voted.vote());
        let mut late = maintenance.begin().unwrap();

        let drain = maintenance.enter(Duration::ZERO, Duration::from_secs(5));
        assert_eq!(drain.report(), None);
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
        let report = maintenance.drained(&drain, Tid(7)).unwrap();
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
            maintenance.enter(Duration::ZERO, Duration::ZERO).report(),
            Some(report.clone())
        );
        assert!(maintenance.join(&stopping.connection()).is_none());
        assert_eq!(maintenance.resume(), Ok(()));
        assert_eq!(maintenance.phase(), Phase::Serving);
        assert!(maintenance.join(&stopping.connection()).is_some());
        // A resume of a storage that serves changes nothing.
        assert_eq!(maintenance.resume(), Ok(()));
    }

    #[test]
    fn a_resume_waits_for_a_server_that_gives_its_lead_away() {
        let maintenance = Maintenance::new();
        let drain = maintenance.give(Duration::ZERO, Duration::ZERO);
        maintenance.drained(&drain, Tid(7)).unwrap();
        assert_eq!(maintenance.resume(), Err(Busy));
        assert!(!maintenance.serves());
        // The server keeps its lead.
        maintenance.keep();
        assert!(maintenance.serves());
        assert_eq!(maintenance.resume(), Ok(()));

        // The drain of an operator stays after it.
        maintenance.give(Duration::ZERO, Duration::ZERO);
        maintenance.enter(Duration::ZERO, Duration::ZERO);
        maintenance.keep();
        assert!(!maintenance.serves());
        let drain = maintenance.enter(Duration::ZERO, Duration::ZERO);
        maintenance.drained(&drain, Tid(7)).unwrap();
        assert_eq!(maintenance.resume(), Ok(()));
        assert!(maintenance.serves());
        // The next switchover does not keep that mode.
        maintenance.give(Duration::ZERO, Duration::ZERO);
        maintenance.keep();
        assert!(maintenance.serves());
    }

    /// Run `settle` of `drain` of `maintenance` to its end on a new store,
    /// with the stop signal of the server set when `stopped` is true.
    fn settle_on_new_store(
        maintenance: &Maintenance,
        drain: &Drain,
        name: &str,
        stopped: bool,
    ) -> Result<Report, Unsettled> {
        let dir = fresh_dir(name);
        let store = Arc::new(Store::open(&dir).unwrap());
        let weak = Arc::downgrade(&store);
        let pool = Pool::new(std::num::NonZeroUsize::MIN);
        let (_stop, mut stop) = watch::channel(stopped);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(maintenance.settle(drain, &weak, &pool, &Tokio, &mut stop))
    }

    #[test]
    fn a_drain_that_waits_when_the_stop_comes_ends_with_stopping() {
        let maintenance = Arc::new(Maintenance::new());
        let (_stop, stopping) = Stopping::new();
        let joined = maintenance.join(&stopping.connection()).unwrap();
        let mut voted = maintenance.begin().unwrap();
        assert!(voted.vote());
        let drain = maintenance.enter(Tokio.now(), Duration::from_secs(60));
        assert_eq!(drain.report(), None);
        // The stop comes before the drain checks its first wait. The stop
        // of the server aborts the voted transaction and ends the
        // connection, so each wait of the drain is over already.
        drop(voted);
        drop(joined);
        let settled = settle_on_new_store(&maintenance, &drain, "stop-before-wait", true);
        assert_eq!(settled, Err(Unsettled::Stopping));
        assert_eq!(maintenance.phase(), Phase::Draining);
    }

    #[test]
    fn a_drain_that_ended_before_the_stop_keeps_its_report() {
        let maintenance = Maintenance::new();
        let drain = maintenance.enter(Duration::ZERO, Duration::ZERO);
        let report = maintenance.drained(&drain, Tid(7)).unwrap();
        let settled = settle_on_new_store(&maintenance, &drain, "drained-then-stop", true);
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
        let drain = maintenance.enter(Duration::ZERO, Duration::ZERO);
        let closed_at = maintenance.close(&drain, Duration::from_secs(3));
        assert_eq!(closed_at, Some(Duration::from_secs(3)));
        assert!(one.is_set() && two.is_set());
        // A second close keeps the time and the count of the first.
        assert_eq!(maintenance.close(&drain, Duration::from_secs(9)), closed_at);
        let report = maintenance.drained(&drain, Tid(1)).unwrap();
        assert_eq!(report.connections_closed, 2);
        // The signal of the server does not stop.
        assert!(!stopping.is_set());
    }

    /// A simulated runtime. Its time moves, and the work of its threads
    /// runs, only when the test says so.
    struct Held {
        now: watch::Sender<Duration>,
        work: Mutex<VecDeque<Box<dyn FnOnce() + Send>>>,
    }

    impl Held {
        fn new() -> Self {
            Self {
                now: watch::Sender::new(Duration::ZERO),
                work: Mutex::default(),
            }
        }

        fn advance(&self, by: Duration) {
            self.now.send_modify(|now| *now += by);
        }

        /// Run the work that waits the longest. Panic when none waits.
        fn run_work(&self) {
            let work = self.work.lock().unwrap().pop_front();
            work.expect("no work waits for a thread")();
        }
    }

    impl Runtime for Held {
        fn spawn(&self, _task: BoxFuture<()>) {
            unreachable!("a drain starts no task");
        }

        fn spawn_blocking(&self, work: Box<dyn FnOnce() + Send>) {
            self.work.lock().unwrap().push_back(work);
        }

        fn sleep(&self, duration: Duration) -> BoxFuture<()> {
            let until = self.now() + duration;
            let mut time = self.now.subscribe();
            Box::pin(async move {
                if time.wait_for(|now| *now >= until).await.is_err() {
                    std::future::pending::<()>().await;
                }
            })
        }

        fn now(&self) -> Duration {
            *self.now.borrow()
        }
    }

    /// A storage on a new store, whose drains run on a `Held` runtime.
    struct Drainable {
        maintenance: Arc<Maintenance>,
        runtime: Held,
        store: Arc<Store>,
        /// Two threads, so two calls can check the store at once.
        pool: Pool,
        stop: watch::Sender<bool>,
        _dir: Fresh,
    }

    impl Drainable {
        fn new(name: &str) -> Self {
            let dir = fresh_dir(name);
            Self {
                maintenance: Arc::new(Maintenance::new()),
                runtime: Held::new(),
                store: Arc::new(Store::open(&dir).unwrap()),
                pool: Pool::new(NonZeroUsize::new(2).unwrap()),
                stop: watch::Sender::new(false),
                _dir: dir,
            }
        }

        /// Ask for a drain, and run it, as `POST /admin/drain` does.
        fn drain(&self) -> impl Future<Output = Result<Report, Unsettled>> {
            let timeout = Duration::from_secs(60);
            let drain = self.maintenance.enter(self.runtime.now(), timeout);
            async move {
                let store = Arc::downgrade(&self.store);
                let mut stop = self.stop.subscribe();
                self.maintenance
                    .settle(&drain, &store, &self.pool, &self.runtime, &mut stop)
                    .await
            }
        }
    }

    #[test]
    fn a_drain_that_checks_the_store_after_a_resume_leaves_the_storage_serving() {
        let storage = Drainable::new("resume-during-check");
        let mut first = pin!(storage.drain());
        let mut second = pin!(storage.drain());
        // Each call waits for its check of the store.
        assert!(poll(&mut first).is_pending());
        assert!(poll(&mut second).is_pending());
        storage.runtime.run_work();
        let Poll::Ready(Ok(report)) = poll(&mut first) else {
            panic!("the first call gives no report");
        };
        assert_eq!(storage.maintenance.resume(), Ok(()));

        storage.runtime.run_work();
        let settled = poll(&mut second);
        assert_eq!(storage.maintenance.phase(), Phase::Serving);
        assert_eq!(settled, Poll::Ready(Ok(report)));
    }

    #[test]
    fn a_drain_that_comes_to_its_close_after_a_resume_drops_no_new_connection() {
        let storage = Drainable::new("resume-before-close");
        let (_stop, stopping) = Stopping::new();
        let mut voted = storage.maintenance.begin().unwrap();
        assert!(voted.vote());
        let mut first = pin!(storage.drain());
        let mut second = pin!(storage.drain());
        // Each call waits for the end of the voted transaction.
        assert!(poll(&mut first).is_pending());
        assert!(poll(&mut second).is_pending());
        voted.commit();
        drop(voted);
        assert!(poll(&mut first).is_pending());
        storage.runtime.run_work();
        let Poll::Ready(Ok(report)) = poll(&mut first) else {
            panic!("the first call gives no report");
        };
        assert_eq!(report.transactions_finished, 1);
        assert_eq!(storage.maintenance.resume(), Ok(()));
        let connection = stopping.connection();
        let _joined = storage.maintenance.join(&connection).unwrap();

        let mut settled = poll(&mut second);
        if settled.is_pending() {
            // The call waits for the new connection. Give it all the time
            // that a connection has after a close.
            storage.runtime.advance(GRACE);
            settled = poll(&mut second);
        }
        assert!(!connection.is_set(), "the drain dropped a new connection");
        assert_eq!(storage.maintenance.phase(), Phase::Serving);
        assert_eq!(settled, Poll::Ready(Ok(report)));
    }

    #[test]
    fn a_drain_that_ended_does_not_end_a_later_drain() {
        let storage = Drainable::new("later-drain");
        let (_stop, stopping) = Stopping::new();
        let mut first = pin!(storage.drain());
        let mut second = pin!(storage.drain());
        assert!(poll(&mut first).is_pending());
        assert!(poll(&mut second).is_pending());
        storage.runtime.run_work();
        let Poll::Ready(Ok(report)) = poll(&mut first) else {
            panic!("the first call gives no report");
        };
        assert_eq!(storage.maintenance.resume(), Ok(()));
        let connection = stopping.connection();
        let joined = storage.maintenance.join(&connection).unwrap();
        let mut later = pin!(storage.drain());
        assert!(poll(&mut later).is_pending());

        // The later drain still waits for the end of its connection.
        storage.runtime.run_work();
        let settled = poll(&mut second);
        assert_eq!(storage.maintenance.phase(), Phase::Draining);
        assert_eq!(settled, Poll::Ready(Ok(report)));
        drop(joined);
        assert!(poll(&mut later).is_pending());
        storage.runtime.run_work();
        let Poll::Ready(Ok(report)) = poll(&mut later) else {
            panic!("the later drain gives no report");
        };
        assert_eq!(report.connections_closed, 1);
    }
}
