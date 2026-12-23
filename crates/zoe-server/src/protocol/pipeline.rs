//! The calls of one connection run concurrently.
//!
//! The reader of a connection gives each call to `Calls` in the order of
//! arrival. Each call takes a `Ticket` before it starts: a slot among the
//! calls of its connection that run or wait, and room for its reply in the
//! session queue. A connection has `QUEUE` slots. So at most `QUEUE` calls
//! of a connection run or wait, the replies that wait for a client stay
//! bounded, and a call never waits to put its reply. Each reply carries the
//! message id of its call and goes out when its call ends, so the replies
//! can go out in another order than their calls.
//!
//! - `register` runs first, alone. The reader gives no other call before
//!   it ends. The same holds for `set_client_label`, so each call that
//!   comes after it logs with the label, and for `iterator_gc`, so a later
//!   call for an iterator that it removed fails with `KeyError`. The calls
//!   that started before these two still run.
//! - The calls of the transaction run in order on one thread, from
//!   `tpc_begin` to the end of the transaction (`Lane`). A vote that waits
//!   for a lock stops only the calls of the transaction behind it. At most
//!   `TRANSACTIONS` transactions of all the connections hold a thread at
//!   once (`Places`). A transaction that did not begin, or that an error
//!   ended, holds no thread: it waits in the lane for its vote.
//! - `sendBlob`, `pack` and the writes outside the transaction run on a
//!   thread of their own, because they wait for the client, run for a long
//!   time, or wait for the writer of the store. At most `DOWNLOADS`
//!   downloads of all the connections hold a thread at once. The next ones
//!   wait for a place in the order of arrival, on a task. A download keeps
//!   its slot until it ends, and gives back its room after its first frame.
//!   One pack and one write of the clients of a storage hold a thread at
//!   once. The next ones wait in the same way, because the store runs one
//!   pack at a time and takes one write at a time. So these writes run in
//!   the order of arrival.
//! - The other calls run on the read pool: at most `--blocking-threads`
//!   calls of all the connections run at once. A call of the read pool
//!   also takes a turn in the window of its connection (`sending::Turn`),
//!   so a client that reads slowly runs one such call at a time.
//!
//! A call starts only while at most `sending::WAITING` bytes of frames of
//! the session wait for the client. It waits for that, and for its turn,
//! before it starts, never on a thread of the read pool.
//!
//! A connection with no call that runs and no open transaction holds no
//! thread. `server_threads` counts the threads that the server needs, so
//! the open transactions, the downloads, the packs and the writes never
//! take the threads of the read pool. The calls reach their tasks and their
//! threads through the `Runtime` of the connection, and a thread waits only
//! through `runtime::block_on`, so the simulator runs the same code.
//!
//! Each call runs in a `connection` span of its own, with the client and
//! the storage that the session has when the call starts, and inside it in
//! the span of the call in the traces (`Session::request`). The thread of
//! the transaction drops the transaction in a `connection` span too.

use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};

use super::compress::Compressor;
use super::message::Call;
use super::method;
use super::sending::{Room, Sending, Turn};
use super::session::{self, Outcome, Reply, Session, Transaction};
use super::{QUEUE, Stopping, Storages};
use crate::runtime::{Runtime, block_on};

/// The read pool: the threads that run the calls that read. At most its
/// number of threads run these calls at once, on blocking threads of the
/// runtime. All the connections share it.
#[derive(Clone)]
pub(crate) struct Pool(Arc<Semaphore>);

impl Pool {
    /// A pool of `threads` threads.
    pub(crate) fn new(threads: NonZeroUsize) -> Self {
        Self(Arc::new(Semaphore::new(
            threads.get().min(Semaphore::MAX_PERMITS),
        )))
    }

    /// The number of cores of the machine, or 1 when it is not known.
    pub(crate) fn cores() -> NonZeroUsize {
        std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN)
    }

    /// Run `work` on a blocking thread of `runtime`, when a thread of the
    /// pool is free. Return `None` when `work` panics, or when the runtime
    /// drops it.
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        runtime: &dyn Runtime,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let permit = Arc::clone(&self.0).acquire_owned().await.ok()?;
        let (sender, output) = oneshot::channel();
        // The thread keeps its permit until `work` ends, also when this
        // future drops.
        runtime.spawn_blocking(Box::new(move || {
            let _permit = permit;
            let _ = sender.send(work());
        }));
        output.await.ok()
    }

    /// Start `work` on a blocking thread of `runtime` at once, when a
    /// thread of the pool is free. Otherwise give `work` back. The caller
    /// does not wait for the thread.
    pub(crate) fn try_start<W: FnOnce() + Send + 'static>(
        &self,
        runtime: &dyn Runtime,
        work: W,
    ) -> Result<(), W> {
        let Ok(permit) = Arc::clone(&self.0).try_acquire_owned() else {
            return Err(work);
        };
        runtime.spawn_blocking(Box::new(move || {
            let _permit = permit;
            work();
        }));
        Ok(())
    }
}

/// The most transactions that hold a thread at once, for all the
/// connections together. A transaction that stages, votes or holds intent
/// locks holds the thread that began it until it ends.
pub(crate) const TRANSACTIONS: usize = 384;

/// The threads of the blocking pool for the work that is no transaction,
/// runs on no pool and has no place of a storage: at most `DOWNLOADS`
/// downloads, the calls of the transactions that did not begin, the calls
/// of the MCP listener and of the admin port, the sweep, and the names that
/// the server looks up. The packs and the writes that a session refuses run
/// here too: they fail at once.
const OTHERS: usize = 128;

/// The most downloads that hold a thread at once, for all the connections
/// together. A download holds its thread until its last frame is in the
/// session queue, so it waits for a client that reads slowly. The other
/// half of `OTHERS` stays for the work that is no download.
pub(crate) const DOWNLOADS: usize = OTHERS / 2;

/// Return the most blocking threads of the runtime of `zoe serve`, whose
/// read pool has `reads` threads, and whose storages have `places` places
/// together (`NamedStorage::PLACES` each): one thread for the pack or the
/// write in each place, and `blocking_threads` for the rest.
pub(crate) fn server_threads(reads: NonZeroUsize, places: usize) -> usize {
    blocking_threads(reads)
        .saturating_add(places)
        .min(Semaphore::MAX_PERMITS)
}

/// Return the most blocking threads for the work that has no place of a
/// storage, with a read pool of `reads` threads. It is the sum of four
/// parts: `TRANSACTIONS`, the read pool, the compression pool and `OTHERS`.
fn blocking_threads(reads: NonZeroUsize) -> usize {
    (TRANSACTIONS + OTHERS)
        .saturating_add(reads.get())
        .saturating_add(Pool::cores().get())
        .min(Semaphore::MAX_PERMITS)
}

/// The places of the transactions, of the downloads, or of the packs or the
/// writes of one storage, that hold a thread. All the connections share
/// them. A transaction takes its place without a wait, or fails. A download,
/// a pack and a write wait for their place.
#[derive(Clone)]
pub(crate) struct Places {
    free: Arc<Semaphore>,
    most: usize,
    /// The permits of one place. A share takes one permit.
    permits: u32,
}

/// The place of the thread of one transaction, of one download, of one pack
/// or of one write, or a share of the place of the packs. Its drop gives it
/// back.
pub(crate) struct Place {
    _permit: OwnedSemaphorePermit,
}

impl Places {
    /// Return `most` places.
    pub(crate) fn new(most: usize) -> Self {
        Self {
            free: Arc::new(Semaphore::new(most)),
            most,
            permits: 1,
        }
    }

    /// Return one place that at most `shares` holders can share. The place
    /// waits until no holder has a share, and a share waits while the place
    /// is taken. Both wait in the order of arrival. So a pack waits for the
    /// copies of the store that run, and the next copy waits for the pack.
    pub(crate) fn shared(shares: u32) -> Self {
        let shares = shares.max(1);
        Self {
            free: Arc::new(Semaphore::new(shares as usize)),
            most: 1,
            permits: shares,
        }
    }

    /// Take a place, or return `None` when none is free.
    pub(crate) fn take(&self) -> Option<Place> {
        let permit = Arc::clone(&self.free)
            .try_acquire_many_owned(self.permits)
            .ok()?;
        Some(Place { _permit: permit })
    }

    /// Wait for a place, in the order of the first polls. The drop of the
    /// future ends the wait and takes no place.
    fn wait(&self) -> impl Future<Output = Place> + Send + 'static {
        self.permits(self.permits)
    }

    /// Wait for a share of a place that `shared` made, as `wait` does.
    pub(crate) fn share(&self) -> impl Future<Output = Place> + Send + 'static {
        self.permits(1)
    }

    fn permits(&self, permits: u32) -> impl Future<Output = Place> + Send + 'static {
        let free = Arc::clone(&self.free);
        async move {
            let permit = free
                .acquire_many_owned(permits)
                .await
                .expect("the places of the server never close");
            Place { _permit: permit }
        }
    }

    /// The number of places, the taken ones included.
    pub(crate) fn most(&self) -> usize {
        self.most
    }
}

/// The signal that a call ended the connection: the client is gone, a
/// call closes the connection, a call without a reply failed, or a call
/// panicked. Then the reader reads no more calls, and no call that waits
/// starts.
#[derive(Clone)]
pub(crate) struct Ended(Arc<watch::Sender<bool>>);

impl Ended {
    fn new() -> Self {
        Self(Arc::new(watch::channel(false).0))
    }

    /// End the connection.
    fn end(&self) {
        self.0.send_replace(true);
    }

    /// Tell if a call ended the connection.
    fn is_set(&self) -> bool {
        *self.0.borrow()
    }

    /// Wait until a call ends the connection.
    pub(crate) async fn wait(&self) {
        let mut ended = self.0.subscribe();
        // The sender lives as long as `self`, so the wait cannot fail.
        let _ = ended.wait_for(|ended| *ended).await;
    }
}

/// End the connection when the runtime drops a call before it runs.
struct EndUnlessRun(Option<Ended>);

impl EndUnlessRun {
    /// The call runs.
    fn run(mut self) {
        self.0 = None;
    }
}

impl Drop for EndUnlessRun {
    fn drop(&mut self) {
        if let Some(ended) = self.0.take() {
            ended.end();
        }
    }
}

/// End the connection when the thread panics.
struct EndOnPanic<'a>(&'a Ended);

impl Drop for EndOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.end();
        }
    }
}

/// The count of the tasks and the threads of the calls of a connection
/// that did not end.
#[derive(Clone)]
struct Running(Arc<watch::Sender<usize>>);

/// The mark of one task or thread that runs. Its drop counts its end, also
/// when the runtime drops the task before it runs.
struct Mark(Arc<watch::Sender<usize>>);

impl Running {
    fn new() -> Self {
        Self(Arc::new(watch::channel(0).0))
    }

    /// Count a task or a thread that starts.
    fn start(&self) -> Mark {
        self.0.send_modify(|running| *running += 1);
        Mark(Arc::clone(&self.0))
    }

    /// Wait until each task and thread ended.
    async fn wait(&self) {
        let mut running = self.0.subscribe();
        let _ = running.wait_for(|running| *running == 0).await;
    }
}

impl Drop for Mark {
    fn drop(&mut self) {
        self.0.send_modify(|running| *running -= 1);
    }
}

/// The time of the end of the last call of a connection.
struct Ends {
    /// The clock of the connection.
    runtime: Arc<dyn Runtime>,
    /// The time of the end of the last call, in nanoseconds on the clock
    /// of `runtime`.
    last: AtomicU64,
}

impl Ends {
    /// Mark the end of a call now.
    fn mark(&self) {
        let now = u64::try_from(self.runtime.now().as_nanos()).unwrap_or(u64::MAX);
        self.last.fetch_max(now, Ordering::SeqCst);
    }

    /// Return the time of the end of the last call.
    fn last(&self) -> Duration {
        Duration::from_nanos(self.last.load(Ordering::SeqCst))
    }
}

/// The slot of one call among the calls of its connection that run or
/// wait. Its drop marks the end of the call, then gives the slot back.
struct Slot {
    _permit: OwnedSemaphorePermit,
    ends: Arc<Ends>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        // The permit drops after this, so a reader that finds every slot
        // free also finds the end of the call.
        self.ends.mark();
    }
}

/// What a call takes before it starts: a slot among the calls of its
/// connection that run or wait, a turn in the window when it runs on the
/// read pool, and room for its reply in the session queue. The call gives
/// back its slot and its turn when it ends.
pub(crate) struct Ticket {
    slot: Slot,
    turn: Option<Turn>,
    room: Room,
}

impl Ticket {
    /// Tell if the connection was closed when the call took its room.
    pub(crate) fn is_closed(&self) -> bool {
        self.room.is_closed()
    }
}

/// What the thread of a lane does next.
enum Next {
    /// Run this call.
    Call(Box<(Call, Ticket)>),
    /// The time of `Lane::next` passed with no call.
    Late,
    /// No call waits, and the transaction needs no thread.
    Idle,
    /// The reader gives no more calls, and none waits.
    End,
}

/// The calls of the transaction of a connection that wait for its thread.
struct Lane {
    state: Mutex<LaneState>,
    /// A call arrived, or the connection ends. The thread of the lane is
    /// the only one that waits for it.
    ready: Notify,
}

struct LaneState {
    /// The calls that wait, each with its ticket, in the order of arrival.
    calls: VecDeque<(Call, Ticket)>,
    /// A thread runs the calls.
    running: bool,
    /// The reader gives no more calls. The thread runs the calls that wait,
    /// then ends, and that aborts the open transaction.
    ended: bool,
    /// The transaction that waits without a thread: it did not begin, or an
    /// error ended it. The next thread takes it.
    failed: Option<Transaction>,
}

impl Lane {
    fn new() -> Self {
        Self {
            state: Mutex::new(LaneState {
                calls: VecDeque::new(),
                running: false,
                ended: false,
                failed: None,
            }),
            ready: Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, LaneState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Add a call. Return true when no thread runs the calls: the caller
    /// starts one. After the end, drop the call.
    fn push(&self, call: Call, ticket: Ticket) -> bool {
        let start = {
            let mut state = self.lock();
            if state.ended {
                return false;
            }
            state.calls.push_back((call, ticket));
            !std::mem::replace(&mut state.running, true)
        };
        self.ready.notify_one();
        start
    }

    /// Take the transaction that waits without a thread.
    fn take_failed(&self) -> Option<Transaction> {
        self.lock().failed.take()
    }

    /// End the thread of `transaction`, which needs no thread. A
    /// transaction that failed stays in the lane until its next call. When
    /// a call arrived, return `transaction`: the thread goes on.
    fn leave(&self, transaction: Transaction) -> Option<Transaction> {
        let mut state = self.lock();
        if !state.calls.is_empty() {
            return Some(transaction);
        }
        state.running = false;
        if transaction.is_open() && !state.ended {
            state.failed = Some(transaction);
        }
        None
    }

    /// Return the next call. While the transaction holds its thread
    /// (`holds`), wait for it. Otherwise return `Idle` when no call waits.
    /// Return `End` when no call waits at the end: then the thread ends.
    /// With `within`, wait at most that time on the clock of its runtime,
    /// and return `Late` when no call came.
    fn next(&self, holds: bool, within: Option<(Duration, &dyn Runtime)>) -> Next {
        loop {
            {
                let mut state = self.lock();
                if let Some(next) = state.calls.pop_front() {
                    return Next::Call(Box::new(next));
                }
                if state.ended {
                    state.running = false;
                    return Next::End;
                }
                if !holds {
                    return Next::Idle;
                }
            }
            // A notice that comes after the check and before the wait is
            // kept, so the wait ends at once.
            let notified = self.ready.notified();
            let Some((within, runtime)) = within else {
                block_on(notified);
                continue;
            };
            let mut notified = std::pin::pin!(notified);
            let mut timer = runtime.sleep(within);
            let woken = block_on(std::future::poll_fn(|cx| {
                if notified.as_mut().poll(cx).is_ready() {
                    return std::task::Poll::Ready(true);
                }
                timer.as_mut().poll(cx).map(|()| false)
            }));
            if !woken {
                return Next::Late;
            }
        }
    }

    /// The reader gives no more calls. A transaction that waits without a
    /// thread ends here: its core transaction is gone.
    fn end(&self) {
        let failed = {
            let mut state = self.lock();
            state.ended = true;
            state.failed.take()
        };
        self.ready.notify_one();
        drop(failed);
    }

    /// Drop the calls that wait, and run no more calls.
    fn stop(&self) {
        let calls = {
            let mut state = self.lock();
            state.ended = true;
            state.running = false;
            std::mem::take(&mut state.calls)
        };
        drop(calls);
    }
}

/// Run the calls of the transaction of `session` that wait in `lane`, in
/// order, until no transaction needs the thread and no call waits. The drop
/// of the state at the end aborts a transaction that is still open, in the
/// span of the connection, so its log lines name the client and the
/// storage.
fn run_lane(session: &Arc<Session>, lane: &Lane, ended: &Ended, peer: &str, needs: Needs) {
    /// The end of the thread on a panic: the connection ends.
    struct Guard<'a>(&'a Lane, &'a Ended);

    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            if std::thread::panicking() {
                self.0.stop();
                self.1.end();
            }
        }
    }

    let _guard = Guard(lane, ended);
    let Needs {
        compressor,
        places,
        runtime,
    } = needs;
    let mut transaction = lane.take_failed().unwrap_or_else(|| {
        Transaction::new(Arc::clone(session))
            .compressing(compressor, Arc::clone(&runtime))
            .within(places)
    });
    // The time on the clock of the runtime when a vote of the open
    // transaction passed or listed conflicts, while the transaction timeout
    // is on.
    let mut voted_at: Option<Duration> = None;
    loop {
        // Intent locks without a `tpc_begin` last at most a bound. A voted
        // transaction stays open at most the transaction timeout.
        let voted_left = transaction
            .voted_timeout()
            .zip(voted_at)
            .map(|(timeout, at)| timeout.saturating_sub(runtime.now().saturating_sub(at)));
        let within = match (transaction.intent_hold_left(), voted_left) {
            (Some(intent), Some(voted)) => Some(intent.min(voted)),
            (intent, voted) => intent.or(voted),
        };
        let next = lane.next(
            transaction.holds_thread(),
            within.map(|left| (left, &*runtime)),
        );
        if let (Some(timeout), Some(at)) = (transaction.voted_timeout(), voted_at)
            && !matches!(next, Next::End)
            && runtime.now().saturating_sub(at) >= timeout
        {
            // As ZEO's server does, close the connection. The calls that
            // wait do not run, and the drop of the transaction aborts it
            // and releases its locks.
            let _entered = session.span(peer).entered();
            tracing::error!(
                seconds = timeout.as_secs(),
                "transaction timeout after the vote: closing the connection"
            );
            lane.stop();
            session.sending().close();
            break;
        }
        let (
            mut call,
            Ticket {
                slot: _slot, room, ..
            },
        ) = match next {
            Next::Call(next) => *next,
            Next::Late => {
                if transaction
                    .intent_hold_left()
                    .is_some_and(|left| left.is_zero())
                {
                    let _entered = session.span(peer).entered();
                    transaction.drop_intents();
                }
                continue;
            }
            Next::Idle => {
                {
                    let _entered = session.span(peer).entered();
                    transaction.release_thread();
                }
                match lane.leave(transaction) {
                    Some(back) => {
                        transaction = back;
                        continue;
                    }
                    None => return,
                }
            }
            Next::End => break,
        };
        if ended.is_set() {
            lane.stop();
            break;
        }
        let _entered = session.span(peer).entered();
        let _request = session.request(&call).entered();
        let outcome = transaction.call(&mut call);
        voted_at = match transaction.voted_timeout() {
            Some(_) => voted_at.or_else(|| Some(runtime.now())),
            None => None,
        };
        if !Reply::new(room).send(&call, outcome, session.sending()) {
            lane.stop();
            ended.end();
            break;
        }
    }
    let _entered = session.span(peer).entered();
    drop(transaction);
}

/// What the thread of a transaction needs from the server: the compression
/// pool, the places of the transactions, and the runtime of the jobs.
struct Needs {
    compressor: Compressor,
    places: Places,
    runtime: Arc<dyn Runtime>,
}

/// Run a call that is not a call of the transaction, and put its reply. A
/// panic ends the connection.
fn run_call(session: &Session, call: &Call, ticket: Ticket, ended: &Ended, peer: &str) {
    answer(session, call, ticket, ended, peer, |reply| {
        session.call(call, reply)
    });
}

/// Put the reply of `call`, whose outcome `run` gives, in the span of the
/// connection. When the connection ended, do not call `run`. A panic ends
/// the connection.
fn answer(
    session: &Session,
    call: &Call,
    ticket: Ticket,
    ended: &Ended,
    peer: &str,
    run: impl FnOnce(&mut Reply) -> Outcome,
) {
    let _guard = EndOnPanic(ended);
    let Ticket {
        slot: _slot,
        turn: _turn,
        room,
    } = ticket;
    if ended.is_set() {
        return;
    }
    let _entered = session.span(peer).entered();
    let _request = session.request(call).entered();
    let mut reply = Reply::new(room);
    let outcome = run(&mut reply);
    if !reply.send(call, outcome, session.sending()) {
        ended.end();
    }
}

/// The calls of one connection.
pub(crate) struct Calls {
    /// The storages, until `register` selects one.
    storages: Option<Arc<Storages>>,
    /// The session, from `register` on.
    session: Option<Arc<Session>>,
    sending: Sending,
    pool: Pool,
    /// The compression pool of the transactions.
    compressor: Compressor,
    /// The places of the transactions that hold a thread.
    places: Places,
    /// The places of the downloads.
    downloads: Places,
    /// The tasks and the threads of the calls.
    runtime: Arc<dyn Runtime>,
    /// The client, as the log lines name it until it gives a label.
    peer: Arc<str>,
    /// The stop of the server, for the pack of the session and for the
    /// calls that wait for a place.
    stopping: Stopping,
    /// True when the reader gives no more calls. Then no call that waits
    /// for a place starts.
    over: watch::Sender<bool>,
    /// True when the client may register read-only only.
    read_only: bool,
    lane: Arc<Lane>,
    /// The slots of the calls that run or wait.
    slots: Arc<Semaphore>,
    /// The end of the last call.
    ends: Arc<Ends>,
    /// The tasks and the threads of the calls that did not end.
    running: Running,
    ended: Ended,
}

impl Calls {
    /// The calls of a connection to one of `storages`, whose frames go to
    /// `sending`. The calls run on `runtime`, and the calls that read on the
    /// read pool of `storages`. `peer` names the client in the log lines.
    /// When `stopping` tells that the server stops, a pack of the session
    /// stops between two steps, and a download, a pack or a write that waits
    /// for a place does not start.
    pub(crate) fn new(
        storages: Arc<Storages>,
        sending: Sending,
        runtime: Arc<dyn Runtime>,
        peer: String,
        stopping: Stopping,
    ) -> Self {
        Self {
            pool: storages.pool.clone(),
            compressor: storages.compressor.clone(),
            places: storages.places.clone(),
            downloads: storages.downloads.clone(),
            read_only: storages.only_reads,
            storages: Some(storages),
            session: None,
            sending,
            runtime: Arc::clone(&runtime),
            peer: peer.into(),
            stopping,
            over: watch::channel(false).0,
            lane: Arc::new(Lane::new()),
            slots: Arc::new(Semaphore::new(QUEUE)),
            ends: Arc::new(Ends {
                runtime,
                last: AtomicU64::new(0),
            }),
            running: Running::new(),
            ended: Ended::new(),
        }
    }

    /// Let the client register read-only only, when `read_only` is true. The
    /// storages can ask for it too.
    pub(crate) fn read_only(mut self, read_only: bool) -> Self {
        self.read_only |= read_only;
        self
    }

    /// The signal that a call ended the connection.
    pub(crate) fn ended(&self) -> Ended {
        self.ended.clone()
    }

    /// Tell if a `register` of the connection passed.
    pub(crate) fn is_registered(&self) -> bool {
        self.session.is_some()
    }

    /// Tell if a call of the connection can have a trace context: the
    /// connection registered, and the server accepted `trace_context`.
    pub(crate) fn traces(&self) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.traces())
    }

    /// Wait for the ticket of `call`: first a slot, then a turn in the
    /// window for a call of the read pool, or else until at most
    /// `sending::WAITING` bytes wait, then room for its reply. The future
    /// holds no borrow of `self`.
    pub(crate) fn ticket(&self, call: &Call) -> impl Future<Output = Ticket> + Send + 'static {
        let reads = self.session.is_some() && method::on_read_pool(&call.method);
        let slots = Arc::clone(&self.slots);
        let ends = Arc::clone(&self.ends);
        let sending = self.sending.clone();
        async move {
            let slot = Slot {
                _permit: slots
                    .acquire_owned()
                    .await
                    .expect("the slots of a connection never close"),
                ends,
            };
            let turn = if reads {
                sending.turn().await
            } else {
                sending.below().await;
                None
            };
            let room = sending.room().await;
            Ticket { slot, turn, room }
        }
    }

    /// Wait until no call of the connection runs. A call runs from its
    /// ticket until it puts its reply, or until it ends when it has no
    /// reply, because it keeps its slot that long. A download keeps its
    /// slot until it ends. The future holds no borrow of `self`. Call it
    /// only while the reader takes no ticket: the future takes each slot,
    /// then gives them back at once.
    #[cfg(test)]
    pub(crate) fn quiet(&self) -> impl Future<Output = ()> + Send + 'static {
        self.quiet_without(0)
    }

    /// Wait until no call of the connection runs, while the reader waits
    /// for a ticket. That ticket holds one slot, or gets the next slot
    /// that a call gives back, so the future takes each other slot. Poll
    /// the ticket first: the semaphore gives the slots in the order of the
    /// waits. The future holds no borrow of `self`.
    pub(crate) fn quiet_beside_ticket(&self) -> impl Future<Output = ()> + Send + 'static {
        self.quiet_without(1)
    }

    /// Wait until the connection is idle for `timeout`: no call runs, and
    /// `timeout` passed since the start of the wait and since the end of
    /// the last call. Wait forever when `timeout` is `None`. The future
    /// holds no borrow of `self`. Call it only while the reader takes no
    /// ticket.
    ///
    /// The end of a call does not wake the future. The future reads the
    /// end of the last call when its timer ends, and then waits again
    /// until `timeout` after that end. It waits for the end of a call
    /// only when a call still runs at the end of its timer.
    pub(crate) fn idle(
        &self,
        timeout: Option<Duration>,
    ) -> impl Future<Output = ()> + Send + 'static {
        let slots = Arc::clone(&self.slots);
        let ends = Arc::clone(&self.ends);
        async move {
            let Some(timeout) = timeout else {
                return std::future::pending().await;
            };
            let runtime = Arc::clone(&ends.runtime);
            let mut from = runtime.now();
            loop {
                let left = from.saturating_add(timeout).saturating_sub(runtime.now());
                if !left.is_zero() {
                    runtime.sleep(left).await;
                }
                if slots.available_permits() < QUEUE {
                    // A call runs. Wait for its end, and for the end of
                    // each other call.
                    let _all = slots
                        .acquire_many(QUEUE as u32)
                        .await
                        .expect("the slots of a connection never close");
                }
                let last = ends.last();
                if last <= from {
                    return;
                }
                from = last;
            }
        }
    }

    /// Take each slot but `kept`, then give them back.
    fn quiet_without(&self, kept: usize) -> impl Future<Output = ()> + Send + 'static {
        let slots = Arc::clone(&self.slots);
        async move {
            let _all = slots
                .acquire_many_owned((QUEUE - kept) as u32)
                .await
                .expect("the slots of a connection never close");
        }
    }

    /// Start `call`, which took `ticket`. Wait for the end of `register`
    /// and of each call whose lane ends before the next call
    /// (`method::Lane::ends_before_next`).
    pub(crate) async fn start(&mut self, call: Call, ticket: Ticket) {
        let Some(session) = self.session.clone() else {
            self.register(call, ticket).await;
            return;
        };
        let ended = self.ended.clone();
        let peer = Arc::clone(&self.peer);
        let lane = method::lane(&call.method);
        if lane.ends_before_next() {
            // The calls that start after a label log with it, and so does
            // the end of the transaction. The calls that start after
            // `iterator_gc` do not find the iterators that it removed.
            let ran = self
                .pool
                .run(&*self.runtime, move || {
                    run_call(&session, &call, ticket, &ended, &peer);
                })
                .await;
            if ran.is_none() {
                self.ended.end();
            }
            return;
        }
        let mark = self.running.start();
        let places = match lane {
            method::Lane::Download => Some(&self.downloads),
            // A pack or a write that the session refuses waits for no other
            // one.
            method::Lane::Pack if !session.refuses_pack(&call) => Some(session.packs()),
            method::Lane::Write if !session.refuses_write(&call) => Some(session.writes()),
            _ => None,
        };
        if lane == method::Lane::Transaction {
            if self.lane.push(call, ticket) {
                let lane = Arc::clone(&self.lane);
                let needs = Needs {
                    compressor: self.compressor.clone(),
                    places: self.places.clone(),
                    runtime: Arc::clone(&self.runtime),
                };
                self.runtime.spawn_blocking(Box::new(move || {
                    let _mark = mark;
                    run_lane(&session, &lane, &ended, &peer, needs);
                }));
            }
        } else if let Some(places) = places {
            // The first poll takes a free place, or a turn behind the calls
            // that wait. So the places go in the order of arrival.
            let packs = lane == method::Lane::Pack;
            let steady = packs.then(|| session.steady()).flatten();
            let place = places.wait();
            let mut place = Box::pin(async move {
                if let Some(steady) = steady {
                    steady.await;
                }
                place.await
            });
            let first = poll_fn(|cx| Poll::Ready(place.as_mut().poll(cx))).await;
            let stopping = self.stopping.clone();
            let work = move |place: Option<Place>| {
                let _mark = mark;
                match place {
                    Some(_place) => run_call(&session, &call, ticket, &ended, &peer),
                    None if packs && stopping.is_set() => {
                        answer(&session, &call, ticket, &ended, &peer, |_| {
                            Outcome::Failed(session.pack_stopped())
                        });
                    }
                    // A download or a write gets no reply. After a stop, the
                    // connection closes, so its client does not wait. An
                    // error would reach the caller of the write. After the
                    // close, the native client calls again when it has a
                    // server.
                    None => {}
                }
            };
            match first {
                // The mark of a pack does not stop, so no pack starts after
                // a stop. No write starts then either, so no write passes
                // one that the stop ended.
                Poll::Ready(_) if lane != method::Lane::Download && self.stopping.is_set() => {
                    work(None);
                }
                Poll::Ready(place) => self
                    .runtime
                    .spawn_blocking(Box::new(move || work(Some(place)))),
                Poll::Pending => self.wait_for_place(place, work),
            }
        } else if matches!(lane, method::Lane::Pack | method::Lane::Write) {
            self.runtime.spawn_blocking(Box::new(move || {
                let _mark = mark;
                run_call(&session, &call, ticket, &ended, &peer);
            }));
        } else {
            let unrun = EndUnlessRun(Some(ended.clone()));
            let work = move || {
                unrun.run();
                let _mark = mark;
                run_call(&session, &call, ticket, &ended, &peer);
            };
            // A free thread of the read pool runs the call at once.
            // Otherwise a task waits for a free thread, so the reader does
            // not wait for the pool.
            if let Err(work) = self.pool.try_start(&*self.runtime, work) {
                let pool = self.pool.clone();
                let runtime = Arc::clone(&self.runtime);
                self.runtime.spawn(Box::pin(async move {
                    // A panic of the call ends the connection in
                    // `run_call`, and a drop before it runs in `unrun`.
                    let _ = pool.run(&*runtime, work).await;
                }));
            }
        }
    }

    /// Run `work`, a download, a pack or a write, on a thread of its own when
    /// `place` gives its place. A task waits, so the call holds no thread and
    /// the reader goes on. The end of the connection and a stop end the wait:
    /// then `work` gets no place and runs on the task, so it must not wait.
    fn wait_for_place(
        &self,
        place: impl Future<Output = Place> + Send + 'static,
        work: impl FnOnce(Option<Place>) + Send + 'static,
    ) {
        let runtime = Arc::clone(&self.runtime);
        let mut stopping = self.stopping.clone();
        let mut over = self.over.subscribe();
        self.runtime.spawn(Box::pin(async move {
            // The wait fails when the calls of the connection drop. That is
            // an end too.
            let over = async {
                let _ = over.wait_for(|over| *over).await;
            };
            let place = tokio::select! {
                biased;
                () = over => None,
                () = stopping.wait() => None,
                place = place => Some(place),
            };
            match place {
                Some(place) => runtime.spawn_blocking(Box::new(move || work(Some(place)))),
                None => work(None),
            }
        }));
    }

    /// Run the first calls of the connection until `register` selects its
    /// storage. After that, the connection keeps only that storage, so a
    /// session that runs past the shutdown timeout keeps only its own store
    /// open.
    async fn register(&mut self, call: Call, ticket: Ticket) {
        let Some(storages) = self.storages.clone() else {
            return;
        };
        let sending = self.sending.clone();
        let ended = self.ended.clone();
        let peer = Arc::clone(&self.peer);
        let stopping = self.stopping.clone();
        let read_only = self.read_only;
        let registered = self
            .pool
            .run(&*self.runtime, move || {
                let Ticket {
                    slot: _slot, room, ..
                } = ticket;
                // The call and its reply log in one span, with the peer:
                // the connection has no storage and no label yet.
                let _entered = tracing::info_span!("connection", client = &*peer).entered();
                let mut reply = Reply::new(room);
                let (outcome, session) = match session::select(&storages, &call) {
                    Ok(storage) => {
                        let session = Session::new(storage, sending.clone(), stopping)
                            .read_only_client(read_only)
                            .peer(&peer);
                        let _request = session.request(&call).entered();
                        let outcome = session.call(&call, &mut reply);
                        (outcome, Some(session).filter(Session::is_registered))
                    }
                    Err(outcome) => (outcome, None),
                };
                if !reply.send(&call, outcome, &sending) {
                    ended.end();
                }
                session
            })
            .await;
        match registered {
            Some(Some(session)) => {
                self.storages = None;
                self.session = Some(Arc::new(session));
            }
            Some(None) => {}
            None => self.ended.end(),
        }
    }

    /// End the lock wait of the vote of the session, and each later one:
    /// the vote fails at once and releases the locks that it took. The end
    /// of the connection calls it, except at a stop of the server.
    pub(crate) fn end_lock_wait(&self) {
        if let Some(session) = &self.session {
            session.end_lock_wait();
        }
    }

    /// Wait until each call that started ends. The thread of the
    /// transaction runs the calls that wait, then ends, and that aborts the
    /// open transaction. A download, a pack or a write that waits for a place
    /// does not start.
    pub(crate) async fn finish(mut self) {
        self.over.send_replace(true);
        self.lane.end();
        self.storages = None;
        self.session = None;
        self.running.wait().await;
    }
}

impl Drop for Calls {
    /// The thread of the transaction ends also when the task of the
    /// connection drops before `finish`, as at the stop of the runtime. A
    /// drop before `finish` ends the lock wait of the session. A drop
    /// inside `finish`, as at the forced close of a stop, ends no lock
    /// wait, because `finish` removes the session first. Then the thread
    /// runs the calls that wait, ends and aborts the open transaction.
    fn drop(&mut self) {
        self.end_lock_wait();
        self.lane.end();
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::pin::pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use rmpv::Value;
    use zoe_core::{Store, Tid};
    use zoe_wire::p64;

    use super::*;
    use crate::protocol::sending::{Closing, Inbox, WAITING};
    use crate::protocol::testing::{TIMEOUT, bytes, commit_blob, decode, never_stops, poll};
    use crate::protocol::{NamedStorage, Queues};
    use crate::runtime::Tokio;

    /// Return the storages of a new store for the test `name`.
    fn storages(name: &str) -> (Arc<Storages>, Arc<Store>) {
        storages_with(name, TRANSACTIONS)
    }

    /// Return the storages of a new store for the test `name`, with a read
    /// pool of one thread. `places` transactions hold a thread at most.
    fn storages_with(name: &str, places: usize) -> (Arc<Storages>, Arc<Store>) {
        let (dir, store) = new_store(name);
        let storages = storages_of(&dir, &store).with_places(Places::new(places));
        (Arc::new(storages), store)
    }

    /// Return the directory and the store of a new store for the test `name`.
    fn new_store(name: &str) -> (PathBuf, Arc<Store>) {
        let dir = std::env::temp_dir().join(format!("zoe-pipeline-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(Store::open(&dir).unwrap());
        (dir, store)
    }

    /// Return the storages of `store`, with a read pool of one thread.
    fn storages_of(dir: &Path, store: &Arc<Store>) -> Storages {
        let storage = NamedStorage::new("1", dir, Arc::clone(store), Queues::DEFAULT);
        Storages::new(vec![Arc::new(storage)], Queues::DEFAULT.client)
            .with_pool(Pool::new(NonZeroUsize::MIN))
    }

    fn call(id: i64, method: &str, args: Vec<Value>) -> Call {
        Call {
            id: Value::from(id),
            oneway: id == 0,
            method: method.into(),
            args,
            context: None,
        }
    }

    fn begin(txn: i64) -> Call {
        let args = vec![Value::from(txn), Value::Nil, Value::Nil, Value::Map(vec![])];
        call(0, "tpc_begin", args)
    }

    fn storea(oid: u64, txn: i64) -> Call {
        let data = Value::Binary(b"pickle".to_vec());
        call(0, "storea", vec![p64(oid), p64(0), data, Value::from(txn)])
    }

    /// Start `calls` on `connection`, each with its ticket.
    async fn start(connection: &mut Calls, calls: Vec<Call>) {
        for call in calls {
            let ticket = connection.ticket(&call).await;
            connection.start(call, ticket).await;
        }
    }

    /// Wait until `done` is true. Fail after 30 seconds.
    async fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn the_read_pool_runs_at_most_its_threads_at_once() {
        let pool = Pool::new(NonZeroUsize::new(2).unwrap());
        let running = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        runtime().block_on(async {
            let mut tasks = tokio::task::JoinSet::new();
            for _ in 0..6 {
                let (pool, running, most) = (pool.clone(), running.clone(), most.clone());
                tasks.spawn(async move {
                    pool.run(&Tokio, move || {
                        let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                        most.fetch_max(now, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(50));
                        running.fetch_sub(1, Ordering::SeqCst);
                    })
                    .await
                    .unwrap();
                });
            }
            while tasks.join_next().await.is_some() {}
        });
        assert_eq!(most.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn quiet_waits_until_each_ticket_is_given_back() {
        let (storages, _store) = storages("quiet");
        let (sending, _inbox, _closing) = Sending::new(100, 100);
        runtime().block_on(async {
            let connection = Calls::new(
                storages,
                sending,
                Arc::new(Tokio),
                "test".into(),
                never_stops(),
            );
            let limit = Duration::from_secs(30);
            // No call runs, so the connection is quiet at once.
            tokio::time::timeout(limit, connection.quiet())
                .await
                .unwrap();
            let ping = call(1, "ping", Vec::new());
            let held = connection.ticket(&ping).await;
            // A quiet that stops early gives back the slots that it took.
            let early = tokio::time::timeout(Duration::from_millis(50), connection.quiet()).await;
            assert!(early.is_err());
            let mut others = Vec::new();
            for _ in 1..QUEUE {
                others.push(
                    tokio::time::timeout(limit, connection.ticket(&ping))
                        .await
                        .unwrap(),
                );
            }
            drop(others);
            // The connection is quiet when the last ticket goes.
            let quiet = tokio::spawn(connection.quiet());
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!quiet.is_finished());
            drop(held);
            tokio::time::timeout(limit, quiet).await.unwrap().unwrap();
        });
    }

    /// Return a registered connection to `storages` whose frames go to
    /// `sending`.
    async fn registered(storages: Arc<Storages>, sending: Sending) -> Calls {
        let mut connection = Calls::new(
            storages,
            sending,
            Arc::new(Tokio),
            "test".into(),
            never_stops(),
        );
        let register = vec![Value::from("1"), Value::Boolean(false)];
        start(&mut connection, vec![call(1, "register", register)]).await;
        assert!(connection.session.is_some());
        connection
    }

    #[test]
    fn quiet_waits_for_a_call_that_waits_for_its_turn() {
        let (storages, _store) = storages("quiet-turn");
        // The test reads no frame, so the window stays at one call.
        let (sending, _inbox, _closing) = Sending::new(100, 100);
        runtime().block_on(async {
            let connection = registered(storages, sending).await;
            let limit = Duration::from_secs(30);
            let load = call(2, "loadBefore", Vec::new());
            let first = tokio::time::timeout(limit, connection.ticket(&load))
                .await
                .unwrap();
            assert!(first.turn.is_some());
            // The second load holds a slot and waits for its turn.
            let waiting = tokio::spawn(connection.ticket(&load));
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!waiting.is_finished());
            let quiet = tokio::spawn(connection.quiet());
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!quiet.is_finished());
            // The first load ends. The second takes its turn and runs.
            drop(first);
            let second = tokio::time::timeout(limit, waiting).await.unwrap().unwrap();
            assert!(second.turn.is_some());
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!quiet.is_finished());
            // No call runs, whatever the window: the connection is quiet.
            drop(second);
            tokio::time::timeout(limit, quiet).await.unwrap().unwrap();
        });
    }

    #[test]
    fn quiet_beside_a_ticket_waits_for_the_calls_that_hold_the_other_slots() {
        let (storages, _store) = storages("quiet-beside-slots");
        let (sending, _inbox, _closing) = Sending::new(100, 100);
        runtime().block_on(async {
            let connection = Calls::new(
                storages,
                sending,
                Arc::new(Tokio),
                "test".into(),
                never_stops(),
            );
            let limit = Duration::from_secs(30);
            let ping = call(1, "ping", Vec::new());
            let mut held = Vec::new();
            for _ in 0..QUEUE {
                held.push(
                    tokio::time::timeout(limit, connection.ticket(&ping))
                        .await
                        .unwrap(),
                );
            }
            // The next ticket waits for a slot, and the quiet waits after it.
            let waiting = tokio::spawn(connection.ticket(&ping));
            tokio::time::sleep(Duration::from_millis(50)).await;
            let quiet = tokio::spawn(connection.quiet_beside_ticket());
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!quiet.is_finished());
            // The first slot that a call gives back goes to the ticket.
            drop(held.pop());
            let ticket = tokio::time::timeout(limit, waiting).await.unwrap().unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!quiet.is_finished());
            // No other call runs: the connection is quiet beside the ticket.
            drop(held);
            tokio::time::timeout(limit, quiet).await.unwrap().unwrap();
            drop(ticket);
        });
    }

    #[test]
    fn quiet_beside_a_ticket_ends_while_the_ticket_waits_for_room() {
        use crate::protocol::sending::WAITING;

        let (storages, _store) = storages("quiet-beside-room");
        // The test reads no frame, so the bytes of the reply stay counted.
        let (sending, _inbox, _closing) = Sending::new(100, 100);
        runtime().block_on(async {
            let connection = registered(storages, sending).await;
            let limit = Duration::from_secs(30);
            let load = call(2, "loadBefore", Vec::new());
            let first = tokio::time::timeout(limit, connection.ticket(&load))
                .await
                .unwrap();
            // The first load puts a large reply and ends.
            let Ticket { slot, turn, room } = first;
            assert!(room.put(Some(vec![0; 2 * WAITING])));
            drop((slot, turn));
            // The second load holds a slot and waits until the reply goes.
            let waiting = tokio::spawn(connection.ticket(&load));
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!waiting.is_finished());
            // No call runs, so the connection is quiet beside the ticket.
            tokio::time::timeout(limit, connection.quiet_beside_ticket())
                .await
                .unwrap();
            assert!(!waiting.is_finished());
            waiting.abort();
        });
    }

    #[test]
    fn the_ticket_of_a_connection_whose_writer_is_gone_ends() {
        use crate::protocol::sending::WAITING;

        let (storages, _store) = storages("writer-gone");
        let (sending, inbox, _closing) = Sending::new(100, 100);
        runtime().block_on(async {
            let connection = registered(storages, sending).await;
            let limit = Duration::from_secs(30);
            let load = call(2, "loadBefore", Vec::new());
            let first = tokio::time::timeout(limit, connection.ticket(&load))
                .await
                .unwrap();
            // The client resets, so the writer stops. Then the load puts a
            // large reply, which can stay counted.
            drop(inbox);
            let Ticket { slot, turn, room } = first;
            let _ = room.put(Some(vec![0; 2 * WAITING]));
            drop((slot, turn));
            // The next call does not wait for the count: its ticket ends,
            // and the reader stops on it.
            for method in ["loadBefore", "lastTransaction", "tpc_abort"] {
                let next = call(3, method, Vec::new());
                let ticket = tokio::time::timeout(limit, connection.ticket(&next))
                    .await
                    .unwrap();
                assert!(ticket.is_closed(), "{method}");
            }
        });
    }

    #[test]
    fn the_thread_of_a_transaction_ends_with_the_transaction() {
        let (storages, store) = storages("lane-ends");
        let (sending, _inbox, _closing) = Sending::new(100, 100);
        runtime().block_on(async {
            let mut connection = Calls::new(
                storages,
                sending.clone(),
                Arc::new(Tokio),
                "test".into(),
                never_stops(),
            );
            let register = vec![Value::from("1"), Value::Boolean(false)];
            start(&mut connection, vec![call(1, "register", register)]).await;
            for (txn, oid) in [(7, 1), (8, 2)] {
                let calls = vec![
                    begin(txn),
                    storea(oid, txn),
                    call(2, "vote", vec![Value::from(txn)]),
                    call(3, "tpc_finish", vec![Value::from(txn)]),
                ];
                start(&mut connection, calls).await;
                // The transaction commits, then its thread ends, while the
                // connection stays open.
                wait_until("the transaction did not commit", || {
                    store.load(zoe_core::Oid(oid)).is_ok()
                })
                .await;
                let lane = Arc::clone(&connection.lane);
                wait_until("the thread of the transaction runs", || {
                    !lane.lock().running
                })
                .await;
            }
            connection.finish().await;
        });
        assert!(store.lock_table_is_empty());
    }

    #[test]
    fn the_end_of_the_connection_ends_the_lock_wait_of_its_vote() {
        let (storages, store) = storages("lock-wait-ends");
        // Another transaction holds the lock of oid 2 for the whole test.
        let mut holder = store.tpc_begin(b"", b"", b"").unwrap();
        holder.store(zoe_core::Oid(2), Tid::ZERO, b"held").unwrap();
        holder.vote().unwrap();
        let (sending, _inbox, _closing) = Sending::new(100, 100);
        let ended = runtime().block_on(async {
            let mut connection = Calls::new(
                storages,
                sending.clone(),
                Arc::new(Tokio),
                "test".into(),
                never_stops(),
            );
            let register = vec![Value::from("1"), Value::Boolean(false)];
            // The vote takes the lock of oid 1 and waits for oid 2, longer
            // than the test when nothing ends the wait.
            let calls = vec![
                call(1, "register", register),
                begin(7),
                storea(1, 7),
                storea(2, 7),
                call(2, "vote", vec![Value::from(7)]),
            ];
            start(&mut connection, calls).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            let started = Instant::now();
            connection.end_lock_wait();
            connection.finish().await;
            started.elapsed()
        });
        assert!(ended < Duration::from_secs(5), "the end took {ended:?}");
        // Only the holder holds a lock.
        holder.abort();
        assert!(store.lock_table_is_empty());
        assert_eq!(store.last_transaction(), Tid::ZERO);
    }

    #[test]
    fn a_failed_call_without_a_reply_stops_the_calls_behind_it() {
        let (storages, store) = storages("lane-stops");
        let (sending, _inbox, _closing) = Sending::new(100, 100);
        runtime().block_on(async {
            let mut connection = Calls::new(
                storages,
                sending.clone(),
                Arc::new(Tokio),
                "test".into(),
                never_stops(),
            );
            let ended = connection.ended();
            let register = vec![Value::from("1"), Value::Boolean(false)];
            // The store names another transaction, so it closes the
            // connection, and the vote and the finish do not run.
            let calls = vec![
                call(1, "register", register),
                begin(7),
                storea(1, 8),
                call(2, "vote", vec![Value::from(7)]),
                call(3, "tpc_finish", vec![Value::from(7)]),
            ];
            start(&mut connection, calls).await;
            tokio::time::timeout(Duration::from_secs(30), ended.wait())
                .await
                .unwrap();
            connection.finish().await;
        });
        assert_eq!(store.last_transaction(), Tid::ZERO);
        assert!(store.lock_table_is_empty());
    }

    /// A client of the storage "1", and what the server sends to it.
    struct Peer {
        calls: Calls,
        inbox: Inbox,
        _closing: Closing,
        next: i64,
    }

    impl Peer {
        /// Register a client of `storages`, which declares `lock_intent`.
        async fn connect(storages: &Arc<Storages>, read_only: bool) -> Self {
            Self::connect_with(storages, read_only, 100, never_stops()).await
        }

        /// Register a client, as `connect` does, whose session queue holds
        /// `queue` frames. The server stops with `stopping`.
        async fn connect_with(
            storages: &Arc<Storages>,
            read_only: bool,
            queue: usize,
            stopping: Stopping,
        ) -> Self {
            Self::declare(storages, read_only, queue, stopping, &["lock_intent"]).await
        }

        /// Register a client, as `connect_with` does, which declares
        /// `derivations` and `outbox`.
        async fn writer(storages: &Arc<Storages>, read_only: bool, stopping: Stopping) -> Self {
            Self::declare(
                storages,
                read_only,
                100,
                stopping,
                &["derivations", "outbox"],
            )
            .await
        }

        /// Register a client, as `connect_with` does, which declares
        /// `extensions`.
        async fn declare(
            storages: &Arc<Storages>,
            read_only: bool,
            queue: usize,
            stopping: Stopping,
            extensions: &[&str],
        ) -> Self {
            let (sending, inbox, closing) = Sending::new(queue, 100);
            let calls = Calls::new(
                Arc::clone(storages),
                sending,
                Arc::new(Tokio),
                "test".into(),
                stopping,
            );
            let mut peer = Self {
                calls,
                inbox,
                _closing: closing,
                next: 1,
            };
            let extensions = extensions.iter().map(|&name| Value::from(name));
            let extensions = Value::Array(extensions.collect());
            let args = vec![Value::from("1"), Value::Boolean(read_only), extensions];
            assert!(peer.ask("register", args).await.is_ok());
            peer
        }

        /// Send `calls`, which have no reply.
        async fn send(&mut self, calls: Vec<Call>) {
            start(&mut self.calls, calls).await;
        }

        /// Send a call of `method`. Return its result, or the class and the
        /// args of its error.
        async fn ask(&mut self, method: &str, args: Vec<Value>) -> Result<Value, (String, Value)> {
            let id = self.begin(method, args).await;
            self.reply(id).await.0
        }

        /// Start a call of `method`. Return its message id.
        async fn begin(&mut self, method: &str, args: Vec<Value>) -> i64 {
            let id = self.next;
            self.next += 1;
            start(&mut self.calls, vec![call(id, method, args)]).await;
            id
        }

        /// Wait for the reply of the call `id`. Return its result, or the
        /// class and the args of its error, and the number of the `info`
        /// messages that came before it.
        async fn reply(&mut self, id: i64) -> (Result<Value, (String, Value)>, usize) {
            let mut infos = 0;
            loop {
                let frame = tokio::time::timeout(TIMEOUT, self.inbox.recv())
                    .await
                    .expect("no reply")
                    .expect("the connection ended");
                let (got, flags, method, args) = decode(&frame.to_vec());
                frame.sent();
                if got != Value::from(id) {
                    infos += usize::from(method == "info");
                    continue;
                }
                if flags == Value::from(0) {
                    return (Ok(args), infos);
                }
                let Value::Array(mut error) = args else {
                    panic!("not an error: {args:?}");
                };
                let args = error.pop().unwrap();
                let class = error[0].as_str().unwrap().to_owned();
                return (Err((class, args)), infos);
            }
        }

        /// Start a pack at the last published tid. Return its message id.
        async fn pack(&mut self) -> i64 {
            let args = vec![Value::F64(4_102_444_799.0), Value::Boolean(true)];
            self.begin("pack", args).await
        }

        /// Start a put of the derivation `name`, of the kind "k", of the
        /// root object at `tid`. Return its message id.
        async fn put(&mut self, tid: Tid, name: &str) -> i64 {
            let name = Value::Binary(name.into());
            let value = Value::Binary(b"value".to_vec());
            let args = vec![p64(0), p64(tid.0), "k".into(), name, value, Value::Nil];
            self.begin("derivation_put", args).await
        }

        /// Start a drop of the derivations of the kind "k". Return its
        /// message id.
        async fn drop_puts(&mut self) -> i64 {
            let args = vec!["k".into(), Value::from(100)];
            self.begin("derivation_drop", args).await
        }

        /// Start an acknowledgement of the consumer "c" of the topic "t" at
        /// `tid`. Return its message id.
        async fn acknowledge(&mut self, tid: Tid) -> i64 {
            let (topic, consumer) = (Value::Binary(b"t".to_vec()), Value::Binary(b"c".to_vec()));
            let args = vec![topic, consumer, p64(tid.0)];
            self.begin("outbox_acknowledge", args).await
        }

        /// Vote the transaction `txn`. Return the class of its error.
        async fn vote(&mut self, txn: i64) -> Result<Value, String> {
            let voted = self.ask("vote", vec![Value::from(txn)]).await;
            voted.map_err(|(class, _)| class)
        }

        /// Store `oid` in the transaction `txn`, and commit it.
        async fn commit(&mut self, oid: u64, txn: i64) {
            self.send(vec![begin(txn), storea(oid, txn)]).await;
            assert!(self.vote(txn).await.is_ok());
            let finished = self.ask("tpc_finish", vec![Value::from(txn)]).await;
            assert!(finished.is_ok(), "{finished:?}");
        }

        /// Start a download of the blob that `blob`, the arguments of
        /// `sendBlob`, names.
        async fn download(&mut self, blob: &[Value]) {
            let id = self.next;
            self.next += 1;
            self.send(vec![call(id, "sendBlob", blob.to_vec())]).await;
        }

        /// Read the frames of `downloads` downloads, up to their replies.
        /// Return the bytes of their chunks.
        async fn blobs(&mut self, downloads: usize) -> Vec<u8> {
            let mut blobs = Vec::new();
            let mut replies = 0;
            while replies < downloads {
                let frame = tokio::time::timeout(TIMEOUT, self.inbox.recv())
                    .await
                    .expect("a download does not go on")
                    .expect("the connection ended");
                let (_, flags, method, args) = decode(&frame.to_vec());
                frame.sent();
                match method.as_str() {
                    "receiveBlobChunk" => blobs.extend_from_slice(bytes(&args[2])),
                    ".reply" => {
                        assert_eq!((flags, args), (Value::from(0), Value::Nil));
                        replies += 1;
                    }
                    _ => {}
                }
            }
            blobs
        }

        /// Tell if no frame arrives in 200 milliseconds.
        async fn gets_nothing(&mut self) -> bool {
            tokio::time::timeout(Duration::from_millis(200), self.inbox.recv())
                .await
                .is_err()
        }

        /// Wait until no thread runs the calls of the transaction.
        async fn no_thread(&self) {
            let lane = Arc::clone(&self.calls.lane);
            wait_until("the thread of the transaction runs", || {
                !lane.lock().running
            })
            .await;
        }
    }

    /// The transactions of the storage that are open for their clients.
    fn open_transactions(storages: &Storages) -> u64 {
        let stats = &storages.get("1").unwrap().stats;
        stats.active_txns.load(Ordering::SeqCst)
    }

    #[test]
    fn the_open_transactions_leave_a_thread_to_the_calls_that_read() {
        const PLACES: usize = 2;
        // The threads: the places, the read pool, and one for the calls of
        // the transactions that did not begin.
        const THREADS: usize = PLACES + 2;
        let (storages, _store) = storages_with("last-threads", PLACES);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .max_blocking_threads(THREADS)
            .build()
            .unwrap();
        let test = async {
            let mut other = Peer::connect(&storages, false).await;
            other.commit(1, 1).await;
            other.no_thread().await;
            let max = p64(u64::MAX >> 1);

            // Each transaction of a read-only client fails at once.
            let mut readers = Vec::new();
            for _ in 0..THREADS {
                let mut reader = Peer::connect(&storages, true).await;
                reader.send(vec![begin(7)]).await;
                readers.push(reader);
            }
            let load = other.ask("loadBefore", vec![p64(1), max.clone()]).await;
            assert!(load.is_ok(), "{load:?}");
            for reader in &mut readers {
                let voted = reader.vote(7).await;
                assert_eq!(voted, Err("ZODB.POSException.ReadOnlyError".into()));
                reader.no_thread().await;
            }

            // The first writers take the places.
            let mut writers = Vec::new();
            for open in 1..=THREADS as u64 {
                let mut writer = Peer::connect(&storages, false).await;
                writer.send(vec![begin(7), storea(10 + open, 7)]).await;
                wait_until("a tpc_begin did not run", || {
                    open_transactions(&storages) == open
                })
                .await;
                writers.push(writer);
            }
            let load = other.ask("loadBefore", vec![p64(1), max]).await;
            assert!(load.is_ok(), "{load:?}");
            let mut late = writers.split_off(PLACES);
            for writer in &mut late {
                let voted = writer.vote(7).await;
                assert_eq!(voted, Err("ZODB.POSException.StorageError".into()));
            }
            for writer in &mut writers {
                assert_eq!(writer.vote(7).await, Ok(Value::Array(Vec::new())));
                let aborted = writer.ask("tpc_abort", vec![Value::from(7)]).await;
                assert!(aborted.is_ok(), "{aborted:?}");
                writer.no_thread().await;
            }
            // The places are free again, and the refused clients kept their
            // connections.
            for (writer, oid) in late.iter_mut().zip(20..) {
                writer.commit(oid, 8).await;
            }
        };
        runtime.block_on(async {
            tokio::time::timeout(TIMEOUT, test)
                .await
                .expect("the open transactions hold every thread");
        });
    }

    /// The blob of the tests. It is longer than the bytes that the server
    /// lets wait for a client that reads nothing.
    static BLOB: [u8; 2 * WAITING] = [7; 2 * WAITING];

    /// Run `test` on `runtime`. Fail with `what` when it does not end within
    /// `TIMEOUT`.
    fn run(runtime: &tokio::runtime::Runtime, what: &str, test: impl Future<Output = ()>) {
        let test = async { tokio::time::timeout(TIMEOUT, test).await };
        assert!(runtime.block_on(test).is_ok(), "{what}");
    }

    /// Return the storages of a new store for the test `name`, its store,
    /// and the arguments of `sendBlob` for its blob, `BLOB`.
    /// `downloads` downloads hold a thread at most.
    fn storages_with_blob(name: &str, downloads: usize) -> (Arc<Storages>, Arc<Store>, Vec<Value>) {
        let (dir, store) = new_store(name);
        // The hub starts after the last commit of the store. It publishes no
        // commit after one that did not go through it.
        let tid = commit_blob(&store, zoe_core::Oid(1), &BLOB);
        let storages = storages_of(&dir, &store).with_downloads(Places::new(downloads));
        (Arc::new(storages), store, vec![p64(1), p64(tid.0)])
    }

    #[test]
    fn the_downloads_leave_a_thread_to_the_calls_that_read() {
        const PLACES: usize = 2;
        // The threads: the places and the read pool.
        const THREADS: usize = PLACES + 1;
        let (storages, _store, blob) = storages_with_blob("downloads-threads", PLACES);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .max_blocking_threads(THREADS)
            .build()
            .unwrap();
        run(&runtime, "the downloads hold every thread", async {
            let mut other = Peer::connect(&storages, false).await;
            let mut readers = Vec::new();
            for _ in 0..=THREADS {
                readers.push(Peer::connect(&storages, true).await);
            }
            // More downloads than threads, whose clients read nothing.
            for reader in &mut readers {
                reader.download(&blob).await;
            }
            let max = p64(u64::MAX >> 1);
            let load = other.ask("loadBefore", vec![p64(1), max]).await;
            assert!(load.is_ok(), "{load:?}");
            Peer::connect(&storages, false).await;
            // Each client gets its whole blob when the clients read.
            for reader in &mut readers {
                assert!(reader.blobs(1).await == BLOB);
            }
        });
    }

    #[test]
    fn a_download_that_waits_starts_when_a_place_is_free() {
        let (storages, _store, blob) = storages_with_blob("downloads-wait", 1);
        run(&runtime(), "the downloads do not end", async {
            let mut peers = Vec::new();
            for _ in 0..3 {
                let mut peer = Peer::connect(&storages, true).await;
                peer.download(&blob).await;
                peers.push(peer);
            }
            // The first download holds the place while its client reads
            // nothing.
            assert!(peers[1].gets_nothing().await);
            assert!(peers[2].gets_nothing().await);
            assert!(peers[0].blobs(1).await == BLOB);
            // The second one is the next in the order of arrival.
            assert!(peers[1].inbox.recv().await.is_some());
            assert!(peers[2].gets_nothing().await);
            assert!(peers[1].blobs(1).await == BLOB);
            assert!(peers[2].blobs(1).await == BLOB);
        });
    }

    #[test]
    fn the_downloads_of_one_client_never_wait_for_each_other_in_a_circle() {
        let (storages, _store, blob) = storages_with_blob("downloads-circle", 1);
        run(&runtime(), "the downloads wait for each other", async {
            // The downloads that wait hold each room of the session queue
            // and each slot. The first one starts when the place is free.
            let mut peer = Peer::connect_with(&storages, true, QUEUE, never_stops()).await;
            let place = storages.downloads.take().unwrap();
            for _ in 0..QUEUE {
                peer.download(&blob).await;
            }
            drop(place);
            assert_eq!(peer.blobs(QUEUE).await.len(), QUEUE * BLOB.len());
            // Each slot and each room is free again.
            assert!(peer.ask("ping", Vec::new()).await.is_ok());
        });
    }

    #[test]
    fn the_end_of_a_connection_ends_the_wait_of_its_download() {
        let (storages, store, blob) = storages_with_blob("downloads-end", 1);
        let before = store.last_transaction();
        run(
            &runtime(),
            "the download still waits after the end of its connection",
            async {
                let mut first = Peer::connect(&storages, true).await;
                first.download(&blob).await;
                let mut second = Peer::connect(&storages, false).await;
                second.download(&blob).await;
                // The calls of a transaction that arrived run at the end.
                let txn = vec![Value::from(7)];
                second
                    .send(vec![
                        begin(7),
                        storea(2, 7),
                        call(20, "vote", txn.clone()),
                        call(21, "tpc_finish", txn),
                    ])
                    .await;
                // The client reads nothing, and the first download still holds
                // the place.
                second.calls.finish().await;
                assert!(store.last_transaction() > before);
                assert!(storages.downloads.take().is_none());
                // No frame of the download went out.
                while let Some(frame) = second.inbox.recv().await {
                    let (_, _, method, _) = decode(&frame.to_vec());
                    assert!(!method.starts_with("receiveBlob"), "{method}");
                }
                // The download that did not start takes no place.
                assert!(first.blobs(1).await == BLOB);
                wait_until("a download holds the place", || {
                    storages.downloads.take().is_some()
                })
                .await;
            },
        );
    }

    #[test]
    fn a_stop_ends_the_wait_of_the_downloads_also_while_the_reader_waits_for_a_slot() {
        let (storages, _store, blob) = storages_with_blob("downloads-stop", 1);
        run(&runtime(), "the downloads still wait after a stop", async {
            let mut first = Peer::connect(&storages, true).await;
            first.download(&blob).await;
            let (stop, stopping) = Stopping::new();
            let mut second = Peer::connect_with(&storages, true, 100, stopping).await;
            for _ in 0..QUEUE {
                second.download(&blob).await;
            }
            // The downloads hold each slot, so the next call waits.
            let next = second.calls.ticket(&call(30, "ping", Vec::new()));
            let next = tokio::spawn(next);
            stop.send(true).unwrap();
            drop(next.await.unwrap());
            second.calls.finish().await;
        });
    }

    /// The record of a root object that refers to nothing.
    const ROOT: &[u8] = b"\x80\x03X\x12\x00\x00\x00persistent.mappingq\x00\
        X\x11\x00\x00\x00PersistentMappingq\x01\x86q\x02N\x86q\x03.\x80\x03}q\x00.";

    /// Return the storages of a new store for the test `name`, and its
    /// store. A pack removes one record of the store, the old one of the
    /// root object.
    fn storages_to_pack(name: &str) -> (Arc<Storages>, Arc<Store>) {
        let (dir, store) = new_store(name);
        let old = zoe_core::testing::commit(&store, zoe_core::Oid(0), Tid::ZERO, ROOT);
        zoe_core::testing::commit(&store, zoe_core::Oid(0), old, ROOT);
        (Arc::new(storages_of(&dir, &store)), store)
    }

    /// Start a pack of `store` on a thread of the test, and hold it after
    /// its first step. Return the function that lets it run to its end. Its
    /// drop lets the pack run too.
    fn hold_pack(store: &Arc<Store>) -> impl FnOnce() + use<> {
        let (held, is_held) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let store = Arc::clone(store);
        let pack = std::thread::spawn(move || {
            store.pack_until(store.last_transaction(), || {
                let _ = held.send(());
                // The drop of `release` ends this wait and each later one.
                let _ = released.recv();
                false
            })
        });
        is_held
            .recv_timeout(TIMEOUT)
            .expect("the pack takes no step");
        move || {
            drop(release);
            pack.join().unwrap().unwrap();
        }
    }

    /// Fail when `reply` is not the error of a pack that `why` stopped.
    #[track_caller]
    fn assert_stopped(reply: &Result<Value, (String, Value)>, why: &str) {
        let Err((class, args)) = reply else {
            panic!("the pack ran: {reply:?}");
        };
        assert_eq!(class, "ZODB.POSException.StorageError");
        let text = args.to_string();
        assert!(text.contains(&format!("pack stopped: {why}")), "{text}");
    }

    #[test]
    fn the_packs_that_wait_leave_a_thread_to_the_calls_that_read() {
        // The threads: the pack that has the place, and the read pool.
        const THREADS: usize = 2;
        let (storages, store) = storages_to_pack("packs-threads");
        let release = hold_pack(&store);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .max_blocking_threads(THREADS)
            .build()
            .unwrap();
        run(&runtime, "the packs hold every thread", async {
            let mut other = Peer::connect(&storages, true).await;
            let mut packers = Vec::new();
            for _ in 0..2 * THREADS {
                packers.push(Peer::connect(&storages, true).await);
            }
            // The first pack takes the place, and waits in the store for
            // the pack of the test. The next ones wait for the place.
            let mut packs = Vec::new();
            for packer in &mut packers {
                packs.push(packer.pack().await);
            }
            let load = vec![p64(0), p64(u64::MAX >> 1)];
            let load = other.ask("loadBefore", load).await;
            assert!(load.is_ok(), "{load:?}");
            // A pack that the session refuses waits for no other pack.
            let refused = other.ask("pack", vec![Value::from("now")]).await;
            assert_eq!(refused.unwrap_err().0, "builtins.TypeError");
            // A connection whose pack waits is not idle.
            let idle = packers[1].calls.idle(Some(Duration::ZERO));
            assert!(poll(&mut pin!(idle)).is_pending());
            // The packs run one after the other, in the order of arrival.
            // Each one sends an `info` to each client before its reply.
            release();
            for (before, (packer, id)) in packers.iter_mut().zip(packs).enumerate() {
                assert_eq!(packer.reply(id).await, (Ok(Value::Nil), before + 1));
            }
            packers[1].calls.idle(Some(Duration::ZERO)).await;
        });
    }

    #[test]
    fn the_end_of_a_connection_ends_the_wait_of_its_pack() {
        let (storages, store) = storages_to_pack("packs-end");
        let release = hold_pack(&store);
        run(
            &runtime(),
            "the pack still waits after the end of its connection",
            async {
                let mut last = Peer::connect(&storages, true).await;
                let mut first = Peer::connect(&storages, true).await;
                let id = first.pack().await;
                // The task of this connection drops.
                let mut dropped = Peer::connect(&storages, true).await;
                dropped.pack().await;
                drop(dropped);
                // This connection ends its calls. Its client gets no reply.
                let mut second = Peer::connect(&storages, true).await;
                second.pack().await;
                second.calls.finish().await;
                assert!(second.inbox.recv().await.is_none());
                release();
                assert_eq!(first.reply(id).await, (Ok(Value::Nil), 1));
                // Two packs sent an `info`: the first one and this one.
                let id = last.pack().await;
                assert_eq!(last.reply(id).await, (Ok(Value::Nil), 2));
            },
        );
    }

    #[test]
    fn a_stop_ends_the_packs_that_wait_and_the_store_closes() {
        let (storages, store) = storages_to_pack("packs-stop");
        let dir = storages.get("1").unwrap().path.clone();
        let release = hold_pack(&store);
        let runtime = runtime();
        run(&runtime, "the packs still wait after a stop", async {
            let (stop, stopping) = Stopping::new();
            let connect = || Peer::connect_with(&storages, true, 100, stopping.clone());
            let (mut first, mut second) = (connect().await, connect().await);
            let (mut full, mut late) = (connect().await, connect().await);
            first.pack().await;
            let id = second.pack().await;
            for _ in 0..QUEUE {
                full.pack().await;
            }
            // The packs hold each slot, so the next call waits.
            let next = tokio::spawn(full.calls.ticket(&call(30, "ping", Vec::new())));
            stop.send(true).unwrap();
            assert_stopped(&second.reply(id).await.0, "the server stops");
            second.calls.finish().await;
            drop(next.await.unwrap());
            full.calls.finish().await;
            release();
            first.calls.finish().await;
            // The place is free, and no pack starts after the stop.
            let id = late.pack().await;
            assert_stopped(&late.reply(id).await.0, "the server stops");
            late.calls.finish().await;
        });
        // No task and no thread holds the store.
        drop(runtime);
        drop(storages);
        drop(Arc::into_inner(store).expect("a pack holds the store"));
        Store::open_read_only(&dir).unwrap();
    }

    #[test]
    fn a_drain_ends_the_packs_that_wait() {
        let (storages, store) = storages_to_pack("packs-drain");
        let release = hold_pack(&store);
        run(&runtime(), "the pack still waits after a drain", async {
            let mut first =
                Peer::connect_with(&storages, true, 100, never_stops().connection()).await;
            let mut second =
                Peer::connect_with(&storages, true, 100, never_stops().connection()).await;
            first.pack().await;
            let id = second.pack().await;
            let maintenance = &storages.get("1").unwrap().maintenance;
            let drain = maintenance.enter(Duration::ZERO, Duration::ZERO);
            let weak = Arc::downgrade(&store);
            let (_server, mut stop) = watch::channel(false);
            let clients = async {
                assert_stopped(&second.reply(id).await.0, "the storage drains");
                second.calls.finish().await;
                release();
                first.calls.finish().await;
            };
            let (report, ()) = tokio::join!(
                maintenance.settle(&drain, &weak, &storages.pool, &Tokio, &mut stop),
                clients
            );
            assert_eq!(report.unwrap().last_tid, store.last_transaction());
        });
    }

    /// Return the storages of a new store for the test `name`, its store,
    /// and the tids of its three commits, each of the root object. The
    /// consumer "c" of the topic "t" is at the first tid.
    fn storages_to_write(name: &str) -> (Arc<Storages>, Arc<Store>, [Tid; 3]) {
        let (dir, store) = new_store(name);
        let commit = |serial| zoe_core::testing::commit(&store, zoe_core::Oid(0), serial, ROOT);
        let first = commit(Tid::ZERO);
        store.outbox_subscribe("t", "c").unwrap();
        let second = commit(first);
        let third = commit(second);
        let storages = Arc::new(storages_of(&dir, &store));
        (storages, store, [first, second, third])
    }

    /// Take the writer of `store` on a thread of the test, and hold it in a
    /// put of a derivation of the root object at `tid`. Return the function
    /// that gives it back. Its drop gives it back too.
    fn hold_writer(store: &Arc<Store>, tid: Tid) -> impl FnOnce() + use<> {
        let (held, is_held) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Mutex::new(released);
        let hook = move || {
            let _ = held.send(());
            // The drop of `release` ends this wait and each later one.
            let _ = released.lock().unwrap().recv();
        };
        zoe_core::testing::hold_puts(store, Some(Arc::new(hook)));
        let store = Arc::clone(store);
        let put = std::thread::spawn(move || {
            store.derivation_put(zoe_core::Oid(0), tid, "held", "name", b"value", None)
        });
        is_held
            .recv_timeout(TIMEOUT)
            .expect("the put does not reach its commit");
        move || {
            drop(release);
            put.join().unwrap().unwrap();
        }
    }

    #[test]
    fn the_writes_that_wait_run_in_order_and_leave_a_thread_to_the_calls_that_read() {
        // The threads: the write that has the place, and the read pool.
        const THREADS: usize = 2;
        let (storages, store, [_, second, third]) = storages_to_write("writes-threads");
        let release = hold_writer(&store, third);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .max_blocking_threads(THREADS)
            .build()
            .unwrap();
        run(&runtime, "the writes hold every thread", async {
            let mut one = Peer::writer(&storages, false, never_stops()).await;
            let mut two = Peer::writer(&storages, false, never_stops()).await;
            let mut reader = Peer::writer(&storages, true, never_stops()).await;
            let mut stock = Peer::connect(&storages, false).await;
            // The first write takes the place, and waits for the writer
            // that the test holds. The next ones wait for the place. The
            // reply of each acknowledgement and of each drop depends on the
            // writes that ran before it.
            let acknowledged = [one.acknowledge(second).await, one.acknowledge(third).await];
            two.put(third, "a").await;
            let one_put = one.drop_puts().await;
            two.put(third, "a").await;
            two.put(third, "b").await;
            let two_puts = one.drop_puts().await;
            let no_put = two.drop_puts().await;
            let load = vec![p64(0), p64(u64::MAX >> 1)];
            let load = reader.ask("loadBefore", load).await;
            assert!(load.is_ok(), "{load:?}");
            // A write that the session refuses waits for no other write.
            let id = reader.put(third, "c").await;
            let (class, _) = reader.reply(id).await.0.unwrap_err();
            assert_eq!(class, "ZODB.POSException.ReadOnlyError");
            let id = stock.put(third, "c").await;
            let (class, _) = stock.reply(id).await.0.unwrap_err();
            assert_eq!(class, "builtins.ValueError");
            release();
            for (id, tid) in acknowledged.into_iter().zip([second, third]) {
                assert_eq!(one.reply(id).await.0, Ok(p64(tid.0)));
            }
            assert_eq!(one.reply(one_put).await.0, Ok(Value::from(1)));
            assert_eq!(one.reply(two_puts).await.0, Ok(Value::from(2)));
            assert_eq!(two.reply(no_put).await.0, Ok(Value::from(0)));
        });
    }

    #[test]
    fn the_end_of_a_connection_ends_the_wait_of_its_writes() {
        let (storages, store, [first, second, third]) = storages_to_write("writes-end");
        let release = hold_writer(&store, third);
        run(
            &runtime(),
            "the write still waits after the end of its connection",
            async {
                let connect = || Peer::writer(&storages, false, never_stops());
                let mut last = connect().await;
                let mut one = connect().await;
                let put = one.put(third, "a").await;
                // The task of this connection drops.
                let mut dropped = connect().await;
                dropped.acknowledge(second).await;
                drop(dropped);
                // This connection ends its calls. Its client gets no reply.
                let mut two = connect().await;
                two.acknowledge(third).await;
                two.calls.finish().await;
                assert!(two.inbox.recv().await.is_none());
                release();
                assert_eq!(one.reply(put).await.0, Ok(Value::Nil));
                // The two acknowledgements did not run: the consumer is at
                // the first tid.
                let id = last.acknowledge(first).await;
                assert_eq!(last.reply(id).await.0, Ok(p64(first.0)));
            },
        );
    }

    #[test]
    fn a_stop_ends_the_writes_that_wait_and_the_store_closes() {
        let (storages, store, [_, second, third]) = storages_to_write("writes-stop");
        let dir = storages.get("1").unwrap().path.clone();
        let release = hold_writer(&store, third);
        let runtime = runtime();
        run(&runtime, "the writes still wait after a stop", async {
            let (stop, stopping) = Stopping::new();
            let connect = || Peer::writer(&storages, false, stopping.clone());
            let (mut one, mut two, mut late) = (connect().await, connect().await, connect().await);
            let runs = one.acknowledge(second).await;
            two.put(third, "a").await;
            stop.send(true).unwrap();
            // The stop ends the wait, and the client gets no reply.
            two.calls.quiet().await;
            two.calls.finish().await;
            assert!(two.inbox.recv().await.is_none());
            // The write that has the place runs, and gets its reply.
            release();
            assert_eq!(one.reply(runs).await.0, Ok(p64(second.0)));
            one.calls.finish().await;
            // The place is free, and no write starts after the stop.
            late.put(third, "a").await;
            late.calls.finish().await;
            assert!(late.inbox.recv().await.is_none());
        });
        let puts = store.derivation_list(zoe_core::Oid(0), "k").unwrap();
        assert_eq!(puts, []);
        // No task and no thread holds the store.
        drop(runtime);
        drop(storages);
        drop(Arc::into_inner(store).expect("a write holds the store"));
        Store::open_read_only(&dir).unwrap();
    }

    #[test]
    fn a_drain_ends_the_writes_that_wait() {
        let (storages, store, [_, second, third]) = storages_to_write("writes-drain");
        let release = hold_writer(&store, third);
        run(&runtime(), "the write still waits after a drain", async {
            let connect = || Peer::writer(&storages, false, never_stops().connection());
            let (mut one, mut two) = (connect().await, connect().await);
            let runs = one.acknowledge(second).await;
            two.acknowledge(third).await;
            let maintenance = &storages.get("1").unwrap().maintenance;
            let drain = maintenance.enter(Duration::ZERO, Duration::ZERO);
            let weak = Arc::downgrade(&store);
            let (_server, mut stop) = watch::channel(false);
            let clients = async {
                // The drain ends the wait, and the client gets no reply.
                two.calls.quiet().await;
                two.calls.finish().await;
                assert!(two.inbox.recv().await.is_none());
                release();
                assert_eq!(one.reply(runs).await.0, Ok(p64(second.0)));
                one.calls.finish().await;
            };
            let (report, ()) = tokio::join!(
                maintenance.settle(&drain, &weak, &storages.pool, &Tokio, &mut stop),
                clients
            );
            assert_eq!(report.unwrap().last_tid, third);
        });
        assert_eq!(store.outbox_position("t", "c").unwrap(), second);
    }

    #[test]
    fn a_transaction_that_an_error_ended_waits_for_its_vote_without_a_thread() {
        let (storages, store) = storages_with("failed-parks", 1);
        runtime().block_on(async {
            let mut peer = Peer::connect(&storages, false).await;
            // The data of a store is not bytes, so the store fails.
            let wrong = vec![p64(1), p64(0), Value::from(5), Value::from(7)];
            peer.send(vec![begin(7), call(0, "storea", wrong)]).await;
            peer.no_thread().await;
            assert_eq!(open_transactions(&storages), 1);
            // The transaction holds no place: another one takes it.
            let mut other = Peer::connect(&storages, false).await;
            other.commit(2, 7).await;
            other.no_thread().await;
            // The calls after the error do nothing, each on a new thread.
            peer.send(vec![storea(1, 7)]).await;
            peer.no_thread().await;
            peer.send(vec![call(0, "undoa", vec![Value::Nil, Value::from(7)])])
                .await;
            peer.no_thread().await;
            // The vote gives the first error, and ends the transaction.
            assert_eq!(peer.vote(7).await, Err("builtins.TypeError".into()));
            peer.no_thread().await;
            assert_eq!(open_transactions(&storages), 0);
            assert!(store.load(zoe_core::Oid(1)).is_err());
            peer.commit(1, 8).await;
        });
    }

    #[test]
    fn a_transaction_that_a_drain_refused_ends_with_its_connection() {
        let (storages, _store) = storages("drain-parks");
        runtime().block_on(async {
            let mut peers = Vec::new();
            for _ in 0..2 {
                peers.push(Peer::connect(&storages, false).await);
            }
            let maintenance = &storages.get("1").unwrap().maintenance;
            maintenance.enter(Duration::ZERO, Duration::ZERO);
            for peer in &mut peers {
                peer.send(vec![begin(7)]).await;
            }
            wait_until("a tpc_begin did not run", || {
                open_transactions(&storages) == 2
            })
            .await;
            for peer in &peers {
                peer.no_thread().await;
            }
            // One connection ends its calls. The task of the other drops.
            let last = peers.pop().unwrap();
            last.calls.finish().await;
            assert_eq!(open_transactions(&storages), 1);
            drop(peers);
            assert_eq!(open_transactions(&storages), 0);
        });
    }

    #[test]
    fn the_intent_locks_of_a_session_take_the_place_of_its_transaction() {
        let (storages, store) = storages_with("intent-place", 1);
        let oids = |oid| vec![Value::Array(vec![p64(oid)])];
        runtime().block_on(async {
            let mut first = Peer::connect(&storages, false).await;
            let mut second = Peer::connect(&storages, false).await;
            assert!(first.ask("lock_intent", oids(1)).await.is_ok());
            let refused = second.ask("lock_intent", oids(2)).await;
            assert_eq!(
                refused.map_err(|(class, _)| class),
                Err("ZODB.POSException.StorageError".into())
            );
            // The transaction adopts the locks and keeps the place.
            first.commit(1, 7).await;
            first.no_thread().await;
            assert!(second.ask("lock_intent", oids(2)).await.is_ok());
            assert!(second.ask("unlock_intent", Vec::new()).await.is_ok());
            second.no_thread().await;
        });
        assert!(store.lock_table_is_empty());
    }

    #[test]
    fn the_blocking_pool_has_threads_beside_the_transactions_and_the_read_pool() {
        for reads in [1, 8, 2 * TRANSACTIONS] {
            let threads = blocking_threads(NonZeroUsize::new(reads).unwrap());
            assert!(threads >= TRANSACTIONS + reads + OTHERS, "{reads}");
        }
        // Tokio adds its worker threads to the number.
        assert!(blocking_threads(NonZeroUsize::MAX) < usize::MAX / 2);
    }

    #[test]
    fn the_blocking_pool_has_a_thread_for_the_pack_of_each_storage() {
        let reads = NonZeroUsize::new(8).unwrap();
        for storages in [1, 2, 2 * OTHERS] {
            let threads = server_threads(reads, storages);
            assert_eq!(threads, blocking_threads(reads) + storages);
        }
        // Tokio adds its worker threads to the number.
        assert!(server_threads(NonZeroUsize::MAX, 2) < usize::MAX / 2);
    }

    #[test]
    fn the_blocking_pool_counts_each_place_of_a_storage() {
        let (storages, _store) = storages("places");
        let storage = storages.get("1").unwrap();
        let places = storage.packs.most() + storage.writes.most();
        assert_eq!(places, NamedStorage::PLACES);
    }
}
