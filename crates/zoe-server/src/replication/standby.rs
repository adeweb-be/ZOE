//! The standby side of the stream (ADR 0075, sections 2, 5 and 7): one task
//! for each storage. It keeps the store a copy of the store of its leader.
//!
//! **A try** connects to the peer, sends `hello` and applies the parts that
//! come (`zoe_core::Apply`). A lost connection starts the next try after a
//! pause. The pause grows up to `LONGEST_PAUSE`, and starts again once the
//! store holds the whole state. The log gives a reason once, until another
//! reason comes or a stream gets that far.
//!
//! **The apply.** One future reads the parts into a queue of at most `QUEUE`
//! bytes, and another one applies all that waits at once, on a thread. So
//! the transactions that wait share one sync. Then the standby confirms the
//! last message that its store holds. A `beat` goes through the queue too, so
//! its confirmation tells an idle leader that the standby still follows. The
//! standby confirms nothing before the end of the state: its store does not
//! hold each write before. The parts that came before a lost connection
//! still go in.
//!
//! **After an apply**, the hub of the storage publishes the last tid, as
//! after a commit. So the catalog mirrors, the text indexes and the vector
//! indexes follow. They keep their files beside the store. The standby
//! embeds no text: the vectors come from the leader.
//!
//! **With a read port**, the hub publishes each commit only after a `beat` of
//! the leader gave its tid (`reads`). The indexes follow the hub then too.
//!
//! **The packs.** The store packs after its leader, at the same tid and with
//! the same choice of garbage, on a thread of its own. An index that did not
//! read a delta yet holds the pack back, so the pack runs again until the
//! store reached the tid. A pack waits until the clients of the read port see
//! its tid: it removes what they read before it. The end of the task ends a
//! pack at once, also in its mark, so a promotion does not wait for it. The
//! first stream after an open asks for the last pack of the leader again.
//!
//! **The sweep.** The rounds of the sweep of a server run on the store too
//! (`protocol::sweep`), on a thread of their own. They remove the expired
//! keys, the messages that the consumers of the leader passed, and the
//! retention windows that are due. A round ends before its store closes.
//!
//! **A new copy.** The leader answers `copy` when a pack removed what the
//! standby misses, and `terms::next_step` gives one to a store that packed
//! more than its leader. Then the task closes the store and puts an empty standby
//! of the same leader in its place (`Opens::Copies`). After an apply that
//! failed, the task opens the store again.
//!
//! **The return of an old leader** (section 5). A store that led stays
//! closed until a leader answers its `hello`, because an open publishes
//! commits that no standby confirmed. `terms::next_step` then gives the
//! step: a cut of the store, a new copy, or a stop. A stop changes nothing.
//! The task tells the reason and asks again, so it goes on once a person
//! moved the store away.
//!
//! **The role of the server** (`role`) follows each stream through a `Seat`,
//! and asks for the lead there. When it ends the task, the task gives its
//! open store back, for a promotion or for the stop of the server.
//!
//! No core call runs on a thread of the runtime. The code reaches its
//! tasks, its threads and the time only through `Runtime`, and its network
//! through a `Dial`. So the simulator can run it.

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::pin::pin;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use zoe_client::TlsOptions;
use zoe_client::runtime::Stream;
use zoe_core::{
    Apply, Commit, FORMAT_NAME, Item, Oid, Packs, SWEEP_INTERVAL, Standing, Store, Streamed, Term,
    Tid, ZoeError,
};
use zoe_vectors::follower::{self, Put};

use super::lag::Lag;
use super::leading::Word;
use super::message::{Follows, Hello, Refusal, VERSION};
use super::port::{Port, standing};
use super::reader::{self, Confirms, Part, Reader};
use super::terms::{Step, last_term, next_step};
use crate::protocol::scrub::Scrubber;
use crate::protocol::{NamedStorage, Pool, Stopping, stop_catalogs};
use crate::runtime::{BoxFuture, Runtime, block_on};

/// The most bytes that wait for the apply. The standby then reads nothing.
/// A larger part waits alone.
const QUEUE: usize = 16 << 20;

/// The pause after the first try that failed. Each next one is twice as
/// long.
const FIRST_PAUSE: Duration = Duration::from_secs(1);

/// The longest pause between two tries. A leader waits
/// `DEFAULT_REPLICATION_TIMEOUT` for its standby before it goes alone. So
/// after a restart of either server, the standby is back before that.
const LONGEST_PAUSE: Duration = Duration::from_secs(2);
const _: () =
    assert!(2 * LONGEST_PAUSE.as_secs() < crate::serve::DEFAULT_REPLICATION_TIMEOUT.as_secs());

/// The pause before a pack that an index held back, or that failed, runs
/// again.
const PACK_PAUSE: Duration = Duration::from_secs(10);

/// The pause between two looks at a store that something still reads.
const HELD_PAUSE: Duration = Duration::from_millis(10);

/// Opens a stream of bytes to the peer.
pub(crate) type Dial = Arc<dyn Fn() -> BoxFuture<Result<Box<dyn Stream>, String>> + Send + Sync>;

/// How a server opens the store of a storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Opens {
    /// As it is: a standby, an empty store that becomes one, or a store that
    /// a person promotes.
    Kept,
    /// As an empty standby, in the place of the store.
    Copies,
    /// As the store of a leader in this term. The store gets the term when
    /// its last one is lower. It waits for its standby.
    Leads { term: u64 },
}

/// The stores of a server, by the number of their storage. Each call blocks.
pub(crate) trait Stores: Send + Sync + 'static {
    /// Return the state of the closed store, or `None` when no store exists.
    fn standing(&self, n: usize) -> Result<Option<Standing>, String>;

    /// Cut the closed store after `after`, for the leader with `terms`
    /// (`Store::cut`).
    fn cut(&self, n: usize, after: Tid, terms: &[Term]) -> Result<(), String>;

    /// Open the store.
    fn open(&self, n: usize, how: Opens) -> Result<Opened, String>;

    /// Tell a person what the server does with the store.
    fn shows(&self, n: usize, shown: Shown);
}

/// What a server does with a store while it serves no client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Shown {
    /// The store follows the peer.
    Standby,
    /// The server waits, for this reason.
    Waiting(String),
    /// The store cannot follow the peer without a person, for this reason.
    Stopped(String),
    /// The server leads with the open store, and serves no client, for this
    /// reason.
    Closed(String),
}

/// How far the stream of a standby is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Stage {
    /// No stream, for this reason.
    Apart(String),
    /// The store takes the state of its leader.
    Reads,
    /// The store holds each commit of its leader soon after it.
    Live,
}

/// What the role of a server and the task of a standby tell each other.
pub(crate) struct Seat {
    stage: watch::Sender<Stage>,
    /// The number of times that the role asked for the lead.
    wants: watch::Sender<u64>,
    /// The answer to the last ask: the word of the leader, or why the stream
    /// ended without one.
    word: watch::Sender<Option<Result<Word, String>>>,
    /// The time of the last message of the leader.
    heard: Mutex<Option<Duration>>,
}

impl Seat {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            stage: watch::Sender::new(Stage::Apart("no stream started yet".to_owned())),
            wants: watch::Sender::new(0),
            word: watch::Sender::new(None),
            heard: Mutex::new(None),
        })
    }

    /// Return how far the stream is.
    pub(crate) fn stage(&self) -> Stage {
        self.stage.borrow().clone()
    }

    /// Return the time of the last message of the leader on the clock of
    /// `Runtime`.
    pub(crate) fn contact(&self) -> Option<Duration> {
        *self.heard.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn heard(&self, now: Duration) {
        *self.heard.lock().unwrap_or_else(PoisonError::into_inner) = Some(now);
    }

    /// Mark that the stream got to `stage`. A stream that is not live takes
    /// no ask, so each ask without an answer fails.
    fn reaches(&self, stage: Stage) {
        if *self.stage.borrow() == stage {
            return;
        }
        let lost = match &stage {
            Stage::Apart(reason) => Some(reason.clone()),
            Stage::Reads => Some("the leader gives its state again".to_owned()),
            Stage::Live => None,
        };
        self.stage.send_replace(stage);
        if let Some(lost) = lost {
            self.says(Err(lost));
        }
    }

    /// Give `word` to an ask that has no answer yet.
    fn says(&self, word: Result<Word, String>) {
        self.word.send_if_modified(|said| {
            let first = said.is_none();
            if first {
                *said = Some(word);
            }
            first
        });
    }

    /// Ask the leader for the lead. `word` gives its answer.
    pub(crate) fn asks_lead(&self) {
        self.word.send_replace(None);
        self.wants.send_modify(|wants| *wants += 1);
        let stage = self.stage();
        if stage != Stage::Live {
            self.says(Err("the server is not in sync with its leader".to_owned()));
        }
    }

    /// Wait for the answer to the last ask. The error says why the stream
    /// ended without one.
    pub(crate) async fn word(&self) -> Result<Word, String> {
        let mut word = self.word.subscribe();
        let said = word.wait_for(Option::is_some).await;
        // The seat holds the sender.
        let said = said.ok().and_then(|said| said.clone());
        said.unwrap_or_else(|| Err("the task of the standby ended".to_owned()))
    }

    /// Wait until the role asked more than `asked` times. Return the number.
    async fn wanted(&self, asked: u64) -> u64 {
        let mut wants = self.wants.subscribe();
        let wanted = wants.wait_for(|&wants| wants > asked).await;
        // The seat holds the sender.
        wanted.map_or(asked, |wants| *wants)
    }
}

/// Return the dial of production. Each try resolves the host of `address`
/// again, and tries each address that it has, `reader::TRY` for each. It
/// also reads the files of `tls` again.
pub(crate) fn dial(address: String, tls: Option<TlsOptions>) -> Dial {
    Arc::new(move || {
        let (address, tls) = (address.clone(), tls.clone());
        Box::pin(async move {
            let resolve = move || reader::endpoints(&address, tls.as_ref());
            let endpoints = tokio::task::spawn_blocking(resolve).await;
            let endpoints = endpoints.map_err(|error| error.to_string())??;
            reader::connect(&endpoints, reader::TRY).await
        })
    })
}

/// The open store of a standby, with what runs beside it.
pub(crate) struct Opened {
    storage: Arc<NamedStorage>,
    scrubber: Option<Scrubber>,
    /// Gives the signal `closing`.
    close: watch::Sender<bool>,
    /// The close of the store. A pack or a round of the sweep that runs
    /// then ends after its step, and a pack ends in its mark too.
    closing: Stopping,
    /// Each piece of work on the store for a standby holds a share.
    work: Arc<()>,
}

impl Opened {
    pub(crate) fn new(storage: NamedStorage, scrubber: Option<Scrubber>) -> Self {
        let (close, closing) = Stopping::new();
        Self {
            storage: Arc::new(storage),
            scrubber,
            close,
            closing,
            work: Arc::new(()),
        }
    }

    /// The storage.
    pub(crate) fn storage(&self) -> &Arc<NamedStorage> {
        &self.storage
    }

    /// End what runs beside the store for a standby, and wait for it. A pack
    /// ends in its mark or after its step, and a round of the sweep after its
    /// step. An apply ends with the parts that it holds. The store stays open,
    /// and so do the connections of the read port.
    pub(crate) async fn rests(&self, runtime: &dyn Runtime) {
        self.signal();
        while Arc::strong_count(&self.work) > 1 {
            runtime.sleep(HELD_PAUSE).await;
        }
    }

    /// Return the storage for a server that leads. `rests` comes first for a
    /// store that followed.
    pub(crate) fn leads(self) -> Arc<NamedStorage> {
        self.signal();
        self.storage
    }

    fn signal(&self) {
        self.close.send_replace(true);
        self.storage.store().pack_waker().wake();
        if let Some(scrubber) = &self.scrubber {
            scrubber.signal();
        }
    }

    /// Stop what runs beside the store, wait until nothing holds the store,
    /// and close it.
    pub(crate) fn close(self, runtime: &dyn Runtime) {
        self.signal();
        close(self.storage, runtime);
    }
}

/// Close the connections of the read port to `storage`, stop its catalog
/// mirrors, wait until nothing else holds its store, and close it.
pub(super) fn close(storage: Arc<NamedStorage>, runtime: &dyn Runtime) {
    if let Some(reads) = storage.reads() {
        reads.closes();
    }
    stop_catalogs(std::slice::from_ref(&storage));
    let storage = sole(storage, runtime);
    drop(sole(storage.into_store(), runtime));
}

/// Wait until nothing else holds `shared`, and return what it holds.
fn sole<T>(mut shared: Arc<T>, runtime: &dyn Runtime) -> T {
    loop {
        match Arc::try_unwrap(shared) {
            Ok(sole) => return sole,
            Err(held) => shared = held,
        }
        block_on(runtime.sleep(HELD_PAUSE));
    }
}

/// Why a try ended.
enum Lost {
    /// The leader said `copy`, and the store holds transactions.
    Copy,
    /// The connection or the leader: the store is as good as before.
    Leader(String),
    /// The store: it can be halted, so it must open again.
    Store(String),
}

impl From<ZoeError> for Lost {
    fn from(error: ZoeError) -> Self {
        match error {
            ZoeError::Protocol(_) | ZoeError::Unsupported(_) => Self::Leader(error.to_string()),
            _ => Self::Store(error.to_string()),
        }
    }
}

/// The tries that failed since a stream gave the whole state.
struct Tries {
    /// The last reason in the log.
    said: Option<String>,
    pause: Duration,
}

impl Tries {
    fn new() -> Self {
        Self {
            said: None,
            pause: FIRST_PAUSE,
        }
    }

    /// Log `reason`, unless it is the last one in the log.
    fn failed(&mut self, standby: &Standby, reason: String) {
        if self.said.as_ref() != Some(&reason) {
            tracing::warn!(
                storage = standby.name.as_str(),
                peer = standby.peer.as_str(),
                "the standby does not follow its leader, and tries again: {reason}"
            );
            self.said = Some(reason);
        }
    }

    /// Wait before the next try.
    async fn pause(&mut self, runtime: &dyn Runtime) {
        runtime.sleep(self.pause).await;
        self.pause = (self.pause * 2).min(LONGEST_PAUSE);
    }
}

/// A part that waits for the apply.
struct Queued {
    part: Part,
    /// The number of its last message.
    number: u64,
    /// Its place among the `QUEUE` bytes.
    room: OwnedSemaphorePermit,
}

/// A storage of a standby.
pub(crate) struct Standby {
    pub(crate) name: String,
    /// The number of the storage.
    pub(crate) n: usize,
    /// The address of the peer, for the log.
    pub(crate) peer: String,
    pub(crate) dial: Dial,
    pub(crate) stores: Arc<dyn Stores>,
    pub(crate) port: Arc<Port>,
    pub(crate) seat: Arc<Seat>,
    pub(crate) runtime: Arc<dyn Runtime>,
    /// `THREADS` threads for each storage.
    pub(crate) pool: Pool,
    /// The end of the task.
    pub(crate) ending: Stopping,
}

impl Standby {
    /// The threads of one storage: the apply, the pack, the sweep, and the
    /// close and the next open of the store.
    pub(crate) const THREADS: usize = 4;

    /// Follow the leader until `ending`. `opened` is the open store of a
    /// standby, or `None` for a closed store. Return the store when it is
    /// open at the end. No work of the standby runs on it then.
    pub(crate) async fn run(self, mut opened: Option<Opened>) -> Option<Opened> {
        let mut tries = Tries::new();
        let mut copies = false;
        let mut ending = self.ending.clone();
        loop {
            let open = match opened.take() {
                Some(open) => open,
                None => self.opens(copies, &mut tries).await?,
            };
            self.stores.shows(self.n, Shown::Standby);
            let (packs, asked) = mpsc::unbounded_channel();
            let renews = tokio::select! {
                biased;
                () = ending.wait() => None,
                renews = self.follow(&open, &packs, &mut tries) => Some(renews),
                never = self.pack(&open, asked) => match never {},
                never = self.sweep(&open) => match never {},
            };
            let Some(renews) = renews else {
                open.rests(&*self.runtime).await;
                return Some(open);
            };
            self.apart("the store opens again");
            let runtime = Arc::clone(&self.runtime);
            let close = move || open.close(&*runtime);
            self.pool.run(&*self.runtime, close).await;
            copies = renews;
        }
    }

    /// Run `work` on the stores of the server on a thread.
    async fn on_stores<T: Send + 'static>(
        &self,
        work: impl FnOnce(&dyn Stores, usize) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let (stores, n) = (Arc::clone(&self.stores), self.n);
        let done = self.pool.run(&*self.runtime, move || work(&*stores, n));
        let panicked = || Err("the work on the store panicked".to_owned());
        done.await.unwrap_or_else(panicked)
    }

    /// Open the closed store, with an empty standby in its place when
    /// `copies` says so. Try again until it is open. Return `None` when the
    /// task ends first. No work on the store runs then.
    async fn opens(&self, mut copies: bool, tries: &mut Tries) -> Option<Opened> {
        let mut ending = self.ending.clone();
        loop {
            // The next try reads what the last one left.
            let how = match std::mem::take(&mut copies) {
                true => Ok(Opens::Copies),
                false => self.returns().await,
            };
            let opened = match how {
                Ok(_) if ending.is_set() => return None,
                Ok(how) => self.on_stores(move |stores, n| stores.open(n, how)).await,
                Err(reason) => Err(reason),
            };
            match opened {
                Ok(opened) => {
                    self.port.opened(self.n, opened.storage.store());
                    return Some(opened);
                }
                Err(reason) => tries.failed(self, reason),
            }
            tokio::select! {
                biased;
                () = ending.wait() => return None,
                () = tries.pause(&*self.runtime) => {}
            }
        }
    }

    /// Return how to open the closed store so that it can follow. A store
    /// that led asks the leader first, and does the step of
    /// `terms::next_step`.
    async fn returns(&self) -> Result<Opens, String> {
        let own = self.on_stores(|stores, n| stores.standing(n)).await?;
        self.port.closed(self.n, own.clone());
        let Some(own) = own.filter(led) else {
            return Ok(Opens::Kept);
        };
        let started = async {
            let stream = (self.dial)().await?;
            let hello = hello(self.name.clone(), &own);
            let runtime = Arc::clone(&self.runtime);
            let (_, _, welcome) = Reader::start(stream, hello, runtime).await?;
            Ok::<_, String>(welcome)
        };
        let mut ending = self.ending.clone();
        let welcome = tokio::select! {
            biased;
            () = ending.wait() => return Err("the server changes its role".to_owned()),
            welcome = started => welcome?,
        };
        if let Follows::Refused(refusal) = &welcome.follows {
            return Err(self.refused(refusal));
        }
        match next_step(&own, &welcome) {
            Step::Follow => Ok(Opens::Kept),
            Step::Copy => Ok(Opens::Copies),
            Step::Stop(reason) => Err(self.stopped(reason)),
            Step::Cut(after) => {
                tracing::warn!(
                    storage = self.name.as_str(),
                    peer = self.peer.as_str(),
                    last_tid = own.last.repr().as_str(),
                    cut_after = after.repr().as_str(),
                    "the store led before its peer: it becomes a standby, and the commits after \
                     cut_after go. No client saw them"
                );
                let cut = move |stores: &dyn Stores, n| stores.cut(n, after, &welcome.terms);
                self.on_stores(cut).await?;
                Ok(Opens::Kept)
            }
        }
    }

    /// Take a refusal of the leader. Return its text.
    fn refused(&self, refusal: &Refusal) -> String {
        // These servers can change their role.
        self.stores
            .shows(self.n, Shown::Waiting(refusal.text.clone()));
        reader::refused(refusal)
    }

    /// Tell that a store that led cannot follow, for `reason`.
    fn stopped(&self, reason: String) -> String {
        self.stores.shows(self.n, Shown::Stopped(reason.clone()));
        reason
    }

    fn apart(&self, reason: &str) {
        self.seat.reaches(Stage::Apart(reason.to_owned()));
    }

    /// Follow the leader until the store must open again. Return true when
    /// an empty store must take its place.
    async fn follow(
        &self,
        opened: &Opened,
        packs: &UnboundedSender<(Tid, bool)>,
        tries: &mut Tries,
    ) -> bool {
        let lag = opened.storage.lag();
        loop {
            let Err(lost) = self.stream(opened, lag, packs, tries).await;
            lag.ended();
            let (reason, opens) = match lost {
                Lost::Copy => {
                    tracing::warn!(
                        storage = self.name.as_str(),
                        peer = self.peer.as_str(),
                        "the store cannot go on after a pack of the leader or of its own: a new \
                         copy replaces the store"
                    );
                    return true;
                }
                Lost::Leader(reason) => (reason, false),
                Lost::Store(reason) => (reason, true),
            };
            self.apart(&reason);
            tries.failed(self, reason);
            tries.pause(&*self.runtime).await;
            if opens {
                return false;
            }
        }
    }

    /// Run `work` on the storage on a thread.
    async fn on_store<T: Send + 'static>(
        &self,
        opened: &Opened,
        work: impl FnOnce(&NamedStorage) -> T + Send + 'static,
    ) -> Result<T, Lost> {
        let (storage, share) = (Arc::clone(&opened.storage), Arc::clone(&opened.work));
        let work = move || {
            let done = work(&storage);
            drop(storage);
            drop(share);
            done
        };
        let done = self.pool.run(&*self.runtime, work).await;
        done.ok_or_else(|| Lost::Store("the work on the store panicked".to_owned()))
    }

    /// Open one stream and apply it until it ends.
    async fn stream(
        &self,
        opened: &Opened,
        lag: &Lag,
        packs: &UnboundedSender<(Tid, bool)>,
        tries: &mut Tries,
    ) -> Result<Infallible, Lost> {
        let stream = (self.dial)().await.map_err(Lost::Leader)?;
        let name = self.name.clone();
        let hello = move |storage: &NamedStorage| hello(name, &standing(storage.store()));
        let hello = self.on_store(opened, hello).await?;
        let started = Reader::start(stream, hello, Arc::clone(&self.runtime)).await;
        let (reader, confirms, welcome) = started.map_err(Lost::Leader)?;
        if let Follows::Refused(refusal) = &welcome.follows {
            return Err(Lost::Leader(reader::refused(refusal)));
        }
        let answer = welcome.clone();
        let step = move |storage: &NamedStorage| next_step(&standing(storage.store()), &answer);
        let copies = match self.on_store(opened, step).await? {
            Step::Follow => false,
            Step::Copy => true,
            Step::Stop(reason) => return Err(Lost::Leader(reason)),
            // Only a store that led cuts, and it is closed.
            Step::Cut(_) => {
                let reason = "the store of the server is no standby";
                return Err(Lost::Store(reason.to_owned()));
            }
        };
        let identity = welcome.identity.ok_or_else(|| {
            Lost::Leader("the leader does not give the identity of its store".to_owned())
        })?;
        let start = move |storage: &NamedStorage| {
            let store = storage.store();
            if copies && store.last_committed() != Tid::ZERO {
                return Ok(None);
            }
            let mut apply = store.follow(identity, &welcome.terms, welcome.watermark)?;
            if let Some(reads) = storage.reads() {
                reads.follows(storage, &mut apply)?;
            }
            Ok::<_, ZoeError>(Some(apply))
        };
        let Some(apply) = self.on_store(opened, start).await?? else {
            return Err(Lost::Copy);
        };
        tracing::info!(
            storage = self.name.as_str(),
            peer = self.peer.as_str(),
            copies,
            leader_tid = welcome.last.repr().as_str(),
            "the standby reads the stream of its leader"
        );
        lag.leader(welcome.last);
        self.seat.reaches(Stage::Reads);
        let (sender, queue) = mpsc::unbounded_channel();
        let mut read = pin!(read(reader, sender, lag, &self.seat, &*self.runtime));
        let mut applied = pin!(self.apply(opened, apply, queue, confirms, packs, tries));
        let reason = tokio::select! {
            biased;
            ended = &mut applied => {
                ended?;
                return Err(Lost::Leader("the stream ended".to_owned()));
            }
            reason = &mut read => reason,
        };
        // The parts that came before still go in.
        applied.await?;
        Err(Lost::Leader(reason))
    }

    /// Apply the parts of `queue` until it ends, and confirm them.
    async fn apply(
        &self,
        opened: &Opened,
        mut apply: Apply,
        mut queue: UnboundedReceiver<Queued>,
        mut confirms: Confirms,
        packs: &UnboundedSender<(Tid, bool)>,
        tries: &mut Tries,
    ) -> Result<(), Lost> {
        let mut whole = false;
        let mut asked = *self.seat.wants.borrow();
        loop {
            let first = tokio::select! {
                biased;
                first = queue.recv() => first,
                now = self.seat.wanted(asked), if whole => {
                    asked = now;
                    // The end of the connection shows in the read.
                    let _ = confirms.lead().await;
                    continue;
                }
            };
            let Some(first) = first else {
                break;
            };
            let mut parts = vec![first];
            while let Ok(next) = queue.try_recv() {
                parts.push(next);
            }
            let words =
                |queued: &mut Queued| matches!(queued.part, Part::Yours(_) | Part::Stays(_));
            let words: Vec<_> = parts.extract_if(.., words).collect();
            // The store syncs a blob file with its transaction only.
            let number = (parts.iter().rev())
                .find(|queued| !matches!(queued.part, Part::Blob { .. }))
                .map(|queued| queued.number);
            let work = move |storage: &NamedStorage| {
                let asked = take(storage, &mut apply, parts);
                (apply, asked)
            };
            let asked;
            (apply, asked) = self.on_store(opened, work).await?;
            for pack in asked? {
                // `run` holds the receiver.
                let _ = packs.send(pack);
            }
            // The store holds each transaction before the answer now.
            for queued in words {
                match queued.part {
                    Part::Yours(last) => self.seat.says(Ok(Word::Yours(last))),
                    Part::Stays(reason) => self.seat.says(Ok(Word::Stays(reason))),
                    _ => {}
                }
            }
            if !apply.is_live() {
                self.seat.reaches(Stage::Reads);
                continue;
            }
            self.seat.reaches(Stage::Live);
            if !std::mem::replace(&mut whole, true) {
                *tries = Tries::new();
                tracing::info!(
                    storage = self.name.as_str(),
                    peer = self.peer.as_str(),
                    "the standby holds the store of its leader, and follows its commits"
                );
            }
            if let Some(reads) = opened.storage.reads() {
                reads.opens_when_published(&opened.storage);
            }
            if let Some(number) = number {
                // The end of the connection shows in the read.
                let _ = confirms.confirm(number).await;
            }
        }
        Ok(())
    }

    /// Run the packs that `asked` gives, one after the other.
    async fn pack(&self, opened: &Opened, mut asked: UnboundedReceiver<(Tid, bool)>) -> Infallible {
        let mut done = None;
        while let Some(next) = asked.recv().await {
            // Each new stream asks again for a pack that did not end.
            if done == Some(next) {
                continue;
            }
            let storage = &opened.storage;
            // The store holds each commit that came before the pack.
            let shown = next.0.min(storage.store().last_committed());
            // The storage holds the sender, so the wait cannot fail.
            let _ = storage.hub().watch().wait_for(|&last| last >= shown).await;
            loop {
                let closing = opened.closing.clone();
                let work = move |storage: &NamedStorage| pack(storage, next, &closing);
                let failed = match self.on_store(opened, work).await {
                    Ok(Ok(true)) => break,
                    Ok(Ok(false)) => None,
                    Ok(Err(error)) => Some(error.to_string()),
                    Err(_) => Some("the pack panicked".to_owned()),
                };
                if let Some(error) = failed {
                    tracing::error!(
                        storage = self.name.as_str(),
                        tid = next.0.repr().as_str(),
                        "the pack of the standby failed, and runs again: {error}"
                    );
                }
                self.runtime.sleep(PACK_PAUSE).await;
            }
            done = Some(next);
        }
        std::future::pending().await
    }

    /// Run a round of the sweep on the store each `SWEEP_INTERVAL`.
    async fn sweep(&self, opened: &Opened) -> Infallible {
        let walked = Arc::new(AtomicU64::new(0));
        loop {
            self.runtime.sleep(SWEEP_INTERVAL).await;
            let (walked, closing) = (Arc::clone(&walked), opened.closing.clone());
            let round = move |storage: &NamedStorage| storage.sweep(&walked, &closing);
            // A round that panics ends only its thread.
            let _ = self.on_store(opened, round).await;
        }
    }
}

/// Tell if a server led the store `own`, or can have led it. Such a store
/// can hold commits that no client saw and that no other server has.
pub(super) fn led(own: &Standing) -> bool {
    own.standby.is_none() && (own.last != Tid::ZERO || !own.terms.is_empty())
}

/// Return the `hello` of the standby `store` of the storage `name`.
pub(super) fn hello(name: String, store: &Standing) -> Hello {
    Hello {
        version: VERSION,
        format: String::from_utf8_lossy(FORMAT_NAME).into_owned(),
        storage: name,
        // An empty store takes the identity of its leader.
        identity: (store.last != Tid::ZERO).then_some(store.identity),
        term: last_term(&store.terms),
        last: store.last,
        standby: true,
        asks: false,
    }
}

/// Read the parts of the stream into `queue` until the stream ends. Return
/// why it ended.
async fn read(
    mut reader: Reader,
    queue: UnboundedSender<Queued>,
    lag: &Lag,
    seat: &Seat,
    runtime: &dyn Runtime,
) -> String {
    let room = Arc::new(Semaphore::new(QUEUE));
    loop {
        let part = match reader.next().await {
            Ok(part) => part,
            Err(reason) => return reason,
        };
        lag.heard();
        seat.heard(runtime.now());
        if let Part::Beat(last) = part {
            lag.leader(last);
        }
        let (transactions, bytes) = weight(&part);
        let permits = u32::try_from(bytes.clamp(1, QUEUE)).unwrap_or(u32::MAX);
        let room = Arc::clone(&room).acquire_many_owned(permits).await;
        let room = room.expect("the queue of a standby never closes");
        lag.waits(transactions, bytes as u64);
        let queued = Queued {
            part,
            number: reader.number(),
            room,
        };
        if queue.send(queued).is_err() {
            return "the apply ended".to_owned();
        }
    }
}

/// Return the number of transactions and about the number of bytes of
/// `part`.
fn weight(part: &Part) -> (u64, usize) {
    match part {
        Part::Blob { bytes, .. } => (0, bytes.len()),
        Part::Streamed(part) => (u64::from(matches!(part, Streamed::Commit(_))), part.size()),
        Part::Beat(_) | Part::Yours(_) | Part::Stays(_) => (0, 0),
    }
}

/// Apply `parts` to the store of `storage`, and tell its indexes. Return the
/// packs to run.
fn take(storage: &NamedStorage, apply: &mut Apply, parts: Vec<Queued>) -> Result<Packs, ZoeError> {
    let store = storage.store();
    let follows = apply.is_live();
    let reads = storage.reads();
    if let Some(reads) = reads {
        // The commits that the leader published leave the log first.
        let beats = parts.iter().filter_map(|queued| match queued.part {
            Part::Beat(last) => Some(last),
            _ => None,
        });
        if let Some(beat) = beats.max() {
            reads.heard(storage, beat);
        }
    }
    let mut commits = Vec::new();
    let (mut packs, mut ready) = (Packs::new(), Vec::new());
    let (mut blobs, mut vectors) = (BTreeSet::new(), Vec::new());
    // The parts keep their room until the store holds them.
    let mut rooms = Vec::with_capacity(parts.len());
    let (mut transactions, mut bytes) = (0, 0);
    for Queued { part, room, .. } in parts {
        rooms.push(room);
        let weight = weight(&part);
        transactions += weight.0;
        bytes += weight.1 as u64;
        match part {
            Part::Blob {
                oid,
                tid,
                offset,
                bytes,
            } => {
                // The same blob again belongs to a later part.
                if offset == 0 && !blobs.insert((oid, tid)) {
                    packs.extend(store.apply(apply, std::mem::take(&mut ready))?);
                }
                store.apply_blob(apply, oid, tid, offset, &bytes)?;
            }
            Part::Streamed(part) => {
                if let Streamed::Rows(rows) = &part
                    && follows
                {
                    vectors.extend(rows.items.iter().filter_map(written));
                }
                if let Streamed::Commit(commit) = &part
                    && reads.is_some()
                {
                    commits.push((commit.tid, oids(commit)));
                }
                ready.push(part);
            }
            Part::Beat(_) | Part::Yours(_) | Part::Stays(_) => {}
        }
    }
    packs.extend(store.apply(apply, ready)?);
    storage.lag().applied(transactions, bytes);
    if apply.is_live() {
        let vectors = puts(store, vectors)?;
        match reads {
            Some(reads) => reads.applied(storage, commits, vectors),
            None => storage.applied(vectors),
        }
    }
    Ok(packs)
}

/// Return the oids that `commit` wrote.
fn oids(commit: &Commit) -> Vec<Oid> {
    let items = commit.items.iter();
    let written = items.filter_map(|item| match item {
        Item::Record { oid, .. } => Some(*oid),
        _ => None,
    });
    written.collect()
}

/// Return the vectors that `item` writes, for the index, with no provider
/// yet.
fn written(item: &Item) -> Option<Put> {
    match item {
        Item::Vectors {
            catalog,
            index,
            rid,
            tid,
            model,
            ..
        } => Some(Put {
            catalog: catalog.0,
            index: index.clone(),
            rid: *rid,
            tid: tid.0,
            model: model.clone(),
            provider: 0,
        }),
        _ => None,
    }
}

/// Give each of `vectors` its provider, as the consumers of `store` name
/// it. Leave out those without exactly one provider: their index loads
/// again when one remains.
fn puts(store: &Store, vectors: Vec<Put>) -> Result<Vec<Put>, ZoeError> {
    if vectors.is_empty() {
        return Ok(vectors);
    }
    let consumers = store.outbox_consumers()?;
    let provided = vectors.into_iter().filter_map(|put| {
        let provider = follower::provider(&consumers, put.catalog, &put.model)?;
        Some(Put { provider, ..put })
    });
    Ok(provided.collect())
}

/// Pack the store of `storage` at `tid`, and collect garbage when `garbage`
/// says so. Return false when an index held the pack back.
fn pack(
    storage: &NamedStorage,
    (tid, garbage): (Tid, bool),
    closing: &Stopping,
) -> Result<bool, ZoeError> {
    let store = storage.store();
    let report = match store.pack_as(tid, garbage, || closing.is_set()) {
        Ok(report) => report,
        // The next stream asks for the pack again. A store that takes the lead
        // does not end it, and keeps its watermark. Its old leader then takes
        // a new copy when it packed more (`terms::next_step`).
        Err(ZoeError::Closed) if closing.is_set() => return Ok(true),
        Err(error) => return Err(error),
    };
    let reached = store.pack_watermark()? >= tid;
    if reached {
        storage.lag().packed(tid);
        tracing::info!(
            storage = storage.name(),
            tid = tid.repr().as_str(),
            records = report.records,
            "the standby packed its store after its leader"
        );
    }
    Ok(reached)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::path::Path;
    use std::time::Instant;

    use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
    use zoe_core::testing::{commit, commit_root};
    use zoe_core::{Flavour, Options, Standby as State};
    use zoe_vectors::index::IndexCounts;
    use zoe_vectors::{Embedder, Settings, policy};

    use super::super::reads::testing::NoPort;
    use super::*;
    use crate::protocol::sending::Sending;
    use crate::protocol::testing::{Clock, Fresh, fresh_dir};
    use crate::protocol::{Queues, message};

    const INDEX: &str = "SearchableText";

    /// Return the storage of the store in `dir`. With `embedder`, it embeds
    /// the texts, as a leader does.
    fn storage(dir: &Path, embedder: Option<&Arc<Embedder>>) -> NamedStorage {
        let options = Options {
            open_standby: embedder.is_none(),
            ..Options::default()
        };
        let store = Arc::new(Store::open_with(dir, options).unwrap());
        let config = zoe_catalog::Config {
            follower: embedder.map(|embedder| follower::Config {
                models: vec![follower::Model::of(embedder)],
                ..follower::Config::default()
            }),
            ..zoe_catalog::Config::default()
        };
        NamedStorage::new("1", dir, store, Queues::DEFAULT).catalog(config)
    }

    /// The count of the one vector index of `storage`.
    fn index(storage: &NamedStorage) -> Option<IndexCounts> {
        let hub = storage.exported().hub;
        hub.follower()?.vectors()?.counts().pop()
    }

    /// Commit a text of `rid` to `store`.
    fn commit_text(store: &Store, catalog: u64, rid: i32) {
        let text = TextOp::Set {
            index: INDEX,
            rid,
            language: "en",
            text: "a text of an entry",
        };
        testing::commit_text(store, catalog, &[text], None, false).unwrap();
    }

    /// The stream of a leader into a standby, with no network.
    struct Link {
        leader: NamedStorage,
        stream: zoe_core::Stream,
        standby: NamedStorage,
        apply: Apply,
    }

    impl Link {
        /// Apply the parts that wait, each as the task of a standby does.
        fn feed(&mut self) {
            let room = Arc::new(Semaphore::new(1));
            loop {
                let live = self.stream.is_live();
                let store = self.leader.store();
                let parts = store.stream_next(&mut self.stream, 1 << 20).unwrap();
                let parts = parts.expect("no pack runs");
                if live && parts.is_empty() {
                    return;
                }
                for part in parts {
                    let queued = Queued {
                        part: Part::Streamed(part),
                        number: 0,
                        room: Arc::clone(&room).try_acquire_owned().unwrap(),
                    };
                    take(&self.standby, &mut self.apply, vec![queued]).unwrap();
                }
            }
        }

        /// Feed the standby until its vector index passes `test`.
        fn until(&mut self, what: &str, test: impl Fn(&IndexCounts) -> bool) {
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                self.feed();
                let count = index(&self.standby);
                if count.as_ref().is_some_and(&test) {
                    return;
                }
                assert!(Instant::now() < deadline, "{what}: {count:?}");
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    /// The vectors of a text come after its transaction. The vector index of
    /// the standby then waits for them, and takes them as they come.
    #[test]
    fn the_vector_index_takes_the_vectors_that_come_after_their_text() {
        let dir = fresh_dir("standby-vectors");
        let mut settings = Settings::default();
        settings.set("embed-provider", "stub").unwrap();
        settings.set("embed-dimension", "8").unwrap();
        let embedder = Arc::new(settings.open().unwrap().unwrap());
        let leader = storage(&dir.join("leader"), Some(&embedder));
        let store = leader.store();
        let mut model = CatalogModel::new(10, &[("portal_type", IndexKind::Field)], &["getId"]);
        testing::commit(store, &model.records(), &[model.key()], &[]).unwrap();
        let catalog = model.oid();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        let policy = br#"{"models": ["stub-8"], "size": 60, "overlap": 10}"#;
        let key = catalog.to_be_bytes();
        txn.kv_set(Flavour::Durable, policy::NAMESPACE, &key, policy, None)
            .unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        commit_text(store, catalog, 1);
        leader.applied(Vec::new());

        let standby = storage(&dir.join("standby"), None);
        let apply = standby.store().follow(store.identity(), &[], Tid::ZERO);
        let mut stream = store.stream(Tid::ZERO, Arc::new(|| {})).unwrap();
        stream.announce();
        let mut link = Link {
            apply: apply.unwrap(),
            leader,
            stream,
            standby,
        };
        link.until("the first text", |index| {
            index.rids == 1 && index.pending == 0
        });
        // The leader embeds the text after its hub publishes it.
        commit_text(link.leader.store(), catalog, 2);
        link.until("a text without vectors", |index| index.pending == 1);
        link.leader.applied(Vec::new());
        link.until("the vectors", |index| index.rids == 2 && index.pending == 0);
        stop_catalogs(&[Arc::new(link.leader), Arc::new(link.standby)]);
    }

    /// The object of the commits of the tests of the reads.
    const OBJECT: Oid = Oid(1);

    /// The stream of a leader into a standby with a read port, with no
    /// network.
    struct Reading {
        leader: Arc<Store>,
        stream: zoe_core::Stream,
        standby: Arc<NamedStorage>,
        apply: Apply,
        gate: NoPort,
        /// The stores close before their directory goes.
        _dir: Fresh,
    }

    impl Reading {
        fn new(name: &str) -> Self {
            let dir = fresh_dir(name);
            let leader = Store::open_with(dir.join("leader"), Options::default());
            let leader = Arc::new(leader.unwrap());
            commit(&leader, OBJECT, Tid::ZERO, b"0");
            let gate = NoPort::default();
            let standby = storage(&dir.join("standby"), None);
            let standby = Arc::new(standby.reads_at(Some(Box::new(gate.clone()))));
            let (stream, apply) = Self::connect(&leader, &standby);
            Self {
                leader,
                stream,
                standby,
                apply,
                gate,
                _dir: dir,
            }
        }

        /// Start a stream from the last tid of the standby.
        fn connect(leader: &Store, standby: &NamedStorage) -> (zoe_core::Stream, Apply) {
            let store = standby.store();
            let last = store.last_committed();
            let mut stream = leader.stream(last, Arc::new(|| {})).unwrap();
            stream.announce();
            let mut apply = store.follow(leader.identity(), &[], Tid::ZERO).unwrap();
            let reads = standby.reads().unwrap();
            reads.follows(standby, &mut apply).unwrap();
            (stream, apply)
        }

        fn commit(&self) -> Tid {
            let last = self.leader.last_transaction();
            commit(&self.leader, OBJECT, last, b"next")
        }

        /// Apply `part`, as the task of a standby does.
        fn take(&mut self, part: Part) {
            let room = Arc::new(Semaphore::new(1));
            let queued = Queued {
                part,
                number: 0,
                room: room.try_acquire_owned().unwrap(),
            };
            take(&self.standby, &mut self.apply, vec![queued]).unwrap();
            if self.apply.is_live() {
                let reads = self.standby.reads().unwrap();
                reads.opens_when_published(&self.standby);
            }
        }

        /// Apply the parts that wait at the leader.
        fn feed(&mut self) {
            loop {
                let live = self.stream.is_live();
                let parts = self.leader.stream_next(&mut self.stream, 1 << 20);
                let parts = parts.unwrap().expect("no pack runs");
                if live && parts.is_empty() {
                    return;
                }
                for part in parts {
                    self.take(Part::Streamed(part));
                }
            }
        }

        /// Return the last tid of the store and of the hub for a client.
        fn shown(&self) -> (Tid, Tid) {
            let store = self.standby.store();
            (store.last_transaction(), self.standby.hub().published())
        }

        fn is_open(&self) -> bool {
            self.gate.0.lock().unwrap().open
        }

        fn closes(&self) -> usize {
            self.gate.0.lock().unwrap().closes
        }
    }

    #[test]
    fn a_client_of_a_standby_gets_a_commit_after_the_beat_of_its_leader() {
        let mut reading = Reading::new("standby-reads");
        reading.feed();
        let first = reading.leader.last_transaction();
        // The leader did not say yet that it published the commit.
        assert!(!reading.is_open());
        reading.take(Part::Beat(first));
        assert!(reading.is_open());

        let (sending, mut frames, _closing) = Sending::new(10, 10);
        assert_eq!(reading.standby.hub().subscribe(sending).1, first);
        let closes = reading.closes();
        let second = reading.commit();
        reading.feed();
        assert_eq!(reading.standby.store().last_committed(), second);
        assert_eq!(reading.shown(), (first, first));
        assert!(frames.try_recv().is_none());

        reading.take(Part::Beat(second));
        assert_eq!(reading.shown(), (second, second));
        let frame = frames.try_recv().expect("an invalidation");
        let invalidation = message::invalidation(second, vec![OBJECT]);
        assert_eq!(frame.to_vec(), invalidation);
        assert!(reading.is_open());
        assert_eq!(reading.closes(), closes);
    }

    #[test]
    fn a_catch_up_closes_the_read_port_until_the_next_beat() {
        let mut reading = Reading::new("standby-reads-again");
        reading.feed();
        reading.take(Part::Beat(reading.leader.last_transaction()));
        let (sending, _frames, closing) = Sending::new(10, 10);
        reading.standby.hub().subscribe(sending);

        // The commit comes with the next stream.
        let second = reading.commit();
        let closes = reading.closes();
        (reading.stream, reading.apply) = Reading::connect(&reading.leader, &reading.standby);
        assert!(reading.is_open());
        reading.feed();
        assert!(!reading.is_open());
        assert_eq!(reading.closes(), closes + 1);
        assert!(closing.is_closed());
        reading.take(Part::Beat(second));
        assert!(reading.is_open());

        // No client comes to a store that closes.
        let reads = reading.standby.reads().unwrap();
        reads.closes();
        reads.opens(&reading.standby);
        assert!(!reading.is_open());
    }

    #[test]
    fn a_promotion_gives_a_client_each_commit_that_waited() {
        let mut reading = Reading::new("standby-reads-promotion");
        reading.feed();
        reading.take(Part::Beat(reading.leader.last_transaction()));
        let (sending, mut frames, closing) = Sending::new(10, 10);
        reading.standby.hub().subscribe(sending);
        let tids = [reading.commit(), reading.commit()];
        reading.feed();
        assert!(frames.try_recv().is_none());

        let closes = reading.closes();
        reading.standby.store().promote_alone(1).unwrap();
        let runtime = Arc::new(Clock::new());
        reading.standby.leads(runtime, Arc::default());
        for tid in tids {
            let frame = frames.try_recv().expect("an invalidation");
            assert_eq!(frame.to_vec(), message::invalidation(tid, vec![OBJECT]));
        }
        assert_eq!(reading.shown(), (tids[1], tids[1]));
        assert!(!closing.is_closed());
        assert_eq!(reading.closes(), closes);
    }

    /// A server that takes the lead waits for the thread of the pack. The
    /// stop comes in the mark: no step ran, and the store is as before.
    #[test]
    fn a_pack_of_a_standby_that_closes_ends_in_its_mark() {
        let dir = fresh_dir("standby-mark");
        let storage = storage(&dir.join("standby"), None);
        let store = storage.store();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        // The mark reads the key of each object, and looks at the stop after
        // each 1,024 of them.
        let garbage = 1..=5_000;
        for oid in garbage.clone() {
            txn.store(Oid(oid), Tid::ZERO, b"garbage").unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
        let last = commit_root(store);
        let held = || {
            let left = garbage.clone().filter(|&oid| store.load(Oid(oid)).is_ok());
            left.count()
        };

        let (close, closing) = Stopping::new();
        close.send_replace(true);
        assert!(pack(&storage, (last, true), &closing).unwrap());
        assert_eq!(store.pack_watermark().unwrap(), Tid::ZERO);
        assert_eq!(store.open_pack(), None);
        assert_eq!(held(), 5_000);
        // The next pack does the work.
        let (_close, closing) = Stopping::new();
        assert!(pack(&storage, (last, true), &closing).unwrap());
        assert_eq!(store.pack_watermark().unwrap(), last);
        assert_eq!(held(), 0);
    }

    /// A server without a store that the task can open again.
    struct NoStores;

    impl Stores for NoStores {
        fn standing(&self, _: usize) -> Result<Option<Standing>, String> {
            Ok(None)
        }

        fn cut(&self, _: usize, _: Tid, _: &[Term]) -> Result<(), String> {
            Err("no cut".to_owned())
        }

        fn open(&self, _: usize, _: Opens) -> Result<Opened, String> {
            Err("no open".to_owned())
        }

        fn shows(&self, _: usize, _: Shown) {}
    }

    /// The task sweeps the store while it has no leader. Its end gives the
    /// store back.
    #[tokio::test]
    async fn a_standby_sweeps_its_store_until_the_stop() {
        let dir = fresh_dir("standby-sweep");
        let storage = storage(&dir.join("standby"), None);
        let store = storage.store();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        let life = Some(Duration::from_millis(1));
        txn.kv_set(Flavour::Ephemeral, "sessions", b"a", b"1", life)
            .unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        store
            .set_standby(State::Complete, store.identity(), &[])
            .unwrap();
        let keys = |store: &Store| store.verify_kv().unwrap().ephemeral_keys;
        assert_eq!(keys(store), 1);

        let store = Arc::downgrade(store);
        let clock = Clock::new();
        let (stop, ending) = Stopping::new();
        let standby = Standby {
            name: "1".to_owned(),
            n: 0,
            peer: "no peer".to_owned(),
            dial: Arc::new(|| Box::pin(std::future::pending())),
            stores: Arc::new(NoStores),
            port: Port::new(["1".to_owned()]),
            seat: Seat::new(),
            runtime: Arc::new(clock.clone()),
            pool: Pool::new(NonZeroUsize::new(Standby::THREADS).unwrap()),
            ending,
        };
        let task = tokio::spawn(standby.run(Some(Opened::new(storage, None))));
        let swept = async {
            while store.upgrade().is_none_or(|store| keys(&store) > 0) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        clock.pass(SWEEP_INTERVAL, swept).await;
        stop.send(true).unwrap();
        let opened = clock.pass(HELD_PAUSE, task).await.unwrap();
        // The task gives its store back.
        let opened = opened.expect("the store was open");
        assert_eq!(Arc::strong_count(opened.storage()), 1);
        opened.close(&clock);
        assert!(store.upgrade().is_none(), "the store is still open");
    }
}
