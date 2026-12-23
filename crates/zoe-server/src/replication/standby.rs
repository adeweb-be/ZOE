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
//! last message that its store holds. It confirms nothing before the end of
//! the state: its store does not hold each write before. The parts that
//! came before a lost connection still go in.
//!
//! **After an apply**, the hub of the storage publishes the last tid, as
//! after a commit. So the catalog mirrors, the text indexes and the vector
//! indexes follow. They keep their files beside the store. The standby
//! embeds no text: the vectors come from the leader.
//!
//! **The packs.** The store packs after its leader, at the same tid and with
//! the same choice of garbage, on a thread of its own. An index that did not
//! read a delta yet holds the pack back, so the pack runs again until the
//! store reached the tid.
//!
//! **The sweep.** The rounds of the sweep of a server run on the store too
//! (`protocol::sweep`), on a thread of their own. They remove the expired
//! keys, the messages that the consumers of the leader passed, and the
//! retention windows that are due. A round ends before its store closes.
//!
//! **A new copy.** The leader answers `copy` when a pack removed what the
//! standby misses. Then the task closes the store and puts an empty standby
//! in its place (`Store::renew_standby`). This happens only after that
//! answer, and only to a store that has the row `standby`. After an apply
//! that failed, the task opens the store again.
//!
//! No core call runs on a thread of the runtime. The code reaches its
//! tasks, its threads and the time only through `Runtime`, and its network
//! through a `Dial`. So the simulator can run it.

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use zoe_client::TlsOptions;
use zoe_client::runtime::Stream;
use zoe_core::{Apply, FORMAT_NAME, Item, Packs, SWEEP_INTERVAL, Store, Streamed, Tid, ZoeError};
use zoe_vectors::follower::{self, Put};

use super::lag::Lag;
use super::message::{Follows, Hello, VERSION};
use super::reader::{self, Confirms, Part, Reader};
use crate::protocol::metrics::Exported;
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

/// Opens the store of the storage again. With `true`, puts an empty standby
/// in its place first.
pub(crate) type Open = Arc<dyn Fn(bool) -> Result<Opened, String> + Send + Sync>;

/// Return the dial of production. Each try resolves the host of `address`
/// again, and tries each address that it has. It also reads the files of
/// `tls` again.
pub(crate) fn dial(address: String, tls: Option<TlsOptions>) -> Dial {
    Arc::new(move || {
        let (address, tls) = (address.clone(), tls.clone());
        Box::pin(async move {
            let resolve = move || reader::endpoints(&address, tls.as_ref());
            let endpoints = tokio::task::spawn_blocking(resolve).await;
            let endpoints = endpoints.map_err(|error| error.to_string())??;
            reader::connect(&endpoints).await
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
    /// then ends after its step.
    closing: Stopping,
}

impl Opened {
    pub(crate) fn new(storage: NamedStorage, scrubber: Option<Scrubber>) -> Self {
        let (close, closing) = Stopping::new();
        Self {
            storage: Arc::new(storage),
            scrubber,
            close,
            closing,
        }
    }

    /// What the admin port reads for the metrics of the storage.
    pub(crate) fn exported(&self) -> Exported {
        self.storage.exported()
    }

    /// Stop what runs beside the store, wait until nothing holds the store,
    /// and close it.
    pub(crate) fn close(self, runtime: &dyn Runtime) {
        self.close.send_replace(true);
        self.storage.store().pack_waker().wake();
        if let Some(scrubber) = &self.scrubber {
            scrubber.signal();
        }
        stop_catalogs(std::slice::from_ref(&self.storage));
        let storage = sole(self.storage, runtime);
        drop(sole(storage.into_store(), runtime));
    }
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
    /// The address of the peer, for the log.
    pub(crate) peer: String,
    pub(crate) dial: Dial,
    pub(crate) open: Open,
    pub(crate) runtime: Arc<dyn Runtime>,
    /// `THREADS` threads for each storage.
    pub(crate) pool: Pool,
    pub(crate) stopping: Stopping,
}

impl Standby {
    /// The threads of one storage: the apply, the pack, the sweep, and the
    /// close and the next open of the store.
    pub(crate) const THREADS: usize = 4;

    /// Follow the leader with the store of `opened` until the server stops.
    /// Then close the store.
    pub(crate) async fn run(self, mut opened: Opened) {
        let mut tries = Tries::new();
        let mut stopping = self.stopping.clone();
        loop {
            let (packs, asked) = mpsc::unbounded_channel();
            let renews = tokio::select! {
                biased;
                () = stopping.wait() => None,
                renews = self.follow(&opened.storage, &packs, &mut tries) => Some(renews),
                never = self.pack(&opened, asked) => match never {},
                never = self.sweep(&opened) => match never {},
            };
            let runtime = Arc::clone(&self.runtime);
            let close = move || opened.close(&*runtime);
            self.pool.run(&*self.runtime, close).await;
            let Some(renews) = renews else {
                return;
            };
            opened = loop {
                let open = Arc::clone(&self.open);
                let next = self.pool.run(&*self.runtime, move || open(renews)).await;
                match next.unwrap_or_else(|| Err("the open of the store panicked".to_owned())) {
                    Ok(next) => break next,
                    Err(error) => tries.failed(&self, error),
                }
                tokio::select! {
                    biased;
                    () = stopping.wait() => return,
                    () = tries.pause(&*self.runtime) => {}
                }
            };
        }
    }

    /// Follow the leader until the store must open again. Return true when
    /// an empty store must take its place.
    async fn follow(
        &self,
        storage: &Arc<NamedStorage>,
        packs: &UnboundedSender<(Tid, bool)>,
        tries: &mut Tries,
    ) -> bool {
        let lag = storage.lag();
        loop {
            let Err(lost) = self.stream(storage, lag, packs, tries).await;
            lag.ended();
            let (reason, opens) = match lost {
                Lost::Copy => {
                    tracing::warn!(
                        storage = self.name.as_str(),
                        peer = self.peer.as_str(),
                        "the leader packed what the standby misses: a new copy replaces the store"
                    );
                    return true;
                }
                Lost::Leader(reason) => (reason, false),
                Lost::Store(reason) => (reason, true),
            };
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
        storage: &Arc<NamedStorage>,
        work: impl FnOnce(&NamedStorage) -> T + Send + 'static,
    ) -> Result<T, Lost> {
        let storage = Arc::clone(storage);
        let done = self.pool.run(&*self.runtime, move || work(&storage)).await;
        done.ok_or_else(|| Lost::Store("the work on the store panicked".to_owned()))
    }

    /// Open one stream and apply it until it ends.
    async fn stream(
        &self,
        storage: &Arc<NamedStorage>,
        lag: &Lag,
        packs: &UnboundedSender<(Tid, bool)>,
        tries: &mut Tries,
    ) -> Result<Infallible, Lost> {
        let stream = (self.dial)().await.map_err(Lost::Leader)?;
        let name = self.name.clone();
        let hello = move |storage: &NamedStorage| hello(name, storage.store());
        let hello = self.on_store(storage, hello).await?;
        let started = Reader::start(stream, hello, Arc::clone(&self.runtime)).await;
        let (reader, confirms, welcome) = started.map_err(Lost::Leader)?;
        let copies = match welcome.follows {
            Follows::Follow => false,
            Follows::Copy => true,
            Follows::Cut(_) | Follows::Refused(_) => {
                let reason = "the leader gives no stream that this build follows";
                return Err(Lost::Leader(reason.to_owned()));
            }
        };
        let identity = welcome.identity.ok_or_else(|| {
            Lost::Leader("the leader does not give the identity of its store".to_owned())
        })?;
        let start = move |storage: &NamedStorage| {
            let store = storage.store();
            if copies && store.last_transaction() != Tid::ZERO {
                store.may_follow(identity, &welcome.terms)?;
                return Ok(None);
            }
            let apply = store.follow(identity, &welcome.terms, welcome.watermark)?;
            Ok::<_, ZoeError>(Some(apply))
        };
        let Some(apply) = self.on_store(storage, start).await?? else {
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
        let (sender, queue) = mpsc::unbounded_channel();
        let mut read = pin!(read(reader, sender, lag));
        let mut applied = pin!(self.apply(storage, apply, queue, confirms, packs, tries));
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
        storage: &Arc<NamedStorage>,
        mut apply: Apply,
        mut queue: UnboundedReceiver<Queued>,
        mut confirms: Confirms,
        packs: &UnboundedSender<(Tid, bool)>,
        tries: &mut Tries,
    ) -> Result<(), Lost> {
        let mut whole = false;
        while let Some(first) = queue.recv().await {
            let mut parts = vec![first];
            while let Ok(next) = queue.try_recv() {
                parts.push(next);
            }
            // The store syncs a blob file with its transaction only.
            let last = parts.iter().rev();
            let number = last
                .clone()
                .find(|queued| matches!(queued.part, Part::Streamed(_)))
                .map(|queued| queued.number);
            let work = move |storage: &NamedStorage| {
                let asked = take(storage, &mut apply, parts);
                (apply, asked)
            };
            let asked;
            (apply, asked) = self.on_store(storage, work).await?;
            for pack in asked? {
                // `run` holds the receiver.
                let _ = packs.send(pack);
            }
            if !apply.is_live() {
                continue;
            }
            if !std::mem::replace(&mut whole, true) {
                *tries = Tries::new();
                tracing::info!(
                    storage = self.name.as_str(),
                    peer = self.peer.as_str(),
                    "the standby holds the store of its leader, and follows its commits"
                );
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
            loop {
                let closing = opened.closing.clone();
                let work = move |storage: &NamedStorage| pack(storage, next, &closing);
                let failed = match self.on_store(&opened.storage, work).await {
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
            let _ = self.on_store(&opened.storage, round).await;
        }
    }
}

/// Return the `hello` of the standby `store` of the storage `name`.
fn hello(name: String, store: &Store) -> Hello {
    let last = store.last_transaction();
    Hello {
        version: VERSION,
        format: String::from_utf8_lossy(FORMAT_NAME).into_owned(),
        storage: name,
        // An empty store takes the identity of its leader.
        identity: (last != Tid::ZERO).then(|| store.identity()),
        term: store.terms().last().map_or(0, |term| term.term),
        last,
        standby: true,
    }
}

/// Read the parts of the stream into `queue` until the stream ends. Return
/// why it ended.
async fn read(mut reader: Reader, queue: UnboundedSender<Queued>, lag: &Lag) -> String {
    let room = Arc::new(Semaphore::new(QUEUE));
    loop {
        let part = match reader.next().await {
            Ok(part) => part,
            Err(reason) => return reason,
        };
        lag.heard();
        if let Part::Beat(last) = part {
            lag.leader(last);
            continue;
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
        Part::Beat(_) => (0, 0),
    }
}

/// Apply `parts` to the store of `storage`, and tell its indexes. Return the
/// packs to run.
fn take(storage: &NamedStorage, apply: &mut Apply, parts: Vec<Queued>) -> Result<Packs, ZoeError> {
    let store = storage.store();
    let follows = apply.is_live();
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
                ready.push(part);
            }
            Part::Beat(_) => {}
        }
    }
    packs.extend(store.apply(apply, ready)?);
    storage.lag().applied(transactions, bytes);
    if apply.is_live() {
        storage.applied(puts(store, vectors)?);
    }
    Ok(packs)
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
        // The next open runs it again.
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
    use zoe_core::{Flavour, Options, Standby as State};
    use zoe_vectors::index::IndexCounts;
    use zoe_vectors::{Embedder, Settings, policy};

    use super::*;
    use crate::protocol::Queues;
    use crate::protocol::testing::{Clock, fresh_dir};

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

    /// The task sweeps the store while it has no leader. Its stop closes the
    /// store.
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
        let (stop, stopping) = Stopping::new();
        let standby = Standby {
            name: "1".to_owned(),
            peer: "no peer".to_owned(),
            dial: Arc::new(|| Box::pin(std::future::pending())),
            open: Arc::new(|_| Err("no open".to_owned())),
            runtime: Arc::new(clock.clone()),
            pool: Pool::new(NonZeroUsize::new(Standby::THREADS).unwrap()),
            stopping,
        };
        let task = tokio::spawn(standby.run(Opened::new(storage, None)));
        let swept = async {
            while store.upgrade().is_none_or(|store| keys(&store) > 0) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        clock.pass(SWEEP_INTERVAL, swept).await;
        stop.send(true).unwrap();
        clock.pass(HELD_PAUSE, task).await.unwrap();
        assert!(store.upgrade().is_none(), "the store is still open");
    }
}
