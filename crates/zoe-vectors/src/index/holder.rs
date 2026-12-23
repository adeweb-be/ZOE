//! The index holder of a store (ADR 0073, sections 2 to 4): the vector
//! indexes of its catalogs, their thread, and the search as of a tid.
//!
//! The holder runs in the process that holds the lock of the store, in a
//! thread of its own (`zoe-vectors`). Only that thread changes an index.
//! The thread reads the policies of `zoe.vectors` at its start and after
//! each commit that writes the namespace. It keeps one index of `builtin`
//! for each catalog with a valid policy, each text index of the policy and
//! each model, and loads them in the order of the models. A load reads the
//! file of the index, or the vectors of the store (`Store::vectors_as_of`)
//! when the file does not serve. Then the index has a tid, and its exact
//! search answers. A graph builds in the background and swaps in at one
//! step.
//!
//! **The steps.** The store hands each commit to the thread after its
//! publication (`committed`). At most every 500 ms, the thread steps each
//! index from its tid I to the last published tid L: it sets L as the
//! target, reads the live text at L of each rid with a delta after I and
//! its vectors, upserts or deletes it, then advances the index to L. A
//! step reads at most the deltas of 10,000 rids; the next step goes on.
//! The pending keys are the rids whose live text at I has no vectors and
//! is cut into passages by the policy. A rid whose vectors came too late
//! for the load is one too, until the index holds them.
//!
//! **The hand-over.** The follower of the vectors hands each put to the
//! holder (`handed`), after its write. After each step, the thread takes
//! the queue, reads the policies again, and drains the puts: a put of the
//! live delta of a pending key upserts its vectors. While the fingerprint
//! of an index is not that of its policy and its provider, each put of a
//! live delta upserts. The index takes that fingerprint after a drain, once
//! the consumer of the follower for the policy has its row. The thread
//! reads the consumers before the drain, so the index then holds each put
//! of the pass that ended. A load, and an index that steps again after a
//! stop, read the vectors of the pending keys from the store.
//!
//! **The fingerprint.** The fingerprint of an index is a hash of that of
//! its policy and that of the provider of its vectors
//! (`policy::index_fingerprint`). The file of `builtin` and a backend
//! outside the process keep it. An open that finds another one there loads
//! the index from the store. It is 0, which no open takes, before the pass
//! of the follower ends, and while the rows of the follower name more than
//! one provider.
//!
//! **A change of the provider.** Each index records the provider of its
//! vectors: the provider of the live consumer of the follower for its
//! model and the fingerprint of its policy, read before each load. With no
//! such consumer, it is the only provider that the rows of the follower
//! name for the model. A put of another provider drops the index: the
//! backend drops its vectors, the file of `builtin` goes, and the index
//! drops its cap of pack. While the index is dropped, a search scores each
//! rid of the prefilter from the live vectors of the store at the snapshot,
//! as it scores a replaced rid. When the live consumer has another provider
//! than the index records, the pass of the follower ended: the index loads
//! again from the store.
//!
//! While the consumers and the marks of the follower name more than one
//! provider for the model, the store can hold vectors of each of them. An
//! index that opens then drops its vectors in place of its load, and an
//! index that does not load drops too. It loads from the store when the
//! rows name one provider again and the consumer of the policy is live.
//!
//! **The cap of pack.** A writer holds a cap of pack at the tid of each
//! index while it steps. An index that cannot step drops its cap. A pack
//! watermark above the tid of the cap reloads the index from the store: the
//! thread checks it after the reads of each step, before the index takes
//! its new tid, and after each pass.
//!
//! **The memory.** The indexes of a store hold at most `vector-memory`
//! bytes, the builds in the background included. A load or a build that
//! would pass it does not start and logs one WARN line: the queries of an
//! index that does not load fail with `unavailable`. An upsert that would
//! pass it stops the index at its tid: it drops its cap, and its queries
//! take the texts after its tid from the store.
//!
//! A load of the index of the first model of a policy that would pass it
//! first evicts the indexes of the other models of the catalog: each one
//! drops its vectors and its cap, and its queries fail with `unavailable`.
//! A search that found such an index before scores the live vectors of the
//! store, as for a dropped index. An evicted index has no next try and does
//! not step, so two indexes never evict each other in turn. It loads again
//! after a commit that changes the order of the models of the policy, after
//! a change of the provider, in the memory that is left then, and at the
//! next start.
//!
//! **A failure and a panic.** The thread does the work on each index under
//! a guard, so a failure or a panic stops one index and not the others. An
//! index that a call or a read stops keeps its tid and its answers, and
//! drops its cap of pack. An index that does not load, or whose work
//! panicked, is unavailable and holds no vector and no cap. Each one logs a
//! line that names the next try. The thread tries again after a wait that
//! doubles from 1 s up to 30 s, and that is at least four times the time of
//! the try (`Retry`): an index that stopped at its tid takes a cap again and
//! steps, and one that is unavailable loads. A pack that passed the tid of
//! an index loads it again from the store. The next failure waits 1 s again
//! after a step to a new tid. Three states wait for another event in place
//! of a new try: an index past `vector-memory`, an index of `builtin` at a
//! row of the store that fails its checksum, and an index outside the
//! process of a read-only open. A panic outside the work on one index stops
//! each index at its tid in the same way. The build of a graph gives its
//! memory back and lets the next build start whatever the way that it ends;
//! after a panic, the next build has the same wait.
//!
//! **The file.** A writer writes the file of an index after each build of
//! a graph and at a clean close, never at each step. A read-only open
//! reads a file that serves and loads in memory otherwise, with no write.
//! A file with a tid that is not in the past of the store
//! (`Store::has_passed`) does not serve.
//! A fork with no file of its own reads the file of its nearest base whose
//! tid is at or before the fork tid, and writes only its own folder. A
//! fork with no row of the follower takes the provider from the rows of its
//! bases (`Store::fork_base_consumers`), and the index records it. A base
//! that did not end its pass gives none, so its file does not serve.
//!
//! **A backend outside the process.** With `HolderConfig::external`, each
//! index lives in a backend outside the process, as `qdrant` in `zoe
//! serve`. The open reads the head of the index in the backend: a head of
//! the model and the fingerprint of the index, with a tid that the store
//! holds after the pack watermark, steps from its tid; another head, or
//! none, rebuilds the index from the vectors of the store. Each step first
//! records its target in the backend. A call that fails stops the index and
//! drops its cap; the thread opens it again from its head after the wait of
//! a failure. A read-only open writes nothing in a backend, so its
//! indexes are unavailable. Such an index takes no memory of the bound.
//!
//! **The labels.** A backend outside the process keeps the `portal_type`
//! and the tokens of `allowedRolesAndUsers` of each row, which the host
//! reads in its mirror at the target of the step
//! (`HolderConfig::tokens_of`). After each pass, the thread refreshes the
//! labels of each such index at its tid I: it asks the host for the rows
//! whose tokens changed since the last refresh
//! (`HolderConfig::relabelled`), and writes again the labels of these rows
//! and of the rows whose tokens the host did not give at their write.
//! While the mirror does not hold I, the refresh waits for a later pass.
//! The first open from the head of the backend refreshes every row once;
//! an open that rebuilds the index refreshes the rows whose tokens the host
//! did not give. A stale label costs recall, never a refused row: the
//! search checks each hit against the prefilter.
//!
//! **The search as of a tid.** A query at the exclusive tid T, of the
//! snapshot S, fails with `packed` at or before the pack watermark, and
//! with `cleared` before a clear delta that the index holds. The replaced
//! rids are the rids with a delta after the lower of I and S and up to the
//! higher of L and S; a clear delta there replaces every rid. More than
//! 10,000 replaced rids in the prefilter fail with `lag`. The index
//! searches the prefilter less the replaced rids; the holder scores the
//! live vectors at S of each replaced rid of the prefilter from the store.
//! When the pack watermark is after I, a pack can have removed deltas of
//! that range, and each rid of the prefilter is replaced. So each hit is a
//! passage of a text that is live at S.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use roaring::RoaringBitmap;
use zoe_core::worker::{Next, Retry, Signal, Work, Worker};
use zoe_core::{Consumer, ConsumerState, Flavour, Oid, PackCap, Store, TextChange, Tid, ZoeError};

use super::external::{External, Externals, Labels, LabelsOf, Relabelled, TokensOf};
use super::{Hints, Hit, IndexError, Prefilter, Text, VectorIndex, Want};
use super::{key, live, normalize, order};
use crate::builtin::file::{self, Refused};
use crate::builtin::{self, Builtin, Way};
use crate::follower::marks;
use crate::policy::{self, Policy};

/// The longest time between two steps.
const STEP_EVERY: Duration = Duration::from_millis(500);

/// The most rids that one step reads.
const STEP_RIDS: usize = 10_000;

/// The most replaced rids that a query scores. Past it, `lag`.
pub const MAX_REPLACED: usize = 10_000;

/// The keys of one scan of the deltas.
const SCAN: usize = 1_024;

/// The default of `vector-memory`: 2 GiB.
pub const MEMORY: usize = 2 << 30;

/// Why an index that the thread stopped after a panic does not step or does
/// not answer.
const PANICKED: &str = "the thread of the vector indexes panicked";

/// Why an index loads again after a pack.
const PACKED: &str = "a pack passed the vector index";

/// Why a file or a backend with another fingerprint does not serve.
const OTHER: &str = "its vectors are of another policy or of another provider";

/// The store of the holder.
pub trait StoreRef: Send + Sync {
    /// The store.
    fn store(&self) -> &Store;
}

impl StoreRef for Store {
    fn store(&self) -> &Store {
        self
    }
}

/// Gives a share of the store while it is open, or `None` after it
/// closed.
pub type Opener = Arc<dyn Fn() -> Option<Arc<dyn StoreRef>> + Send + Sync>;

/// Gives the `portal_type` of a rid of a catalog at a tid, from the mirror
/// of the catalog: `(catalog, rid, tid)`.
pub type TypeOf = Arc<dyn Fn(u64, i32, u64) -> Option<String> + Send + Sync>;

/// A hook of the tests, called with the id of an index.
pub type Hook = Arc<dyn Fn(&IndexId) + Send + Sync>;

/// A hook of the tests, called with the id of an index. An error fails the
/// work of the thread on that index.
pub type Fails = Arc<dyn Fn(&IndexId) -> Result<(), String> + Send + Sync>;

/// What a search reports: its way and its time, or its failure.
pub type Observe = Arc<dyn Fn(Observation) + Send + Sync>;

/// One search, as the metrics count it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Observation {
    /// A search that answered: its way and its time in seconds.
    Answered(Way, f64),
    /// A search that failed: the reason.
    Failed(&'static str),
}

/// The hooks of the tests.
#[derive(Clone, Default)]
pub struct HolderHooks {
    /// Before a build of a graph, after it took the one-build lock.
    pub before_graph: Option<Hook>,
    /// Before an open of an index reads its file or the store.
    pub before_open: Option<Fails>,
    /// In a step of an index, after its upserts and its deletes, before the
    /// index takes its new tid.
    pub before_advance: Option<Fails>,
    /// In a search, after it found its index and before it reads it.
    pub before_search: Option<Hook>,
}

/// The settings of a holder: the keys `vector-memory`, `vector-graph-rows`
/// and `catalog-wait`, and where the files live.
#[derive(Clone)]
pub struct HolderConfig {
    /// The store directory: the files are in its `vectors/`. `None` for a
    /// store with no directory, whose indexes live in memory only.
    pub dir: Option<PathBuf>,
    /// True for a read-only open: no write beside the store, no cap.
    pub read_only: bool,
    /// `vector-memory`: the bound of the memory of the indexes.
    pub memory: usize,
    /// `vector-graph-rows` and the threads of a build.
    pub settings: builtin::Settings,
    /// `catalog-wait`: the longest wait of a query for a load.
    pub wait: Duration,
    /// The one-build lock of the process, which the builds of the mirrors
    /// and of the text indexes take too.
    pub builds: Option<&'static Mutex<()>>,
    /// The `portal_type` of a rid, for the policies with `types`.
    pub type_of: Option<TypeOf>,
    /// The metrics of the searches.
    pub observe: Option<Observe>,
    /// The backend outside the process of each index, as `qdrant` in `zoe
    /// serve`. `None` keeps each index in `builtin`.
    pub external: Option<Externals>,
    /// The tokens of `allowedRolesAndUsers` of a rid, for the labels of a
    /// backend outside the process.
    pub tokens_of: Option<TokensOf>,
    /// The rids whose tokens changed between two tids. After each pass, a
    /// backend outside the process writes their labels again.
    pub relabelled: Option<Relabelled>,
    /// The hooks of the tests.
    pub hooks: HolderHooks,
}

impl Default for HolderConfig {
    fn default() -> HolderConfig {
        HolderConfig {
            dir: None,
            read_only: false,
            memory: MEMORY,
            settings: builtin::Settings::default(),
            wait: Duration::from_secs(1),
            builds: None,
            type_of: None,
            observe: None,
            external: None,
            tokens_of: None,
            relabelled: None,
            hooks: HolderHooks::default(),
        }
    }
}

/// The index of one catalog, one text index and one model.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexId {
    /// The oid of the catalog.
    pub catalog: u64,
    /// The text index.
    pub index: String,
    /// The model.
    pub model: String,
}

/// The state of an index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexState {
    /// The thread loads it: a query waits.
    Loading,
    /// It answers.
    Ready,
    /// It cannot answer: the reason. After a failure or a panic, the thread
    /// loads it again at the end of a wait.
    Unavailable(String),
}

/// A put of the follower of the vectors: the vectors of the delta of `rid`
/// at `tid` in `index` of `catalog`, for `model`, from the provider
/// `provider`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Put {
    /// The oid of the catalog.
    pub catalog: u64,
    /// The text index.
    pub index: String,
    /// The rid.
    pub rid: i32,
    /// The tid of the delta.
    pub tid: u64,
    /// The model.
    pub model: String,
    /// The fingerprint of the provider, as in the name of the consumer of
    /// the follower.
    pub provider: u32,
}

/// A query of the vector side.
#[derive(Clone, Copy, Debug)]
pub struct Query<'a> {
    /// The oid of the catalog.
    pub catalog: u64,
    /// The text index, `None` for the first index of the policy.
    pub index: Option<&'a str>,
    /// The model, `None` for the first model of the policy.
    pub model: Option<&'a str>,
    /// The query vector. The holder makes it unit length.
    pub vector: &'a [f32],
    /// What the query wants.
    pub want: Want,
    /// The rows that the query allows.
    pub prefilter: Prefilter<'a>,
    /// What a backend can filter on before its check.
    pub hints: Hints<'a>,
    /// The exclusive tid of the snapshot, as the tid of `loadBefore`.
    pub before: u64,
}

/// What a search as of a tid gives.
#[derive(Clone, Debug, PartialEq)]
pub struct Answer {
    /// The hits, best first.
    pub hits: Vec<Hit>,
    /// The texts of the prefilter that are pending at the snapshot.
    pub pending: u64,
    /// The way that the index took.
    pub way: Way,
}

/// Why a search gives no answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SearchError {
    /// No index, an index that loads past `catalog-wait`, an index that
    /// does not fit in `vector-memory`.
    Unavailable(String),
    /// A snapshot at or before the pack watermark.
    Packed(String),
    /// A snapshot before a clear delta that the index holds.
    Cleared(String),
    /// More than 10,000 replaced rids inside the prefilter.
    Lag(String),
    /// A query vector of another dimension, or of length 0.
    Invalid(String),
    /// An encrypted store, which has no vector index.
    Unsupported(String),
}

impl SearchError {
    /// The reason, as the error form of a reply names it.
    pub fn reason(&self) -> &'static str {
        match self {
            SearchError::Unavailable(_) | SearchError::Invalid(_) => "unavailable",
            SearchError::Packed(_) => "packed",
            SearchError::Cleared(_) => "cleared",
            SearchError::Lag(_) => "lag",
            SearchError::Unsupported(_) => "unsupported",
        }
    }

    /// The text of the failure.
    pub fn why(&self) -> &str {
        match self {
            SearchError::Unavailable(why)
            | SearchError::Packed(why)
            | SearchError::Cleared(why)
            | SearchError::Lag(why)
            | SearchError::Invalid(why)
            | SearchError::Unsupported(why) => why,
        }
    }
}

impl std::fmt::Display for SearchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.reason(), self.why())
    }
}

impl std::error::Error for SearchError {}

/// The counts of one index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexCounts {
    /// The index.
    pub id: IndexId,
    /// `loading`, `ready`, `stopped`, `dropped` or `unavailable`.
    pub state: &'static str,
    /// The tid of the index, 0 before its load.
    pub tid: u64,
    /// The published tids after the tid of the index.
    pub lag_tids: u64,
    /// The bytes that it takes, its build in the background included.
    pub bytes: usize,
    /// The rids that it holds.
    pub rids: usize,
    /// The rows of its matrix and of its graph.
    pub rows: usize,
    /// The rows of its graph.
    pub graph_rows: usize,
    /// Its pending keys.
    pub pending: u64,
}

/// The tid of an index, and the target of the step that runs.
#[derive(Clone, Copy, Debug, Default)]
struct Pair {
    at: u64,
    target: u64,
}

struct Life {
    state: IndexState,
    /// Why the index stopped at its tid: an upsert past the memory, a call
    /// or a read that failed, or a panic outside the work on one index.
    stopped: Option<String>,
    /// True after a put that the index did not take while it was stopped,
    /// for a key that is not pending: the index loads again from the store
    /// before it steps again.
    missed: bool,
    policy: Policy,
    pending: RoaringBitmap,
    /// The tid of the newest clear delta that the index holds, 0 for none.
    cleared: u64,
    /// True from the time that the rows of the follower name more than one
    /// provider of the model, until the load that comes after it.
    mixed: bool,
    cap: Option<PackCap>,
    save_due: bool,
    /// The bytes of a build in the background.
    reserved: usize,
    /// True after the WARN line of a build that does not fit.
    warned: bool,
    /// When the work of the thread on the index began, under its guard.
    began: Instant,
    /// The wait before the next try, after a failure or a panic.
    retry: Retry,
    /// The wait before the next build of a graph, after a build that
    /// panicked.
    graph: Retry,
    /// The tid of the last refresh of the labels of an index outside the
    /// process: the changes of tokens after it are not in its labels yet.
    /// 0 before the first refresh: every row gets its labels again.
    labelled: u64,
    /// The fingerprint of the provider of the vectors of the index. `None`
    /// when no row of the follower told it before the load.
    provider: Option<u32>,
    /// True after a put of another provider, after an eviction, and after a
    /// failure or a panic that made the thread empty the index: the index
    /// holds no vector until it loads again from the store.
    dropped: bool,
}

impl Life {
    /// The fingerprint of an index with the vectors of the recorded provider
    /// for the policy.
    fn fingerprint(&self) -> u64 {
        policy::index_fingerprint(self.policy.fingerprint, self.provider)
    }
}

/// The backend of an index.
enum Index {
    /// The backend of this crate.
    Builtin(Builtin),
    /// A backend outside the process.
    External(Arc<dyn External>),
}

impl Index {
    fn get(&self) -> &dyn VectorIndex {
        match self {
            Index::Builtin(index) => index,
            Index::External(index) => index.as_ref(),
        }
    }

    fn builtin(&self) -> Option<&Builtin> {
        match self {
            Index::Builtin(index) => Some(index),
            Index::External(_) => None,
        }
    }

    fn external(&self) -> Option<&dyn External> {
        match self {
            Index::Builtin(_) => None,
            Index::External(index) => Some(index.as_ref()),
        }
    }

    /// The bytes in this process: none for a backend outside it.
    fn bytes(&self) -> usize {
        self.builtin().map_or(0, Builtin::bytes)
    }

    fn rids(&self) -> Vec<i32> {
        match self {
            Index::Builtin(index) => index.rids(),
            Index::External(index) => index.rids(),
        }
    }

    fn tid_of(&self, rid: i32) -> Option<u64> {
        match self {
            Index::Builtin(index) => index.tid_of(rid),
            Index::External(index) => index.tid_of(rid),
        }
    }

    /// The rows of the matrix, of the graph and of the tail: none for a
    /// backend outside the process.
    fn rows(&self) -> (usize, usize, usize) {
        self.builtin().map_or((0, 0, 0), Builtin::rows)
    }

    fn search_way(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        hints: &Hints<'_>,
    ) -> Result<(Vec<Hit>, Way), IndexError> {
        match self {
            Index::Builtin(index) => index.search_way(vector, want, prefilter),
            Index::External(index) => index.search_way(vector, want, prefilter, hints),
        }
    }
}

struct Entry {
    id: IndexId,
    index: Index,
    pair: RwLock<Pair>,
    life: Mutex<Life>,
    building: AtomicBool,
    /// The keys of the rows whose labels the host did not give at their
    /// last write in a backend outside the process.
    missed: Arc<Mutex<RoaringBitmap>>,
}

impl Entry {
    fn life(&self) -> MutexGuard<'_, Life> {
        self.life.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn pair(&self) -> Pair {
        *self.pair.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn set_pair(&self, pair: Pair) {
        *self.pair.write().unwrap_or_else(PoisonError::into_inner) = pair;
    }

    fn missed(&self) -> MutexGuard<'_, RoaringBitmap> {
        self.missed.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct Inner {
    /// True after the first read of the policies.
    loaded: bool,
    generation: Option<u64>,
    policies: BTreeMap<u64, Policy>,
    entries: BTreeMap<IndexId, Arc<Entry>>,
    handed: VecDeque<Put>,
    /// The recent published tids, for the lag.
    published: VecDeque<u64>,
    builds: Vec<JoinHandle<()>>,
}

struct Shared {
    inner: Mutex<Inner>,
    /// The signals of the thread. A publication tells of a new state of an
    /// index.
    signal: Signal,
    open: Opener,
    config: HolderConfig,
    /// The end of the builds of the graphs.
    cancel: AtomicBool,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The vector indexes of one store, and their thread.
pub struct Holder {
    shared: Arc<Shared>,
    /// `None` for an encrypted store, and when the thread did not start.
    worker: Option<Worker>,
}

impl Holder {
    /// Start the thread of the indexes of the store that `open` gives. The
    /// store published each commit up to `published`. An encrypted store
    /// has no index: its holder starts no thread and refuses each search.
    pub fn start(open: Opener, published: u64, config: HolderConfig) -> Holder {
        let encrypted = open().is_some_and(|s| s.store().is_encrypted());
        let shared = Arc::new(Shared {
            inner: Mutex::new(Inner {
                loaded: encrypted,
                generation: None,
                policies: BTreeMap::new(),
                entries: BTreeMap::new(),
                handed: VecDeque::new(),
                published: VecDeque::new(),
                builds: Vec::new(),
            }),
            signal: Signal::new(published),
            open,
            config,
            cancel: AtomicBool::new(false),
        });
        let mut worker = None;
        if !encrypted {
            let passes = Passes {
                shared: Arc::clone(&shared),
                last_step: None,
            };
            worker = Worker::start("zoe-vectors", &shared.signal, passes);
            if worker.is_none() {
                tracing::warn!("the thread of the vector indexes did not start");
                shared.lock().loaded = true;
            }
        }
        Holder { shared, worker }
    }

    /// Hand the commit `tid` to the thread, after its publication. It
    /// never waits for an index.
    pub fn committed(&self, tid: u64) {
        let mut inner = self.shared.lock();
        inner.published.push_back(tid);
        if inner.published.len() > 100_000 {
            inner.published.pop_front();
        }
        drop(inner);
        self.shared.signal.committed(tid);
    }

    /// Hand a put of the follower of the vectors to the thread. It never
    /// waits.
    pub fn handed(&self, put: Put) {
        let mut inner = self.shared.lock();
        inner.handed.push_back(put);
        if inner.handed.len() > 1_000_000 {
            inner.handed.pop_front();
        }
        drop(inner);
        self.shared.signal.wake();
    }

    /// The state of the index `id`, or `None` when the holder has none.
    pub fn state(&self, id: &IndexId) -> Option<IndexState> {
        let entry = self.shared.lock().entries.get(id).cloned()?;
        let state = entry.life().state.clone();
        Some(state)
    }

    /// Tell if the index `id` has a graph. A hook for the tests.
    pub fn has_graph(&self, id: &IndexId) -> bool {
        let entry = self.shared.lock().entries.get(id).cloned();
        entry.is_some_and(|e| e.index.builtin().is_some_and(Builtin::has_graph))
    }

    /// The counts of the indexes.
    pub fn counts(&self) -> Vec<IndexCounts> {
        let (entries, published) = {
            let inner = self.shared.lock();
            let entries: Vec<Arc<Entry>> = inner.entries.values().cloned().collect();
            (entries, inner.published.clone())
        };
        entries
            .iter()
            .map(|entry| {
                // The pair first: a query takes the life of an index while
                // it holds the pair.
                let pair = entry.pair();
                let life = entry.life();
                let loaded = life.state == IndexState::Ready;
                let tid = if loaded { pair.at } else { 0 };
                let (rows, graph_rows, _) = entry.index.rows();
                IndexCounts {
                    id: entry.id.clone(),
                    state: match (&life.state, &life.stopped) {
                        (IndexState::Loading, _) => "loading",
                        (IndexState::Ready, _) if life.dropped => "dropped",
                        (IndexState::Ready, None) => "ready",
                        (IndexState::Ready, Some(_)) => "stopped",
                        (IndexState::Unavailable(_), _) => "unavailable",
                    },
                    tid,
                    lag_tids: published.iter().filter(|t| **t > tid).count() as u64,
                    bytes: entry.index.bytes() + life.reserved,
                    rids: entry.index.get().len(),
                    rows,
                    graph_rows,
                    pending: life.pending.len(),
                }
            })
            .collect()
    }

    /// Wait at most `timeout` until `test` holds for the counts. Tell if it
    /// held.
    pub fn wait_for(&self, timeout: Duration, test: impl Fn(&[IndexCounts]) -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            // Some counts change with no publication, as at the end of a
            // build.
            let until = deadline.min(Instant::now() + Duration::from_millis(20));
            let held = || test(&self.counts()).then_some(());
            if self.shared.signal.wait(until, held).is_some() {
                return true;
            }
            if until == deadline {
                return false;
            }
        }
    }

    /// Count a failure of the vector side of a query that came before its
    /// search: a query with no vector, or a clause that an encrypted store
    /// refuses. `reason` is a reason of `zoe_vector_search_failures_total`.
    pub fn failed(&self, reason: &'static str) {
        if let Some(observe) = &self.shared.config.observe {
            observe(Observation::Failed(reason));
        }
    }

    /// Search the vectors as of a tid (ADR 0073, section 2).
    pub fn search(&self, query: &Query<'_>) -> Result<Answer, SearchError> {
        let start = Instant::now();
        let answer = self.search_in(query);
        if let Some(observe) = &self.shared.config.observe {
            match &answer {
                Ok(a) => observe(Observation::Answered(a.way, start.elapsed().as_secs_f64())),
                Err(e) => observe(Observation::Failed(e.reason())),
            }
        }
        answer
    }

    fn search_in(&self, q: &Query<'_>) -> Result<Answer, SearchError> {
        let shared = &self.shared;
        let held = (shared.open)()
            .ok_or_else(|| SearchError::Unavailable("the store is closed".to_owned()))?;
        let store = held.store();
        if store.is_encrypted() {
            return Err(SearchError::Unsupported(
                "an encrypted store has no vector index".to_owned(),
            ));
        }
        let mut vector = q.vector.to_vec();
        if !normalize(&mut vector) {
            return Err(SearchError::Invalid(
                "a query vector of length 0 or not finite".to_owned(),
            ));
        }
        let entry = self.entry_for(q)?;
        if let Some(hook) = &shared.config.hooks.before_search {
            hook(&entry.id);
        }
        let watermark = store.pack_watermark().map_err(unavailable)?.0;
        if watermark > 0 && q.before <= watermark {
            return Err(SearchError::Packed(format!(
                "the snapshot {:#018x} is at or before the pack watermark {watermark:#018x}",
                q.before
            )));
        }
        let last = store.last_transaction().0;
        let snapshot = q.before.saturating_sub(1).min(last);
        let id = &entry.id;
        let pair_guard = entry.pair.read().unwrap_or_else(PoisonError::into_inner);
        let pair = *pair_guard;
        let (cleared, policy, pending_keys, mut dropped) = {
            let life = entry.life();
            (
                life.cleared,
                life.policy.clone(),
                life.pending.clone(),
                life.dropped,
            )
        };
        if cleared > 0 && q.before <= cleared {
            return Err(SearchError::Cleared(format!(
                "the snapshot {:#018x} is before the clear delta {cleared:#018x} that the index holds",
                q.before
            )));
        }
        // The keys of each rid that the query can give.
        let every = || match q.prefilter {
            Prefilter::Rids(keys) => Ok(keys.clone()),
            Prefilter::All => rids_at(store, id, snapshot, MAX_REPLACED + 1)
                .map(|rids| rids.into_iter().map(key).collect())
                .map_err(unavailable),
        };
        let mut replaced: RoaringBitmap = if dropped {
            // A dropped index holds no vector: each rid is replaced.
            every()?
        } else {
            let low = pair.at.min(snapshot);
            let high = pair.target.max(snapshot);
            match changed_rids(store, id, low, high).map_err(unavailable)? {
                Changed::Rids(rids) => rids.iter().map(|r| key(*r)).collect(),
                Changed::All(rids) => {
                    let mut all: RoaringBitmap = rids.iter().map(|r| key(*r)).collect();
                    match q.prefilter {
                        Prefilter::Rids(keys) => all |= keys,
                        Prefilter::All => all |= entry_keys(&entry.index),
                    }
                    all
                }
            }
        };
        // An index that stopped holds no cap: a pack that passed its tid can
        // have removed a delta of the range. A pack moves its watermark
        // before its first removal, so this read after the scan finds it.
        // The query then takes each rid from the store.
        if !dropped && store.pack_watermark().map_err(unavailable)?.0 > pair.at {
            dropped = true;
            replaced = every()?;
        }
        let inside = match q.prefilter {
            Prefilter::All => replaced.clone(),
            Prefilter::Rids(keys) => &replaced & keys,
        };
        if inside.len() as usize > MAX_REPLACED {
            return Err(SearchError::Lag(format!(
                "{} replaced rids inside the prefilter, more than {MAX_REPLACED}",
                inside.len()
            )));
        }
        let (mut hits, way) = match q.prefilter {
            _ if dropped => Ok((Vec::new(), Way::Exact)),
            Prefilter::Rids(keys) => {
                let narrowed = keys - &replaced;
                entry
                    .index
                    .search_way(&vector, q.want, Prefilter::Rids(&narrowed), &q.hints)
            }
            Prefilter::All if replaced.is_empty() => {
                entry
                    .index
                    .search_way(&vector, q.want, Prefilter::All, &q.hints)
            }
            Prefilter::All => {
                // The index takes no complement: ask for more, then drop the
                // replaced rids.
                let more = Want {
                    k: q.want.k + replaced.len() as usize,
                    passages: q.want.passages,
                };
                entry
                    .index
                    .search_way(&vector, more, Prefilter::All, &q.hints)
                    .map(|(mut hits, way)| {
                        hits.retain(|h| !replaced.contains(key(h.rid)));
                        (hits, way)
                    })
            }
        }
        .map_err(|e| match e {
            IndexError::Invalid(why) => SearchError::Invalid(why),
            IndexError::Unavailable(why) => SearchError::Unavailable(why),
        })?;
        drop(pair_guard);
        let mut pending = match q.prefilter {
            Prefilter::All => (&pending_keys - &replaced).len(),
            Prefilter::Rids(keys) => (&(&pending_keys & keys) - &replaced).len(),
        };
        for k in &inside {
            let rid = super::rid(k);
            match live_vectors(store, id, rid, q.before).map_err(unavailable)? {
                Live::None => {}
                Live::Text(text) => {
                    if self.cuts(&policy, id.catalog, rid, snapshot, &text) {
                        pending += 1;
                    }
                }
                Live::Vectors(tid, vectors) => {
                    if let Some(hit) = live::score(rid, tid, &vectors, &vector, q.want.passages) {
                        hits.push(hit);
                    }
                }
            }
        }
        order(&mut hits);
        hits.truncate(q.want.k);
        Ok(Answer { hits, pending, way })
    }

    fn cuts(&self, policy: &Policy, catalog: u64, rid: i32, tid: u64, text: &str) -> bool {
        cuts(&self.shared.config, policy, catalog, rid, tid, text)
    }

    /// The index of a query, after a wait of at most `catalog-wait` for its
    /// load.
    fn entry_for(&self, q: &Query<'_>) -> Result<Arc<Entry>, SearchError> {
        let find = || self.find(q).transpose();
        let deadline = Instant::now() + self.shared.config.wait;
        self.shared.signal.wait(deadline, find).unwrap_or_else(|| {
            Err(SearchError::Unavailable(
                "the vector index loads past catalog-wait".to_owned(),
            ))
        })
    }

    /// The index of a query, or `None` while it loads.
    fn find(&self, q: &Query<'_>) -> Result<Option<Arc<Entry>>, SearchError> {
        let inner = self.shared.lock();
        if !inner.loaded {
            return Ok(None);
        }
        let Some(policy) = inner.policies.get(&q.catalog) else {
            return Err(SearchError::Unavailable(format!(
                "the catalog {:#x} has no policy of vectors",
                q.catalog
            )));
        };
        let id = IndexId {
            catalog: q.catalog,
            index: q
                .index
                .or(policy.indexes.first().map(String::as_str))
                .unwrap_or_default()
                .to_owned(),
            model: q.model.unwrap_or(&policy.models[0]).to_owned(),
        };
        let Some(entry) = inner.entries.get(&id).cloned() else {
            return Err(SearchError::Unavailable(format!(
                "no vector index of {} for the model {}",
                id.index, id.model
            )));
        };
        let state = entry.life().state.clone();
        match state {
            IndexState::Ready => Ok(Some(entry)),
            IndexState::Unavailable(why) => Err(SearchError::Unavailable(why)),
            IndexState::Loading => Ok(None),
        }
    }

    /// Tell the thread and the builds to stop, and do not wait for them.
    pub fn signal_stop(&self) {
        if let Some(worker) = &self.worker {
            worker.signal_stop();
        }
        self.shared.cancel.store(true, Ordering::Relaxed);
    }

    /// Stop the thread and the builds and wait for them. The thread writes
    /// the file of each index first.
    pub fn stop(&self) {
        if let Some(worker) = &self.worker {
            worker.stop();
        }
        self.shared.cancel.store(true, Ordering::Relaxed);
        let builds = std::mem::take(&mut self.shared.lock().builds);
        for build in builds {
            let _ = build.join();
        }
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        self.signal_stop();
    }
}

fn unavailable(e: zoe_core::ZoeError) -> SearchError {
    SearchError::Unavailable(e.to_string())
}

/// The keys of the rids of an index.
fn entry_keys(index: &Index) -> RoaringBitmap {
    index.rids().into_iter().map(key).collect()
}

/// Tell if the live text `text` of `rid` is cut into passages by `policy`,
/// with the `portal_type` of the rid at `tid`.
fn cuts(
    config: &HolderConfig,
    policy: &Policy,
    catalog: u64,
    rid: i32,
    tid: u64,
    text: &str,
) -> bool {
    let portal_type = if policy.has_types() {
        config.type_of.as_ref().and_then(|f| f(catalog, rid, tid))
    } else {
        None
    };
    policy.cuts(portal_type.as_deref(), text)
}

/// The rids of an index with a delta in a range of tids.
enum Changed {
    /// The rids.
    Rids(BTreeSet<i32>),
    /// A clear delta is in the range: every rid, and the rids of the range.
    All(BTreeSet<i32>),
}

/// The rids of the index `id` with a delta after `after` and up to `last`.
fn changed_rids(store: &Store, id: &IndexId, after: u64, last: u64) -> zoe_core::Result<Changed> {
    let mut rids = BTreeSet::new();
    let mut clear = false;
    if after < last {
        store.text_changed_each(Tid(after), Tid(last), |change| {
            if change.catalog.0 == id.catalog && change.index == id.index {
                match change.rid {
                    Some(rid) => {
                        rids.insert(rid);
                    }
                    None => clear = true,
                }
            }
            true
        })?;
    }
    Ok(if clear {
        Changed::All(rids)
    } else {
        Changed::Rids(rids)
    })
}

/// The live text of a rid at a snapshot.
enum Live {
    /// No live text.
    None,
    /// A live text with no vectors of the model: its text.
    Text(String),
    /// A live text with vectors: the tid of its delta, and for each passage
    /// its offsets and its unit vector.
    Vectors(u64, Vec<(u32, u32, Vec<f32>)>),
}

/// The live text of `rid` in the index `id` before `before`, and its
/// vectors.
fn live_vectors(store: &Store, id: &IndexId, rid: i32, before: u64) -> zoe_core::Result<Live> {
    Ok(
        match live::read(store, id.catalog, &id.index, &id.model, rid, before)? {
            live::Live::None => Live::None,
            live::Live::Text { text, .. } => Live::Text(text),
            live::Live::Vectors { tid, rows, .. } => Live::Vectors(tid, rows),
        },
    )
}

/// The text of `live` as an upsert takes it.
fn text_of(rid: i32, tid: u64, vectors: Vec<(u32, u32, Vec<f32>)>) -> Text {
    let mut spans = Vec::with_capacity(vectors.len());
    let mut rows = Vec::with_capacity(vectors.len());
    for (start, end, v) in vectors {
        spans.push((start, end));
        rows.push(v);
    }
    Text {
        rid,
        tid,
        spans,
        vectors: rows,
    }
}

/// The work of the thread.
struct Passes {
    shared: Arc<Shared>,
    last_step: Option<Instant>,
}

impl Work for Passes {
    fn pass(&mut self, target: u64) -> Next {
        pass(&self.shared, target, &mut self.last_step)
    }

    fn last(&mut self) {
        if let Some(held) = (self.shared.open)() {
            save_all(&self.shared, held.store(), true);
        }
    }

    fn panicked(&mut self, pause: &mut Retry, took: Duration) {
        stop_all(&self.shared, pause, took);
    }
}

/// One pass of the thread: the policies, the loads, the steps up to
/// `target`, the puts of the follower and the files.
fn pass(shared: &Arc<Shared>, target: u64, last_step: &mut Option<Instant>) -> Next {
    let Some(held) = (shared.open)() else {
        return Next::Commit;
    };
    let store = held.store();
    read_policies(shared, store);
    wake(shared, store, target);
    load_entries(shared, store, target);
    if let Some(at) = *last_step
        && at.elapsed() < STEP_EVERY
    {
        return Next::By(at + STEP_EVERY);
    }
    let entries: Vec<Arc<Entry>> = shared.lock().entries.values().cloned().collect();
    let mut more = false;
    for entry in &entries {
        more |= guard(entry, || step(shared, store, entry, target)).unwrap_or(false);
    }
    *last_step = Some(Instant::now());
    // Before the drain: the queue then holds each put of a pass whose
    // consumer is live.
    let consumers = if entries.is_empty() {
        Vec::new()
    } else {
        store.outbox_consumers().unwrap_or_default()
    };
    drain(shared, store);
    for entry in &entries {
        guard(entry, || {
            follow_provider(shared, store, entry, &consumers, target);
            take_fingerprint(entry, &consumers);
            refresh(shared, entry);
            check_cap(shared, store, entry, target);
            plan_build(shared, entry);
        });
    }
    save_all(shared, store, false);
    shared.lock().loaded = true;
    if more {
        Next::By(Instant::now())
    } else {
        Next::Commit
    }
}

/// Do `work` on the index of `entry`, and give its result. A panic stops
/// this index alone, and gives `None`. The caller holds no lock of the
/// holder.
fn guard<R>(entry: &Entry, work: impl FnOnce() -> R) -> Option<R> {
    entry.life().began = Instant::now();
    match catch_unwind(AssertUnwindSafe(work)) {
        Ok(done) => Some(done),
        Err(_) => {
            panicked(entry);
            None
        }
    }
}

/// Stop the index of `entry` after a panic of the work on it. The index can
/// hold a half of a change, so it answers no query before its next load.
/// The log line does not give the message of the panic, which can hold a
/// text.
fn panicked(entry: &Entry) {
    let wait = {
        let mut life = entry.life();
        life.state = IndexState::Unavailable(PANICKED.to_owned());
        life.stopped = None;
        life.cap = None;
        life.pending.clear();
        life.save_due = false;
        let took = life.began.elapsed();
        life.retry.fail(Instant::now(), took)
    };
    empty(entry);
    tracing::error!(
        catalog = format!("{:#x}", entry.id.catalog),
        index = entry.id.index.as_str(),
        model = entry.id.model.as_str(),
        "the thread of the vector indexes panicked at the vector index; {}",
        next_try(wait)
    );
}

/// Free the memory of the index of `entry`, which stays unavailable until
/// it loads from the store. A query that found the index before reads the
/// vectors of the store. An index outside the process keeps its vectors.
fn empty(entry: &Entry) {
    let Some(index) = entry.index.builtin() else {
        return;
    };
    if index.bytes() == 0 {
        return;
    }
    let _pair = entry.pair.write().unwrap_or_else(PoisonError::into_inner);
    entry.life().dropped = true;
    let _ = index.rebuild(&mut std::iter::empty(), 0, 0);
}

/// Stop each index at its tid after a pass that panicked outside the work
/// on one index, `took` after its start. `pause` is the wait of the thread.
/// The indexes answer, and hold no cap of pack while the thread waits.
fn stop_all(shared: &Shared, pause: &mut Retry, took: Duration) {
    let now = Instant::now();
    let wait = pause.fail(now, took);
    tracing::error!(
        "the thread of the vector indexes panicked; {}",
        next_try(wait)
    );
    let entries: Vec<Arc<Entry>> = shared.lock().entries.values().cloned().collect();
    for entry in entries {
        let mut life = entry.life();
        if life.state == IndexState::Ready && life.stopped.is_none() && !life.dropped {
            life.stopped = Some(PANICKED.to_owned());
            life.cap = None;
            life.retry.fail(now, took);
        }
    }
}

/// The words of a log line on the wait before the next try.
fn next_try(wait: Duration) -> String {
    format!("the next try is in {:.1} s", wait.as_secs_f64())
}

/// Read the policies when a commit wrote `zoe.vectors` since the last read,
/// and keep the entries of their indexes.
fn read_policies(shared: &Arc<Shared>, store: &Store) {
    let generation = store.kv_generation(policy::NAMESPACE).map_or(0, |t| t.0);
    if shared.lock().generation == Some(generation) {
        return;
    }
    let mut policies = BTreeMap::new();
    let mut start: Option<Vec<u8>> = None;
    loop {
        let page = match store.kv_scan(
            Flavour::Durable,
            policy::NAMESPACE,
            start.as_deref(),
            None,
            1000,
        ) {
            Ok(page) => page,
            Err(e) => {
                tracing::warn!("the policies of the vectors do not read: {e}");
                return;
            }
        };
        let Some((last, _)) = page.last() else {
            break;
        };
        let mut next = last.clone();
        next.push(0);
        for (k, value) in page {
            let Ok(oid) = <[u8; 8]>::try_from(k.as_slice()) else {
                continue;
            };
            let catalog = u64::from_be_bytes(oid);
            match Policy::parse(&value) {
                Ok(p) => {
                    policies.insert(catalog, p);
                }
                Err(why) => {
                    tracing::warn!(
                        catalog = format!("{catalog:#x}"),
                        "the policy of the vectors is not valid: {why}"
                    );
                }
            }
        }
        start = Some(next);
    }
    let mut inner = shared.lock();
    let mut wanted: BTreeMap<IndexId, Policy> = BTreeMap::new();
    for (catalog, p) in &policies {
        for index in p.distinct_indexes() {
            for model in p.distinct_models() {
                let id = IndexId {
                    catalog: *catalog,
                    index: index.to_owned(),
                    model: model.to_owned(),
                };
                wanted.insert(id, p.clone());
            }
        }
    }
    let gone: Vec<IndexId> = inner
        .entries
        .keys()
        .filter(|id| !wanted.contains_key(*id))
        .cloned()
        .collect();
    for id in gone {
        inner.entries.remove(&id);
    }
    for (id, p) in wanted {
        match inner.entries.get(&id) {
            Some(entry) => {
                let mut life = entry.life();
                let order_changed = life.policy.models != p.models;
                life.policy = p;
                // A model that moved first gets another chance to load.
                if order_changed && matches!(life.state, IndexState::Unavailable(_)) {
                    life.state = IndexState::Loading;
                }
            }
            None => {
                let missed: Arc<Mutex<RoaringBitmap>> = Arc::default();
                let index = match &shared.config.external {
                    Some(make) => {
                        let labels = labels_of(&shared.config, Arc::clone(&missed));
                        Index::External(make(&id, labels))
                    }
                    None => Index::Builtin(Builtin::new(shared.config.settings)),
                };
                let entry = Entry {
                    id: id.clone(),
                    index,
                    pair: RwLock::new(Pair::default()),
                    life: Mutex::new(Life {
                        state: IndexState::Loading,
                        stopped: None,
                        missed: false,
                        policy: p,
                        pending: RoaringBitmap::new(),
                        cleared: 0,
                        mixed: false,
                        cap: None,
                        save_due: false,
                        reserved: 0,
                        warned: false,
                        began: Instant::now(),
                        retry: Retry::default(),
                        graph: Retry::default(),
                        labelled: 0,
                        provider: None,
                        dropped: false,
                    }),
                    building: AtomicBool::new(false),
                    missed,
                };
                inner.entries.insert(id, Arc::new(entry));
            }
        }
    }
    inner.policies = policies;
    // The entries follow the policies now. A panic before this line leaves
    // the read to the next pass.
    inner.generation = Some(generation);
}

/// The labels of the rows of an index outside the process: the
/// `portal_type` and the tokens that the host gives. A rid whose tokens the
/// host does not give goes into `missed`, so a later refresh writes its
/// labels again.
pub(crate) fn labels_of(config: &HolderConfig, missed: Arc<Mutex<RoaringBitmap>>) -> LabelsOf {
    let type_of = config.type_of.clone();
    let tokens_of = config.tokens_of.clone();
    Arc::new(move |catalog, rid, tid| {
        let tokens = tokens_of.as_ref().map(|f| f(catalog, rid, tid));
        if matches!(tokens, Some(None)) {
            missed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key(rid));
        }
        Labels {
            portal_type: type_of.as_ref().and_then(|f| f(catalog, rid, tid)),
            tokens: tokens.flatten(),
        }
    })
}

/// Why an index does not load.
pub(crate) enum Failed {
    /// It does not fit in `vector-memory`: the reason.
    Memory(String),
    /// A row of the store fails its checksum: the reason.
    Damaged(String),
    /// A new load gives the same failure: the reason.
    Never(String),
    /// Another reason.
    Other(String),
}

impl Failed {
    pub(crate) fn why(self) -> String {
        match self {
            Failed::Memory(why)
            | Failed::Damaged(why)
            | Failed::Never(why)
            | Failed::Other(why) => why,
        }
    }

    /// The failure of a read of the store: `what` does not read.
    fn read(what: &str, e: &ZoeError) -> Failed {
        let why = format!("{what} does not read: {e}");
        if damaged(e) {
            Failed::Damaged(why)
        } else {
            Failed::Other(why)
        }
    }
}

/// Tell if `e` is a text delta or a vector that fails its checksum.
fn damaged(e: &ZoeError) -> bool {
    matches!(
        e,
        ZoeError::CorruptText { .. } | ZoeError::CorruptVector { .. }
    )
}

impl From<ZoeError> for Failed {
    fn from(e: ZoeError) -> Failed {
        if damaged(&e) {
            Failed::Damaged(e.to_string())
        } else {
            Failed::Other(e.to_string())
        }
    }
}

impl From<String> for Failed {
    fn from(why: String) -> Failed {
        Failed::Other(why)
    }
}

/// The rank of an index in the order of the loads: the place of its model
/// in its policy, then its id.
fn rank(entry: &Entry) -> (usize, IndexId) {
    let life = entry.life();
    let place = life
        .policy
        .models
        .iter()
        .position(|m| *m == entry.id.model)
        .unwrap_or(usize::MAX);
    (place, entry.id.clone())
}

/// The bytes that the indexes of the holder take, and the builds that run.
fn used(shared: &Shared) -> usize {
    let entries: Vec<Arc<Entry>> = shared.lock().entries.values().cloned().collect();
    entries
        .iter()
        .map(|e| e.index.bytes() + e.life().reserved)
        .sum()
}

/// Load each index that waits for its load, in the order of the models.
fn load_entries(shared: &Arc<Shared>, store: &Store, target: u64) {
    let mut waiting: Vec<Arc<Entry>> = shared
        .lock()
        .entries
        .values()
        .filter(|e| e.life().state == IndexState::Loading)
        .cloned()
        .collect();
    if waiting.is_empty() {
        return;
    }
    let consumers = store.outbox_consumers().unwrap_or_default();
    waiting.retain(|e| !drop_mixed(shared, e, &consumers));
    for entry in &waiting {
        // The provider before the load: a pass that ends during the load
        // makes the index load again.
        let mut life = entry.life();
        life.provider = loaded(&consumers, &entry.id, &life.policy);
    }
    waiting.sort_by_key(|e| rank(e));
    for entry in waiting {
        if shared.signal.stopping() {
            return;
        }
        guard(&entry, || load(shared, store, &entry, target));
        shared.signal.publish();
    }
}

/// Load the index of `entry`, which then answers, or is unavailable.
fn load(shared: &Arc<Shared>, store: &Store, entry: &Entry, target: u64) {
    let mut opened = open(shared, store, entry, target);
    if matches!(opened, Err(Failed::Memory(_))) && rank(entry).0 == 0 && evict(shared, entry) {
        opened = open(shared, store, entry, target);
    }
    if let Err(failed) = opened {
        refuse(entry, failed);
        return;
    }
    let mut life = entry.life();
    life.dropped = false;
    life.state = IndexState::Ready;
    let took = life.began.elapsed();
    if life.retry.opened(took) && life.stopped.is_none() {
        tracing::info!(
            catalog = format!("{:#x}", entry.id.catalog),
            index = entry.id.index.as_str(),
            model = entry.id.model.as_str(),
            "the vector index answers again"
        );
    }
}

/// Make the index of `entry` unavailable after a load that failed. It holds
/// no vector and no cap of pack until it loads.
fn refuse(entry: &Entry, failed: Failed) {
    let next = plan_try(entry, &failed);
    let why = failed.why();
    tracing::warn!(
        catalog = format!("{:#x}", entry.id.catalog),
        index = entry.id.index.as_str(),
        model = entry.id.model.as_str(),
        "the vector index does not load: {why}{next}"
    );
    {
        let mut life = entry.life();
        life.state = IndexState::Unavailable(why);
        life.cap = None;
    }
    empty(entry);
}

/// Plan the next try of the index of `entry` after `failed`, and give the
/// words of the log line on it. They are empty for a failure that a new try
/// does not change. An index outside the process tries again also at a
/// damaged row: a later commit can replace the text of the row.
fn plan_try(entry: &Entry, failed: &Failed) -> String {
    match failed {
        Failed::Memory(_) | Failed::Never(_) => return String::new(),
        Failed::Damaged(_) if entry.index.external().is_none() => return String::new(),
        Failed::Damaged(_) | Failed::Other(_) => {}
    }
    let mut life = entry.life();
    let took = life.began.elapsed();
    format!("; {}", next_try(life.retry.fail(Instant::now(), took)))
}

/// Start the next try of each index whose wait ended. An index of `builtin`
/// that stopped at its tid steps again. Another index loads.
fn wake(shared: &Arc<Shared>, store: &Store, target: u64) {
    let entries: Vec<Arc<Entry>> = shared.lock().entries.values().cloned().collect();
    let now = Instant::now();
    for entry in entries {
        {
            let mut life = entry.life();
            if !life.retry.due(now) {
                continue;
            }
            let ready = life.state == IndexState::Ready;
            if ready && life.stopped.is_none() {
                // The index loaded or dropped its vectors since.
                continue;
            }
            if !ready || entry.index.external().is_some() {
                life.stopped = None;
                life.cap = None;
                life.state = IndexState::Loading;
                continue;
            }
        }
        guard(&entry, || resume(shared, store, &entry, target));
    }
}

/// Let the index of `entry`, which stopped at its tid, step again from
/// there, under a new cap of pack. It first takes the vectors of its pending
/// keys, whose puts can have come while it was stopped. When a pack passed
/// its tid, or when it missed another put, the index loads again from the
/// store.
fn resume(shared: &Arc<Shared>, store: &Store, entry: &Entry, target: u64) {
    let missed = {
        let mut life = entry.life();
        life.stopped = None;
        life.missed
    };
    if missed {
        reload(
            shared,
            store,
            entry,
            target,
            "the vector index missed a put",
        );
        return;
    }
    if !shared.config.read_only {
        let at = entry.pair().at;
        let cap = store.pack_cap(Tid(at));
        match store.pack_watermark() {
            Ok(watermark) if watermark.0 > at => {
                drop(cap);
                reload(shared, store, entry, target, PACKED);
                return;
            }
            Ok(_) => entry.life().cap = Some(cap),
            Err(e) => {
                fail(entry, Failed::read("the pack watermark", &e));
                return;
            }
        }
    }
    if let Err(e) = read_pending(shared, store, entry) {
        fail(entry, Failed::read("a text", &e));
    }
    if entry.life().stopped.is_some() {
        return;
    }
    tracing::info!(
        catalog = format!("{:#x}", entry.id.catalog),
        index = entry.id.index.as_str(),
        model = entry.id.model.as_str(),
        "the vector index steps again"
    );
}

/// Evict the indexes of the other models of the catalog of `entry`, whose
/// model answers the queries, to free their memory. Tell if it evicted
/// one.
///
/// A search holds the pair of its index while it reads the vectors, so they
/// go after it ends. A search that takes the pair later finds the mark
/// `dropped`, and scores the live vectors of the store. The file of an
/// evicted index stays, for the next start.
fn evict(shared: &Shared, entry: &Entry) -> bool {
    let others: Vec<Arc<Entry>> = shared
        .lock()
        .entries
        .values()
        .filter(|e| e.id.catalog == entry.id.catalog && e.id.model != entry.id.model)
        .cloned()
        .collect();
    let mut evicted = false;
    for other in others {
        let Some(index) = other.index.builtin() else {
            continue;
        };
        if rank(&other).0 == 0 || index.bytes() == 0 {
            continue;
        }
        let _pair = other.pair.write().unwrap_or_else(PoisonError::into_inner);
        {
            let mut life = other.life();
            life.state = IndexState::Unavailable(
                "vector-memory holds the index of the model that answers the queries".to_owned(),
            );
            life.stopped = None;
            life.cap = None;
            life.pending.clear();
            life.save_due = false;
            // A new try would take the memory again.
            life.retry = Retry::default();
            life.dropped = true;
        }
        let _ = index.rebuild(&mut std::iter::empty(), 0, 0);
        evicted = true;
    }
    evicted
}

/// The path of the file of `id` in the store directory of the holder.
fn own_path(config: &HolderConfig, id: &IndexId) -> Option<PathBuf> {
    config
        .dir
        .as_ref()
        .map(|dir| file::path(dir, id.catalog, &id.index, &id.model))
}

/// The fingerprint of the index `id` with the vectors of the store: that of
/// `policy` and of the provider of its live consumer among `consumers`, which
/// tells that the pass of the follower ended. 0 with no such consumer, and
/// while the rows of the follower name more than one provider of the model:
/// the store can hold vectors of each of them. The caller reads `consumers`
/// before the vectors.
pub(crate) fn fingerprint(consumers: &[Consumer], id: &IndexId, policy: &Policy) -> u64 {
    let ended = consumers.iter().any(|c| {
        c.topic.is_empty()
            && c.state == ConsumerState::Live
            && policy::is_consumer(&c.name, id.catalog, &id.model, policy.fingerprint)
    });
    if !ended || marks::providers(consumers, id.catalog, &id.model).len() > 1 {
        return 0;
    }
    policy::index_fingerprint(policy.fingerprint, followed(consumers, id, policy))
}

/// Give the index of `entry` the fingerprint of its policy and its provider,
/// when the follower ended its pass for them. The caller read `consumers`
/// before the drain, so the index holds each put of the pass. An index that
/// is stopped can miss a put, and waits.
fn take_fingerprint(entry: &Entry, consumers: &[Consumer]) {
    let policy = {
        let life = entry.life();
        if life.state != IndexState::Ready || life.stopped.is_some() || life.dropped {
            return;
        }
        life.policy.clone()
    };
    let index = entry.index.get();
    let held = index.state().map_or(0, |(_, fp)| fp);
    let now = fingerprint(consumers, &entry.id, &policy);
    if now == 0 || held == now {
        return;
    }
    if let Err(e) = index.advance(entry.pair().at, now) {
        fail(entry, Failed::Other(e.to_string()));
    }
}

/// The provider of the vectors that the follower puts for the model of
/// `id` with `policy`: the provider of the live consumer of the follower
/// for the model and the fingerprint of the policy, among `consumers`.
/// `None` when no such consumer has its row, or more than one has.
fn followed(consumers: &[Consumer], id: &IndexId, policy: &Policy) -> Option<u32> {
    let mut found = None;
    for c in consumers {
        if !c.topic.is_empty() || c.state != ConsumerState::Live {
            continue;
        }
        if let Some(p) = policy::provider_of(&c.name, id.catalog, &id.model, policy.fingerprint) {
            if found.is_some_and(|f| f != p) {
                return None;
            }
            found = Some(p);
        }
    }
    found
}

/// The provider of the vectors that a load of the index `id` reads: that of
/// `followed`, else the only provider that the rows of the follower among
/// `consumers` name for the model, as during its first pass.
fn loaded(consumers: &[Consumer], id: &IndexId, policy: &Policy) -> Option<u32> {
    followed(consumers, id, policy).or_else(|| {
        let providers = marks::providers(consumers, id.catalog, &id.model);
        providers.first().copied().filter(|_| providers.len() == 1)
    })
}

/// The fingerprint that the file of each base of a fork must have for the
/// index `id`, and the provider that it names, in the order of
/// `Store::fork_bases`. The caller asks for a fork whose own rows name no
/// provider. The fork reads the vectors of every base above a base too. So
/// the rows of these bases count with those of the base, and two providers
/// among them give 0, as in `fingerprint`.
fn named_by_bases(store: &Store, id: &IndexId, policy: &Policy) -> Vec<(u64, Option<u32>)> {
    let mut rows = Vec::new();
    let bases = store.fork_base_consumers().unwrap_or_default();
    bases
        .into_iter()
        .map(|consumers| {
            rows.extend(consumers);
            (fingerprint(&rows, id, policy), followed(&rows, id, policy))
        })
        .collect()
}

/// Open the index of `entry`: from its file, or from the store at
/// `target`. Then read the vectors of its pending keys, and take a cap of
/// pack.
fn open(shared: &Arc<Shared>, store: &Store, entry: &Entry, target: u64) -> Result<(), Failed> {
    if let Some(hook) = &shared.config.hooks.before_open {
        hook(&entry.id)?;
    }
    let index = match &entry.index {
        Index::Builtin(index) => index,
        Index::External(index) => {
            return open_external(shared, store, entry, index.as_ref(), target);
        }
    };
    let config = &shared.config;
    let id = &entry.id;
    let (wanted, dropped, policy, mut provider) = {
        let life = entry.life();
        let policy = life.policy.clone();
        (life.fingerprint(), life.dropped, policy, life.provider)
    };
    let watermark = store.pack_watermark()?.0;
    let last = store.last_transaction().0;
    let others = used(shared).saturating_sub(index.bytes());
    let room = config.memory.saturating_sub(others);
    let accept = |wanted: u64, bound: u64| {
        move |head: &file::Head| -> Result<(), String> {
            if wanted == 0 || head.fingerprint != wanted {
                return Err(OTHER.to_owned());
            }
            if head.tid > last || head.tid > bound {
                return Err(format!("its tid {:#x} is after the store", head.tid));
            }
            if watermark > 0 && head.tid <= watermark {
                return Err(format!(
                    "its tid {:#x} is at or before the pack watermark",
                    head.tid
                ));
            }
            in_past(store, head.tid)?;
            let bytes = builtin::matrix::Matrix::bytes_of(head.rows, head.dim);
            if bytes > room {
                return Err(format!(
                    "{bytes} bytes do not fit in the {room} bytes that vector-memory leaves"
                ));
            }
            Ok(())
        }
    };
    let mut loaded = None;
    // The file of a dropped index can hold vectors of another provider.
    if !dropped && let Some(path) = own_path(config, id) {
        match file::load(&path, accept(wanted, u64::MAX)) {
            Ok(found) => loaded = Some(found),
            Err(Refused::Missing) => {}
            Err(why) => tracing::info!(
                path = %path.display(),
                "the file of the vector index does not serve: {why}"
            ),
        }
    }
    if loaded.is_none()
        && !dropped
        && store.fork_info().is_some()
        && let Some(dir) = &config.dir
    {
        let bases = store.fork_bases();
        // The rows of the fork itself tell its provider when it has some.
        let named = match provider {
            Some(_) => vec![(wanted, provider); bases.len()],
            None => named_by_bases(store, id, &policy),
        };
        for ((folder, bound), (wanted, named)) in bases.into_iter().zip(named) {
            let path = file::path(&dir.join(folder), id.catalog, &id.index, &id.model);
            if let Ok(found) = file::load(&path, accept(wanted, bound.0)) {
                loaded = Some(found);
                provider = named;
                break;
            }
        }
    }
    if let Some(found) = loaded.as_ref()
        && !dimension_holds(store, id, found)
    {
        loaded = None;
    }
    match loaded {
        Some(found) => {
            if let Some(why) = &found.graph_refused {
                tracing::info!("the graph of the vector index does not serve: {why}");
            }
            let (tid, _) = found.state.state.unwrap_or((0, 0));
            let dead = found.state.dead > 0;
            let mut state = found.state;
            if dead {
                state = live_only(state);
            }
            {
                let mut held = index.write_state();
                state.layout = held.layout + 1;
                *held = state;
            }
            let cleared = newest_clear(store, id, tid)?;
            {
                let mut life = entry.life();
                life.pending = found.pending;
                life.cleared = cleared;
                life.stopped = None;
                life.provider = provider;
            }
            entry.set_pair(Pair {
                at: tid,
                target: tid,
            });
        }
        None => load_from_store(shared, store, entry, target, room)?,
    }
    take_cap(shared, store, entry, target, room)?;
    // A put that a crash kept from the hand-over is not lost.
    read_pending(shared, store, entry)?;
    Ok(())
}

/// Open the index of `entry` in its backend outside the process: from the
/// head that the backend keeps when it serves, else from the store at
/// `target`. Then read the vectors of its pending keys, and take a cap of
/// pack.
fn open_external(
    shared: &Arc<Shared>,
    store: &Store,
    entry: &Entry,
    index: &dyn External,
    target: u64,
) -> Result<(), Failed> {
    if shared.config.read_only {
        return Err(Failed::Never(
            "a read-only open writes nothing in a backend outside the process".to_owned(),
        ));
    }
    let id = &entry.id;
    let (policy, wanted, dropped) = {
        let life = entry.life();
        (life.policy.clone(), life.fingerprint(), life.dropped)
    };
    let watermark = store.pack_watermark()?.0;
    let last = store.last_transaction().0;
    let head = index.open().map_err(|e| e.to_string())?;
    let refused = match &head {
        None => Some("the backend holds no whole index".to_owned()),
        Some(_) if dropped => Some("the index dropped the vectors of another provider".to_owned()),
        Some(head) => refuse_head(store, id, wanted, index, head, watermark, last),
    };
    match (head, refused) {
        (Some(head), None) => {
            let cleared = newest_clear(store, id, head.tid)?;
            let pending = pending_at(shared, store, entry, &policy, head.tid)?;
            {
                let mut life = entry.life();
                life.pending = pending;
                life.cleared = cleared;
                life.stopped = None;
                // The labels in the backend can miss the changes of tokens
                // before its tid: the first open refreshes every row.
                life.labelled = life.labelled.min(head.tid);
            }
            // A step that stopped can have put some texts at its target.
            entry.set_pair(Pair {
                at: head.tid,
                target: head.target.max(head.tid),
            });
        }
        (_, refused) => {
            tracing::info!(
                catalog = format!("{:#x}", id.catalog),
                index = id.index.as_str(),
                model = id.model.as_str(),
                "the vector index of the backend does not serve, it builds again from the \
                 store: {}",
                refused.unwrap_or_default()
            );
            load_from_store(shared, store, entry, target, usize::MAX)?;
        }
    }
    take_cap(shared, store, entry, target, usize::MAX)?;
    // A put that a crash kept from the hand-over is not lost.
    read_pending(shared, store, entry)?;
    Ok(())
}

/// Check that the commit `tid` is in the past of the store. An index can hold
/// a commit that the store of an old leader lost (`Store::has_passed`).
fn in_past(store: &Store, tid: u64) -> Result<(), String> {
    match store.has_passed(Tid(tid)) {
        Ok(true) => Ok(()),
        Ok(false) => Err(format!(
            "the store does not hold the commit of its tid {tid:#x}"
        )),
        Err(e) => Err(e.to_string()),
    }
}

/// Why the head of an index outside the process does not serve: another
/// model, another fingerprint than `wanted`, a tid or a target that is not
/// in the past of the store, a tid at the pack watermark, vectors of another
/// dimension than the store. `None` when it serves.
fn refuse_head(
    store: &Store,
    id: &IndexId,
    wanted: u64,
    index: &dyn External,
    head: &super::external::Head,
    watermark: u64,
    last: u64,
) -> Option<String> {
    if head.model != id.model {
        return Some(format!("another model, {}", head.model));
    }
    if head.fingerprint != wanted {
        return Some(OTHER.to_owned());
    }
    if head.tid > last || head.target > last {
        return Some(format!("its tid {:#x} is after the store", head.target));
    }
    if watermark > 0 && head.tid <= watermark {
        return Some(format!(
            "its tid {:#x} is at or before the pack watermark",
            head.tid
        ));
    }
    if let Err(why) = in_past(store, head.tid).and_then(|()| in_past(store, head.target)) {
        return Some(why);
    }
    let rid = index.rids().into_iter().next()?;
    let tid = index.tid_of(rid)?;
    match store.vectors(Oid(id.catalog), &id.index, rid, Tid(tid), &id.model) {
        Ok(rows) => match rows.first() {
            Some(row) if row.components.dimension() != head.dimension => Some(format!(
                "vectors of {} components, not {}",
                head.dimension,
                row.components.dimension()
            )),
            _ => None,
        },
        Err(e) => Some(e.to_string()),
    }
}

/// Tell if the vectors of the store for one rid of `found` have the
/// dimension of the file.
fn dimension_holds(store: &Store, id: &IndexId, found: &file::Loaded) -> bool {
    let Some(group) = found.state.groups.iter().find(|g| g.live) else {
        return true;
    };
    match store.vectors(
        Oid(id.catalog),
        &id.index,
        group.rid,
        Tid(group.tid),
        &id.model,
    ) {
        Ok(rows) => rows
            .first()
            .is_none_or(|r| r.components.dimension() == found.state.matrix.dim()),
        Err(_) => false,
    }
}

/// The index `state` with its live rows only, and no graph.
fn live_only(state: builtin::State) -> builtin::State {
    let index = Builtin::of(builtin::Settings::default(), builtin::State::default());
    let texts: Vec<Text> = state
        .groups
        .iter()
        .filter(|g| g.live)
        .map(|g| Text {
            rid: g.rid,
            tid: g.tid,
            spans: (g.first..g.first + g.count)
                .map(|r| {
                    let info = state.rows[r as usize];
                    (info.start, info.end)
                })
                .collect(),
            vectors: (g.first..g.first + g.count)
                .map(|r| state.matrix.row(r as usize).to_vec())
                .collect(),
        })
        .collect();
    let (tid, fp) = state.state.unwrap_or((0, 0));
    let _ = index.rebuild(&mut texts.into_iter(), tid, fp);
    index.image()
}

/// Load the index of `entry` from the vectors of the store at `target`.
fn load_from_store(
    shared: &Arc<Shared>,
    store: &Store,
    entry: &Entry,
    target: u64,
    room: usize,
) -> Result<(), Failed> {
    let id = &entry.id;
    let policy = entry.life().policy.clone();
    let consumers = store.outbox_consumers().unwrap_or_default();
    let provider = loaded(&consumers, id, &policy);
    let held = fingerprint(&consumers, id, &policy);
    match &entry.index {
        Index::Builtin(index) => load_builtin(store, id, index, target, held, room)?,
        Index::External(index) => {
            // The load writes the labels of each row at `target`.
            entry.missed().clear();
            load_external(store, id, index.as_ref(), target, held)?;
        }
    }
    let pending = pending_at(shared, store, entry, &policy, target)?;
    let cleared = newest_clear(store, id, target)?;
    {
        let mut life = entry.life();
        life.pending = pending;
        life.cleared = cleared;
        life.stopped = None;
        life.missed = false;
        life.labelled = target;
        life.provider = provider;
    }
    entry.set_pair(Pair { at: target, target });
    Ok(())
}

/// The texts of the store in one upsert of a backend outside the process.
const BATCH: usize = 256;

/// Load the backend outside the process `index` from the vectors of the
/// store at `target`, in batches, so the texts are never all in memory.
/// The index takes its head at the end: a load that stops leaves no head,
/// and the next open loads again. Return the texts and the passages of
/// the load.
pub(crate) fn load_external(
    store: &Store,
    id: &IndexId,
    index: &dyn External,
    target: u64,
    fingerprint: u64,
) -> Result<(usize, usize), Failed> {
    index
        .rebuild(&mut std::iter::empty(), 0, 0)
        .map_err(|e| e.to_string())?;
    index.stepping(target).map_err(|e| e.to_string())?;
    let mut batch: Vec<Text> = Vec::with_capacity(BATCH);
    let mut failed: Option<IndexError> = None;
    let (mut texts, mut passages) = (0, 0);
    store.vectors_as_of(
        Oid(id.catalog),
        &id.index,
        &id.model,
        Tid(target.saturating_add(1)),
        |live| {
            if failed.is_some() {
                return;
            }
            texts += 1;
            passages += live.vectors.len();
            batch.push(text_of_live(&live));
            if batch.len() >= BATCH {
                if let Err(e) = index.upsert(&batch) {
                    failed = Some(e);
                }
                batch.clear();
            }
        },
    )?;
    if let Some(e) = failed {
        return Err(e.to_string().into());
    }
    if !batch.is_empty() {
        index.upsert(&batch).map_err(|e| e.to_string())?;
    }
    index
        .advance(target, fingerprint)
        .map_err(|e| e.to_string())?;
    Ok((texts, passages))
}

/// The text of the live vectors `live` of the store, each vector unit
/// length.
fn text_of_live(live: &zoe_core::LiveVectors) -> Text {
    let mut spans = Vec::with_capacity(live.vectors.len());
    let mut vectors = Vec::with_capacity(live.vectors.len());
    for row in &live.vectors {
        let mut v = row.components.to_f32();
        if !normalize(&mut v) {
            v.iter_mut().for_each(|x| *x = 0.0);
        }
        spans.push((row.start, row.end));
        vectors.push(v);
    }
    Text {
        rid: live.rid,
        tid: live.tid.0,
        spans,
        vectors,
    }
}

/// Load the index `index` of `builtin` from the vectors of the store at
/// `target`, unless they pass `room` bytes.
pub(crate) fn load_builtin(
    store: &Store,
    id: &IndexId,
    index: &Builtin,
    target: u64,
    fingerprint: u64,
    room: usize,
) -> Result<(), Failed> {
    let mut texts = Vec::new();
    let mut bytes = 0usize;
    let mut over = false;
    let mut dim = 0usize;
    store.vectors_as_of(
        Oid(id.catalog),
        &id.index,
        &id.model,
        Tid(target.saturating_add(1)),
        |live| {
            if over {
                return;
            }
            let mut spans = Vec::with_capacity(live.vectors.len());
            let mut vectors = Vec::with_capacity(live.vectors.len());
            for row in &live.vectors {
                let mut v = row.components.to_f32();
                dim = v.len();
                if !normalize(&mut v) {
                    v.iter_mut().for_each(|x| *x = 0.0);
                }
                spans.push((row.start, row.end));
                vectors.push(v);
            }
            bytes += vectors.len() * dim * 4;
            if bytes > room {
                over = true;
                return;
            }
            texts.push(Text {
                rid: live.rid,
                tid: live.tid.0,
                spans,
                vectors,
            });
        },
    )?;
    if over {
        return Err(Failed::Memory(format!(
            "it needs more than {bytes} bytes, past the {room} bytes that vector-memory leaves"
        )));
    }
    index
        .rebuild(&mut texts.into_iter(), target, fingerprint)
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// The keys of the rids that the index of `entry` does not hold and whose
/// live text at `at` has vectors, or is cut into passages.
fn pending_at(
    shared: &Shared,
    store: &Store,
    entry: &Entry,
    policy: &Policy,
    at: u64,
) -> zoe_core::Result<RoaringBitmap> {
    let holds = |rid| entry.index.tid_of(rid).is_some();
    pending_keys(&shared.config, store, &entry.id, &holds, policy, at)
}

/// The keys of the rids that the index `id` does not hold (`holds`) and
/// whose live text at `at` has vectors, or is cut into passages: a scan of
/// the keys of the deltas of the index, and a read of the live text of each
/// such rid. A text has vectors here when its put came after the load read
/// the vectors, or when a crash kept the put from a backend outside the
/// process.
pub(crate) fn pending_keys(
    config: &HolderConfig,
    store: &Store,
    id: &IndexId,
    holds: &dyn Fn(i32) -> bool,
    policy: &Policy,
    at: u64,
) -> zoe_core::Result<RoaringBitmap> {
    let mut pending = RoaringBitmap::new();
    for rid in rids_at(store, id, at, usize::MAX)? {
        if holds(rid) {
            continue;
        }
        let waits = match live_vectors(store, id, rid, at.saturating_add(1))? {
            Live::None => false,
            Live::Text(text) => cuts(config, policy, id.catalog, rid, at, &text),
            Live::Vectors(..) => true,
        };
        if waits {
            pending.insert(key(rid));
        }
    }
    Ok(pending)
}

/// The rids of the index `id` with a delta at or before `at`, in order, at
/// most `most` of them: a scan of the keys of the deltas of the index.
fn rids_at(store: &Store, id: &IndexId, at: u64, most: usize) -> zoe_core::Result<Vec<i32>> {
    let mut rids: Vec<i32> = Vec::new();
    let mut after = TextChange {
        tid: Tid::ZERO,
        catalog: Oid(id.catalog),
        index: id.index.clone(),
        rid: Some(i32::MIN),
    };
    'scan: loop {
        let keys = store.text_keys(Some(&after), SCAN)?;
        for k in &keys {
            let Some(rid) = k.rid else {
                break 'scan;
            };
            if k.catalog.0 != id.catalog || k.index != id.index {
                break 'scan;
            }
            if k.tid.0 <= at && rids.last() != Some(&rid) {
                rids.push(rid);
                if rids.len() >= most {
                    break 'scan;
                }
            }
        }
        match keys.last() {
            Some(last) if keys.len() == SCAN => after = last.clone(),
            _ => break,
        }
    }
    Ok(rids)
}

/// The tid of the newest clear delta of the index `id` at or before `at`,
/// 0 for none.
fn newest_clear(store: &Store, id: &IndexId, at: u64) -> zoe_core::Result<u64> {
    let mut newest = 0;
    let mut after = TextChange {
        tid: Tid::ZERO,
        catalog: Oid(id.catalog),
        index: id.index.clone(),
        rid: None,
    };
    loop {
        let keys = store.text_keys(Some(&after), SCAN)?;
        for k in &keys {
            if k.catalog.0 != id.catalog || k.rid.is_some() || k.index != id.index {
                return Ok(newest);
            }
            if k.tid.0 <= at {
                newest = newest.max(k.tid.0);
            }
        }
        match keys.last() {
            Some(last) if keys.len() == SCAN => after = last.clone(),
            _ => return Ok(newest),
        }
    }
}

/// Take the cap of pack of a writer at the tid of the index. A pack
/// watermark above that tid reloads the index from the store.
fn take_cap(
    shared: &Arc<Shared>,
    store: &Store,
    entry: &Entry,
    target: u64,
    room: usize,
) -> Result<(), Failed> {
    if shared.config.read_only {
        return Ok(());
    }
    let at = entry.pair().at;
    let cap = store.pack_cap(Tid(at));
    let watermark = store.pack_watermark()?.0;
    if watermark > at {
        drop(cap);
        load_from_store(shared, store, entry, target.max(watermark), room)?;
        let at = entry.pair().at;
        entry.life().cap = Some(store.pack_cap(Tid(at)));
        return Ok(());
    }
    entry.life().cap = Some(cap);
    Ok(())
}

/// Read the vectors of the live delta of each pending key of the index of
/// `entry` at its tid, and upsert those that exist.
fn read_pending(shared: &Shared, store: &Store, entry: &Entry) -> zoe_core::Result<()> {
    let at = entry.pair().at;
    let keys: Vec<u32> = entry.life().pending.iter().collect();
    for k in keys {
        let rid = super::rid(k);
        if let Live::Vectors(tid, vectors) = live_vectors(store, &entry.id, rid, at + 1)? {
            if upsert(shared, entry, text_of(rid, tid, vectors)) {
                entry.life().pending.remove(k);
            } else {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Upsert `text` in the index of `entry`, unless it passes the memory.
/// Tell if it did. An upsert past the memory stops the index at its tid.
/// A backend outside the process takes no memory of the bound.
fn upsert(shared: &Shared, entry: &Entry, text: Text) -> bool {
    if entry.index.builtin().is_some() {
        let grows: usize = text.vectors.iter().map(|v| v.len() * 4).sum();
        if used(shared) + grows > shared.config.memory {
            stop_index(entry, "an upsert would pass vector-memory", "");
            return false;
        }
    }
    match entry.index.get().upsert(std::slice::from_ref(&text)) {
        Ok(()) => true,
        Err(e) => {
            fail(entry, Failed::Other(e.to_string()));
            false
        }
    }
}

/// Stop the index of `entry` at its tid after a call or a read that failed.
/// It tries again after a wait.
fn fail(entry: &Entry, failed: Failed) {
    let next = plan_try(entry, &failed);
    stop_index(entry, &failed.why(), &next);
}

/// Stop the index of `entry` at its tid: it steps no more and drops its
/// cap of pack. `next` ends the log line: the words on the next try.
fn stop_index(entry: &Entry, why: &str, next: &str) {
    let mut life = entry.life();
    if life.stopped.is_none() {
        tracing::warn!(
            catalog = format!("{:#x}", entry.id.catalog),
            index = entry.id.index.as_str(),
            model = entry.id.model.as_str(),
            "the vector index stops at its tid: {why}{next}"
        );
    }
    life.stopped = Some(why.to_owned());
    life.cap = None;
}

/// Step the index of `entry` from its tid to `target`, at most
/// `STEP_RIDS` rids. Tell if deltas remain after the step.
fn step(shared: &Arc<Shared>, store: &Store, entry: &Entry, target: u64) -> bool {
    let dropped = {
        let life = entry.life();
        if life.state != IndexState::Ready || life.stopped.is_some() {
            return false;
        }
        life.dropped
    };
    let at = entry.pair().at;
    if target <= at {
        return false;
    }
    if dropped {
        // A dropped index holds no vector: it moves to `target` with no
        // read.
        entry.set_pair(Pair { at: target, target });
        return false;
    }
    let id = &entry.id;
    // The rids of the step, up to the end of the tid of the last one.
    let mut rids: BTreeSet<i32> = BTreeSet::new();
    let mut clear: Option<u64> = None;
    let mut until = target;
    let mut full_at: Option<u64> = None;
    let scanned = store.text_changed_each(Tid(at), Tid(target), |change| {
        if let Some(full) = full_at
            && change.tid.0 > full
        {
            until = full;
            return false;
        }
        if change.catalog.0 == id.catalog && change.index == id.index {
            match change.rid {
                Some(rid) => {
                    rids.insert(rid);
                }
                None => clear = Some(clear.unwrap_or(0).max(change.tid.0)),
            }
            if rids.len() >= STEP_RIDS && full_at.is_none() {
                full_at = Some(change.tid.0);
            }
        }
        true
    });
    if let Err(e) = scanned {
        fail(entry, Failed::read("the log of the deltas", &e));
        return false;
    }
    entry.set_pair(Pair { at, target: until });
    let external = entry.index.external();
    if let Some(index) = external
        && let Err(e) = index.stepping(until)
    {
        fail(entry, Failed::Other(e.to_string()));
        return false;
    }
    let policy = entry.life().policy.clone();
    if clear.is_some() {
        let all = entry.index.rids();
        if let Err(e) = entry.index.get().delete(&all) {
            fail(entry, Failed::Other(e.to_string()));
            return false;
        }
        entry.life().pending.clear();
    }
    for rid in rids {
        // A step that stops keeps its target: the index holds some texts
        // at the target and the others at its tid, and each query replaces
        // the rids of both.
        let live = match live_vectors(store, id, rid, until + 1) {
            Ok(live) => live,
            Err(e) => {
                fail(entry, Failed::read("a text", &e));
                return false;
            }
        };
        let k = key(rid);
        if !matches!(live, Live::Vectors(..))
            && let Err(e) = entry.index.get().delete(&[rid])
        {
            fail(entry, Failed::Other(e.to_string()));
            return false;
        }
        match live {
            Live::None => {
                entry.life().pending.remove(k);
            }
            Live::Text(text) => {
                let pending = cuts(&shared.config, &policy, id.catalog, rid, until, &text);
                let mut life = entry.life();
                if pending {
                    life.pending.insert(k);
                } else {
                    life.pending.remove(k);
                }
            }
            Live::Vectors(tid, vectors) => {
                if !upsert(shared, entry, text_of(rid, tid, vectors)) {
                    return false;
                }
                entry.life().pending.remove(k);
            }
        }
    }
    if let Some(hook) = &shared.config.hooks.before_advance
        && let Err(why) = hook(id)
    {
        fail(entry, Failed::Other(why));
        return false;
    }
    if cap_lost(store, entry) {
        reload(shared, store, entry, target, PACKED);
        return false;
    }
    // The puts of the new fingerprint can still wait in the queue: the index
    // takes it after the drain.
    let held = entry.index.get().state().map_or(0, |(_, fp)| fp);
    if let Err(e) = entry.index.get().advance(until, held) {
        fail(entry, Failed::Other(e.to_string()));
        return false;
    }
    {
        let mut life = entry.life();
        if let Some(c) = clear {
            life.cleared = life.cleared.max(c);
        }
        if let Some(cap) = &life.cap {
            cap.advance(Tid(until));
        }
        // An index that takes a new tid works. A load alone does not tell
        // it: the next step can fail as the last one did.
        life.retry = Retry::default();
    }
    entry.set_pair(Pair {
        at: until,
        target: until,
    });
    until < target
}

/// Refresh the labels of the index outside the process of `entry` at its
/// tid: write again the labels of the rows whose tokens changed since the
/// last refresh, and of the rows whose tokens the host did not give. The
/// host tells the rows from its mirror; while the mirror does not hold the
/// tid, the refresh waits for a later pass. It keeps no lock of the holder
/// while it asks the host or calls the backend.
fn refresh(shared: &Shared, entry: &Entry) {
    let (Some(index), Some(relabelled)) = (entry.index.external(), &shared.config.relabelled)
    else {
        return;
    };
    let at = entry.pair().at;
    let from = {
        let life = entry.life();
        if life.state != IndexState::Ready || life.stopped.is_some() || life.dropped {
            return;
        }
        life.labelled
    };
    if from >= at && entry.missed().is_empty() {
        return;
    }
    let Some(mut rids) = relabelled(entry.id.catalog, from, at) else {
        return;
    };
    let missed = std::mem::take(&mut *entry.missed());
    rids.extend(missed.iter().map(super::rid));
    rids.sort_unstable();
    rids.dedup();
    if let Err(e) = index.relabel(&rids) {
        *entry.missed() |= missed;
        fail(entry, Failed::Other(e.to_string()));
        return;
    }
    entry.life().labelled = at;
}

/// Drop the index of `entry` while the rows of the follower among
/// `consumers` name more than one provider of its model: the store can hold
/// vectors of each of them. The queries read the store until
/// `follow_provider` loads the index. Tell if the rows name more than one.
///
/// A read-only open writes nothing in a backend outside the process, so
/// such an index stays unavailable.
fn drop_mixed(shared: &Shared, entry: &Entry, consumers: &[Consumer]) -> bool {
    let id = &entry.id;
    if marks::providers(consumers, id.catalog, &id.model).len() < 2
        || (shared.config.read_only && entry.index.external().is_some())
    {
        return false;
    }
    if !std::mem::replace(&mut entry.life().mixed, true) {
        drop_index(shared, entry);
    }
    entry.life().state = IndexState::Ready;
    true
}

/// Drop the vectors of the index of `entry`, when the store holds vectors of
/// another provider. A query that started before the drop ends first.
/// Then each query reads the live vectors of the store, until the index
/// loads again from the store after the pass of the follower. The index
/// holds no cap of pack, and its file goes, so an open after a crash loads
/// from the store.
fn drop_index(shared: &Shared, entry: &Entry) {
    let before = {
        let _pair = entry.pair.write().unwrap_or_else(PoisonError::into_inner);
        let mut life = entry.life();
        life.pending.clear();
        life.cap = None;
        life.stopped = None;
        life.save_due = false;
        std::mem::replace(&mut life.dropped, true)
    };
    if !before {
        tracing::warn!(
            catalog = format!("{:#x}", entry.id.catalog),
            index = entry.id.index.as_str(),
            model = entry.id.model.as_str(),
            "the store can hold vectors of another provider of the model: the vector index \
             drops its vectors until the pass of the follower ends, and its queries read the \
             vectors of the store"
        );
    }
    remove_file(shared, entry);
    if let Err(e) = entry.index.get().rebuild(&mut std::iter::empty(), 0, 0) {
        tracing::warn!(
            catalog = format!("{:#x}", entry.id.catalog),
            index = entry.id.index.as_str(),
            model = entry.id.model.as_str(),
            "the vector index does not drop its vectors in its backend: {e}"
        );
    }
}

/// Remove the file of the index of `entry` in `builtin`, whose vectors can
/// be of another provider.
fn remove_file(shared: &Shared, entry: &Entry) {
    if entry.index.builtin().is_some()
        && !shared.config.read_only
        && let Some(path) = own_path(&shared.config, &entry.id)
        && let Err(e) = std::fs::remove_file(&path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(path = %path.display(), "the file of the vector index does not go: {e}");
    }
}

/// Follow the provider of the vectors of the index of `entry`. While the
/// rows of the follower name more than one provider, the index is dropped.
/// When they name one again, or when the live consumer of the follower has
/// another provider than the index records, the pass of the follower ended:
/// the index drops its vectors, if it did not yet, and loads again from the
/// store at `target`. Until the load ends, its queries read the store. So an
/// index that is unavailable loads again when a pass ends.
fn follow_provider(
    shared: &Arc<Shared>,
    store: &Store,
    entry: &Entry,
    consumers: &[Consumer],
    target: u64,
) {
    if drop_mixed(shared, entry, consumers) {
        return;
    }
    let (policy, recorded, mixed) = {
        let life = entry.life();
        if life.state == IndexState::Loading {
            return;
        }
        (life.policy.clone(), life.provider, life.mixed)
    };
    let Some(now) = followed(consumers, &entry.id, &policy) else {
        return;
    };
    match recorded {
        _ if mixed => {}
        Some(p) if p == now => return,
        // The first pass of the follower put its vectors through the
        // drain. An index that is unavailable did not take them.
        None => {
            let mut life = entry.life();
            life.provider = Some(now);
            if life.state != IndexState::Ready {
                life.state = IndexState::Loading;
            }
            return;
        }
        Some(_) => {}
    }
    tracing::info!(
        catalog = format!("{:#x}", entry.id.catalog),
        index = entry.id.index.as_str(),
        model = entry.id.model.as_str(),
        "the pass of the follower ended, and the store holds the vectors of one provider: the \
         vector index loads again from the store"
    );
    if entry.life().dropped {
        // An eviction or a failure keeps the file, with the vectors of the
        // provider that the index records.
        remove_file(shared, entry);
    } else {
        drop_index(shared, entry);
    }
    {
        let mut life = entry.life();
        life.state = IndexState::Ready;
        life.provider = Some(now);
        life.mixed = false;
    }
    let others = used(shared).saturating_sub(entry.index.bytes());
    let room = shared.config.memory.saturating_sub(others);
    let result = load_from_store(shared, store, entry, target, room)
        .and_then(|()| take_cap(shared, store, entry, target, room))
        .and_then(|()| read_pending(shared, store, entry).map_err(Failed::from));
    match result {
        Ok(()) => entry.life().dropped = false,
        Err(failed) => refuse(entry, failed),
    }
}

/// Drain the puts of the follower.
fn drain(shared: &Arc<Shared>, store: &Store) {
    let puts: Vec<Put> = shared.lock().handed.drain(..).collect();
    if puts.is_empty() {
        return;
    }
    // A put can follow a policy that this pass did not read yet.
    read_policies(shared, store);
    for put in puts {
        let id = IndexId {
            catalog: put.catalog,
            index: put.index.clone(),
            model: put.model.clone(),
        };
        let Some(entry) = shared.lock().entries.get(&id).cloned() else {
            continue;
        };
        guard(&entry, || drain_put(shared, store, &entry, &put));
    }
}

/// Take one put of the follower in the index of `entry`. An index that is
/// stopped takes none: it reads its pending keys again when it steps again,
/// and `missed` tells it of any other put.
fn drain_put(shared: &Shared, store: &Store, entry: &Entry, put: &Put) {
    let (ready, stopped, wanted, other) = {
        let life = entry.life();
        let ready = life.state == IndexState::Ready && !life.dropped;
        (
            ready,
            life.stopped.is_some(),
            life.fingerprint(),
            ready && life.provider.is_some_and(|p| p != put.provider),
        )
    };
    if other {
        drop_index(shared, entry);
        return;
    }
    if !ready {
        return;
    }
    let at = entry.pair().at;
    if put.tid > at {
        return;
    }
    let k = key(put.rid);
    let held = entry.index.get().state().map_or(0, |(_, fp)| fp);
    let pending = entry.life().pending.contains(k);
    if held == wanted && !pending {
        return;
    }
    if !stopped {
        match live_vectors(store, &entry.id, put.rid, at + 1) {
            Ok(Live::Vectors(tid, vectors)) if tid == put.tid => {
                if upsert(shared, entry, text_of(put.rid, tid, vectors)) {
                    entry.life().pending.remove(k);
                }
            }
            Ok(_) => {}
            Err(e) => fail(entry, Failed::read("a text", &e)),
        }
    }
    let mut life = entry.life();
    if life.stopped.is_some() && !pending {
        life.missed = true;
    }
}

/// Tell if a pack passed the cap of the index of `entry`. Such a pack
/// started before the cap, and can have removed a delta before the step
/// read it. A pack moves its watermark before its first removal, so the
/// check after the reads of a step finds it.
fn cap_lost(store: &Store, entry: &Entry) -> bool {
    let cap = entry.life().cap.as_ref().map(PackCap::tid);
    cap.is_some_and(|cap| store.pack_watermark().is_ok_and(|w| w > cap))
}

/// Reload an index whose cap a pack passed.
fn check_cap(shared: &Arc<Shared>, store: &Store, entry: &Entry, target: u64) {
    if shared.config.read_only {
        return;
    }
    let at = entry.pair().at;
    let cap_tid = {
        let life = entry.life();
        if life.state != IndexState::Ready {
            return;
        }
        match (&life.cap, &life.stopped) {
            (Some(cap), None) => Some(cap.tid().0),
            // A stopped index loads again when a pack passes its tid. An
            // index outside the process opens again after its wait.
            (None, Some(_)) if entry.index.builtin().is_some() => Some(at),
            _ => None,
        }
    };
    let Some(cap_tid) = cap_tid else {
        return;
    };
    let Ok(watermark) = store.pack_watermark() else {
        return;
    };
    if watermark.0 <= cap_tid {
        return;
    }
    reload(shared, store, entry, target, PACKED);
}

/// Load the index of `entry` again from the store at `target`: `why` tells
/// the reason in the log. The queries wait for the load.
fn reload(shared: &Arc<Shared>, store: &Store, entry: &Entry, target: u64, why: &str) {
    tracing::warn!(
        catalog = format!("{:#x}", entry.id.catalog),
        index = entry.id.index.as_str(),
        model = entry.id.model.as_str(),
        "{why}: it loads again from the store"
    );
    entry.life().state = IndexState::Loading;
    let others = used(shared).saturating_sub(entry.index.bytes());
    let room = shared.config.memory.saturating_sub(others);
    let result = load_from_store(shared, store, entry, target, room)
        .and_then(|()| take_cap(shared, store, entry, target, room))
        .and_then(|()| read_pending(shared, store, entry).map_err(Failed::from));
    match result {
        Ok(()) => entry.life().state = IndexState::Ready,
        Err(failed) => refuse(entry, failed),
    }
}

/// Start the build of a graph of `entry` in the background, when one is
/// due and fits in the memory.
fn plan_build(shared: &Arc<Shared>, entry: &Arc<Entry>) {
    let Some(index) = entry.index.builtin() else {
        return;
    };
    if entry.building.load(Ordering::Relaxed) {
        return;
    }
    {
        let life = entry.life();
        if life.state != IndexState::Ready
            || life.dropped
            || !life.graph.rest(Instant::now()).is_zero()
        {
            return;
        }
    }
    let copy = index.bytes() <= shared.config.memory / 2;
    let Some(job) = index.plan(copy) else {
        return;
    };
    let bytes = job.bytes();
    if used(shared) + bytes > shared.config.memory {
        let mut life = entry.life();
        if !life.warned {
            life.warned = true;
            tracing::warn!(
                catalog = format!("{:#x}", entry.id.catalog),
                index = entry.id.index.as_str(),
                model = entry.id.model.as_str(),
                "the graph of the vector index needs {bytes} bytes, past vector-memory"
            );
        }
        return;
    }
    entry.life().reserved = bytes;
    entry.building.store(true, Ordering::Relaxed);
    let building = Building {
        shared: Arc::clone(shared),
        entry: Arc::clone(entry),
    };
    let spawned = thread::Builder::new()
        .name("zoe-vectors-graph".to_owned())
        .spawn(move || building.run(job));
    if let Ok(handle) = spawned {
        let mut inner = shared.lock();
        inner.builds.retain(|b| !b.is_finished());
        inner.builds.push(handle);
    }
}

/// A build of a graph in the background. Its drop gives the memory of the
/// build back and lets the next build start, whatever the way that the
/// build ends: also a panic, and a thread that does not start.
struct Building {
    shared: Arc<Shared>,
    entry: Arc<Entry>,
}

impl Drop for Building {
    fn drop(&mut self) {
        self.entry.life().reserved = 0;
        self.entry.building.store(false, Ordering::Relaxed);
        self.shared.signal.wake();
    }
}

impl Building {
    /// Build the graph of `job` in this thread and swap it in. After a
    /// panic, the index keeps its answers, and the next build waits.
    fn run(self, job: builtin::Job) {
        let _one = self
            .shared
            .config
            .builds
            .map(|lock| lock.lock().unwrap_or_else(PoisonError::into_inner));
        let started = Instant::now();
        if catch_unwind(AssertUnwindSafe(|| self.build(job, started))).is_ok() {
            return;
        }
        let id = &self.entry.id;
        let took = started.elapsed();
        let wait = self.entry.life().graph.fail(Instant::now(), took);
        tracing::error!(
            catalog = format!("{:#x}", id.catalog),
            index = id.index.as_str(),
            model = id.model.as_str(),
            "the build of the graph of the vector index panicked; {}",
            next_try(wait)
        );
    }

    fn build(&self, job: builtin::Job, started: Instant) {
        let (shared, entry) = (&self.shared, &self.entry);
        if let Some(hook) = &shared.config.hooks.before_graph {
            hook(&entry.id);
        }
        let Some(built) = job.run(&shared.cancel) else {
            return;
        };
        if let Some(index) = entry.index.builtin()
            && index.swap(built)
        {
            let (rows, graph_rows, _) = index.rows();
            tracing::info!(
                catalog = format!("{:#x}", entry.id.catalog),
                index = entry.id.index.as_str(),
                model = entry.id.model.as_str(),
                rows,
                graph_rows,
                seconds = started.elapsed().as_secs_f64(),
                "the graph of the vector index is built"
            );
            let mut life = entry.life();
            life.save_due = true;
            life.graph = Retry::default();
        }
    }
}

/// Write the file of each index whose build ended, or of every ready index
/// at a clean close. A read-only holder and a holder with no directory
/// write nothing.
fn save_all(shared: &Arc<Shared>, store: &Store, closing: bool) {
    let config = &shared.config;
    if config.read_only || store.is_encrypted() {
        return;
    }
    let entries: Vec<Arc<Entry>> = shared.lock().entries.values().cloned().collect();
    for entry in entries {
        guard(&entry, || save(config, &entry, closing));
    }
}

/// Write the file of the index of `entry`, when it is due or at a clean
/// close.
fn save(config: &HolderConfig, entry: &Entry, closing: bool) {
    let Some(index) = entry.index.builtin() else {
        return;
    };
    let Some(path) = own_path(config, &entry.id) else {
        return;
    };
    let pending = {
        let mut life = entry.life();
        if life.state != IndexState::Ready || life.dropped || (!closing && !life.save_due) {
            return;
        }
        life.save_due = false;
        life.pending.clone()
    };
    let image = index.image();
    if let Err(e) = file::save(&path, &image, &pending) {
        tracing::warn!(path = %path.display(), "the file of the vector index does not write: {e}");
    }
}
