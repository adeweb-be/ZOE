//! Pack: the removal of the records that no reader at or after the pack
//! tid needs.
//!
//! A pack at `at` packs at T, the lower of `at` and the last tid. It keeps
//! every record after T. For each object that a reader at or after T can
//! reach, it also keeps the newest record at or before T. It removes all
//! the other records at or before T, with their blob records, and then
//! their blob files.
//!
//! The pack runs in four parts:
//!
//! 1. Under the commit sequencer, it reads the last tid, and from then on
//!    each finish notes the oids that it writes.
//! 2. The mark: the roots are the root object and every object that a
//!    record after T and up to that last tid refers to. From each root,
//!    the mark follows the references of the newest record at or before
//!    T. The references come from `zoe_pickle::persistent_ids`, never from
//!    an unpickler. Weak references and references into another database
//!    keep nothing. A record of the mark that does not decode fails the
//!    pack before it removes anything. So does a store that has records at
//!    or before T and no root object: `NoRoot`. Without the root object,
//!    the pack would take the older objects for garbage. A deletion is no
//!    root object. A record of the root object after T is enough.
//! 3. The batches: a scan of the record keys in key order selects the next
//!    records to remove, at most `batch` of them, the oldest record of an
//!    oid first. One backend write transaction removes them, their blob
//!    records, and lowers the oid count of their transaction rows or
//!    removes the rows that keep no record. The row at T stays, with an
//!    oid count of 0 when the pack removes all its records. The first
//!    batch also writes `pack_watermark`: T, or the watermark that the
//!    store holds then when that one is higher.
//!
//! 4. The empty rows: after the last batch of records, the pack removes
//!    each transaction row before T whose oid count is 0, at most `batch`
//!    rows in one backend write. These are the rows of the commits that
//!    wrote no record, such as a commit of KV namespace writes only (ADR
//!    0043). The row at T stays, so a pack at the last tid keeps the last
//!    transaction, which a later backup and the clients name. A row with
//!    an oid count of 0 and keys in the transaction index is `CorruptTxn`,
//!    and the pack stops before it removes it.
//!
//! A pack keeps every transaction row at or after the lowest position of
//! the live consumers of the feed (ADR 0064, section 5), also a row that
//! keeps no record. Each write that can remove a row reads that position
//! in the write, so a consumer that subscribes before the write keeps its
//! rows, and one that subscribes after it finds its row gone. Pack never
//! reads the table `outbox`.
//!
//! A pack holds in memory the reachable oids of the mark, one batch of
//! selected records or text deltas, the clear deltas that it removes, and
//! `kept_tids`: one tid for each transaction at or before T that keeps a
//! delta. For a large catalog that set can hold millions of tids.
//!
//! A finish during the pack writes records after T only, so the records
//! that the mark reads do not change. Before each batch, under the commit
//! sequencer, the pack reads the records that the finishes noted and marks
//! what they refer to. No finish can come between that mark and the
//! removal. So a record committed during the pack that links an object
//! again keeps it, if the record is durable before the batch that removes
//! the object.
//!
//! The blob files go after their blob records. Before the backend commit
//! of a batch, an intent file in `blobs/tmp/` names the blob files that
//! the batch can orphan. After the commit, the pack removes the files,
//! syncs their directories and removes the intent file. A crash between
//! the commit and the removal leaves the intent file, and the next open
//! removes the files that have no blob record.
//!
//! `Store::pack_until` stops a pack between two batches. It checks its
//! stop after each batch only, never during the mark or inside a batch.
//! So each batch stays one backend write, whole or absent, and a later
//! pack at the same tid removes what the stopped pack left.
//!
//! `Store::pack_as` and `Store::pack_with_steps`, the packs of a server,
//! also look at their stop each `LOOK` objects or rows that they read: in
//! the mark, in the scans that select the rows of a batch, and in the marks
//! of the finishes. No look comes between the start of a backend write and
//! its end. A stop in the first mark leaves each row that the mark reads:
//! the pack only closed the windows that are due and folded the log. A later
//! stop leaves whole batches.
//!
//! A pack that wrote its watermark and did not end is open
//! (`Store::open_pack`): records at or before the watermark can still be
//! there. A standby packs after its leader, and `Store::missed_pack` tells
//! which pack it did not end. The server gives the lead away only without
//! such a pack (ADR 0075, section 5).
//!
//! The steps (ADR 0066, section 8). A step is one batch. `Store::pack` and
//! `Store::pack_until` run in steps of at most `Options::pack_step` rows,
//! and pause `Options::pack_pause` after each step, with no lock and no
//! backend transaction held, so the commits that waited run. A pause is
//! at most `MAX_PACK_PAUSE`, and the stop runs after it. A wake of the
//! `PackWaker` of the store ends a pause at once, so a stop with a wake
//! ends the pack at once. A commit waits for at most one step. The mark
//! is not cut into steps: it holds no lock. `Store::pack_full` runs the
//! full pack of `zoe pack`: batches of 1,000 and no pause. The steps and
//! the batches remove the same rows, so a pack in steps and a full pack
//! at one tid leave the same store. No size of a step makes the pack
//! reserve memory for that size: a step holds the rows that it removes.
//! A pack keeps its state in memory only: the next pack marks again.
//!
//! Each batch runs in a `tracing` span `pack_batch`, with the field
//! `records`, the number of records that it removes. The span changes
//! nothing of what the batch removes.
//!
//! A dry run (`Store::pack_dry_run`) runs the mark and the selection of a
//! pack. It adds each selected record to the report and removes nothing.
//! It writes nothing. With no commit between them, the report of the dry
//! run equals the report of the pack.
//!
//! The text deltas (ADR 0060, section 4) go in batches of their own,
//! before the batches of the records. Pack keeps every delta after T. A
//! text delta at or before T that is dead at T goes: it is before the
//! newest clear delta of its index at or before T. Every clear delta of
//! the index at or before T goes too. Of the other text deltas at or
//! before T of one key, pack keeps the newest and removes the others, and
//! it removes that newest one too when it is an unindex. With garbage
//! collection, the deltas at or before T of a catalog that the mark does
//! not reach go too. The batches remove the text deltas in key order, and
//! the clear deltas in the last batch of the deltas, so a stop or a crash
//! between two batches never brings a dead text delta back. Pack notes the
//! tids of the deltas at or before T that it keeps, and a transaction row
//! stays while it keeps a record or a delta. A delta whose frame fails
//! stops the pack with `CorruptText`.
//!
//! The write that removes a text delta removes its rows of `vectors` too
//! (ADR 0071, section 8), with or without garbage collection, in a step
//! and in a full pack. Pack never decodes a vector. The rows of `vectors`
//! count toward the bound of a step: a delta goes in one step with its
//! vectors, so a step that would pass the bound with the vectors of the
//! next delta ends before that delta, and a step holds at least one
//! delta. A pack with a retention window moves the delta into the window
//! and removes its vectors for good: the window holds no vector. A dry run
//! counts the vectors.
//!
//! The text indexes of the process hold a `PackCap` each. A pack packs at
//! the lowest tid of the caps at most, so it never removes an unindex that
//! a live text index has not applied.
//!
//! A store with `Options::pack_gc` false packs without garbage collection,
//! as the `pack-gc` of FileStorage does. Such a pack has no mark and reads
//! no reference. It keeps every record after T. Of each object, it keeps
//! the newest record at or before T, whether a reader can reach the object
//! or not. When that record is a deletion, the object goes: the pack
//! removes each record of the object at or before T. It removes every
//! other record at or before T. The batches, the watermark, the intent
//! files of the blob files and the stop between batches stay the same. A
//! dry run of such a store reports what such a pack removes.
//!
//! The pack of a fork packs its overlay (ADR 0063, section 7). A pack at
//! the fork tid F or before removes nothing and writes nothing. Else T is
//! after F. The mark reads the graph through the fork: the overlay first,
//! then the base as of F. The scans read the record keys, the text deltas
//! and the transaction rows of the overlay alone, and each batch removes
//! rows of the overlay alone, so no byte of the base changes. The rules
//! above apply to the records of the overlay, with one more: an oid that
//! the base holds at or before F keeps its newest record of the overlay at
//! or before T, also when no reader can reach it and when it is a
//! deletion. Without it, the record of the base would read again. The
//! rules of the deltas apply to the deltas of the overlay, with one more:
//! a delta of the overlay that hides a delta of the base stays. That is the
//! newest text delta of a key, when the rules remove it (an unindex, or a
//! catalog that the mark does not reach) and the base holds a delta of the
//! key at or before F; and the newest clear delta of an index, when the
//! base holds a text delta of the index at or before F. The overlay keeps
//! its own `pack_watermark`.
//!
//! The marks (ADR 0066, section 7, `keep.rs`). A record that a batch would
//! remove and that a mark names moves into `pack_kept`, in the same write:
//! the frame of its record and of its blob record, byte for byte, with the
//! pack tid. Its blob file stays, and the values of its derivations go. The
//! rule is the same with and without garbage collection. After the batches
//! of the records, the pack removes each kept revision that no mark names,
//! with its blob file behind an intent file. A finish during the pack notes
//! its keeps and its releases with its oids, and each batch and each step
//! of that sweep reads them under the commit sequencer, after the marks of
//! the table, in the order of their commits. With `Options::pack_keep`
//! false, the pack obeys only the noted keeps: it first removes every mark
//! of the table that no noted keep sets again, then moves and sweeps as if
//! only the noted marks existed. A store without a mark packs row for row
//! as without this rule, and creates no table.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use zoe_pickle::{PersistentId, decode_class_name, persistent_ids};

use crate::backend::{Backend, TxnMeta, Windowed, WriteTxn};
use crate::clock::Waiter;
use crate::error::{Result, ZoeError};
use crate::format::text as keys;
use crate::format::window::WindowHeader;
use crate::kv::millis;
use crate::lock;
use crate::mark::Keeping;
use crate::store::Store;
use crate::stream::Note;
use crate::types::{Oid, Tid};

mod keep;
mod window;

pub use window::{PackRevert, PackWindow, WindowCheck, WindowFinding, WindowsClosed};

/// The oid of the root object.
const ROOT: Oid = Oid(0);

/// The number of records, or of text deltas, that the full pack removes
/// in one batch.
const BATCH: usize = 1000;

/// The most rows of one step of a pack by default (ADR 0066, section 8).
pub(crate) const DEFAULT_STEP: usize = 100;

/// The pause after each step of a pack by default.
pub(crate) const DEFAULT_PAUSE: Duration = Duration::from_millis(2);

/// The longest pause after a step of a pack. A longer `Options::pack_pause`
/// pauses this long, so a pack never holds the lock of a pack for ever.
pub const MAX_PACK_PAUSE: Duration = Duration::from_secs(1);

/// The time between two looks of a pack at the confirmed tid.
const CONFIRMED: Duration = Duration::from_millis(10);

/// The number of objects or rows that a pack reads between two looks at its
/// stop.
const LOOK: usize = 1024;

/// The number of record keys that one read of the key scan asks for.
const KEY_CHUNK: usize = 4096;

/// The number of rows of `text_deltas` that one read of the scan of the
/// deltas asks for.
const DELTA_CHUNK: usize = 1024;

/// What a pack removed. A dry run gives the same report for what a pack
/// would remove.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackReport {
    /// The number of records that the pack removed.
    pub records: u64,
    /// The size of the pickles of these records, in bytes.
    pub bytes: u64,
    /// The number of objects that lost their last record.
    pub objects: u64,
    /// The number of blob records that the pack removed with their files.
    pub blobs: u64,
    /// The size of these blob files, in bytes.
    pub blob_bytes: u64,
    /// The removed records by class. The key is `module.name` from the
    /// class pickle, or [`PackReport::UNKNOWN_CLASS`]. The map has one
    /// entry for each class, so it grows with the number of classes, not
    /// with the number of records.
    pub by_class: BTreeMap<String, ClassTotals>,
    /// The number of text deltas that the pack removed, unindexes
    /// included.
    pub text_deltas: u64,
    /// The number of clear deltas that the pack removed.
    pub clear_deltas: u64,
    /// The number of values of derivations that the pack removed with
    /// their records (ADR 0064, section 8).
    pub derivations: u64,
    /// The number of rows of `vectors` that the pack removed with their
    /// text deltas (ADR 0071, section 8), as the plan of each step counted
    /// them.
    pub vectors: u64,
    /// The bytes of the stored frames of these rows.
    pub vector_bytes: u64,
    /// The number of marked records that the pack moved into `pack_kept`
    /// (ADR 0066, section 7). `records` does not count them.
    pub kept: u64,
    /// The size of the pickles of these records, in bytes.
    pub kept_bytes: u64,
    /// The number of marks that the pack removed: only a pack with
    /// `Options::pack_keep` false removes marks.
    pub marks: u64,
    /// The pack tid of the retention window that the pack moved its rows
    /// into, or `None` when it removed them for good (ADR 0066, section
    /// 1). The other fields count the rows that it moved as removed.
    pub window: Option<Tid>,
}

impl PackReport {
    /// The `by_class` key of a record that gives no class name: a
    /// deletion, a record of a persistent class, and a record whose class
    /// pickle does not decode. The key holds no dot, so no `module.name`
    /// key is equal to it.
    pub const UNKNOWN_CLASS: &str = "<unknown>";
}

/// What a pack removed of one class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClassTotals {
    /// The number of records.
    pub records: u64,
    /// The size of their pickles, in bytes.
    pub bytes: u64,
}

/// The tid, the oids and the ops of the marks of each finish that a pack
/// must read: the key of each mark, and true for a keep.
type Noted = Vec<(Tid, Vec<Oid>, Vec<(Vec<u8>, bool)>)>;

/// The state that a pack shares with the finishes of its store.
#[derive(Debug)]
pub(crate) struct PackState {
    /// A pack holds this lock from start to end, so one pack runs at a
    /// time.
    running: Mutex<()>,
    /// The tid, the oids and the marks of each finish since the pack
    /// started. It is `None` when no pack runs.
    written: Mutex<Option<Noted>>,
    /// The tid of each `PackCap` that a holder holds.
    caps: Arc<Mutex<Caps>>,
    /// The tid of the last pack that ended since the open. A pack that a
    /// crash stopped leaves its watermark and records at or before it.
    ended: AtomicU64,
    /// The highest tid of a pack that raised the watermark since the open.
    began: AtomicU64,
    /// The highest tid of a pack of the leader that this standby must run,
    /// or `Tid::ZERO`.
    due: AtomicU64,
    /// The waiter of the pauses between two steps, from the store clock.
    /// The open makes it, and the store keeps it for its life, so a wake
    /// before a pause is not lost, and a wake calls no method of the
    /// clock.
    pause: PackWaker,
    /// The test hook of the steps.
    #[cfg(feature = "testing")]
    hook: Mutex<StepHook>,
}

/// The handle that ends the pause between two steps of a pack or of a
/// close of the windows of one store (ADR 0066, section 8). It holds no
/// share of the store. A caller that sets the stop of a pack calls
/// `wake`, so the pack calls its stop at once, not at the end of the
/// pause.
#[derive(Clone)]
pub struct PackWaker(Arc<dyn Waiter>);

impl PackWaker {
    /// End the pause that runs, or make the next pause end at once. The
    /// pack then calls its stop and goes on when the stop returns false.
    pub fn wake(&self) {
        self.0.wake();
    }
}

impl std::fmt::Debug for PackWaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PackWaker")
    }
}

/// The kind of the rows of one step of a pack or of a close, as the test
/// hook of the steps gets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepKind {
    /// Records that the step removes or moves, kept revisions included.
    Records,
    /// Text deltas.
    Deltas,
    /// The clear deltas: the last step of the deltas holds each one.
    Clears,
    /// Marks that a pack with `Options::pack_keep` false removes.
    Marks,
    /// Kept revisions that no mark names.
    Kept,
    /// Transaction rows that keep no record.
    EmptyRows,
    /// The headers of the windows that the close finds due.
    Headers,
    /// Rows of windows without a header that the close removes.
    Window,
}

/// The test hook of the steps: it runs in each step under the commit
/// sequencer, before the backend commit, with the kind and the number of
/// the rows of the step.
#[cfg(feature = "testing")]
#[derive(Default)]
struct StepHook(Option<Arc<dyn Fn(StepKind, usize) + Send + Sync>>);

#[cfg(feature = "testing")]
impl std::fmt::Debug for StepHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.is_some() {
            "StepHook(set)"
        } else {
            "StepHook(none)"
        })
    }
}

impl PackState {
    /// Return the state of a store with no pack, whose pauses wait on
    /// `waiter`.
    pub(crate) fn new(waiter: Arc<dyn Waiter>) -> Self {
        Self {
            running: Mutex::default(),
            written: Mutex::default(),
            caps: Arc::default(),
            ended: AtomicU64::new(0),
            began: AtomicU64::new(0),
            due: AtomicU64::new(0),
            pause: PackWaker(waiter),
            #[cfg(feature = "testing")]
            hook: Mutex::default(),
        }
    }

    /// Set the test hook of the steps.
    #[cfg(feature = "testing")]
    pub(crate) fn set_hook(&self, hook: Option<Arc<dyn Fn(StepKind, usize) + Send + Sync>>) {
        lock(&self.hook).0 = hook;
    }

    /// Run the test hook of the steps for a step of `rows` rows of `kind`.
    /// The caller holds the commit sequencer.
    #[cfg(feature = "testing")]
    fn step(&self, kind: StepKind, rows: usize) {
        let hook = lock(&self.hook).0.clone();
        if let Some(hook) = hook {
            hook(kind, rows);
        }
    }

    /// Do nothing: a build without the test hook.
    #[cfg(not(feature = "testing"))]
    fn step(&self, _kind: StepKind, _rows: usize) {}
}

/// The steps of a pack or of a close (ADR 0066, section 8): the most rows
/// of a step, and what runs after each step: the pause, then the stop.
pub(super) struct Steps<'s, F> {
    store: &'s Store,
    /// The most rows of a step, 1 or more.
    pub(super) size: usize,
    /// The pause after each step, at most `MAX_PACK_PAUSE`.
    pause: Duration,
    /// The stop: true ends the pack or the close with `Closed`.
    stop: F,
    /// The stop inside the mark and the scans of a pack. It says false for
    /// a pack that stops between two steps only.
    ends: &'s dyn Fn() -> bool,
    /// True to collect garbage.
    garbage: bool,
}

impl<'s, F: FnMut() -> bool> Steps<'s, F> {
    /// Return the steps of at most `size` rows, a size of 0 is 1, with a
    /// pause of `pause`, at most `MAX_PACK_PAUSE`, and the stop `stop`.
    pub(super) fn new(store: &'s Store, size: usize, pause: Duration, stop: F) -> Self {
        Steps {
            store,
            size: size.max(1),
            pause: pause.min(MAX_PACK_PAUSE),
            stop,
            ends: &|| false,
            garbage: store.pack_gc,
        }
    }

    /// End a step: pause with no lock and no backend transaction held,
    /// then fail with `Closed` when the stop returns true. A wake of the
    /// `PackWaker` of the store ends the pause at once, so a stop with a
    /// wake does not wait for the pause. A pause can also end early for
    /// another reason: a waiter can return before its timeout.
    pub(super) fn ended(&mut self) -> Result<()> {
        if !self.pause.is_zero() {
            self.store.pack_waker().0.wait(self.pause);
        }
        if (self.stop)() {
            return Err(ZoeError::Closed);
        }
        Ok(())
    }

    /// Wait until the standby of the store confirmed each commit up to
    /// `last`: the fold takes no commit before that (ADR 0075, section 3).
    /// Fail with `Closed` when the stop returns true.
    fn confirmed(&mut self, last: Tid) -> Result<()> {
        while self.store.backend.confirmed() < last {
            self.store.pack_waker().0.wait(CONFIRMED);
            if (self.stop)() {
                return Err(ZoeError::Closed);
            }
        }
        Ok(())
    }
}

/// The tids of the caps of the packs of one store, by id of the cap. The
/// mutex of the caps is held with no other lock taken under it.
#[derive(Debug, Default)]
struct Caps {
    next: u64,
    tids: HashMap<u64, Tid>,
}

/// A cap of the packs of a store: while a holder holds it, a pack of the
/// store packs at the tid of the cap at most. The holder moves the cap
/// forward with `advance`, and the drop releases it.
///
/// A text index holds one (ADR 0060, section 4): a live index at the tid
/// up to which it holds the deltas, a rebuild at the tid from which it
/// reads them. So a pack never removes an unindex that the index has not
/// applied.
///
/// A pack reads the caps when it starts, so a cap holds only the packs
/// that start after it. A cap taken while a pack runs does not hold that
/// pack: the pack can remove an unindex after the tid of the cap. The
/// pack writes `pack_watermark` with or before its first removal. So the
/// holder reads `Store::pack_watermark` again after it catches up, and
/// rebuilds its index when the watermark is above the tid of its cap.
#[derive(Debug)]
pub struct PackCap {
    caps: Arc<Mutex<Caps>>,
    id: u64,
}

impl PackCap {
    /// Move the cap forward to `tid`. A tid before the tid of the cap
    /// changes nothing.
    pub fn advance(&self, tid: Tid) {
        if let Some(cap) = lock(&self.caps).tids.get_mut(&self.id) {
            *cap = (*cap).max(tid);
        }
    }

    /// Return the tid of the cap.
    pub fn tid(&self) -> Tid {
        lock(&self.caps)
            .tids
            .get(&self.id)
            .copied()
            .unwrap_or(Tid::ZERO)
    }
}

impl Drop for PackCap {
    fn drop(&mut self) {
        lock(&self.caps).tids.remove(&self.id);
    }
}

impl PackState {
    /// Return the lower of `at` and the tid of each cap.
    fn capped(&self, at: Tid) -> Tid {
        lock(&self.caps)
            .tids
            .values()
            .fold(at, |at, &cap| at.min(cap))
    }

    /// Note that the store holds what a whole pack at `tid` leaves.
    pub(crate) fn end(&self, tid: Tid) {
        self.ended.fetch_max(tid.0, Ordering::AcqRel);
        let done = |due| (due <= tid.0).then_some(0);
        let _ = self
            .due
            .try_update(Ordering::AcqRel, Ordering::Acquire, done);
    }

    /// Return the tid of the last whole pack since the open, or
    /// `Tid::ZERO`.
    pub(crate) fn ended(&self) -> Tid {
        Tid(self.ended.load(Ordering::Acquire))
    }

    /// Note that the pack at `tid` raises the watermark.
    fn begin(&self, tid: Tid) {
        self.began.fetch_max(tid.0, Ordering::AcqRel);
    }

    /// Return the tid of the pack that raised the watermark since the open
    /// and that is not at its end. The pack can still run.
    pub(crate) fn unended(&self) -> Option<Tid> {
        let began = Tid(self.began.load(Ordering::Acquire));
        (began > self.ended()).then_some(began)
    }

    /// Note that the leader of this standby packed at `tid`.
    pub(crate) fn owes(&self, tid: Tid) {
        self.due.fetch_max(tid.0, Ordering::AcqRel);
    }
}

/// A pack of a store that is not at its end (`Store::open_pack`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenPack {
    /// A pack runs.
    Runs,
    /// No pack runs. The last one, at this tid, raised the watermark, then
    /// stopped or failed.
    Stopped(Tid),
}

impl PackState {
    /// Note the oids that the finish `tid` wrote and the ops of its marks,
    /// when a pack runs. A finish calls this under the commit sequencer,
    /// after its backend commit.
    pub(crate) fn note(
        &self,
        tid: Tid,
        oids: impl Iterator<Item = Oid>,
        marks: Vec<(Vec<u8>, bool)>,
    ) {
        if let Some(written) = lock(&self.written).as_mut() {
            written.push((tid, oids.collect(), marks));
        }
    }

    /// Return the finishes noted since the last call.
    fn take(&self) -> Noted {
        lock(&self.written)
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }
}

/// Return the span of one batch of a pack that removes `records` records
/// and `deltas` deltas.
fn batch_span(records: usize, deltas: usize) -> tracing::Span {
    tracing::info_span!("pack_batch", records, deltas)
}

/// Stops the notes of the finishes when the pack ends, also on an error.
struct Noting<'s>(&'s PackState);

impl Drop for Noting<'_> {
    fn drop(&mut self) {
        *lock(&self.0.written) = None;
    }
}

impl Store {
    /// Cap the packs of the store at `tid`: while the returned cap lives, a
    /// pack that starts packs at the tid of the cap at most. The holder
    /// moves the cap forward with `PackCap::advance` and releases it with
    /// a drop. The cap does not hold a pack that runs already: `PackCap`
    /// gives the duty of the holder.
    pub fn pack_cap(&self, tid: Tid) -> PackCap {
        let caps = Arc::clone(&self.packing.caps);
        let id = {
            let mut inner = lock(&caps);
            let id = inner.next;
            inner.next += 1;
            inner.tids.insert(id, tid);
            id
        };
        PackCap { caps, id }
    }

    /// Return the pack that is not at its end since the open, or `None`. A
    /// dry run and a close of the windows are no packs.
    ///
    /// Such a pack can have raised the watermark, and a stream tells of it
    /// at its end only. So a leader with such a pack must not give its lead
    /// away: its standby would lead with a lower watermark.
    pub fn open_pack(&self) -> Option<OpenPack> {
        if lock(&self.packing.written).is_some() {
            return Some(OpenPack::Runs);
        }
        self.packing.unended().map(OpenPack::Stopped)
    }

    /// Return the tid of the last pack of the leader when this standby did
    /// not end that pack since its open, or `None`. An open forgets which
    /// packs ended, so a standby owes the last pack of its leader again
    /// after it.
    pub fn missed_pack(&self) -> Option<Tid> {
        let due = Tid(self.packing.due.load(Ordering::Acquire));
        (due > Tid::ZERO).then_some(due)
    }

    /// Return the handle that ends the pause between two steps of a pack
    /// or of a close of the windows of the store. The open makes one
    /// waiter of the store clock for these pauses, and the store keeps it,
    /// so a wake before a pause ends that pause at once. The call and a
    /// wake call no method of the clock.
    pub fn pack_waker(&self) -> PackWaker {
        self.packing.pause.clone()
    }

    /// Pack the store at `at`: remove the records that no reader at or
    /// after `at` needs, and the objects that such a reader cannot reach.
    /// Return what the pack removed.
    ///
    /// A store with `Options::pack_gc` false keeps the objects that no
    /// reader can reach. It removes only the old revisions, and the
    /// objects whose newest record at or before `at` is a deletion.
    ///
    /// The pack runs in steps (ADR 0066, section 8): each step removes at
    /// most `Options::pack_step` records, text deltas with their vectors,
    /// kept revisions or empty transaction rows in one backend write under
    /// the commit sequencer, then the pack pauses `Options::pack_pause`
    /// with no lock held. So a commit waits for at most one step. The close of the due
    /// windows at the start of the pack runs in the same steps. The result
    /// is the result of `pack_full` at the same tid.
    pub fn pack(&self, at: Tid) -> Result<PackReport> {
        self.pack_until(at, || false)
    }

    /// Pack the store at `at` as the full pack of `zoe pack`: batches of
    /// 1,000 records or text deltas, and no pause between them. Its close
    /// of the due windows takes batches of 1,000 rows too. The other packs
    /// run in steps (`pack`). With no commit between them, a full pack and
    /// a pack in steps at one tid leave the same rows.
    pub fn pack_full(&self, at: Tid) -> Result<PackReport> {
        self.pack_or_stop(at, Steps::new(self, BATCH, Duration::ZERO, || false), || {})
    }

    /// Pack the store at `at`, as `pack_full` does, in batches of at most
    /// `batch` records or text deltas, and one last batch of the deltas
    /// with every clear delta that it removes. `between` runs after each
    /// batch, with no pause. It runs without the commit sequencer and
    /// without a backend transaction, so reads and commits can run then.
    /// Only a second pack or a dry run waits. Readers and commits continue
    /// during the whole pack.
    ///
    /// The pack packs at the lower of `at` and the last tid. It first
    /// closes the windows that are due. Then a pack at a tid before the
    /// last pack does nothing more. A batch of 0 is a batch of 1.
    ///
    /// A record that the mark reads and that does not decode fails the
    /// pack with `Format` before the pack removes anything. Such a
    /// record committed during the pack stops the pack before its next
    /// batch. A store with records at or before the pack tid and without a
    /// root object fails it with `NoRoot`, unless `Options::pack_gc` is
    /// false. A halted store refuses the pack with `Halted`, and a
    /// read-only store with `ReadOnly`. A fork packs its overlay, and a
    /// pack of a fork at its fork tid or before does nothing.
    pub fn pack_in_batches(
        &self,
        at: Tid,
        batch: usize,
        mut between: impl FnMut(),
    ) -> Result<PackReport> {
        let steps = Steps::new(self, batch, Duration::ZERO, || {
            between();
            false
        });
        self.pack_or_stop(at, steps, || {})
    }

    /// Pack the store at `at` in steps, as `pack` does, and stop between
    /// two steps when `stop` returns true. `stop` runs after the pause of
    /// each step, the steps of the close of the due windows included. It
    /// does not run during the mark, so a stop during the mark waits for
    /// the mark and the first step. At most one step runs after the stop.
    /// The caller that sets the stop also calls `wake` of `pack_waker`:
    /// the pause then ends at once, and so does the pack. Without the
    /// wake, the pack ends at the end of the pause.
    ///
    /// A stopped pack ends with `Closed` and removes no more records. Each
    /// step is one backend write, so the store keeps the records of the
    /// steps that did not run, and it opens without repair. The pack keeps
    /// nothing across its end: a later pack at the same tid marks again
    /// and removes what the stopped pack left.
    pub fn pack_until(&self, at: Tid, stop: impl FnMut() -> bool) -> Result<PackReport> {
        let steps = Steps::new(self, self.pack_step, self.pack_pause, stop);
        self.pack_or_stop(at, steps, || {})
    }

    /// Pack the store at `at` in steps, as `pack` does, and stop soon after
    /// `stop` returns true. `step` runs after the pause of each step, before
    /// `stop`.
    ///
    /// The pack calls `stop` after each step, as `pack_until` does, and also
    /// each time that it read about 1,000 objects or rows. So a stop does not
    /// wait for the end of the mark. `stop` can run under the commit
    /// sequencer, so it must be cheap and must not call the store. The pack
    /// ends with `Closed`. A pack that stops in its mark removed nothing: it
    /// only closed the windows that are due and folded the log. Else the
    /// rules of `pack_until` apply.
    pub fn pack_with_steps(
        &self,
        at: Tid,
        stop: impl Fn() -> bool,
        mut step: impl FnMut(),
    ) -> Result<PackReport> {
        let mut steps = Steps::new(self, self.pack_step, self.pack_pause, || {
            step();
            stop()
        });
        steps.ends = &stop;
        self.pack_or_stop(at, steps, || {})
    }

    /// Pack the store at `at` as `pack_with_steps` does, with garbage
    /// collection when `garbage` says so, whatever `Options::pack_gc` says.
    /// A standby packs as its leader did (`Store::apply`).
    pub fn pack_as(&self, at: Tid, garbage: bool, stop: impl Fn() -> bool) -> Result<PackReport> {
        let mut steps = Steps::new(self, self.pack_step, self.pack_pause, &stop);
        steps.ends = &stop;
        steps.garbage = garbage;
        self.pack_or_stop(at, steps, || {})
    }

    /// Pack the store at `at`, as `pack_full` does, and call `after_caps`
    /// once the pack read the caps of the store and released the commit
    /// sequencer, before its mark and its first removal. This is a hook
    /// of the tests: a cap taken while `after_caps` runs does not hold the
    /// pack.
    #[cfg(feature = "testing")]
    pub fn pack_after_caps(&self, at: Tid, after_caps: impl FnOnce()) -> Result<PackReport> {
        let steps = Steps::new(self, BATCH, Duration::ZERO, || false);
        self.pack_or_stop(at, steps, after_caps)
    }

    /// Tell if a pack at `tid` removes nothing because the store is a fork
    /// and `tid` is at or before its fork tid: the overlay holds no record
    /// there.
    fn before_fork(&self, tid: Tid) -> bool {
        self.fork_info().is_some_and(|info| tid <= info.tid)
    }

    /// Pack the store at `at` in `steps`: at most `steps.size` records or
    /// text deltas in each, as `pack_in_batches` says. `after_caps` runs
    /// once after the pack read the caps. After each step, stop with
    /// `Closed` when the stop of `steps` returns true, else pause.
    fn pack_or_stop(
        &self,
        at: Tid,
        mut steps: Steps<'_, impl FnMut() -> bool>,
        after_caps: impl FnOnce(),
    ) -> Result<PackReport> {
        self.writable()?;
        let _running = lock(&self.packing.running);
        // The time of the pack is the time of its start. The windows that
        // are due close before the mark (ADR 0066, section 6).
        let now = millis(self.clock.now());
        self.close_due(now, &mut steps)?;
        let batch = steps.size;
        let (tid, last, watermark) = {
            let sequencer = self.lock_sequencer();
            let last = (*sequencer).ok_or(ZoeError::Halted)?;
            let watermark = self.backend.pack_watermark()?;
            let at = self.packing.capped(at);
            if at < watermark || self.before_fork(at.min(last)) {
                return Ok(PackReport::default());
            }
            *lock(&self.packing.written) = Some(Vec::new());
            (at.min(last), last, watermark)
        };
        after_caps();
        let _noting = Noting(&self.packing);
        // The tables hold each commit up to the last tid, and the table of
        // the write-ahead log none of them, before the mark: the pack
        // removes rows of the tables only (ADR 0056, section 15).
        steps.confirmed(last)?;
        self.backend.fold(last)?;
        let mut pack = Pack::new(self, tid, (tid > watermark).then_some(tid));
        pack.gc = steps.garbage;
        pack.ends = steps.ends;
        let own = pack.rows().pack_watermark()?;
        (pack.window, pack.header) = self.window_of_pack(tid, own, now)?;
        pack.report.window = pack.window;
        pack.mark_roots(last)?;
        // The deltas first, the text deltas in key order, then the clear
        // deltas in the last batch of the deltas.
        loop {
            let removals = pack.plan_deltas(batch)?;
            if removals.is_empty() {
                break;
            }
            batch_span(0, removals.len()).in_scope(|| pack.remove_deltas(removals, false))?;
            steps.ended()?;
        }
        // The clear deltas need no bound: a clear empties a whole index,
        // so a store has few of them, and the store keeps them in memory.
        // One batch removes every clear only after every dead text.
        let clears = pack.take_clears()?;
        if !clears.is_empty() {
            batch_span(0, clears.len()).in_scope(|| pack.remove_deltas(clears, true))?;
            steps.ended()?;
        }
        // A pack that obeys no mark of the table removes them first, so a
        // stop or a crash leaves no mark of a record that it removed.
        if !pack.keeping.table {
            loop {
                let keys = pack.plan_marks(batch)?;
                if keys.is_empty() {
                    break;
                }
                batch_span(0, 0).in_scope(|| pack.remove_marks(keys))?;
                steps.ended()?;
            }
        }
        loop {
            let removals = pack.plan(batch)?;
            if removals.is_empty() {
                if pack.watermark.is_some() {
                    batch_span(0, 0).in_scope(|| pack.remove(Vec::new()))?;
                }
                break;
            }
            batch_span(removals.len(), 0).in_scope(|| pack.remove(removals))?;
            steps.ended()?;
        }
        // The kept revisions that no mark names go after the batches of
        // the records, so a revision that this pack moved stays.
        loop {
            let removals = pack.plan_kept(batch)?;
            if removals.is_empty() {
                break;
            }
            batch_span(removals.len(), 0).in_scope(|| pack.remove_kept(removals))?;
            steps.ended()?;
        }
        let mut from = Tid::ZERO;
        while let Some(next) = pack.remove_empty_rows(from, batch)? {
            steps.ended()?;
            from = next;
        }
        self.notes.state(Note::Packed {
            tid,
            garbage: steps.garbage,
            // A commit that waits for its confirmation counts too: the pack
            // kept what it links.
            last: self.last_committed(),
        });
        self.packing.end(tid);
        self.notes.wake();
        Ok(pack.report)
    }

    /// Report what `pack(at)` would remove, and remove nothing.
    ///
    /// The dry run runs the mark and the selection of a pack, and adds
    /// each selected record to the report. So with no commit between the
    /// dry run and the pack, the two reports are equal.
    ///
    /// The dry run writes nothing. It opens no backend write transaction,
    /// writes no watermark and no intent file, and the finishes note
    /// nothing for it. It holds the commit sequencer only to read the last
    /// tid. A read-only store runs it. A halted store refuses it with
    /// `Halted`, as it refuses a pack. A dry run and a pack hold the same
    /// lock, so one waits for the other.
    ///
    /// The dry run holds the reachable oids of the mark, as a pack does,
    /// one batch of selected records or text deltas, the tids of the kept
    /// deltas, the clear deltas that it selects, and the report. The
    /// report has one entry for each class.
    ///
    /// A record that the mark reads and that does not decode fails the dry
    /// run with `Format`, and a store without a root object fails it with
    /// `NoRoot`, as a pack. A record that fails its checksum fails it with
    /// `CorruptRecord`. A dry run of a fork reports for its overlay, as
    /// its pack packs the overlay.
    pub fn pack_dry_run(&self, at: Tid) -> Result<PackReport> {
        let _running = lock(&self.packing.running);
        let now = millis(self.clock.now());
        let last = (*self.lock_sequencer()).ok_or(ZoeError::Halted)?;
        let at = self.packing.capped(at);
        if at < self.backend.pack_watermark()? || self.before_fork(at.min(last)) {
            return Ok(PackReport::default());
        }
        let mut pack = Pack::new(self, at.min(last), None);
        let own = pack.rows().pack_watermark()?;
        pack.report.window = self.window_of_pack(at.min(last), own, now)?.0;
        pack.mark_roots(last)?;
        loop {
            let planned = pack.plan_deltas(BATCH)?;
            if planned.is_empty() {
                break;
            }
            let removed = pack.confirm_deltas(planned);
            pack.account_deltas(&removed);
        }
        let clears = pack.take_clears()?;
        pack.account_deltas(&clears);
        if !pack.keeping.table {
            loop {
                let keys = pack.plan_marks(BATCH)?;
                if keys.is_empty() {
                    break;
                }
                pack.report.marks += keys.len() as u64;
            }
        }
        loop {
            let planned = pack.plan(BATCH)?;
            if planned.is_empty() {
                break;
            }
            // The selection of a pack. No finish is noted for a dry run,
            // so the mark does not change, and each planned record stays.
            let removed = pack.confirm(planned);
            pack.account(&removed);
            for removal in &removed {
                pack.report.derivations += self.derivation_values_of(removal.oid, removal.tid)?;
            }
        }
        loop {
            let planned = pack.plan_kept(BATCH)?;
            if planned.is_empty() {
                return Ok(pack.report);
            }
            let removed = pack.confirm_kept(planned);
            pack.account(&removed);
        }
    }
}

/// One record that a batch removes, or that a dry run reports.
struct Removal {
    oid: Oid,
    tid: Tid,
    /// The record is the newest record of its oid at or before T.
    newest: bool,
    /// The key scan found no record of the oid after T. With no finish of
    /// the oid during the pack, the removal of the newest record removes
    /// the object.
    no_later: bool,
    /// The size of the pickle.
    size: u64,
    /// The class of the record, for the report.
    class: String,
    /// The size of the blob file, if the record has a blob.
    blob: Option<u64>,
    /// The keys of the marks of the table that name the record, as the
    /// plan read them.
    marks: Vec<Vec<u8>>,
    /// True when a mark names the record: the batch moves it into
    /// `pack_kept`. `confirm` sets it.
    kept: bool,
}

/// The parts of a fork that its pack reads (ADR 0063, section 7).
#[derive(Clone, Copy)]
struct Fork<'s> {
    /// The overlay: the scans read its rows alone.
    overlay: &'s dyn Backend,
    /// The base, which the pack reads as of the fork tid.
    base: &'s dyn Backend,
    /// The fork tid F.
    tid: Tid,
}

impl Fork<'_> {
    /// Return the bound of a read of the base: the tid after F.
    fn bound(&self) -> Tid {
        Tid(self.tid.0.saturating_add(1))
    }

    /// Tell if the base holds a record of `oid` at or before F, a deletion
    /// included.
    fn has_oid(&self, oid: Oid) -> Result<bool> {
        Ok(self.base.load_before(oid, self.bound())?.is_some())
    }

    /// Tell if the base holds a delta of the key `prefix`, a key of
    /// `text_deltas` without its tid, at or before F.
    fn has_delta(&self, prefix: &[u8]) -> Result<bool> {
        Ok(self.base.text_newest_key(prefix, self.bound())?.is_some())
    }

    /// Tell if the base holds a text delta of the index `index` of
    /// `catalog` at or before F.
    fn has_index(&self, catalog: Oid, index: &str) -> Result<bool> {
        // The keys of the text deltas of the index start with the catalog,
        // the length of the index id and the index id.
        let mut start = catalog.0.to_be_bytes().to_vec();
        start.push(index.len() as u8);
        start.extend_from_slice(index.as_bytes());
        // No byte of UTF-8 is 0xff, so the last byte of the index id has a
        // next byte, and the keys of the index end before `end`.
        let mut end = start.clone();
        *end.last_mut().expect("an index id has a byte") += 1;
        let mut from = Included(start);
        loop {
            let rows = self.base.text_rows(
                from.as_ref().map(Vec::as_slice),
                Excluded(end.as_slice()),
                DELTA_CHUNK,
            )?;
            if rows
                .iter()
                .any(|(key, _)| keys::key_tid(key).is_some_and(|tid| tid <= self.tid))
            {
                return Ok(true);
            }
            match rows.last() {
                Some((last, _)) if rows.len() == DELTA_CHUNK => from = Excluded(last.clone()),
                _ => return Ok(false),
            }
        }
    }
}

/// One pack or dry run in progress.
struct Pack<'s> {
    store: &'s Store,
    /// The overlay and the base of a fork, or `None` for a store that is
    /// not a fork.
    fork: Option<Fork<'s>>,
    /// The pack tid T.
    tid: Tid,
    /// True when the pack collects garbage. When false, the pack marks
    /// nothing and reads no reference.
    gc: bool,
    /// The oids that a reader at or after T can reach.
    reachable: HashSet<Oid>,
    /// The oids that a finish wrote during the pack. Each has a record
    /// after T.
    written: HashSet<Oid>,
    /// The first key that the key scan has not selected or passed. `None`
    /// at the end.
    cursor: Option<(Oid, Tid)>,
    /// The watermark that the next batch writes, if it must write one. The
    /// batch writes the one of the store when that one is higher.
    watermark: Option<Tid>,
    /// The pack tid of the retention window that the batches move their
    /// rows into, or `None` when they remove the rows for good.
    window: Option<Tid>,
    /// The header of a new window, which the batch that writes the
    /// watermark writes too.
    header: Option<WindowHeader>,
    /// The scan of the deltas.
    deltas: DeltaScan,
    /// The tids of the deltas at or before T that the pack keeps. A row of
    /// these tids stays, also when it keeps no record.
    kept_tids: HashSet<Tid>,
    /// The marks that the pack obeys.
    keeping: Keeping,
    /// The scans of `pack_marks` and `pack_kept`.
    sweep: keep::Sweep,
    /// True when the rows hold the table `vectors`, once the plan read it.
    has_vectors: Option<bool>,
    /// The stop of the pack inside its mark and its scans.
    ends: &'s dyn Fn() -> bool,
    /// The objects and rows that the pack read since the last look at
    /// `ends`.
    read: usize,
    report: PackReport,
}

/// One delta that a batch removes, or that a dry run reports.
struct DeltaRemoval {
    /// The key of the delta in `text_deltas`.
    key: Vec<u8>,
    /// The catalog of the delta.
    catalog: Oid,
    tid: Tid,
    /// True for a clear delta.
    clear: bool,
    /// True when the rules of the deltas remove it whatever the mark. When
    /// false, the delta goes only because the mark does not reach its
    /// catalog, and it stays when a finish links the catalog again.
    by_rules: bool,
    /// The rows of `vectors` of the delta and the bytes of their frames,
    /// once the plan counted them. The removal of the delta removes them.
    vectors: Option<(u64, u64)>,
}

/// The key without its tid of the text deltas that the scan reads, and
/// their rows at or before T, from the oldest: the tid, and true for an
/// unindex.
type Group = (Vec<u8>, Vec<(Tid, bool)>);

/// The scan of the deltas of a pack, in key order of `text_deltas`.
#[derive(Default)]
struct DeltaScan {
    /// The key of the last row that the scan read, or `None` before the
    /// first read.
    from: Option<Vec<u8>>,
    /// True when the scan read the last row.
    done: bool,
    /// The catalog of the rows that the scan reads.
    catalog: Option<Oid>,
    /// The tid of the newest clear delta at or before T of each index of
    /// that catalog, by index id. The clear deltas of a catalog sort before
    /// its text deltas, so the scan reads them first.
    newest_clears: HashMap<Vec<u8>, Tid>,
    /// The text deltas of one key that the scan reads.
    group: Option<Group>,
    /// The text deltas that the scan selected and that no batch took yet,
    /// in key order.
    pending: VecDeque<DeltaRemoval>,
    /// The clear deltas that the last batch of the deltas removes.
    clears: Vec<DeltaRemoval>,
}

impl<'s> Pack<'s> {
    /// Start a pack of `store` at `tid` with nothing marked. `watermark`
    /// is the watermark that the first batch writes, if any.
    fn new(store: &'s Store, tid: Tid, watermark: Option<Tid>) -> Self {
        let fork = store.backend.fork.as_ref().and_then(|link| {
            Some(Fork {
                overlay: store.backend.overlay()?,
                base: &**link.base,
                tid: link.info.tid,
            })
        });
        Pack {
            store,
            fork,
            tid,
            gc: store.pack_gc,
            reachable: HashSet::new(),
            written: HashSet::new(),
            cursor: Some((Oid(0), Tid::ZERO)),
            watermark,
            window: None,
            header: None,
            deltas: DeltaScan::default(),
            kept_tids: HashSet::new(),
            keeping: Keeping::new(store.pack_keep),
            sweep: keep::Sweep::default(),
            has_vectors: None,
            ends: &|| false,
            read: 0,
            report: PackReport::default(),
        }
    }

    /// Count one object or row that the pack reads, and look at the stop
    /// each `LOOK` of them. Fail with `Closed` when it returns true. No
    /// backend write of the caller is open.
    fn look(&mut self) -> Result<()> {
        self.read += 1;
        if self.read < LOOK {
            return Ok(());
        }
        self.read = 0;
        if (self.ends)() {
            return Err(ZoeError::Closed);
        }
        Ok(())
    }

    /// Return the backend whose rows the scans read: the overlay of a fork,
    /// else the store. Every record of a fork after T is in its overlay.
    fn rows(&self) -> &'s dyn Backend {
        match self.fork {
            Some(fork) => fork.overlay,
            None => &**self.store.backend,
        }
    }

    /// Return the bound of a read at T: the tid after T.
    fn bound(&self) -> Tid {
        Tid(self.tid.0.saturating_add(1))
    }

    /// Mark the root and each object that a record after T, up to `last`,
    /// refers to, and what they reach. A pack without garbage collection
    /// marks nothing.
    ///
    /// Fail with `NoRoot` when a record is at or before T and the root
    /// object has no state at T or after it, up to `last`.
    fn mark_roots(&mut self, last: Tid) -> Result<()> {
        if !self.gc {
            return Ok(());
        }
        let backend = &self.store.backend;
        let rows = self.rows();
        let mut has_root = backend
            .load_before(ROOT, self.bound())?
            .is_some_and(|record| !record.data.is_empty());
        let mut has_older = false;
        let mut todo = vec![ROOT];
        let mut from = Some(Oid(0));
        while let Some(start) = from {
            let keys = rows.record_keys(start, KEY_CHUNK)?;
            let Some(&(end, _)) = keys.last() else {
                break;
            };
            for &(oid, tid) in &keys {
                self.look()?;
                has_older |= tid <= self.tid;
                if tid > self.tid
                    && tid <= last
                    && let Some(data) = backend.load_serial(oid, tid)?
                {
                    has_root |= oid == ROOT && !data.is_empty();
                    self.references(oid, tid, &data, &mut todo)?;
                }
            }
            from = end.0.checked_add(1).map(Oid);
        }
        if has_older && !has_root {
            return Err(ZoeError::NoRoot);
        }
        self.mark(todo)
    }

    /// Mark the oids of `todo` and what their newest records at or before
    /// T reach.
    fn mark(&mut self, mut todo: Vec<Oid>) -> Result<()> {
        let before = self.bound();
        while let Some(oid) = todo.pop() {
            if !self.reachable.insert(oid) {
                continue;
            }
            self.look()?;
            if let Some(record) = self.store.backend.load_before(oid, before)? {
                self.references(oid, record.tid, &record.data, &mut todo)?;
            }
        }
        Ok(())
    }

    /// Mark what the records of the finishes since the last call refer to.
    /// A pack without garbage collection only keeps their oids.
    fn mark_written(&mut self) -> Result<()> {
        let mut todo = Vec::new();
        for (tid, oids, marks) in self.store.packing.take() {
            self.keeping.note(marks);
            for oid in oids {
                self.look()?;
                self.written.insert(oid);
                if self.gc
                    && let Some(data) = self.store.backend.load_serial(oid, tid)?
                {
                    self.references(oid, tid, &data, &mut todo)?;
                }
            }
        }
        self.mark(todo)
    }

    /// Add to `todo` the oids that the record `data` of `oid` at `tid`
    /// refers to and that are not marked. A deletion refers to nothing.
    fn references(&self, oid: Oid, tid: Tid, data: &[u8], todo: &mut Vec<Oid>) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let refused = |message: String| {
            ZoeError::Format(format!(
                "pack cannot read the references of the record of oid {oid:?}, tid {tid:?}: {message}"
            ))
        };
        for id in persistent_ids(data).map_err(|e| refused(e.to_string()))? {
            let PersistentId::Oid(bytes) = id else {
                continue;
            };
            let bytes: [u8; 8] = bytes
                .try_into()
                .map_err(|_| refused("an oid is not 8 bytes".to_owned()))?;
            let target = Oid(u64::from_be_bytes(bytes));
            if !self.reachable.contains(&target) {
                todo.push(target);
            }
        }
        Ok(())
    }

    /// Select the next records to remove, at most `batch` of them, in key
    /// order from the cursor. Of a marked oid, every record at or before T
    /// but the newest goes. Of another oid, every record at or before T
    /// goes.
    ///
    /// Without garbage collection, the newest record at or before T of
    /// each oid stays, except a deletion. Every other record at or before
    /// T goes.
    ///
    /// The cursor names the next key to select, so the scan does not
    /// depend on the removal of the records that it selected before. A
    /// pack and a dry run select the same records.
    ///
    /// A fork selects records of its overlay alone. Of an oid that its base
    /// holds, the newest record of the overlay at or before T stays.
    fn plan(&mut self, batch: usize) -> Result<Vec<Removal>> {
        let mut removals = self.select(batch)?;
        self.read_marks(&mut removals)?;
        Ok(removals)
    }

    /// Select the next records to remove, as `plan` says.
    fn select(&mut self, batch: usize) -> Result<Vec<Removal>> {
        let mut removals = Vec::new();
        while let Some((from, first)) = self.cursor {
            let keys = self.rows().record_keys(from, KEY_CHUNK)?;
            if keys.is_empty() {
                self.cursor = None;
                break;
            }
            for keys in keys.chunk_by(|a, b| a.0 == b.0) {
                self.look()?;
                let oid = keys[0].0;
                let older: Vec<Tid> = keys
                    .iter()
                    .map(|&(_, tid)| tid)
                    .filter(|&tid| tid <= self.tid)
                    .collect();
                let no_later = keys.iter().all(|&(_, tid)| tid <= self.tid);
                let kept = match older.last() {
                    Some(&newest) if !self.gc => !self.is_deletion(oid, newest)?,
                    _ => self.reachable.contains(&oid),
                };
                let kept = kept
                    || match self.fork {
                        Some(fork) if !older.is_empty() => fork.has_oid(oid)?,
                        _ => false,
                    };
                let selected = &older[..older.len() - usize::from(kept && !older.is_empty())];
                // Of the oid at the cursor, the records before the cursor
                // are selected already.
                let start = if oid == from { first } else { Tid::ZERO };
                for &tid in selected.iter().filter(|&&tid| tid >= start) {
                    if removals.len() == batch {
                        self.cursor = Some((oid, tid));
                        return Ok(removals);
                    }
                    let newest = older.last() == Some(&tid);
                    removals.push(self.removal(oid, tid, newest, no_later)?);
                }
                self.cursor = oid.0.checked_add(1).map(|next| (Oid(next), Tid::ZERO));
                if removals.len() == batch {
                    return Ok(removals);
                }
            }
        }
        Ok(removals)
    }

    /// Tell if the record of `oid` at `tid` is a deletion. Only this pack
    /// removes records at or before T, so a record that the key scan gave
    /// is there.
    fn is_deletion(&self, oid: Oid, tid: Tid) -> Result<bool> {
        let data = self
            .store
            .backend
            .load_serial(oid, tid)?
            .ok_or(ZoeError::NotFound { oid })?;
        Ok(data.is_empty())
    }

    /// Return the records of `planned` that the pack removes or moves. A
    /// finish can link an oid again after the plan. The mark then reaches
    /// it, and its newest record at or before T stays. A record that a mark
    /// names, of the table or of a finish noted so far, moves into
    /// `pack_kept`.
    fn confirm(&self, planned: Vec<Removal>) -> Vec<Removal> {
        planned
            .into_iter()
            .filter(|r| !(r.newest && self.reachable.contains(&r.oid)))
            .map(|r| Removal {
                kept: self.keeping.marked(r.oid, r.tid, &r.marks),
                ..r
            })
            .collect()
    }

    /// Read what the report needs of the record of `oid` at `tid`.
    fn removal(&self, oid: Oid, tid: Tid, newest: bool, no_later: bool) -> Result<Removal> {
        let backend = &self.store.backend;
        // Only this pack removes records at or before T, so the record is
        // there.
        let data = backend
            .load_serial(oid, tid)?
            .ok_or(ZoeError::NotFound { oid })?;
        let blob = backend.load_blob(oid, tid)?.map(|blob| blob.size);
        Ok(Removal {
            oid,
            tid,
            newest,
            no_later,
            size: data.len() as u64,
            class: class_name(&data),
            blob,
            marks: Vec::new(),
            kept: false,
        })
    }

    /// Stage the watermark and the header of a new window in `write`, when
    /// they are due: the first batch of a pack writes them.
    ///
    /// `Store::restore_pack_watermark` can raise the watermark after the
    /// start of the pack. The batch never lowers it, and the header keeps
    /// it for a revert. The caller holds the commit sequencer, as a raise
    /// does, so no raise comes between the read and the commit.
    fn stage_due(&self, write: &mut dyn WriteTxn) -> Result<()> {
        if self.watermark.is_none() && self.header.is_none() {
            return Ok(());
        }
        let stored = self.rows().pack_watermark()?;
        if let Some(watermark) = self.watermark {
            self.store.packing.begin(self.tid);
            write.put_pack_watermark(watermark.max(stored))?;
        }
        if let Some(header) = self.header {
            let header = WindowHeader {
                watermark: header.watermark.max(stored),
                ..header
            };
            write.put_window_header(self.tid, &header.encode())?;
        }
        Ok(())
    }

    /// Note that the write of `stage_due` committed.
    fn staged_due(&mut self) {
        self.watermark = None;
        self.header = None;
    }

    /// Remove `removals` in one backend write transaction, then their blob
    /// files. With no removal, write only the watermark. With a window,
    /// the records move into it, and their blob files stay.
    fn remove(&mut self, removals: Vec<Removal>) -> Result<()> {
        let store = self.store;
        let blobs = store.blobs();
        let windowed = self.window.is_some();
        let mut by_tid: BTreeMap<Tid, Vec<Oid>> = BTreeMap::new();
        for removal in removals.iter().filter(|r| r.blob.is_some() && !windowed) {
            by_tid.entry(removal.tid).or_default().push(removal.oid);
        }
        let mut intents = Vec::new();
        for (tid, oids) in &by_tid {
            intents.push(blobs.intend_removal(*tid, oids)?);
        }

        // Most of the marking happens here, outside the commit sequencer.
        self.mark_written()?;
        let removed: Vec<Removal> = {
            let mut sequencer = store.lock_sequencer();
            if sequencer.is_none() {
                return Err(ZoeError::Halted);
            }
            // No finish runs from here to the commit below.
            self.mark_written()?;
            let removed = self.confirm(removals);
            store.packing.step(StepKind::Records, removed.len());
            let values = self.commit(&removed, &mut sequencer)?;
            self.report.derivations += values;
            removed
        };
        self.account(&removed);

        // The blob file of a record that moved into `pack_kept` or into
        // the window stays.
        let files: Vec<(Oid, Tid)> = removed
            .iter()
            .filter(|r| r.blob.is_some() && !r.kept && !windowed)
            .map(|r| (r.oid, r.tid))
            .collect();
        blobs.remove_files(&files)?;
        for intent in intents {
            blobs.finished(Some(intent));
        }
        Ok(())
    }

    /// Commit the removal of `removed`: the records, their blob records
    /// and the values of their derivations, and the changes to the
    /// transaction rows, with the watermark if it is due. A record that a
    /// mark names moves into `pack_kept` with its blob record. `sequencer` is
    /// the commit sequencer, which the caller holds. Return the number of
    /// values of derivations that the write removed.
    ///
    /// An error of the backend write leaves the outcome unknown, as an
    /// error in `finish` does. So it empties `sequencer`, and the store
    /// refuses every later finish and pack with `Halted` until it is
    /// reopened.
    fn commit(&mut self, removed: &[Removal], sequencer: &mut Option<Tid>) -> Result<u64> {
        let backend = &self.store.backend;
        let mut counts: BTreeMap<Tid, u64> = BTreeMap::new();
        for removal in removed {
            *counts.entry(removal.tid).or_default() += 1;
        }
        // Only this pack changes the rows at or before T, so a read
        // outside the write transaction gives the current rows.
        let mut rows = Vec::new();
        for (&tid, &count) in &counts {
            let row = backend
                .iter_txns(tid, tid)
                .next()
                .unwrap_or(Err(ZoeError::CorruptTxn { tid }))?;
            let left = row
                .oid_count
                .checked_sub(count)
                .ok_or(ZoeError::CorruptTxn { tid })?;
            rows.push((row, left));
        }

        let written = (|| {
            let mut write = backend.begin_write()?;
            let floor = crate::outbox::feed_floor(&*write, backend.frames())?;
            let mut values = 0;
            for removal in removed {
                if removal.kept {
                    write.keep_record(removal.oid, removal.tid, self.tid)?;
                } else if let Some(pack) = self.window {
                    write.window_move(Windowed::Record(removal.oid, removal.tid), pack)?;
                } else {
                    write.remove_record(removal.oid, removal.tid)?;
                    if removal.blob.is_some() {
                        write.remove_blob(removal.oid, removal.tid)?;
                    }
                }
                // A put checks its record in a backend write of its own, so
                // no value of a removed record stays after this write.
                values += write.remove_derivations(removal.oid, removal.tid)?;
            }
            for (row, left) in rows {
                // The row at T stays: a later backup and the clients name
                // the last tid of a pack at the last tid. A row that keeps
                // a delta stays too, and so does a row that a consumer of
                // the feed can still read.
                if left == 0
                    && row.tid != self.tid
                    && !self.kept_tids.contains(&row.tid)
                    && floor.is_none_or(|floor| row.tid < floor)
                {
                    match self.window {
                        Some(pack) => write.window_move(Windowed::Txn(row.tid), pack)?,
                        None => write.remove_txn(row.tid)?,
                    }
                } else {
                    write.replace_txn(&TxnMeta {
                        oid_count: left,
                        ..row
                    })?;
                }
            }
            self.stage_due(&mut *write)?;
            write.commit()?;
            Ok(values)
        })();
        let values = match written {
            Ok(values) => values,
            Err(error) => {
                *sequencer = None;
                return Err(error);
            }
        };
        self.staged_due();
        Ok(values)
    }

    /// Remove the transaction rows from `from` to the tid before T whose
    /// oid count is 0 and that keep no delta, at most `batch` of them, in
    /// one backend write under the commit sequencer. The row at T stays,
    /// and so does each row at or after the lowest position of the live
    /// consumers of the feed. Return the tid from which the next call goes
    /// on, or `None` when no such row is left.
    ///
    /// Only this pack changes the rows at or before T, so a read outside
    /// the write gives the current rows. A row that does not read stops
    /// the pack, and so does a row with an oid count of 0 that has keys in
    /// the transaction index: the pack never removes the evidence of a
    /// damaged store.
    fn remove_empty_rows(&mut self, from: Tid, batch: usize) -> Result<Option<Tid>> {
        let backend = &self.store.backend;
        let Some(before) = self.tid.0.checked_sub(1).map(Tid) else {
            return Ok(None);
        };
        // The rows of a fork at or before F are rows of its base.
        let from = match self.fork {
            Some(fork) => from.max(fork.bound()),
            None => from,
        };
        let mut empty = Vec::new();
        let mut next = None;
        for row in backend.iter_txns(from, before) {
            self.look()?;
            let row = row?;
            if row.oid_count == 0 && !self.kept_tids.contains(&row.tid) {
                if !backend.indexed_tids(row.tid, row.tid, 1)?.is_empty() {
                    return Err(ZoeError::CorruptTxn { tid: row.tid });
                }
                empty.push(row.tid);
                if empty.len() == batch {
                    next = row.tid.0.checked_add(1).map(Tid);
                    break;
                }
            }
        }
        if empty.is_empty() {
            return Ok(None);
        }
        let mut sequencer = self.store.lock_sequencer();
        if sequencer.is_none() {
            return Err(ZoeError::Halted);
        }
        self.store.packing.step(StepKind::EmptyRows, empty.len());
        let written = (|| {
            let mut write = backend.begin_write()?;
            let floor = crate::outbox::feed_floor(&*write, backend.frames())?;
            for &tid in &empty {
                if floor.is_none_or(|floor| tid < floor) {
                    match self.window {
                        Some(pack) => write.window_move(Windowed::Txn(tid), pack)?,
                        None => write.remove_txn(tid)?,
                    }
                }
            }
            write.commit()
        })();
        if let Err(error) = written {
            // The outcome of the write is unknown, as for a batch of
            // records.
            *sequencer = None;
            return Err(error);
        }
        Ok(next)
    }

    /// Select the next text deltas to remove, at most `batch` of them, in
    /// key order. Note the clear deltas that the last batch of the deltas
    /// removes, and the tids of the deltas at or before T that stay.
    ///
    /// A delta after T stays. A text delta at or before T before the
    /// newest clear delta of its index at or before T is dead, and goes.
    /// Every clear delta at or before T goes. Of the other text deltas at
    /// or before T of one key, the newest stays, unless it is an unindex,
    /// and the others go. With garbage collection, each delta at or before
    /// T of a catalog that the mark does not reach goes.
    ///
    /// A fork scans the deltas of its overlay alone. The newest text delta
    /// of a key that hides a delta of the base stays (`end_group`), and so
    /// does the newest clear delta of an index that hides a text delta of
    /// the base (`take_clears`).
    ///
    /// A key or a frame that fails, at or before T, is `CorruptText`.
    fn plan_deltas(&mut self, batch: usize) -> Result<Vec<DeltaRemoval>> {
        let mut removals = Vec::new();
        // The rows of the step: each delta with its vectors.
        let mut rows = 0;
        loop {
            while rows < batch {
                let Some(mut removal) = self.deltas.pending.pop_front() else {
                    break;
                };
                let (vectors, _) = self.count_vectors(&mut removal)?;
                let size = usize::try_from(vectors)
                    .unwrap_or(usize::MAX)
                    .saturating_add(1);
                // A delta goes in one step with its vectors. A step holds
                // at least one delta.
                if !removals.is_empty() && rows.saturating_add(size) > batch {
                    self.deltas.pending.push_front(removal);
                    return Ok(removals);
                }
                rows = rows.saturating_add(size);
                removals.push(removal);
            }
            if rows >= batch {
                return Ok(removals);
            }
            if self.deltas.done {
                self.end_group()?;
                if self.deltas.pending.is_empty() {
                    return Ok(removals);
                }
                continue;
            }
            let from = match &self.deltas.from {
                Some(key) => Excluded(key.as_slice()),
                None => Unbounded,
            };
            let page = self.rows().text_rows(from, Unbounded, DELTA_CHUNK)?;
            self.deltas.done = page.len() < DELTA_CHUNK;
            for (key, frame) in &page {
                self.look()?;
                self.scan_delta(key, frame)?;
            }
            if let Some((last, _)) = page.into_iter().last() {
                self.deltas.from = Some(last);
            }
        }
    }

    /// Return the rows of `vectors` of the delta of `removal` and the bytes
    /// of their frames, and keep them in `removal`. A store without the
    /// table has none, and the count reads nothing.
    fn count_vectors(&mut self, removal: &mut DeltaRemoval) -> Result<(u64, u64)> {
        if let Some(counted) = removal.vectors {
            return Ok(counted);
        }
        let has = match self.has_vectors {
            Some(has) => has,
            None => *self.has_vectors.insert(self.rows().has_vectors()?),
        };
        let counted = if has {
            crate::vectors::rows_of_delta(self.rows(), &removal.key)?
        } else {
            (0, 0)
        };
        removal.vectors = Some(counted);
        Ok(counted)
    }

    /// Read the row `key` of `text_deltas`, whose stored frame is `frame`,
    /// for `plan_deltas`.
    fn scan_delta(&mut self, key: &[u8], frame: &[u8]) -> Result<()> {
        let (parts, prefix, tid) =
            keys::split_key(key).ok_or_else(|| crate::text::corrupt_key(key))?;
        if self.deltas.catalog != Some(parts.catalog) {
            self.end_group()?;
            self.deltas.catalog = Some(parts.catalog);
            self.deltas.newest_clears.clear();
        }
        let same = matches!(&self.deltas.group, Some((group, _)) if group == prefix);
        if !same {
            self.end_group()?;
        }
        if tid > self.tid {
            return Ok(());
        }
        let (_, payload) = crate::text::decode_in(prefix, key, frame, self.store.backend.frames())?;
        let index = parts.index.as_bytes().to_vec();
        match parts.rid {
            None => {
                if !payload.is_empty() {
                    return Err(crate::text::corrupt(prefix, key));
                }
                self.deltas.newest_clears.insert(index, tid);
                self.deltas.clears.push(DeltaRemoval {
                    key: key.to_vec(),
                    catalog: parts.catalog,
                    tid,
                    clear: true,
                    by_rules: true,
                    // No key of `vectors` starts with the key of a clear
                    // delta.
                    vectors: Some((0, 0)),
                });
            }
            Some(_) => {
                if keys::decode_payload(&payload).is_err() {
                    return Err(crate::text::corrupt(prefix, key));
                }
                let (_, rows) = self
                    .deltas
                    .group
                    .get_or_insert_with(|| (prefix.to_vec(), Vec::new()));
                rows.push((tid, payload.is_empty()));
            }
        }
        Ok(())
    }

    /// Select what goes of the text deltas of the key that the scan read,
    /// and note the tid of the delta that stays.
    ///
    /// In a fork, the newest text delta of the key stays when the rules
    /// remove it, no clear delta of the overlay hides it, and the base
    /// holds a delta of the key at or before F: it hides that delta.
    fn end_group(&mut self) -> Result<()> {
        let Some((prefix, rows)) = self.deltas.group.take() else {
            return Ok(());
        };
        let parts = keys::split_prefix(&prefix).expect("the scan read the key");
        let catalog = parts.catalog;
        let clear = self
            .deltas
            .newest_clears
            .get(parts.index.as_bytes())
            .copied();
        // The newest text delta that the clear does not hide stays, unless
        // it is an unindex.
        let kept = rows
            .last()
            .filter(|&&(tid, unindex)| clear.is_none_or(|clear| tid >= clear) && !unindex)
            .map(|&(tid, _)| tid);
        let unreached = self.gc && !self.reachable.contains(&catalog);
        let newest = rows.last().map(|&(tid, _)| tid);
        let hiding = match (self.fork, newest) {
            (Some(fork), Some(newest))
                if (kept != Some(newest) || unreached)
                    && clear.is_none_or(|clear| newest >= clear)
                    && fork.has_delta(&prefix)? =>
            {
                Some(newest)
            }
            _ => None,
        };
        for (tid, _) in rows {
            let by_rules = kept != Some(tid);
            if (by_rules || unreached) && hiding != Some(tid) {
                self.deltas.pending.push_back(DeltaRemoval {
                    key: keys::delta_key(&prefix, tid),
                    catalog,
                    tid,
                    clear: false,
                    by_rules,
                    vectors: None,
                });
            } else {
                self.kept_tids.insert(tid);
            }
        }
        Ok(())
    }

    /// Return the clear deltas that the last batch of the deltas removes:
    /// every clear delta at or before T that the scan read. In a fork, the
    /// newest clear delta of an index stays when the base holds a text
    /// delta of the index at or before F: it hides that delta.
    fn take_clears(&mut self) -> Result<Vec<DeltaRemoval>> {
        let clears = std::mem::take(&mut self.deltas.clears);
        let Some(fork) = self.fork else {
            return Ok(clears);
        };
        // The scan reads the clear deltas of an index in tid order, so the
        // last one of each index is its newest.
        let mut newest: HashMap<(Oid, Vec<u8>), usize> = HashMap::new();
        for (at, clear) in clears.iter().enumerate() {
            let (parts, _, _) = keys::split_key(&clear.key).expect("the scan read the key");
            newest.insert((parts.catalog, parts.index.as_bytes().to_vec()), at);
        }
        let mut hiding = HashSet::new();
        for ((catalog, index), at) in newest {
            let index = std::str::from_utf8(&index).expect("the scan read the index id");
            if fork.has_index(catalog, index)? {
                hiding.insert(at);
            }
        }
        let mut removed = Vec::with_capacity(clears.len());
        for (at, clear) in clears.into_iter().enumerate() {
            if hiding.contains(&at) {
                self.kept_tids.insert(clear.tid);
            } else {
                removed.push(clear);
            }
        }
        Ok(removed)
    }

    /// Return the deltas of `planned` that the pack removes. A finish can
    /// link a catalog again after the plan. The mark then reaches it, and
    /// its deltas that only the mark removed stay.
    fn confirm_deltas(&mut self, planned: Vec<DeltaRemoval>) -> Vec<DeltaRemoval> {
        let mut removed = Vec::with_capacity(planned.len());
        for removal in planned {
            if !removal.by_rules && self.reachable.contains(&removal.catalog) {
                self.kept_tids.insert(removal.tid);
            } else {
                removed.push(removal);
            }
        }
        removed
    }

    /// Remove `removals` in one backend write transaction under the commit
    /// sequencer, as `remove` removes records. `clears` is true for the
    /// last step of the deltas, which holds the clear deltas.
    fn remove_deltas(&mut self, removals: Vec<DeltaRemoval>, clears: bool) -> Result<()> {
        let store = self.store;
        // Most of the marking happens here, outside the commit sequencer.
        self.mark_written()?;
        let removed = {
            let mut sequencer = store.lock_sequencer();
            if sequencer.is_none() {
                return Err(ZoeError::Halted);
            }
            // No finish runs from here to the commit below.
            self.mark_written()?;
            let removed = self.confirm_deltas(removals);
            let kind = if clears {
                StepKind::Clears
            } else {
                StepKind::Deltas
            };
            store.packing.step(kind, removed.len());
            let written = (|| {
                let mut write = store.backend.begin_write()?;
                for removal in &removed {
                    match self.window {
                        Some(pack) => write.window_move(Windowed::Text(&removal.key), pack)?,
                        None => write.remove_text(&removal.key)?,
                    }
                }
                self.stage_due(&mut *write)?;
                write.commit()
            })();
            if let Err(error) = written {
                // The outcome of the write is unknown, as for a batch of
                // records.
                *sequencer = None;
                return Err(error);
            }
            self.staged_due();
            removed
        };
        self.account_deltas(&removed);
        Ok(())
    }

    /// Add the deltas `removed` to the report.
    fn account_deltas(&mut self, removed: &[DeltaRemoval]) {
        for removal in removed {
            if removal.clear {
                self.report.clear_deltas += 1;
            } else {
                self.report.text_deltas += 1;
            }
            let (vectors, bytes) = removal.vectors.unwrap_or((0, 0));
            self.report.vectors += vectors;
            self.report.vector_bytes += bytes;
        }
    }

    /// Add `removed` to the report.
    fn account(&mut self, removed: &[Removal]) {
        let report = &mut self.report;
        for removal in removed {
            if removal.newest && removal.no_later && !self.written.contains(&removal.oid) {
                report.objects += 1;
            }
            if removal.kept {
                report.kept += 1;
                report.kept_bytes += removal.size;
                continue;
            }
            report.records += 1;
            report.bytes += removal.size;
            if let Some(size) = removal.blob {
                report.blobs += 1;
                report.blob_bytes += size;
            }
            let class = report.by_class.entry(removal.class.clone()).or_default();
            class.records += 1;
            class.bytes += removal.size;
        }
    }
}

/// Return `module.name` of the class of the record `data`. Return
/// `PackReport::UNKNOWN_CLASS` when the class pickle names no class or
/// does not decode, and for a deletion. Only the class pickle is decoded,
/// so a large state takes no memory here.
fn class_name(data: &[u8]) -> String {
    match decode_class_name(data) {
        Ok(Some((module, name))) => format!("{module}.{name}"),
        Ok(None) | Err(_) => PackReport::UNKNOWN_CLASS.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::io::Write;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    use super::*;
    use crate::clock::SystemClock;
    use crate::format::blob::{blob_name, oid_dir};
    use crate::store::Options;
    use crate::vfs::MemVfs;

    /// Return a record of class `m.C` whose state is a dict that holds a
    /// reference to each oid of `refs`.
    fn record(refs: &[Oid]) -> Vec<u8> {
        let mut p = b"\x80\x03cm\nC\nq\x00.\x80\x03}".to_vec();
        if !refs.is_empty() {
            p.push(b'(');
            for (i, oid) in refs.iter().enumerate() {
                p.extend_from_slice(b"K");
                p.push(u8::try_from(i).unwrap());
                p.extend_from_slice(b"C\x08");
                p.extend_from_slice(&oid.0.to_be_bytes());
                p.extend_from_slice(b"h\x00\x86Q");
            }
            p.push(b'u');
        }
        p.push(b'.');
        p
    }

    /// Commit `writes` with the current serial of each oid.
    fn commit(store: &Store, writes: &[(Oid, Vec<u8>)]) -> Tid {
        let mut txn = store.tpc_begin(b"user", b"", b"").unwrap();
        for (oid, data) in writes {
            let serial = store.load(*oid).map_or(Tid::ZERO, |(_, serial)| serial);
            txn.store(*oid, serial, data).unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap()
    }

    fn is_removed(store: &Store, oid: Oid, tid: Tid) -> bool {
        matches!(store.load_serial(oid, tid), Err(ZoeError::NotFound { .. }))
    }

    /// The tid of each transaction that the iterator gives, with the oids
    /// of its records.
    fn transactions(store: &Store) -> Vec<(Tid, Vec<Oid>)> {
        store
            .iterator(None, None)
            .unwrap()
            .map(|txn| {
                let txn = txn.unwrap();
                (txn.tid, txn.records.iter().map(|r| r.oid).collect())
            })
            .collect()
    }

    /// Check that the records and the transaction index of `store` name
    /// the same `(oid, tid)` pairs, and that each transaction row counts
    /// the index keys of its tid. Return the tids of the rows. `what`
    /// names the store in a failure.
    fn assert_indexed(store: &Store, what: &str) -> Vec<Tid> {
        let backend = &store.backend;
        let records: BTreeSet<(Tid, Oid)> = backend
            .record_keys(Oid(0), usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(oid, tid)| (tid, oid))
            .collect();
        let index = backend.txn_oids(Tid::ZERO, Tid::MAX).unwrap();
        let keys: BTreeSet<(Tid, Oid)> = index
            .iter()
            .flat_map(|(&tid, oids)| oids.iter().map(move |&oid| (tid, oid)))
            .collect();
        assert_eq!(records, keys, "{what}: records and index keys");

        let rows: Vec<TxnMeta> = backend
            .iter_txns(Tid::ZERO, Tid::MAX)
            .map(Result::unwrap)
            .collect();
        let counted: BTreeMap<Tid, u64> = rows
            .iter()
            .filter(|row| row.oid_count > 0)
            .map(|row| (row.tid, row.oid_count))
            .collect();
        let indexed: BTreeMap<Tid, u64> = index
            .iter()
            .map(|(&tid, oids)| (tid, oids.len() as u64))
            .collect();
        assert_eq!(counted, indexed, "{what}: oid counts and index keys");
        rows.iter().map(|row| row.tid).collect()
    }

    /// Commit four transactions, then return their tids. A pack at the
    /// last one keeps one record of the first transaction, no record of
    /// the second, and every record of the other two.
    fn packable(store: &Store) -> [Tid; 4] {
        let [a, g, h] = [1, 2, 3].map(Oid);
        let t1 = commit(
            store,
            &[
                (ROOT, record(&[a, g, h])),
                (a, record(&[])),
                (g, record(&[])),
                (h, record(&[])),
            ],
        );
        let t2 = commit(store, &[(g, record(&[]))]);
        let t3 = commit(store, &[(ROOT, record(&[a, h]))]);
        let t4 = commit(store, &[(a, record(&[]))]);
        [t1, t2, t3, t4]
    }

    #[test]
    fn a_record_without_its_index_key_stops_the_pack_and_stays() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let g = Oid(1);
        let t1 = commit(&store, &[(ROOT, record(&[g])), (g, record(&[]))]);
        let t2 = commit(&store, &[(ROOT, record(&[]))]);
        store.remove_index_key_for_test(t1, g).unwrap();

        // The batch removes ROOT and g at t1. Its write fails, so it
        // removes neither.
        let error = store.pack(t2);
        assert!(
            matches!(error, Err(ZoeError::CorruptTxn { tid }) if tid == t1),
            "{error:?}"
        );
        assert_eq!(store.load_serial(g, t1).unwrap(), record(&[]));
        assert_eq!(store.load_serial(ROOT, t1).unwrap(), record(&[g]));
    }

    #[test]
    fn the_iterator_after_a_pack_gives_the_transactions_that_remain() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let [t1, t2, t3, t4] = packable(&store);
        let (a, h) = (Oid(1), Oid(3));

        let report = store.pack(t4).unwrap();

        // ROOT, a and g go from t1, and g from t2, so the row of t2 goes.
        assert_eq!(report.records, 4, "{report:?}");
        assert_eq!(assert_indexed(&store, "after the pack"), [t1, t3, t4]);
        let expected = [(t1, vec![h]), (t3, vec![ROOT]), (t4, vec![a])];
        assert_eq!(transactions(&store), expected);
        let range = |start, stop| -> Vec<Tid> {
            store
                .iterator(Some(start), Some(stop))
                .unwrap()
                .map(|txn| txn.unwrap().tid)
                .collect()
        };
        assert!(range(t2, t2).is_empty());
        assert_eq!(range(t1, t3), [t1, t3]);
    }

    #[test]
    fn every_crash_image_of_a_pack_keeps_the_index_and_the_records_together() {
        let built = MemVfs::new();
        let [t1, _, t3, t4] = packable(&Store::open_vfs(built.clone()).unwrap());
        let (a, h) = (Oid(1), Oid(3));

        // The crash images cover the pack, one record per batch, not the
        // commits before it.
        let vfs = built.durable_copy();
        {
            let store = Store::open_vfs(vfs.clone()).unwrap();
            let report = store.pack_in_batches(t4, 1, || {}).unwrap();
            assert_eq!(report.records, 4, "{report:?}");
            vfs.mark("packed");
        }

        let images = vfs.crash_images();
        assert!(images.len() > 1, "the simulation produced crash images");
        for image in &images {
            let what = format!("{image:?}");
            let store = Store::open_vfs(image.vfs())
                .unwrap_or_else(|e| panic!("{what} does not open without repair: {e}"));
            let rows = assert_indexed(&store, &what);
            // The iterator gives each row that is left, with no error.
            let tids: Vec<Tid> = store
                .iterator(None, None)
                .unwrap()
                .map(|txn| txn.unwrap_or_else(|e| panic!("{what}: {e}")).tid)
                .collect();
            assert_eq!(tids, rows, "{what}");
            for tid in [t1, t3, t4] {
                assert!(rows.contains(&tid), "{what} lost {tid:?}");
            }
            if image.is_after("packed") {
                let expected = [(t1, vec![h]), (t3, vec![ROOT]), (t4, vec![a])];
                assert_eq!(transactions(&store), expected, "{what}");
            }
        }
    }

    #[test]
    fn a_record_committed_during_the_pack_keeps_what_it_links_again() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let [a, g1, g2, g3] = [1, 2, 3, 4].map(Oid);
        let t1 = commit(
            &store,
            &[
                (ROOT, record(&[a, g1, g2])),
                (a, record(&[])),
                (g1, record(&[])),
                (g2, record(&[g3])),
                (g3, record(&[])),
            ],
        );
        let t2 = commit(&store, &[(ROOT, record(&[a]))]);

        // After the first batch, a commit links g2 again from a record
        // that it read before the pack. g2 holds g3.
        let mut linked = None;
        let report = store
            .pack_in_batches(t2, 2, || {
                if linked.is_none() {
                    linked = Some(commit(&store, &[(a, record(&[g2]))]));
                }
            })
            .unwrap();

        assert!(is_removed(&store, ROOT, t1));
        assert!(is_removed(&store, g1, t1));
        for oid in [a, g2, g3] {
            assert_eq!(
                store.load_serial(oid, t1).unwrap(),
                store.load_before(oid, Tid(t2.0 + 1)).unwrap().unwrap().data
            );
        }
        let linked = linked.unwrap();
        let read = store.load_before(g2, Tid(linked.0 + 1)).unwrap().unwrap();
        assert_eq!(read.serial, t1);
        assert_eq!((report.records, report.objects), (2, 1), "{report:?}");
    }

    #[test]
    fn the_newest_deletion_of_a_reachable_oid_stays() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let x = Oid(1);
        let t1 = commit(&store, &[(ROOT, record(&[x])), (x, record(&[]))]);
        let t2 = Tid(t1.0 + 1);
        let mut txn = store.tpc_begin_restore(t2, b"", b"", b"").unwrap();
        txn.restore(x, None).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();

        let report = store.pack(t2).unwrap();

        assert_eq!(report.records, 1, "{report:?}");
        assert!(is_removed(&store, x, t1));
        let history: Vec<_> = store
            .history(x, 10)
            .unwrap()
            .iter()
            .map(|entry| (entry.tid, entry.size))
            .collect();
        assert_eq!(history, [(t2, 0)]);
        assert!(matches!(store.load(x), Err(ZoeError::NotFound { .. })));
    }

    #[test]
    fn a_pack_removes_the_rows_at_or_before_its_tid_that_keep_no_record() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let root = commit(&store, &[(ROOT, record(&[]))]);
        // Two commits without a record: an empty one and one of namespace
        // writes only.
        let mut empty = store.tpc_begin(b"", b"", b"").unwrap();
        empty.vote().unwrap();
        let first = empty.finish().unwrap();
        let mut kv = store.tpc_begin(b"", b"", b"").unwrap();
        kv.kv_set(crate::kv::Flavour::Durable, "registry", b"k", b"v", None)
            .unwrap();
        kv.vote().unwrap();
        let second = kv.finish().unwrap();
        let after = commit(&store, &[(ROOT, record(&[]))]);
        let mut later = store.tpc_begin(b"", b"", b"").unwrap();
        later.vote().unwrap();
        let third = later.finish().unwrap();
        // A pack at the last commit with a record removes the empty rows
        // before it and keeps the one after it, in batches of one row. The
        // first record of the root goes, and its row with it.
        store.pack_in_batches(after, 1, || {}).unwrap();
        let rows: Vec<Tid> = store
            .backend
            .iter_txns(Tid::ZERO, Tid::MAX)
            .map(|row| row.unwrap().tid)
            .collect();
        assert_eq!(rows, [after, third]);
        assert!(!rows.contains(&root));
        assert!(!rows.contains(&first) && !rows.contains(&second));
        // The namespace keeps its value: pack never reads it.
        assert_eq!(
            store
                .kv_get(crate::kv::Flavour::Durable, "registry", b"k")
                .unwrap()
                .as_deref(),
            Some(&b"v"[..])
        );
        assert_indexed(&store, "after the pack");
    }

    #[test]
    fn a_pack_that_removes_every_record_of_its_tid_keeps_its_row() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        commit(&store, &[(ROOT, record(&[]))]);
        // Nothing refers to oid 1, so the pack removes its only record.
        let last = commit(&store, &[(Oid(1), record(&[]))]);
        store.pack(last).unwrap();
        assert!(store.load(Oid(1)).is_err());
        let rows: Vec<TxnMeta> = store
            .backend
            .iter_txns(Tid::ZERO, Tid::MAX)
            .map(|row| row.unwrap())
            .collect();
        let at_last = rows.iter().find(|row| row.tid == last).unwrap();
        assert_eq!(at_last.oid_count, 0);
        assert_eq!(store.last_transaction(), last);
        assert_indexed(&store, "after the pack");
    }

    #[test]
    fn a_pack_at_an_empty_last_commit_keeps_its_row() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        commit(&store, &[(ROOT, record(&[]))]);
        let mut empty = store.tpc_begin(b"", b"", b"").unwrap();
        empty.vote().unwrap();
        let earlier = empty.finish().unwrap();
        let mut kv = store.tpc_begin(b"", b"", b"").unwrap();
        kv.kv_set(crate::kv::Flavour::Durable, "registry", b"k", b"v", None)
            .unwrap();
        kv.vote().unwrap();
        let last = kv.finish().unwrap();
        store.pack(last).unwrap();
        let rows: Vec<Tid> = store
            .backend
            .iter_txns(Tid::ZERO, Tid::MAX)
            .map(|row| row.unwrap().tid)
            .collect();
        assert!(!rows.contains(&earlier), "{rows:?}");
        assert_eq!(rows.last(), Some(&last));
        assert_eq!(store.last_transaction(), last);
    }

    #[test]
    fn an_empty_row_with_index_keys_stops_the_pack_and_stays() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        commit(&store, &[(ROOT, record(&[]))]);
        let tid = commit(&store, &[(Oid(1), record(&[]))]);
        // The root links the object, so the pack keeps its record.
        let last = commit(&store, &[(ROOT, record(&[Oid(1)]))]);
        // The row of `tid` says that it keeps no record, but its record and
        // its index key stay. The fold puts the row into the tables first.
        store.fold().unwrap();
        let row = store.backend.iter_txns(tid, tid).next().unwrap().unwrap();
        let mut write = store.backend.begin_write().unwrap();
        write
            .replace_txn(&TxnMeta {
                oid_count: 0,
                ..row
            })
            .unwrap();
        write.commit().unwrap();
        let packed = store.pack(last);
        assert!(
            matches!(packed, Err(ZoeError::CorruptTxn { tid: found }) if found == tid),
            "{packed:?}"
        );
        assert!(store.backend.iter_txns(tid, tid).next().is_some());
    }

    #[test]
    fn the_transaction_rows_follow_the_records() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (a, g) = (Oid(1), Oid(2));
        let t1 = commit(
            &store,
            &[(ROOT, record(&[a, g])), (a, record(&[])), (g, record(&[]))],
        );
        commit(&store, &[(ROOT, record(&[a]))]);
        let t3 = commit(&store, &[(ROOT, record(&[a]))]);

        let report = store.pack(t3).unwrap();

        // t1 keeps a. t2 keeps nothing, so its row is gone.
        assert_eq!(transactions(&store), [(t1, vec![a]), (t3, vec![ROOT])]);
        assert_eq!(store.history(ROOT, 10).unwrap().len(), 1);
        let classes: Vec<_> = report.by_class.iter().collect();
        assert_eq!(
            classes,
            [(
                &"m.C".to_owned(),
                &ClassTotals {
                    records: 3,
                    bytes: report.bytes
                }
            )]
        );
        assert_eq!((report.records, report.objects), (3, 1), "{report:?}");
    }

    /// Write a store in `vfs` where `x` stays and `g` goes, each with `n`
    /// records.
    fn revisions(vfs: MemVfs, n: usize) -> Store {
        let store = Store::open_vfs(vfs).unwrap();
        let (x, g) = (Oid(1), Oid(2));
        commit(&store, &[(ROOT, record(&[x, g]))]);
        for _ in 0..n {
            commit(&store, &[(x, record(&[])), (g, record(&[]))]);
        }
        commit(&store, &[(ROOT, record(&[x]))]);
        store
    }

    /// The key of each record that the plans of a pack at `tid` select in
    /// batches of `batch`, with nothing removed between them.
    fn selected(store: &Store, tid: Tid, batch: usize) -> Vec<(Oid, Tid)> {
        let mut pack = Pack::new(store, tid, None);
        pack.mark_roots(store.last_transaction()).unwrap();
        let mut keys = Vec::new();
        let mut seen = HashSet::new();
        loop {
            let planned = pack.plan(batch).unwrap();
            if planned.is_empty() {
                return keys;
            }
            assert!(planned.len() <= batch);
            for removal in planned {
                let key = (removal.oid, removal.tid);
                assert!(seen.insert(key), "the plan selects {key:?} twice");
                keys.push(key);
            }
        }
    }

    #[test]
    fn the_plan_selects_each_record_once_when_nothing_removes_them() {
        let store = revisions(MemVfs::new(), 5);
        let last = store.last_transaction();
        let all = selected(&store, last, usize::MAX);
        // The old root, four records of x and five of g.
        assert_eq!(all.len(), 10, "{all:?}");
        for batch in [1, 2, 3, 4, 9] {
            assert_eq!(selected(&store, last, batch), all, "batch {batch}");
        }
    }

    #[test]
    fn a_pack_in_small_batches_removes_what_one_batch_removes() {
        let built = MemVfs::new();
        let store = revisions(built.clone(), 5);
        let last = store.last_transaction();
        drop(store);
        let packed = |batch| {
            let store = Store::open_vfs(built.durable_copy()).unwrap();
            let dry = store.pack_dry_run(last).unwrap();
            let report = store.pack_in_batches(last, batch, || {}).unwrap();
            assert_eq!(dry, report, "batch {batch}");
            (report, transactions(&store))
        };
        let (report, left) = packed(1000);
        assert_eq!((report.records, report.objects), (10, 1), "{report:?}");
        for batch in [1, 2, 3, 4] {
            assert_eq!(
                packed(batch),
                (report.clone(), left.clone()),
                "batch {batch}"
            );
        }
    }

    #[test]
    fn a_stopped_pack_ends_between_two_batches_and_a_later_pack_ends_it() {
        let built = MemVfs::new();
        let store = revisions(built.clone(), 5);
        let last = store.last_transaction();
        drop(store);
        let packed = Store::open_vfs(built.durable_copy()).unwrap();
        let full = packed.pack(last).unwrap();
        assert_eq!(full.records, 10, "{full:?}");

        // The stop runs after each batch. It stops after the second batch.
        let vfs = built.durable_copy();
        let store = Store::open_vfs(vfs.clone()).unwrap();
        let mut batches = 0;
        let steps = Steps::new(&store, 2, Duration::ZERO, || {
            batches += 1;
            batches == 2
        });
        let stopped = store.pack_or_stop(last, steps, || {});
        assert!(matches!(stopped, Err(ZoeError::Closed)), "{stopped:?}");
        assert_eq!(batches, 2);
        assert_eq!(store.backend.pack_watermark().unwrap(), last);
        assert_indexed(&store, "stopped");

        // The store opens without repair. A later pack at the same tid
        // removes what the stopped pack left.
        drop(store);
        let store = Store::open_vfs(vfs.durable_copy()).unwrap();
        assert_eq!(store.pack(last).unwrap().records, 6);
        assert_eq!(transactions(&store), transactions(&packed));
        assert_indexed(&store, "packed again");

        // A stop that never fires lets the pack end.
        let store = Store::open_vfs(built.durable_copy()).unwrap();
        assert_eq!(store.pack_until(last, || false).unwrap(), full);
        assert_eq!(transactions(&store), transactions(&packed));
    }

    #[test]
    fn a_step_of_the_largest_size_packs_as_the_full_pack() {
        let built = MemVfs::new();
        let store = revisions(built.clone(), 5);
        let last = store.last_transaction();
        drop(store);
        let full = Store::open_vfs(built.durable_copy()).unwrap();
        let report = full.pack_full(last).unwrap();
        // No size of a step makes the pack reserve memory for that size.
        let options = Options {
            pack_step: usize::MAX,
            ..Options::default()
        };
        let store = Store::open_full(built.durable_copy(), SystemClock, options).unwrap();
        assert_eq!(store.pack(last).unwrap(), report);
        assert_eq!(transactions(&store), transactions(&full));
    }

    /// Open a copy of `built` whose packs take steps of 1 record and a
    /// pause of an hour, and start a pack at `last` on another thread
    /// with the stop `stopped`. Return the store, and the pack once its
    /// first step is done.
    fn pack_in_a_pause(
        built: &MemVfs,
        last: Tid,
        stopped: &Arc<AtomicBool>,
    ) -> (Arc<Store>, thread::JoinHandle<Result<PackReport>>) {
        let options = Options {
            pack_step: 1,
            pack_pause: Duration::from_secs(3600),
            ..Options::default()
        };
        let store = Arc::new(Store::open_full(built.durable_copy(), SystemClock, options).unwrap());
        let (stepped, steps) = std::sync::mpsc::channel();
        store.packing.set_hook(Some(Arc::new(move |_, _| {
            let _ = stepped.send(());
        })));
        let pack = {
            let (store, stopped) = (Arc::clone(&store), Arc::clone(stopped));
            thread::spawn(move || store.pack_until(last, || stopped.load(Ordering::SeqCst)))
        };
        steps.recv().unwrap();
        (store, pack)
    }

    #[test]
    fn a_stop_with_a_wake_ends_the_pause_and_the_pack_at_once() {
        let built = MemVfs::new();
        let store = revisions(built.clone(), 5);
        let last = store.last_transaction();
        drop(store);
        let stopped = Arc::new(AtomicBool::new(false));
        let (store, pack) = pack_in_a_pause(&built, last, &stopped);
        // The pack pauses after its first step. A stop and a wake end the
        // pause, and the pack ends with `Closed` at once.
        thread::sleep(Duration::from_millis(50));
        let woken = std::time::Instant::now();
        stopped.store(true, Ordering::SeqCst);
        store.pack_waker().wake();
        let ended = pack.join().unwrap();
        assert!(matches!(ended, Err(ZoeError::Closed)), "{ended:?}");
        let waited = woken.elapsed();
        assert!(
            waited < MAX_PACK_PAUSE / 2,
            "the pack ended {waited:?} after the wake"
        );
        // The pack removed the record of its first step and no more.
        assert_eq!(store.pack_full(last).unwrap().records, 9);
    }

    #[test]
    fn a_pause_lasts_at_most_a_second() {
        let built = MemVfs::new();
        let store = revisions(built.clone(), 5);
        let last = store.last_transaction();
        drop(store);
        // A stop without a wake ends the pack at the end of the pause, and
        // a pause of an hour lasts one second.
        let stopped = Arc::new(AtomicBool::new(true));
        let started = std::time::Instant::now();
        let (_store, pack) = pack_in_a_pause(&built, last, &stopped);
        let ended = pack.join().unwrap();
        assert!(matches!(ended, Err(ZoeError::Closed)), "{ended:?}");
        let took = started.elapsed();
        assert!(took >= MAX_PACK_PAUSE, "the pack took {took:?}");
        assert!(took < MAX_PACK_PAUSE * 10, "the pack took {took:?}");
    }

    #[test]
    fn a_wake_before_the_pause_ends_that_pause() {
        let built = MemVfs::new();
        let store = revisions(built.clone(), 5);
        let last = store.last_transaction();
        drop(store);
        let options = Options {
            pack_step: 1,
            pack_pause: Duration::from_secs(3600),
            ..Options::default()
        };
        let store = Store::open_full(built.durable_copy(), SystemClock, options).unwrap();
        // A stop and its wake before the first pause end the pack after
        // its first step, with no pause.
        store.pack_waker().wake();
        let started = std::time::Instant::now();
        let ended = store.pack_until(last, || true);
        assert!(matches!(ended, Err(ZoeError::Closed)), "{ended:?}");
        let took = started.elapsed();
        assert!(took < MAX_PACK_PAUSE / 2, "the pack took {took:?}");
    }

    #[test]
    fn a_record_without_a_class_name_goes_under_the_unknown_key() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let [x, garbage, persistent, deleted] = [1, 2, 3, 4].map(Oid);
        // The class pickle of a persistent class is a persistent reference.
        let persistent_class = b"\x80\x03C\x08\x00\x00\x00\x00\x00\x00\x00\x09Q.\x80\x03}.";
        let t1 = commit(
            &store,
            &[
                (ROOT, record(&[x])),
                (x, record(&[])),
                (garbage, b"not a pickle".to_vec()),
                (persistent, persistent_class.to_vec()),
                (deleted, record(&[])),
            ],
        );
        let t2 = Tid(t1.0 + 1);
        let mut txn = store.tpc_begin_restore(t2, b"", b"", b"").unwrap();
        txn.restore(deleted, None).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();

        let dry = store.pack_dry_run(t2).unwrap();
        let report = store.pack(t2).unwrap();
        assert_eq!(dry, report);

        let unknown = (b"not a pickle".len() + persistent_class.len()) as u64;
        let classes: Vec<(&str, u64, u64)> = report
            .by_class
            .iter()
            .map(|(class, totals)| (class.as_str(), totals.records, totals.bytes))
            .collect();
        assert_eq!(
            classes,
            [
                (PackReport::UNKNOWN_CLASS, 3, unknown),
                ("m.C", 1, record(&[]).len() as u64),
            ]
        );
        assert_eq!((report.records, report.objects), (4, 3), "{report:?}");
    }

    #[test]
    fn reads_stay_consistent_while_a_pack_removes_rows() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let oids: Vec<Oid> = (1..=6).map(Oid).collect();
        let mut writes = vec![(ROOT, record(&oids))];
        writes.extend(oids.iter().map(|&oid| (oid, record(&[]))));
        commit(&store, &writes);
        for &oid in &oids {
            commit(&store, &[(oid, record(&[]))]);
        }
        let last = commit(&store, &[(ROOT, record(&oids[..1]))]);

        // An iterator from before the pack, read one transaction per
        // batch, and every history in each batch.
        let mut iterator = store.iterator(None, None).unwrap();
        let mut seen = 0;
        store
            .pack_in_batches(last, 1, || {
                if let Some(txn) = iterator.next() {
                    txn.unwrap();
                    seen += 1;
                }
                for oid in std::iter::once(ROOT).chain(oids.iter().copied()) {
                    match store.history(oid, 10) {
                        Ok(_) | Err(ZoeError::NotFound { .. }) => {}
                        Err(e) => panic!("{oid:?}: {e}"),
                    }
                }
            })
            .unwrap();
        for txn in iterator {
            txn.unwrap();
            seen += 1;
        }
        assert!(seen > 0);
        for (_, records) in transactions(&store) {
            assert!(!records.is_empty());
        }
    }

    #[test]
    fn history_leaves_out_a_record_that_a_pack_removed_with_its_row() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let g = Oid(1);
        let t1 = commit(&store, &[(ROOT, record(&[g])), (g, record(&[]))]);
        let t2 = commit(&store, &[(ROOT, record(&[]))]);
        let t3 = commit(&store, &[(g, record(&[]))]);
        // The versions come from a snapshot before the pack, and the rows
        // from a read after it.
        let versions = store.backend.history(g, 10).unwrap();
        assert_eq!(versions.len(), 2);

        store.pack(t2).unwrap();

        let entries = store.history_entries(g, versions, 10).unwrap();
        let tids: Vec<Tid> = entries.iter().map(|entry| entry.tid).collect();
        assert_eq!(tids, [t3]);
        assert!(is_removed(&store, g, t1));
    }

    #[test]
    fn a_pack_before_the_last_pack_does_nothing() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let a = Oid(1);
        let t1 = commit(&store, &[(ROOT, record(&[a])), (a, record(&[]))]);
        let t2 = commit(&store, &[(a, record(&[]))]);
        let t3 = commit(&store, &[(a, record(&[]))]);

        assert_eq!(store.pack(t2).unwrap().records, 1);
        assert_eq!(store.backend.pack_watermark().unwrap(), t2);
        assert_eq!(store.pack_dry_run(t1).unwrap(), PackReport::default());
        assert_eq!(store.pack(t1).unwrap(), PackReport::default());
        assert_eq!(store.load_serial(a, t2).unwrap(), record(&[]));
        assert_eq!(store.backend.pack_watermark().unwrap(), t2);

        // A pack at a tid after the last tid packs at the last tid.
        assert_eq!(store.pack(Tid::MAX).unwrap().records, 1);
        assert_eq!(store.backend.pack_watermark().unwrap(), t3);
        assert!(is_removed(&store, a, t2));
    }

    /// Raise the watermark of a store after a pack at its third tid chose
    /// its window and before the first batch of that pack: the batch of
    /// the marks with `marks`, else the one of the records. `raised` is
    /// the index of the raised tid. Return the store and its four tids.
    fn raise_before_the_first_batch(marks: bool, raised: usize) -> (Store, [Tid; 4]) {
        let options = Options {
            pack_gc: false,
            pack_keep: !marks,
            pack_retention: 1,
            ..Options::default()
        };
        let store = Store::open_full(MemVfs::new(), SystemClock, options).unwrap();
        let a = Oid(1);
        let tids = [0; 4].map(|_| commit(&store, &[(a, record(&[]))]));
        if marks {
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.keep(a, Some(tids[0]), "owner").unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
        store.fold().unwrap();

        let mut pack = Pack::new(&store, tids[2], Some(tids[2]));
        let now = millis(store.clock.now());
        (pack.window, pack.header) = store.window_of_pack(tids[2], Tid::ZERO, now).unwrap();
        store.restore_pack_watermark(tids[raised]).unwrap();
        if marks {
            let keys = pack.plan_marks(BATCH).unwrap();
            assert_eq!(keys.len(), 1);
            pack.remove_marks(keys).unwrap();
        }
        let removals = pack.plan(BATCH).unwrap();
        assert_eq!(removals.len(), 2);
        pack.remove(removals).unwrap();
        (store, tids)
    }

    #[test]
    fn a_raise_after_the_choice_of_the_window_stays_after_the_pack_and_its_revert() {
        let watermark = |store: &Store| store.backend.pack_watermark().unwrap();
        for marks in [false, true] {
            // A raise before the pack tid: the header keeps it.
            let (store, [_, t2, t3, _]) = raise_before_the_first_batch(marks, 1);
            assert_eq!(watermark(&store), t3, "marks {marks}");
            assert_eq!(store.pack_revert().unwrap().pack, t3, "marks {marks}");
            assert_eq!(watermark(&store), t2, "marks {marks}");

            // A raise past the pack tid: the window is not at the watermark.
            let (store, [_, _, t3, t4]) = raise_before_the_first_batch(marks, 3);
            assert_eq!(watermark(&store), t4, "marks {marks}");
            assert_eq!(store.pack_windows().unwrap()[0].pack, t3, "marks {marks}");
            let error = store.pack_revert();
            assert!(
                matches!(error, Err(ZoeError::Undo { oid: None, .. })),
                "marks {marks}: {error:?}"
            );
            assert_eq!(watermark(&store), t4, "marks {marks}");
        }
    }

    #[test]
    fn an_unreadable_record_committed_during_the_pack_stops_it() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let [a, g1, g2] = [1, 2, 3].map(Oid);
        let t1 = commit(
            &store,
            &[
                (ROOT, record(&[a, g1, g2])),
                (a, record(&[])),
                (g1, record(&[])),
                (g2, record(&[])),
            ],
        );
        let t2 = commit(&store, &[(ROOT, record(&[a]))]);
        let mut unreadable = record(&[g2]);
        unreadable.insert(unreadable.len() - 2, 0xff);

        let mut written = None;
        let result = store.pack_in_batches(t2, 1, || {
            if written.is_none() {
                written = Some(commit(&store, &[(a, unreadable.clone())]));
            }
        });

        let written = written.unwrap();
        let named = format!("oid {a:?}, tid {written:?}");
        assert!(
            matches!(&result, Err(ZoeError::Format(text)) if text.contains(&named)),
            "{result:?}"
        );
        // The first batch removed the old root, and nothing after it.
        assert!(is_removed(&store, ROOT, t1));
        for oid in [g1, g2] {
            assert_eq!(store.load_serial(oid, t1).unwrap(), record(&[]));
        }
    }

    /// Commit `data` for `oid` with a blob that holds `bytes`.
    fn commit_blob(store: &Store, oid: Oid, data: &[u8], bytes: &[u8]) -> Tid {
        let serial = store.load(oid).map_or(Tid::ZERO, |(_, serial)| serial);
        let mut file = store.new_blob_file().unwrap();
        file.write_all(bytes).unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store_blob(oid, serial, data, file).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap()
    }

    #[test]
    fn a_pack_killed_after_its_commit_ends_at_the_next_open() {
        let vfs = MemVfs::new();
        let (f, g) = (Oid(1), Oid(2));
        let (t1, t2) = {
            let store = Store::open_vfs(vfs.clone()).unwrap();
            commit(&store, &[(ROOT, record(&[f, g]))]);
            let t1 = commit_blob(&store, f, &record(&[]), b"f1");
            commit_blob(&store, g, &record(&[]), b"g1");
            commit(&store, &[(ROOT, record(&[f]))]);
            let t2 = commit_blob(&store, f, &record(&[]), b"f2");
            (t1, t2)
        };
        let vfs = vfs.durable_copy();
        let g1 = store_blob_tid(&vfs, g);

        // The process dies when the pack syncs the directory of a removed
        // blob file, after the backend commit.
        let store = Store::open_vfs(vfs.clone()).unwrap();
        vfs.kill_at_dir_sync(&oid_dir(f));
        assert!(store.pack(t2).is_err());
        std::mem::forget(store);
        vfs.restart();
        vfs.mark("killed");

        // The next open removes the blob files that lost their record.
        let store = Store::open_vfs(vfs.clone()).unwrap();
        for (oid, tid) in [(f, t1), (g, g1)] {
            assert!(is_removed(&store, oid, tid));
            assert!(!vfs.names().contains(&blob_name(oid, tid)), "{oid:?}");
        }
        assert!(vfs.names().iter().all(|name| !name.ends_with(".intent")));
        assert_eq!(store.backend.pack_watermark().unwrap(), t2);
        // A second pack finds nothing left to remove.
        assert_eq!(store.pack(t2).unwrap().records, 0);
        drop(store);

        // Every crash image of the killed pack and the open after it
        // opens, keeps the current blob and has a file for each blob
        // record. After the open, no blob file is left without its blob
        // record.
        let images = vfs.crash_images();
        assert!(images.iter().any(|image| image.is_after("killed")));
        for image in images {
            let image_vfs = image.vfs();
            let store = Store::open_vfs(image_vfs.clone())
                .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
            assert_indexed(&store, &format!("{image:?}"));
            store.verify_blob(f, t2).unwrap();
            for (oid, tid) in [(f, t1), (g, g1)] {
                match store.verify_blob(oid, tid) {
                    Ok(()) => assert!(!image.is_after("killed"), "{image:?}"),
                    Err(ZoeError::NotFound { .. }) => {}
                    Err(e) => panic!("{image:?}: {e}"),
                }
            }
            let left = orphans(&store, &image_vfs, &[(f, t1), (f, t2), (g, g1)]);
            assert!(left.is_empty(), "{image:?} keeps {left:?}");
        }
    }

    /// Return the blob files in `vfs` that have no blob record in `store`.
    /// The blob files of `known` are the only ones that a test can make.
    fn orphans(store: &Store, vfs: &MemVfs, known: &[(Oid, Tid)]) -> Vec<String> {
        let names = vfs.names();
        let mut orphans: Vec<String> = names
            .iter()
            .filter(|name| name.ends_with(".blob"))
            .filter(|name| !known.iter().any(|&(o, t)| blob_name(o, t) == **name))
            .cloned()
            .collect();
        for &(oid, tid) in known {
            let name = blob_name(oid, tid);
            if names.contains(&name) && store.backend.load_blob(oid, tid).unwrap().is_none() {
                orphans.push(name);
            }
        }
        orphans
    }

    #[test]
    fn a_killed_pack_then_an_open_then_a_power_loss() {
        let built = MemVfs::new();
        let f = Oid(1);
        let (t1, t2) = {
            let store = Store::open_vfs(built.clone()).unwrap();
            commit(&store, &[(ROOT, record(&[f]))]);
            let t1 = commit_blob(&store, f, &record(&[]), b"one");
            let t2 = commit_blob(&store, f, &record(&[]), b"two");
            (t1, t2)
        };
        let vfs = built.durable_copy();
        let old = blob_name(f, t1);

        // The pack commits the removal of f at t1, removes its file and
        // dies at the sync of its directory. So the removal of the file is
        // not durable.
        let store = Store::open_vfs(vfs.clone()).unwrap();
        vfs.kill_at_dir_sync(&oid_dir(f));
        assert!(store.pack(t2).is_err());
        std::mem::forget(store);
        vfs.restart();
        // The next open finds no file to remove, and removes the intent
        // file.
        drop(Store::open_vfs(vfs.clone()).unwrap());
        vfs.mark("opened");
        assert!(!vfs.names().contains(&old));

        // A power loss after the open must not bring back a file that no
        // intent file names.
        let mut checked = 0;
        for image in vfs.crash_images() {
            if !image.is_after("opened") {
                continue;
            }
            let image_vfs = image.vfs();
            let store = Store::open_vfs(image_vfs.clone()).unwrap();
            assert_indexed(&store, &format!("{image:?}"));
            assert!(is_removed(&store, f, t1), "{image:?}");
            let left = orphans(&store, &image_vfs, &[(f, t1), (f, t2)]);
            assert!(left.is_empty(), "{image:?} keeps {left:?}");
            checked += 1;
        }
        assert!(checked > 0);
    }

    /// Return the tid of the only blob record of `oid` in the store in
    /// `vfs`.
    fn store_blob_tid(vfs: &MemVfs, oid: Oid) -> Tid {
        let store = Store::open_vfs(vfs.durable_copy()).unwrap();
        let history = store.backend.history(oid, 10).unwrap();
        let [version] = &history[..] else {
            panic!("{history:?}");
        };
        version.tid
    }

    /// Return a record of class `m.C` that holds `tag` and a reference to
    /// each oid of `refs`.
    fn tagged(refs: &[Oid], tag: u32) -> Vec<u8> {
        let mut p = b"\x80\x03cm\nC\nq\x00.\x80\x03}(X\x01\x00\x00\x00tJ".to_vec();
        p.extend_from_slice(&tag.to_le_bytes());
        for (i, oid) in refs.iter().enumerate() {
            p.extend_from_slice(&[b'K', u8::try_from(i).unwrap(), b'C', 8]);
            p.extend_from_slice(&oid.0.to_be_bytes());
            p.extend_from_slice(b"h\x00\x86Q");
        }
        p.extend_from_slice(b"u.");
        p
    }

    /// Run a pack in batches of one record while another thread links
    /// unreachable objects again, from references that it read before T.
    /// With `targeted`, the thread links the object whose newest record
    /// the pack removes next. Return the objects that the thread linked
    /// while their newest record was still there.
    fn pack_during_stale_links(targeted: bool, first: u64) -> usize {
        const N: u64 = 40;
        let store = Arc::new(Store::open_vfs(MemVfs::new()).unwrap());
        // The holders stay reachable. Each a_i holds b_i, which comes after
        // a_i in key order.
        let holders: Vec<Oid> = (1..=4).map(Oid).collect();
        let a = |i: u64| Oid(100 + 2 * i);
        let b = |i: u64| Oid(101 + 2 * i);
        let mut writes = vec![(ROOT, tagged(&holders, 0))];
        writes.extend(holders.iter().map(|&h| (h, tagged(&[], 0))));
        for i in 0..N {
            writes.push((a(i), tagged(&[b(i)], 0)));
            writes.push((b(i), tagged(&[], 0)));
        }
        let t1 = commit(&store, &writes);
        let mut writes = Vec::new();
        for i in 0..N {
            writes.push((a(i), tagged(&[b(i)], 1)));
            writes.push((b(i), tagged(&[], 1)));
        }
        let t2 = commit(&store, &writes);
        // A holder links every a_i, then drops them at T.
        let all: Vec<Oid> = (0..N).map(a).collect();
        commit(&store, &[(holders[0], tagged(&all, 2))]);
        let t = commit(&store, &[(holders[0], tagged(&[], 3))]);

        let present = |store: &Store, oid: Oid, tid: Tid| match store.load_serial(oid, tid) {
            Ok(_) => true,
            Err(ZoeError::NotFound { .. }) => false,
            Err(e) => panic!("{e}"),
        };
        let done = Arc::new(AtomicBool::new(false));
        let writer = {
            let (store, done) = (Arc::clone(&store), Arc::clone(&done));
            thread::spawn(move || {
                let mut linked = Vec::new();
                let mut i = first;
                let mut tag = 10;
                while !done.load(Ordering::Relaxed) && i < N {
                    if targeted {
                        // The next object of the pack: its first record is
                        // gone, and its newest is not.
                        let next = (0..N)
                            .find(|&j| present(&store, a(j), t2) && !present(&store, a(j), t1));
                        let Some(j) = next else {
                            thread::yield_now();
                            continue;
                        };
                        i = j;
                    }
                    tag += 1;
                    let holder = holders[1 + (i as usize % 3)];
                    commit(&store, &[(holder, tagged(&[a(i)], tag))]);
                    if present(&store, a(i), t2) {
                        linked.push(i);
                    }
                    if !targeted {
                        i += 3;
                    }
                }
                linked
            })
        };
        let report = store.pack_in_batches(t, 1, || {}).unwrap();
        done.store(true, Ordering::Relaxed);
        let linked = writer.join().unwrap();
        assert!(report.records > 0);
        for &i in &linked {
            assert!(
                present(&store, a(i), t2),
                "a_{i} was linked again and removed"
            );
            assert!(
                present(&store, b(i), t2),
                "b_{i}, which a_{i} holds, was removed"
            );
        }
        linked.len()
    }

    #[test]
    fn a_link_that_lands_while_the_pack_waits_for_the_sequencer_keeps_its_target() {
        // A finish can end after the first mark of a batch and before the
        // pack holds the commit sequencer. Only the mark under the
        // sequencer sees it. The targeted runs hit that window.
        let mut linked = 0;
        for first in [0, 2, 4] {
            linked += pack_during_stale_links(true, first);
        }
        linked += pack_during_stale_links(false, 1);
        assert!(linked > 0);
    }

    #[test]
    fn a_corrupt_record_stops_the_pack_and_stays() {
        let vfs = MemVfs::new();
        let g = Oid(1);
        let (t1, t2) = {
            let store = Store::open_vfs(vfs.clone()).unwrap();
            let t1 = commit(&store, &[(ROOT, record(&[g])), (g, record(&[]))]);
            let t2 = commit(&store, &[(ROOT, record(&[]))]);
            (t1, t2)
        };
        // Flip the last bit of the unreachable record of g.
        {
            let records: redb::TableDefinition<&[u8; 16], &[u8]> =
                redb::TableDefinition::new("records");
            let db = redb::Builder::new()
                .create_with_backend(vfs.file("zoe.redb"))
                .unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(records).unwrap();
                let key = crate::format::record_key(g, t1);
                let mut frame = redb::ReadableTable::get(&table, &key)
                    .unwrap()
                    .unwrap()
                    .value()
                    .to_vec();
                *frame.last_mut().unwrap() ^= 1;
                table.insert(&key, frame.as_slice()).unwrap();
            }
            txn.commit().unwrap();
        }
        let store = Store::open_vfs(vfs).unwrap();

        // A pack must not delete the evidence of a corruption. The error
        // names the record. A dry run stops at the same record.
        for error in [store.pack_dry_run(t2), store.pack(t2)] {
            assert!(
                matches!(error, Err(ZoeError::CorruptRecord { oid, tid }) if oid == g && tid == t1),
                "{error:?}"
            );
        }
        assert_eq!(store.load_serial(ROOT, t1).unwrap(), record(&[g]));
        assert_eq!(store.backend.pack_watermark().unwrap(), Tid::ZERO);
    }

    #[test]
    fn a_reachable_record_that_does_not_decode_stops_the_dry_run() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let g = Oid(1);
        commit(&store, &[(ROOT, record(&[g])), (g, record(&[]))]);
        let t2 = commit(&store, &[(ROOT, b"not a pickle".to_vec())]);
        let named = format!("oid {ROOT:?}, tid {t2:?}");
        for result in [store.pack_dry_run(t2), store.pack(t2)] {
            assert!(
                matches!(&result, Err(ZoeError::Format(text)) if text.contains(&named)),
                "{result:?}"
            );
        }
    }

    /// The bytes of each file under `dir`, by path.
    fn tree(dir: &std::path::Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
        let mut files = BTreeMap::new();
        let mut todo = vec![dir.to_path_buf()];
        while let Some(dir) = todo.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    todo.push(path);
                } else {
                    files.insert(path.clone(), std::fs::read(&path).unwrap());
                }
            }
        }
        files
    }

    /// A directory of one test. Dropping it removes the directory, also
    /// when the test fails.
    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("zoe-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            TempDir(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn a_read_only_store_runs_a_dry_run_and_changes_no_byte() {
        let temp = TempDir::new("dry-run");
        let dir = &temp.0;
        let (f, g) = (Oid(1), Oid(2));
        let last = {
            let store = Store::open(dir).unwrap();
            commit(&store, &[(ROOT, record(&[f, g])), (g, record(&[]))]);
            commit_blob(&store, f, &record(&[]), b"first");
            commit_blob(&store, f, &record(&[]), b"second");
            commit(&store, &[(ROOT, record(&[f]))])
        };
        let before = tree(dir);

        let store = Store::open_read_only(dir).unwrap();
        let report = store.pack_dry_run(last).unwrap();
        drop(store);
        assert!(tree(dir) == before, "the dry run changed a file");
        assert_eq!(
            (
                report.records,
                report.objects,
                report.blobs,
                report.blob_bytes
            ),
            (3, 1, 1, 5),
            "{report:?}"
        );

        let store = Store::open(dir).unwrap();
        assert_eq!(store.pack(last).unwrap(), report);
    }

    /// Check that a pack of the store in `dir` at `at` and its dry run fail
    /// with `NoRoot` and change no file.
    fn assert_no_root(dir: &std::path::Path, at: Tid) {
        let before = tree(dir);
        let dry = Store::open_read_only(dir).unwrap().pack_dry_run(at);
        assert!(matches!(dry, Err(ZoeError::NoRoot)), "{dry:?}");
        assert!(tree(dir) == before, "the dry run changed a file");

        let store = Store::open(dir).unwrap();
        let rows = assert_indexed(&store, "before the pack");
        for error in [store.pack(at), store.pack_full(at)] {
            assert!(matches!(error, Err(ZoeError::NoRoot)), "{error:?}");
        }
        assert_eq!(assert_indexed(&store, "after the pack"), rows);
        assert_eq!(store.backend.pack_watermark().unwrap(), Tid::ZERO);
        drop(store);
        let blobs = |files: BTreeMap<std::path::PathBuf, Vec<u8>>| -> Vec<_> {
            let blobs = dir.join("blobs");
            files
                .into_iter()
                .filter(|(p, _)| p.starts_with(&blobs))
                .collect()
        };
        assert!(blobs(tree(dir)) == blobs(before), "the pack changed a blob");
    }

    #[test]
    fn a_pack_of_a_store_without_a_root_object_fails_and_removes_nothing() {
        let temp = TempDir::new("no-root");
        let dir = &temp.0;
        let (a, f) = (Oid(1), Oid(2));
        let (t1, t2) = {
            let store = Store::open(dir).unwrap();
            commit(&store, &[(a, record(&[f]))]);
            let t1 = commit_blob(&store, f, &record(&[]), b"first");
            (t1, commit_blob(&store, f, &record(&[]), b"second"))
        };
        assert_no_root(dir, t2);
        // The records after the pack tid do not name the older objects.
        assert_no_root(dir, t1);

        // Without garbage collection, the pack removes the old revision
        // alone.
        let options = Options {
            pack_gc: false,
            ..Options::default()
        };
        let store = Store::open_with(dir, options).unwrap();
        let report = store.pack(t2).unwrap();
        assert_eq!((report.records, report.objects, report.blobs), (1, 0, 1));
        assert!(is_removed(&store, f, t1));
        assert_eq!(store.load(a).unwrap().0, record(&[f]));
    }

    #[test]
    fn a_pack_of_a_store_whose_root_object_is_deleted_fails() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let a = Oid(1);
        let t1 = commit(&store, &[(ROOT, record(&[a])), (a, record(&[]))]);
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.delete(ROOT, t1).unwrap();
        txn.vote().unwrap();
        let t2 = txn.finish().unwrap();
        for error in [store.pack_dry_run(t2), store.pack(t2)] {
            assert!(matches!(error, Err(ZoeError::NoRoot)), "{error:?}");
        }
        assert_eq!(store.load(a).unwrap().1, t1);
        // The root object is there at t1.
        assert_eq!(store.pack(t1).unwrap().records, 0);
    }

    #[test]
    fn a_root_object_after_the_pack_tid_is_enough_for_the_pack() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (a, g) = (Oid(1), Oid(2));
        let t1 = commit(&store, &[(a, record(&[])), (g, record(&[]))]);
        commit(&store, &[(ROOT, record(&[a]))]);
        assert_eq!(store.pack(t1).unwrap().records, 1);
        assert!(is_removed(&store, g, t1));
        assert_eq!(store.load(a).unwrap().1, t1);
    }

    #[test]
    fn a_pack_before_the_first_record_needs_no_root_object() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let t1 = commit(&store, &[(Oid(1), record(&[]))]);
        let report = store.pack(Tid(t1.0 - 1)).unwrap();
        assert_eq!(report, PackReport::default());
        assert_eq!(store.load(Oid(1)).unwrap().1, t1);
    }

    #[test]
    fn a_pack_of_an_empty_store_removes_nothing() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        assert_eq!(store.pack_dry_run(Tid::MAX).unwrap(), PackReport::default());
        assert_eq!(store.pack(Tid::MAX).unwrap(), PackReport::default());
        assert_eq!(store.backend.pack_watermark().unwrap(), Tid::ZERO);
    }

    /// Open the store in `vfs` with `Options::pack_gc` false.
    fn without_gc(vfs: MemVfs) -> Store {
        let options = Options {
            pack_gc: false,
            ..Options::default()
        };
        Store::open_full(vfs, SystemClock, options).unwrap()
    }

    /// Commit `writes` with the current serial of each oid. `None` deletes
    /// the oid.
    fn commit_or_delete(store: &Store, writes: &[(Oid, Option<Vec<u8>>)]) -> Tid {
        let mut txn = store.tpc_begin(b"user", b"", b"").unwrap();
        for (oid, data) in writes {
            let serial = store.load(*oid).map_or(Tid::ZERO, |(_, serial)| serial);
            match data {
                Some(data) => txn.store(*oid, serial, data).unwrap(),
                None => txn.delete(*oid, serial).unwrap(),
            }
        }
        txn.vote().unwrap();
        txn.finish().unwrap()
    }

    /// The key of each record of `store`.
    fn keys(store: &Store) -> BTreeSet<(Oid, Tid)> {
        store
            .backend
            .record_keys(Oid(0), usize::MAX)
            .unwrap()
            .into_iter()
            .collect()
    }

    #[test]
    fn a_pack_without_gc_keeps_the_newest_record_of_an_unreachable_object() {
        let vfs = MemVfs::new();
        let store = without_gc(vfs.clone());
        let g = Oid(1);
        let t1 = commit(&store, &[(ROOT, record(&[g])), (g, record(&[]))]);
        let t2 = commit(&store, &[(g, record(&[]))]);
        let t3 = commit(&store, &[(ROOT, record(&[]))]);

        let dry = store.pack_dry_run(t3).unwrap();
        let report = store.pack(t3).unwrap();

        // No reader reaches g. Its newest record stays, and its older
        // record goes with the old root.
        assert_eq!(dry, report);
        assert_eq!((report.records, report.objects), (2, 0), "{report:?}");
        assert_eq!(keys(&store), BTreeSet::from([(ROOT, t3), (g, t2)]));
        assert!(is_removed(&store, g, t1));
        assert_eq!(store.load(g).unwrap(), (record(&[]), t2));
        assert_eq!(transactions(&store), [(t2, vec![g]), (t3, vec![ROOT])]);
        assert_indexed(&store, "without gc");

        // The store does not record the option. A default open collects
        // garbage, and a pack at the same tid removes g.
        drop(store);
        let store = Store::open_vfs(vfs).unwrap();
        let report = store.pack(t3).unwrap();
        assert_eq!((report.records, report.objects), (1, 1), "{report:?}");
        assert_eq!(keys(&store), BTreeSet::from([(ROOT, t3)]));
        assert_indexed(&store, "with gc after a pack without gc");
    }

    #[test]
    fn a_pack_without_gc_removes_an_object_whose_newest_record_is_a_deletion() {
        let store = without_gc(MemVfs::new());
        let (d, k) = (Oid(1), Oid(2));
        let t1 = commit(
            &store,
            &[(ROOT, record(&[d, k])), (d, record(&[])), (k, record(&[]))],
        );
        commit(&store, &[(d, record(&[]))]);
        let t3 = commit_or_delete(&store, &[(d, None)]);
        let t4 = commit(&store, &[(k, record(&[]))]);
        let t5 = commit_or_delete(&store, &[(k, None)]);

        let report = store.pack(t4).unwrap();

        // The root reaches d, but its newest record at or before t4 is a
        // deletion: each of its records goes. The deletion of k comes
        // after t4, so k keeps its newest record at or before t4.
        assert_eq!((report.records, report.objects), (4, 1), "{report:?}");
        assert_eq!(keys(&store), BTreeSet::from([(ROOT, t1), (k, t4), (k, t5)]));
        for tid in [t1, t3, Tid(t3.0 + 1), Tid::MAX] {
            let read = store.load_before(d, tid);
            assert!(matches!(read, Err(ZoeError::NotFound { .. })), "{read:?}");
        }
        assert_eq!(store.load_before(k, t5).unwrap().unwrap().serial, t4);
        assert_eq!(
            transactions(&store),
            [(t1, vec![ROOT]), (t4, vec![k]), (t5, vec![k])]
        );
        assert_indexed(&store, "without gc");
    }

    #[test]
    fn a_pack_without_gc_reads_no_reference() {
        let store = without_gc(MemVfs::new());
        let t1 = commit(&store, &[(ROOT, b"not a pickle".to_vec())]);
        let t2 = commit(&store, &[(ROOT, b"not a pickle either".to_vec())]);

        // A pack with garbage collection would fail with `Format` here.
        let dry = store.pack_dry_run(t2).unwrap();
        let mut written = None;
        let report = store
            .pack_in_batches(t2, 1, || {
                if written.is_none() {
                    written = Some(commit(&store, &[(ROOT, b"no pickle".to_vec())]));
                }
            })
            .unwrap();

        assert_eq!(dry, report);
        assert_eq!(report.records, 1, "{report:?}");
        assert!(is_removed(&store, ROOT, t1));
        assert_eq!(store.load_serial(ROOT, t2).unwrap(), b"not a pickle either");
        assert!(written.is_some());
    }

    /// A generator of pseudo-random numbers for the tests: xorshift64*. The
    /// seed is not 0.
    struct Random(u64);

    impl Random {
        /// Return a number below `n`.
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            let n = n as u64;
            usize::try_from(self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) % n).unwrap()
        }
    }

    #[test]
    fn a_pack_without_gc_keeps_the_newest_record_of_each_object_at_or_before_t() {
        const OBJECTS: u64 = 12;
        for seed in 1..=16_u64 {
            let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let store = without_gc(MemVfs::new());
            let oids: Vec<Oid> = (0..OBJECTS).map(Oid).collect();
            // Each record that the store holds, and true for a deletion.
            let mut records: BTreeMap<(Oid, Tid), bool> = BTreeMap::new();
            let mut deleted: BTreeSet<Oid> = BTreeSet::new();
            let first: Vec<_> = oids.iter().map(|&oid| (oid, record(&oids))).collect();
            let mut tids = vec![commit(&store, &first)];
            records.extend(oids.iter().map(|&oid| ((oid, tids[0]), false)));
            for _ in 0..30 {
                let mut writes = BTreeMap::new();
                for _ in 0..=random.below(3) {
                    let oid = oids[random.below(oids.len())];
                    if deleted.contains(&oid) {
                        continue;
                    }
                    // The root is never deleted.
                    let refs: Vec<Oid> = (0..random.below(3))
                        .map(|_| oids[random.below(oids.len())])
                        .collect();
                    let delete = oid != ROOT && random.below(4) == 0;
                    writes.insert(oid, (!delete).then(|| record(&refs)));
                }
                if writes.is_empty() {
                    continue;
                }
                let writes: Vec<_> = writes.into_iter().collect();
                let tid = commit_or_delete(&store, &writes);
                for (oid, data) in &writes {
                    records.insert((*oid, tid), data.is_none());
                    if data.is_none() {
                        deleted.insert(*oid);
                    }
                }
                tids.push(tid);
            }
            let t = tids[random.below(tids.len())];
            let batch = 1 + random.below(4);

            // Commits during the pack write records after T, of objects
            // that are not deleted.
            let dry = store.pack_dry_run(t).unwrap();
            let report = store
                .pack_in_batches(t, batch, || {
                    let oid = oids[random.below(oids.len())];
                    if !deleted.contains(&oid) {
                        let tid = commit(&store, &[(oid, record(&[]))]);
                        records.insert((oid, tid), false);
                    }
                })
                .unwrap();

            let what = format!("seed {seed}, batch {batch}");
            let mut expected = BTreeSet::new();
            let mut gone = 0;
            for &oid in &oids {
                let of_oid: Vec<(Tid, bool)> = records
                    .range((oid, Tid::ZERO)..=(oid, Tid::MAX))
                    .map(|(&(_, tid), &deletion)| (tid, deletion))
                    .collect();
                expected.extend(of_oid.iter().filter(|r| r.0 > t).map(|r| (oid, r.0)));
                match of_oid.iter().rfind(|r| r.0 <= t) {
                    Some(&(newest, false)) => {
                        expected.insert((oid, newest));
                        // A reader at T reads the newest record at or
                        // before T.
                        let read = store.load_before(oid, Tid(t.0 + 1)).unwrap().unwrap();
                        assert_eq!(read.serial, newest, "{what}: {oid:?}");
                    }
                    Some(&(_, true)) => gone += 1,
                    None => {}
                }
            }
            assert_eq!(keys(&store), expected, "{what}");
            assert_eq!(report, dry, "{what}");
            let removed = (records.len() - expected.len()) as u64;
            assert_eq!((report.records, report.objects), (removed, gone), "{what}");
            assert_indexed(&store, &what);
        }
    }

    #[test]
    fn every_crash_image_of_a_pack_without_gc_keeps_the_newest_record_of_each_object() {
        let built = MemVfs::new();
        let (g, d) = (Oid(1), Oid(2));
        let (t2, t3, t4) = {
            let store = without_gc(built.clone());
            commit(
                &store,
                &[(ROOT, record(&[g, d])), (g, record(&[])), (d, record(&[]))],
            );
            let t2 = commit(&store, &[(g, record(&[])), (d, record(&[]))]);
            let t3 = commit_or_delete(&store, &[(d, None)]);
            let t4 = commit(&store, &[(ROOT, record(&[]))]);
            (t2, t3, t4)
        };

        // The crash images cover the pack, one record per batch.
        let vfs = built.durable_copy();
        {
            let store = without_gc(vfs.clone());
            let report = store.pack_in_batches(t4, 1, || {}).unwrap();
            // The root and g at t1, and the three records of d.
            assert_eq!((report.records, report.objects), (5, 1), "{report:?}");
            vfs.mark("packed");
        }

        let images = vfs.crash_images();
        assert!(images.len() > 1, "the simulation produced crash images");
        for image in &images {
            let what = format!("{image:?}");
            let store = Store::open_vfs(image.vfs())
                .unwrap_or_else(|e| panic!("{what} does not open without repair: {e}"));
            assert_indexed(&store, &what);
            let left = keys(&store);
            // The newest record of the root and of g stay in each image.
            assert!(left.contains(&(ROOT, t4)), "{what}: {left:?}");
            assert!(left.contains(&(g, t2)), "{what}: {left:?}");
            // The deletion of d goes after the older records of d.
            if left.iter().any(|&(oid, _)| oid == d) {
                assert!(left.contains(&(d, t3)), "{what}: {left:?}");
            }
            if image.is_after("packed") {
                assert_eq!(left, BTreeSet::from([(ROOT, t4), (g, t2)]), "{what}");
            }
        }
    }
}
