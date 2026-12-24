//! The apply of a stream into the store of a standby (ADR 0075, sections 2
//! and 3).
//!
//! The store of a standby is **whole** when it holds the transactions of
//! its leader up to its last tid, each with every write of it. Only a whole
//! store can lead. The row `standby` tells it: 2 for a whole store, 1 for
//! another one.
//!
//! A transaction that the leader read from its tables comes without its
//! namespace writes, its messages and its marks: the state after the
//! transactions brings them. So a store is not whole between the first of
//! these transactions and the end of the state. Such a **catch-up** comes
//! at the start of each stream, and again in the live part after rows
//! `Watermark` without an item (`Stream::announce`). The apply has two ways
//! through it:
//!
//! - **The held catch-up**, for a whole store. The parts wait in memory, up
//!   to `HELD`, and go into the store in one backend write with the end of
//!   the state. So a crash leaves the whole store of before or the whole
//!   store of after.
//! - **The parts**, for the first copy and for a longer catch-up. The row
//!   `standby` says 1 before the first write. Each backend write takes
//!   about `WRITE` bytes. The write of the end of the state also says 2.
//!   After a crash, the store goes on from its last tid, gets the whole
//!   state again, and is whole at its end.
//!
//! Then the live part follows: the transactions that wait go into the store
//! as one commit batch with one sync, as the leader of a batch of finishes
//! writes them (`commit::group`). Each has every write of it.
//!
//! The apply takes no lock of a client, resolves no conflict and checks no
//! quota: the leader did this work. It writes under the commit sequencer.
//! An error of a write leaves the store halted, as a failed finish does.
//!
//! The derived rows (the vectors and the derivations) of a transaction of
//! the tables follow it, and go into the store in the same write. So the
//! apply holds the last transaction of the parts back until the next one
//! comes. In the live part, the derived rows and the consumers go into a
//! write of their own after the transactions, with a sync.
//!
//! What the leader removes without a transaction, the stream does not tell:
//! the sweep of the expired keys and of the read messages, a removal of
//! vectors or of derivations, and the pack. A standby packs its own store
//! when `Store::apply` tells so (`Store::pack_as`). A kept revision that
//! no mark names any more goes with that pack.
//!
//! A standby sweeps its own store too (`Store::sweep`). Its clock tells
//! which keys are expired. The consumers of the leader tell which messages
//! are read: a consumer can need each message after the tid of the last
//! consumers that the store got. So the apply gives that tid to the sweep,
//! under the mutex of the outbox. During a catch-up, the sweep removes no
//! message.
//!
//! An encrypted store has no vectors, so an encrypted standby of a plain
//! leader leaves them out.
//!
//! **The readers of a standby** see no commit before its leader published
//! it (ADR 0075, section 7). The live commits wait in the log until then, as
//! those of a leader wait for its standby (`Store::await_leader`). A write
//! into the tables shows its commits at once, so the readers end before it
//! (`Apply::ends_readers`).

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::ops::Bound::{Excluded, Included, Unbounded};

use super::{Commit, Item, Rows, RowsOf, Streamed};
use crate::backend::{BatchPlan, BlobRecord, Payload, TxnMeta, TxnStatus, WriteTxn};
use crate::blob::{BlobFile, PendingBlob, Unplaced};
use crate::error::{Result, ZoeError};
use crate::format::outbox::MessageKey;
use crate::format::pair::{Identity, Standby, Term};
use crate::format::{self, window};
use crate::kv::{self, Flavour};
use crate::store::Store;
use crate::types::{Oid, Tid};

/// The bytes of a catch-up that wait in memory. A longer catch-up goes into
/// the store in parts.
const HELD: usize = 64 << 20;

/// The bytes after which a part of a copy goes into the store.
const WRITE: usize = 16 << 20;

/// The most rows of one read of the rows that a state replaces.
const CHUNK: usize = 1024;

#[cfg(feature = "testing")]
thread_local! {
    /// The bounds in the place of `HELD` and `WRITE` for each apply that
    /// starts on this thread, for `testing::with_catch_up`.
    pub(crate) static BOUNDS: std::cell::Cell<Option<(usize, usize)>> =
        const { std::cell::Cell::new(None) };
}

/// Return the bytes that wait at most in a held catch-up, and between two
/// writes of the parts.
fn bounds() -> (usize, usize) {
    #[cfg(feature = "testing")]
    if let Some(bounds) = BOUNDS.get() {
        return bounds;
    }
    (HELD, WRITE)
}

/// The apply of one stream (`Store::follow`). A stream that ends drops it:
/// the next stream starts another one.
pub struct Apply {
    phase: Phase,
    /// The parts that wait, and about how many bytes they hold.
    waiting: Vec<Streamed>,
    size: usize,
    /// The bytes that wait at most in a held catch-up, and between two
    /// writes of the parts.
    held: usize,
    write: usize,
    /// True for the copy of a store that was empty before it.
    fresh: bool,
    /// True until the first `Packed`, when the store was not empty: the
    /// leader then tells of its last pack, which the store can have run.
    repeats: bool,
    /// The tid of the last consumers that the stream gave, or `Tid::ZERO`.
    consumers: Tid,
    /// The blob files whose transaction or kept revision did not come yet.
    files: BTreeMap<(Oid, Tid), BlobFile>,
    /// The closed blob files of the parts that wait.
    blobs: BTreeMap<(Oid, Tid), PendingBlob>,
    /// Ends the readers of the store (`Apply::ends_readers`).
    ends_readers: Option<Box<dyn FnMut() + Send>>,
}

/// Where a stream is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// In a catch-up that waits in memory. The store is whole, and as
    /// before the catch-up.
    Held,
    /// In a catch-up that goes into the store in parts. The row `standby`
    /// says 1.
    Parts,
    /// After the state. Each transaction has every write of it.
    Live,
}

/// The packs that the leader ended and the standby must run now: the tid of
/// each, and true when it collected garbage. The store holds each
/// transaction that the pack of the leader saw. After an open, the first
/// stream asks for the last pack of the leader again, because a crash can
/// have stopped it here. `Store::missed_pack` gives the last one that did
/// not end.
pub type Packs = Vec<(Tid, bool)>;

impl Apply {
    /// Tell if the store got the whole state, so that only new commits
    /// follow. After an apply, the store then holds, with a sync, each part
    /// that the apply got except the blob files whose transaction did not
    /// come yet.
    pub fn is_live(&self) -> bool {
        self.phase == Phase::Live
    }

    /// Call `work` before the store shows a commit that its leader did not
    /// publish (`Store::await_leader`), or a catch-up that is not whole.
    /// `work` ends the readers of the store, and no new one starts before
    /// the store is whole and its leader published each commit of it. It can
    /// run more than once.
    ///
    /// The store shows such a commit in three cases. A catch-up goes into
    /// the tables. A catch-up is too large to wait in memory. The commits
    /// that wait for their publication leave no room in the log for the next
    /// batch.
    pub fn ends_readers(&mut self, work: impl FnMut() + Send + 'static) {
        self.ends_readers = Some(Box::new(work));
    }

    fn end_readers(&mut self) {
        if let Some(work) = &mut self.ends_readers {
            work();
        }
    }

    /// Set the bytes that wait at most in a held catch-up and between two
    /// writes of the parts, for the tests.
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_at_most(&mut self, held: usize, write: usize) {
        (self.held, self.write) = (held, write);
    }

    /// Tell if more bytes wait than the catch-up may hold.
    fn is_full(&self) -> bool {
        let most = match self.phase {
            Phase::Held => self.held,
            Phase::Parts => self.write,
            Phase::Live => return false,
        };
        self.size > most
    }

    /// Return the first part that waits and that no write of a copy may
    /// take yet: the last transaction with its derived rows, or the end.
    fn cut(&self) -> usize {
        let derived = |part: &Streamed| match part {
            Streamed::Sequence { .. } => true,
            Streamed::Rows(rows) => matches!(rows.of, RowsOf::Vectors | RowsOf::Derivations),
            _ => false,
        };
        let after = self.waiting.iter().rposition(|part| !derived(part));
        match after {
            Some(last) if matches!(self.waiting[last], Streamed::Commit(_)) => last,
            _ => self.waiting.len(),
        }
    }
}

impl Streamed {
    /// Return about how many bytes the part holds.
    pub fn size(&self) -> usize {
        let items = match self {
            Self::Commit(commit) => &commit.items,
            Self::Rows(rows) => &rows.items,
            Self::Sequence { .. } | Self::Packed { .. } => return super::ITEM_FIXED,
        };
        super::ITEM_FIXED + items.iter().map(Item::size).sum::<usize>()
    }

    /// Return the key and the blob record of each blob that the part names.
    fn blobs(&self) -> Vec<(Oid, Tid, BlobRecord)> {
        let (tid, items) = match self {
            Self::Commit(commit) => (commit.tid, &commit.items),
            Self::Rows(rows) => (rows.tid, &rows.items),
            Self::Sequence { .. } | Self::Packed { .. } => return Vec::new(),
        };
        let blob = |item: &Item| match item {
            Item::Record { oid, blob, .. } => blob.map(|blob| (*oid, tid, blob)),
            Item::Kept { oid, tid, blob, .. } => blob.map(|blob| (*oid, *tid, blob)),
            _ => None,
        };
        items.iter().filter_map(blob).collect()
    }
}

/// Return `written`, the result of a write of a derived row, and success
/// when a pack of the standby removed the delta or the record of the row.
fn or_gone(written: Result<()>) -> Result<()> {
    match written {
        Err(ZoeError::NoDelta { .. } | ZoeError::NoRecord { .. }) => Ok(()),
        written => written,
    }
}

/// Return the error of a stream that breaks a rule.
fn broken(rule: &'static str) -> ZoeError {
    ZoeError::Protocol(rule)
}

impl Store {
    /// Check that the store can follow the leader that has `identity` and
    /// `terms`, now or after `Store::renew_standby`.
    ///
    /// The terms of the store must start the terms of the leader: a server
    /// follows no leader of a lower term. A store that holds transactions
    /// must be a standby with the identity of the leader. Else the call
    /// fails with `Protocol`. A fork fails with `Unsupported`.
    pub fn may_follow(&self, identity: Identity, terms: &[Term]) -> Result<()> {
        if self.fork_info().is_some() {
            return Err(ZoeError::Unsupported("a fork follows no leader"));
        }
        if !terms.starts_with(&self.terms()) {
            return Err(broken("the leader does not hold each term of the standby"));
        }
        if self.last_committed() == Tid::ZERO {
            return Ok(());
        }
        if self.standby().is_none() {
            return Err(broken("a store that is no standby holds transactions"));
        }
        if self.identity() != identity {
            return Err(broken("the store of the leader is another store"));
        }
        Ok(())
    }

    /// Start the apply of a stream of the leader that has `identity`,
    /// `terms` and the pack watermark `watermark`, and write what changed
    /// of the first two into the store.
    ///
    /// A store without a transaction becomes a standby whose copy is not
    /// complete. The records that it gets are those that the last pack of
    /// the leader kept, so it takes `watermark` in the same write. A store
    /// that `may_follow` refuses fails and stays as it is.
    pub fn follow(&self, identity: Identity, terms: &[Term], watermark: Tid) -> Result<Apply> {
        self.may_follow(identity, terms)?;
        let empty = self.last_committed() == Tid::ZERO;
        let state = match self.standby() {
            Some(state) if !empty => state,
            _ => Standby::Copying,
        };
        self.start_standby(state, identity, terms, empty.then_some(watermark))?;
        *self.lock_outbox() = Tid::ZERO;
        let (held, write) = bounds();
        Ok(Apply {
            phase: match state {
                Standby::Copying => Phase::Parts,
                Standby::Complete => Phase::Held,
            },
            waiting: Vec::new(),
            size: 0,
            held,
            write,
            fresh: empty,
            repeats: !empty,
            consumers: Tid::ZERO,
            files: BTreeMap::new(),
            blobs: BTreeMap::new(),
            ends_readers: None,
        })
    }

    /// Take `bytes`, the part of the blob of `oid` at `tid` after its first
    /// `offset` bytes. The parts come in order, before the transaction or
    /// the kept revision of the blob.
    pub fn apply_blob(
        &self,
        apply: &mut Apply,
        oid: Oid,
        tid: Tid,
        offset: u64,
        bytes: &[u8],
    ) -> Result<()> {
        if offset == 0 {
            apply.files.insert((oid, tid), self.new_blob_file()?);
        }
        let file = apply.files.get_mut(&(oid, tid));
        let file = file.filter(|file| file.size() == offset);
        let file = file.ok_or(broken("a part of a blob is missing"))?;
        file.write_all(bytes)?;
        Ok(())
    }

    /// Take `parts`, the next parts of the stream, and write what can go
    /// into the store. Return the packs to run.
    ///
    /// An error ends the stream: the caller drops `apply`.
    pub fn apply(&self, apply: &mut Apply, parts: Vec<Streamed>) -> Result<Packs> {
        self.writable()?;
        let mut packs = Packs::new();
        for part in parts {
            if let Streamed::Packed { tid, garbage } = part {
                // Any later pack is a new one, also at the tid of the pack
                // before it: it can remove more.
                if !std::mem::take(&mut apply.repeats) || tid > self.packing.ended() {
                    self.packing.owes(tid);
                    packs.push((tid, garbage));
                }
                continue;
            }
            let mut ends = false;
            if let Streamed::Rows(rows) = &part {
                use RowsOf::{Consumers, Derivations, Vectors, Watermark};
                match (apply.phase, rows.of) {
                    (_, Consumers) if !rows.replace => {
                        return Err(broken("a part of the consumers"));
                    }
                    // The next transactions come from the tables.
                    (Phase::Live, Watermark) if rows.items.is_empty() => {
                        self.write_live(apply)?;
                        *self.lock_outbox() = Tid::ZERO;
                        apply.phase = Phase::Held;
                        continue;
                    }
                    (Phase::Live, Consumers | Vectors | Derivations) => {}
                    (Phase::Live, _) => return Err(broken("a state without its start")),
                    (_, Watermark) if rows.items.is_empty() => {
                        return Err(broken("a catch-up starts in a catch-up"));
                    }
                    (_, of) => ends = of == Watermark,
                }
            }
            self.close_blobs(apply, &part)?;
            apply.size += part.size();
            apply.waiting.push(part);
            if ends {
                let parts = std::mem::take(&mut apply.waiting);
                let watermark = self.write_parts(apply, parts, true)?;
                // `Packed` asks for that pack. A commit after the state can
                // link an object that only the pack of the leader kept. A
                // copy holds what the pack left until then.
                if !std::mem::take(&mut apply.fresh) && watermark > self.packing.ended() {
                    self.packing.owes(watermark);
                }
                (apply.phase, apply.size) = (Phase::Live, 0);
            }
        }
        if apply.is_live() {
            self.write_live(apply)?;
        } else if apply.is_full() {
            if apply.phase == Phase::Held {
                // The store is not whole from here.
                apply.end_readers();
                self.show(apply, self.last_committed());
                // An open of a store that is not whole can drop the log. The
                // log can hold transactions that the standby confirmed.
                self.fold()?;
                self.start_standby(Standby::Copying, self.identity(), &self.terms(), None)?;
                apply.phase = Phase::Parts;
            }
            let held = apply.waiting.split_off(apply.cut());
            let ready = std::mem::replace(&mut apply.waiting, held);
            if !ready.is_empty() {
                self.write_parts(apply, ready, false)?;
            }
            apply.size = apply.waiting.iter().map(Streamed::size).sum();
        }
        Ok(packs)
    }

    /// Show each commit up to `tid` to the readers of the store. When their
    /// leader did not publish one of them, the readers end first.
    fn show(&self, apply: &mut Apply, tid: Tid) {
        if tid > self.backend.confirmed() {
            apply.end_readers();
            self.backend.confirm(tid);
        }
    }

    /// Make room for `bytes` in the log before the caller takes the
    /// sequencer. The fold takes only what the leader published. When that is
    /// not enough, the store shows each commit that it holds: the tid of the
    /// next publication can come behind the batch.
    fn make_room(&self, apply: &mut Apply, bytes: u64) -> Result<()> {
        let (last, published) = (self.last_committed(), self.backend.confirmed());
        if published >= last || self.backend.has_room(bytes) {
            return Ok(());
        }
        self.backend.fold(published)?;
        if !self.backend.has_room(bytes) {
            self.show(apply, last);
        }
        Ok(())
    }

    /// Close the file of each blob that `part` names, with a sync, and
    /// check its size and its hash. A kept revision that the store holds
    /// needs no file.
    fn close_blobs(&self, apply: &mut Apply, part: &Streamed) -> Result<()> {
        for (oid, tid, record) in part.blobs() {
            let file = match apply.files.remove(&(oid, tid)) {
                Some(file) => file,
                // An empty blob has no part.
                None if record.size == 0 => self.new_blob_file()?,
                None => return Err(broken("a blob record comes before its blob")),
            };
            let blob = file.close(&self.backend, true)?;
            if *blob.record() != record {
                return Err(ZoeError::CorruptBlob { oid, tid });
            }
            apply.blobs.insert((oid, tid), blob);
        }
        Ok(())
    }

    /// Write `parts` into the tables in one backend write with a sync. With
    /// `whole`, the write also says that the store is whole. Return the
    /// watermark of the leader when the parts hold it, else `Tid::ZERO`.
    fn write_parts(&self, apply: &mut Apply, parts: Vec<Streamed>, whole: bool) -> Result<Tid> {
        // Each reader sees what the tables hold.
        let end = parts.iter().rev().find_map(|part| match part {
            Streamed::Commit(commit) => Some(commit.tid),
            _ => None,
        });
        self.show(apply, end.unwrap_or(Tid::ZERO).max(self.last_committed()));
        let mut sequencer = self.lock_sequencer();
        let previous = (*sequencer).ok_or(ZoeError::Halted)?;
        let last = last_of(&parts, previous)?;
        // The tables hold each commit before the write.
        self.backend.fold(previous.max(self.last_committed()))?;
        let kept = self.new_kept(&parts)?;
        let intents = self.place_blobs(apply, &parts, &kept, &mut sequencer)?;
        // The sequencer stays empty if a step below fails.
        *sequencer = None;
        let mut outbox = self.lock_outbox();
        let mut pair = crate::lock(&self.pair);
        let mut rows = pair.clone();
        if whole {
            rows.standby = Some(Standby::Complete);
        }
        let clears = clears_of(&parts);
        let commits = parts
            .iter()
            .filter(|part| matches!(part, Streamed::Commit(_)))
            .count();
        self.text_clears.begin(&clears);
        let written = (|| {
            let mut out = Out::new(self, self.backend.begin_write()?);
            for (row, value) in rows.changes_from(&pair) {
                out.write.put_pair_row(row, value.as_deref())?;
            }
            out.load_serials(&parts)?;
            for part in parts {
                match part {
                    Streamed::Commit(commit) => out.commit(commit)?,
                    Streamed::Sequence { name, end } => out.sequence(name, end)?,
                    Streamed::Rows(rows) => out.rows(rows, last, &kept)?,
                    Streamed::Packed { .. } => {}
                }
            }
            out.finish()
        })();
        self.text_clears.end();
        let done = written?;
        *pair = rows;
        drop(pair);
        apply.consumers = done.consumers.unwrap_or(apply.consumers);
        if whole {
            *outbox = apply.consumers;
        }
        drop(outbox);
        for intent in intents {
            self.blobs().finished(intent);
        }
        self.note_applied(&done, last);
        *sequencer = Some(last);
        drop(sequencer);
        if commits > 0
            && let Some(observer) = self.observer()
        {
            observer.batch_synced(commits);
        }
        Ok(done.watermark.unwrap_or(Tid::ZERO))
    }

    /// Place the blob files of `parts` before the write of their records,
    /// and return their intent files. A kept revision that is not in `kept`
    /// needs no file: the drop of its file removes it. A failed sync leaves
    /// `sequencer` empty.
    fn place_blobs(
        &self,
        apply: &mut Apply,
        parts: &[Streamed],
        kept: &[(Oid, Tid)],
        sequencer: &mut Option<Tid>,
    ) -> Result<Vec<Option<String>>> {
        let mut files: BTreeMap<Tid, BTreeMap<Oid, PendingBlob>> = BTreeMap::new();
        for part in parts {
            for (oid, tid, _) in part.blobs() {
                let blob = apply.blobs.remove(&(oid, tid));
                let needed = matches!(part, Streamed::Commit(_)) || kept.contains(&(oid, tid));
                if let Some(blob) = blob.filter(|_| needed) {
                    files.entry(tid).or_default().insert(oid, blob);
                }
            }
        }
        let mut intents = Vec::with_capacity(files.len());
        for (tid, mut blobs) in files {
            match self.blobs().place(tid, &mut blobs) {
                Ok(intent) => intents.push(intent),
                Err(Unplaced { error, halts }) => {
                    if halts {
                        *sequencer = None;
                    }
                    return Err(error);
                }
            }
        }
        Ok(intents)
    }

    /// Return the kept revisions of `parts` that the store does not hold,
    /// neither as a record nor as a kept revision.
    fn new_kept(&self, parts: &[Streamed]) -> Result<Vec<(Oid, Tid)>> {
        let mut new = Vec::new();
        for part in parts {
            let Streamed::Rows(rows) = part else { continue };
            for item in &rows.items {
                if let Item::Kept { oid, tid, .. } = item {
                    let key = window::kept_key(*oid, *tid);
                    let kept = self.backend.kept_rows(Included(&key), Included(&key), 1)?;
                    if kept.is_empty() && self.backend.record_info(*oid, *tid)?.is_none() {
                        new.push((*oid, *tid));
                    }
                }
            }
        }
        Ok(new)
    }

    /// Write the parts of the live part that wait: the ends of the
    /// sequences, then the transactions as one batch, then the other rows.
    /// Each of the three has a sync.
    fn write_live(&self, apply: &mut Apply) -> Result<()> {
        let mut sequences: BTreeMap<String, u64> = BTreeMap::new();
        let (mut commits, mut rows) = (Vec::new(), Vec::new());
        for part in std::mem::take(&mut apply.waiting) {
            match part {
                Streamed::Sequence { name, end } => {
                    let last = sequences.entry(name).or_default();
                    *last = end.max(*last);
                }
                Streamed::Commit(commit) => commits.push(Streamed::Commit(commit)),
                Streamed::Rows(more) => rows.push(more),
                Streamed::Packed { .. } => {}
            }
        }
        apply.size = 0;
        // A sequence goes before the transactions that use its values.
        if !sequences.is_empty() {
            let mut out = Out::new(self, self.backend.begin_write()?);
            for (name, end) in sequences {
                out.sequence(name, end)?;
            }
            out.finish()?;
        }
        if !commits.is_empty() {
            self.write_batch(apply, commits)?;
        }
        if !rows.is_empty() {
            self.write_rows(apply, rows)?;
        }
        Ok(())
    }

    /// Write `commits`, whole transactions, as one commit batch with one
    /// sync.
    fn write_batch(&self, apply: &mut Apply, commits: Vec<Streamed>) -> Result<()> {
        let mut plan = self.plan_of(&commits);
        self.make_room(apply, plan.estimate)?;
        let mut sequencer = self.lock_sequencer();
        plan.previous = (*sequencer).ok_or(ZoeError::Halted)?;
        let last = last_of(&commits, plan.previous)?;
        let write = self.backend.begin_batch(&plan)?;
        let intents = self.place_blobs(apply, &commits, &[], &mut sequencer)?;
        // The sequencer stays empty if a step below fails.
        *sequencer = None;
        let clears = clears_of(&commits);
        let count = commits.len();
        self.text_clears.begin(&clears);
        let written = (|| {
            let mut out = Out::new(self, write);
            out.load_serials(&commits)?;
            for commit in commits {
                if let Streamed::Commit(commit) = commit {
                    out.commit(commit)?;
                }
            }
            out.finish()
        })();
        self.text_clears.end();
        let done = written?;
        for intent in intents {
            self.blobs().finished(intent);
        }
        self.note_applied(&done, last);
        *sequencer = Some(last);
        drop(sequencer);
        if let Some(observer) = self.observer() {
            observer.batch_synced(count);
        }
        Ok(())
    }

    /// Return the plan of the batch of `commits`, whole transactions, as the
    /// leader of a batch makes it (ADR 0056, section 4). The caller gives
    /// the last tid before the batch.
    fn plan_of(&self, commits: &[Streamed]) -> BatchPlan {
        let large_record = self.write_log.large_record;
        let mut plan = BatchPlan {
            previous: Tid::ZERO,
            pickle_bytes: 0,
            large_bytes: 0,
            estimate: 0,
            deferred: false,
            alone: commits.len() == 1,
            rested: false,
        };
        for commit in commits {
            let Streamed::Commit(commit) = commit else {
                continue;
            };
            let fields = commit.user.len() + commit.description.len() + commit.extension.len();
            plan.estimate += OP + fields as u64;
            for item in &commit.items {
                plan.estimate += OP + item.size() as u64;
                match item {
                    Item::Record { data, blob, .. } => {
                        let len = data.as_ref().map_or(0, Vec::len) as u64;
                        plan.pickle_bytes += len;
                        if len >= large_record {
                            plan.large_bytes += len;
                        }
                        if blob.is_some() {
                            plan.estimate += OP;
                        }
                    }
                    // The key of the index of the expiries.
                    Item::Ephemeral { name, key, .. } => {
                        plan.estimate += OP + (name.len() + key.len()) as u64;
                    }
                    _ => {}
                }
            }
        }
        plan
    }

    /// Write `rows`, derived rows and consumers, after the transactions
    /// that they belong to. The write of the consumers makes the others
    /// durable too.
    fn write_rows(&self, apply: &mut Apply, rows: Vec<Rows>) -> Result<()> {
        let mut consumers = None;
        for rows in rows {
            if rows.of == RowsOf::Consumers {
                consumers = Some(rows);
                continue;
            }
            for item in rows.items {
                or_gone(self.write_derived(item))?;
            }
        }
        let mut outbox = self.lock_outbox();
        let mut out = Out::new(self, self.backend.begin_write()?);
        if let Some(rows) = consumers {
            out.rows(rows, self.last_committed(), &[])?;
        }
        if let Some(tid) = out.finish()?.consumers {
            (apply.consumers, *outbox) = (tid, tid);
        }
        Ok(())
    }

    /// Write the derived row `item` in a write of its own, without a sync.
    /// The write finds the delta or the record of the row in the log too.
    fn write_derived(&self, item: Item) -> Result<()> {
        match item {
            Item::Vectors {
                catalog,
                index,
                rid,
                tid,
                model,
                payloads,
            } => {
                if self.is_encrypted() {
                    return Ok(());
                }
                let put = self.stored_vectors(catalog, &index, rid, tid, &model, &payloads)?;
                self.backend.write_vectors(&put.write())?;
            }
            Item::Derivation {
                oid,
                tid,
                kind,
                name,
                value,
            } => {
                let put = self.stored_derivation(oid, tid, &kind, &name, &value)?;
                self.backend.write_derivations(&put.write(None, None))?;
            }
            _ => return Err(broken("a row of another kind")),
        }
        Ok(())
    }

    /// Tell a pack that runs what `done` wrote, up to the last tid `last`.
    /// The caller holds the commit sequencer.
    fn note_applied(&self, done: &Done, last: Tid) {
        for (tid, oids) in &done.oids {
            if let Some(&oid) = oids.iter().max() {
                self.raise_next_oid(oid);
            }
            self.packing.note(*tid, oids.iter().copied(), Vec::new());
        }
        self.packing
            .note(last, std::iter::empty(), done.marks.clone());
        self.outbox.committed(done.messages);
    }
}

/// The bytes that the plan of a batch counts for the fixed part of an op,
/// its indexes in the backlog included.
const OP: u64 = 160;

/// Return the last tid of the transactions of `parts`, or `previous`
/// without one. The tids rise from `previous`.
fn last_of(parts: &[Streamed], previous: Tid) -> Result<Tid> {
    let mut last = previous;
    for part in parts {
        if let Streamed::Commit(commit) = part {
            crate::commit::check_restore_tid(commit.tid, last)?;
            last = commit.tid;
        }
    }
    Ok(last)
}

/// Return the key without its tid of each clear delta of `parts`, with its
/// tid.
fn clears_of(parts: &[Streamed]) -> Vec<(Vec<u8>, Tid)> {
    let mut clears = Vec::new();
    for part in parts {
        let Streamed::Commit(commit) = part else {
            continue;
        };
        for item in &commit.items {
            if let Item::Text(delta) = item
                && delta.rid.is_none()
            {
                let prefix = format::text::clear_prefix(delta.catalog, &delta.index);
                clears.push((prefix, commit.tid));
            }
        }
    }
    clears
}

/// What a write put, for the steps after its commit.
#[derive(Default)]
struct Done {
    /// The oids of each transaction.
    oids: Vec<(Tid, Vec<Oid>)>,
    /// The key of each mark that the write put, with true, or removed, with
    /// false.
    marks: Vec<(Vec<u8>, bool)>,
    messages: usize,
    /// The tid of the consumers, when the write held them.
    consumers: Option<Tid>,
    /// The pack watermark of the leader, when the write held it.
    watermark: Option<Tid>,
}

/// A backend write of parts of a stream.
struct Out<'a> {
    store: &'a Store,
    write: Box<dyn WriteTxn + 'a>,
    /// The newest serial of each oid that the write puts a record of.
    serials: HashMap<Oid, Tid>,
    /// The tid of the newest delta of each key that the write put.
    texts: HashMap<Vec<u8>, Tid>,
    /// The end of each sequence that the write put.
    sequences: HashMap<String, u64>,
    done: Done,
}

impl<'a> Out<'a> {
    fn new(store: &'a Store, write: Box<dyn WriteTxn + 'a>) -> Self {
        Self {
            store,
            write,
            serials: HashMap::new(),
            texts: HashMap::new(),
            sequences: HashMap::new(),
            done: Done::default(),
        }
    }

    /// Read the serial that the store holds of each oid of the transactions
    /// of `parts`.
    fn load_serials(&mut self, parts: &[Streamed]) -> Result<()> {
        let mut oids: Vec<Oid> = Vec::new();
        for part in parts {
            if let Streamed::Commit(commit) = part {
                oids.extend(commit.items.iter().filter_map(|item| match item {
                    Item::Record { oid, .. } => Some(*oid),
                    _ => None,
                }));
            }
        }
        oids.sort_unstable();
        oids.dedup();
        let serials = self
            .store
            .backend
            .current_serials(&mut oids.iter().copied())?;
        let held = oids.into_iter().zip(serials);
        self.serials
            .extend(held.filter_map(|(oid, serial)| Some((oid, serial?))));
        Ok(())
    }

    /// Put `commit`: its row, its records with their blob records, then its
    /// other writes in their order. An entry of the log needs this order.
    fn commit(&mut self, commit: Commit) -> Result<()> {
        let tid = commit.tid;
        let (records, others): (Vec<Item>, Vec<Item>) = commit
            .items
            .into_iter()
            .partition(|item| matches!(item, Item::Record { .. }));
        self.write.put_txn(&TxnMeta {
            tid,
            user: commit.user,
            description: commit.description,
            extension: commit.extension,
            oid_count: records.len() as u64,
            status: TxnStatus::Committed,
        })?;
        let mut blobs = Vec::new();
        let mut oids = Vec::with_capacity(records.len());
        let serials = &mut self.serials;
        let mut payloads = records.into_iter().filter_map(|item| {
            let Item::Record { oid, data, blob } = item else {
                return None;
            };
            blobs.extend(blob.map(|blob| (oid, blob)));
            oids.push(oid);
            let previous = serials.insert(oid, tid).unwrap_or(Tid::ZERO);
            // An empty pickle is a deletion.
            let payload = Payload::Pickle(data.unwrap_or_default().into());
            Some(Ok((oid, previous, payload)))
        });
        self.write.put_payloads(tid, &mut payloads)?;
        drop(payloads);
        for (oid, blob) in blobs {
            self.write.put_blob(oid, tid, &blob)?;
        }
        self.done.oids.push((tid, oids));
        for item in others {
            match item {
                Item::Text(delta) => self.text(delta, tid)?,
                item => self.row(item)?,
            }
        }
        Ok(())
    }

    /// Put the text delta or the clear delta `delta` of the transaction
    /// `tid`.
    fn text(&mut self, delta: crate::text::TextDelta, tid: Tid) -> Result<()> {
        let prefix = match delta.rid {
            Some(rid) => format::text::text_prefix(delta.catalog, &delta.index, rid),
            None => format::text::clear_prefix(delta.catalog, &delta.index),
        };
        let previous = match self.texts.get(&prefix) {
            Some(&previous) => previous,
            None => self.store.text_previous(&prefix)?,
        };
        // An unindex and a clear delta have an empty payload.
        let payload = delta
            .text
            .map(|live| format::text::encode_payload(&live.language, &live.text))
            .unwrap_or_default();
        let key = format::text::delta_key(&prefix, tid);
        self.write.put_text(&key, previous, &payload)?;
        self.texts.insert(prefix, tid);
        Ok(())
    }

    /// Raise the end of the sequence `name` to `end`. The state can give a
    /// lower end than a part before it.
    fn sequence(&mut self, name: String, end: u64) -> Result<()> {
        let held = match self.sequences.get(&name) {
            Some(&put) => Some(put),
            None => self.store.backend.sequence_end(&name)?,
        };
        if held < Some(end) {
            self.write.put_sequence_end(&name, end)?;
            self.sequences.insert(name, end);
        }
        Ok(())
    }

    /// Put `rows` in the store whose last tid is `last`. Rows that replace
    /// first remove what the tables hold of their kind. `kept` names the
    /// kept revisions that the store does not hold.
    fn rows(&mut self, rows: Rows, last: Tid, kept: &[(Oid, Tid)]) -> Result<()> {
        if rows.tid > last {
            return Err(broken("rows as of a later tid"));
        }
        if rows.replace {
            self.remove_replaced(rows.of, rows.name.as_deref())?;
        }
        if rows.of == RowsOf::Consumers {
            self.done.consumers = Some(rows.tid);
        }
        for item in rows.items {
            match item {
                Item::Kept { oid, tid, .. } if !kept.contains(&(oid, tid)) => {}
                item => self.row(item)?,
            }
        }
        Ok(())
    }

    /// Remove each row of the kind `of`, or of the namespace `name` of it.
    /// A kept revision stays: the pack of the standby removes those that no
    /// mark names.
    fn remove_replaced(&mut self, of: RowsOf, name: Option<&str>) -> Result<()> {
        match of {
            RowsOf::Ephemeral => self.remove_namespaces(Flavour::Ephemeral, name),
            RowsOf::Durable => self.remove_namespaces(Flavour::Durable, name),
            RowsOf::Outbox => loop {
                let keys = self.write.message_keys(Unbounded, Unbounded, CHUNK)?;
                if keys.is_empty() {
                    return Ok(());
                }
                for key in keys {
                    self.write.remove_message(&key)?;
                }
            },
            RowsOf::Consumers => {
                for (key, _) in self.write.consumers()? {
                    self.write.remove_consumer(&key)?;
                }
                Ok(())
            }
            RowsOf::Marks => {
                let mut after: Option<Vec<u8>> = None;
                loop {
                    let from = after.as_deref().map_or(Unbounded, Excluded);
                    let rows = self.store.backend.mark_rows(from, Unbounded, CHUNK)?;
                    let Some((key, _)) = rows.last() else {
                        return Ok(());
                    };
                    after = Some(key.clone());
                    for (key, _) in rows {
                        self.write.remove_mark(&key)?;
                        self.done.marks.push((key, false));
                    }
                }
            }
            RowsOf::Kept | RowsOf::Vectors | RowsOf::Derivations | RowsOf::Watermark => Ok(()),
        }
    }

    /// Remove each row of the namespaces of `flavour`, or of the namespace
    /// `name`. The keys of the index of the expiries stay, and the sweep
    /// removes them.
    fn remove_namespaces(&mut self, flavour: Flavour, name: Option<&str>) -> Result<()> {
        let name = name.map(str::as_bytes);
        let end = name.map_or(Unbounded, kv::namespace_end);
        let end = match &end {
            Included(end) => Included(end.as_slice()),
            Excluded(end) => Excluded(end.as_slice()),
            Unbounded => Unbounded,
        };
        let mut from = name.map_or(Unbounded, |name| Included(format::kv_key(name, b"")));
        loop {
            let start = match &from {
                Included(from) => Included(from.as_slice()),
                Excluded(from) => Excluded(from.as_slice()),
                Unbounded => Unbounded,
            };
            let rows = self.store.backend.kv_rows(flavour, start, end, CHUNK)?;
            let Some((last, _)) = rows.last() else {
                return Ok(());
            };
            from = Excluded(last.clone());
            for (row, _) in rows {
                self.write.remove_kv(flavour, &row)?;
            }
        }
    }

    /// Put `item`, a row outside the records and the deltas.
    fn row(&mut self, item: Item) -> Result<()> {
        let mark = |oid, tid, owner: &str| {
            window::mark_key(oid, tid, owner).ok_or(broken("an owner of a mark is too long"))
        };
        match item {
            Item::Record { .. } | Item::Text(_) => {
                return Err(broken("a record outside a transaction"));
            }
            Item::Ephemeral {
                name,
                key,
                expiry,
                value,
            } => {
                kv::check_name(&name)?;
                let row = format::kv_key(name.as_bytes(), &key);
                let payload = format::encode_kv_ephemeral(expiry, &value);
                self.write.put_kv(Flavour::Ephemeral, &row, &payload)?;
                self.write
                    .put_kv_expiry(&format::kv_expiry_key(expiry, &row))?;
            }
            Item::Durable(durable) => {
                kv::check_name(&durable.name)?;
                let row = format::kv_key(durable.name.as_bytes(), &durable.key);
                self.write
                    .put_kv(Flavour::Durable, &row, &durable.payload)?;
            }
            Item::Removed { flavour, name, key } => {
                let row = format::kv_key(name.as_bytes(), &key);
                self.write.remove_kv(flavour, &row)?;
            }
            Item::Message {
                topic,
                tid,
                index,
                payload,
            } => {
                let key = MessageKey {
                    topic: &topic,
                    tid,
                    index,
                };
                let key = format::outbox::message_key(key);
                let key = key.ok_or(broken("a topic is too long"))?;
                self.write.put_message(&key, &payload)?;
                self.done.messages += 1;
            }
            Item::Mark(set) => {
                let key = mark(set.oid, set.tid, &set.owner)?;
                self.write.put_mark(&key, &window::encode_mark(set.set))?;
                self.done.marks.push((key, true));
            }
            Item::Unmark { oid, tid, owner } => {
                let key = mark(oid, tid, &owner)?;
                self.write.remove_mark(&key)?;
                self.done.marks.push((key, false));
            }
            Item::Consumer {
                topic,
                name,
                position,
                state,
            } => {
                let key = format::outbox::consumer_key(&topic, &name);
                let key = key.ok_or(broken("the name of a consumer is too long"))?;
                let payload = format::outbox::encode_consumer(position, state);
                self.write.put_consumer(&key, &payload)?;
            }
            Item::Kept {
                oid,
                tid,
                pack,
                data,
                blob,
            } => self.write.put_kept(oid, tid, pack, &data, blob.as_ref())?,
            Item::Vectors {
                catalog,
                index,
                rid,
                tid,
                model,
                payloads,
            } => {
                if !self.store.is_encrypted() {
                    let put = self
                        .store
                        .stored_vectors(catalog, &index, rid, tid, &model, &payloads)?;
                    or_gone(self.write.put_vectors(&put.write()))?;
                }
            }
            Item::Derivation {
                oid,
                tid,
                kind,
                name,
                value,
            } => {
                let put = self
                    .store
                    .stored_derivation(oid, tid, &kind, &name, &value)?;
                or_gone(self.write.put_derivations(&put.write(None, None)))?;
            }
            Item::Watermark(tid) => self.done.watermark = Some(tid),
        }
        Ok(())
    }

    /// Commit the write with a sync.
    fn finish(self) -> Result<Done> {
        self.write.commit()?;
        Ok(self.done)
    }
}
