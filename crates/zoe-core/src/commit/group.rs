//! Group commit.
//!
//! Each finish joins a commit batch. A finish that finds no leader becomes
//! the leader: it takes every finish that waits, writes them all in one
//! backend write transaction under the commit sequencer, and commits it
//! with one sync. Finishes that arrive while the leader writes wait, and
//! form the next batch. When the batch is durable or failed, the leader
//! gives each member its outcome and wakes the waiting finishes. One of
//! them then leads the next batch.
//!
//! The members of a batch commit in arrival order. Each member gets a tid
//! after the tid of the member before it, so the commit order is the batch
//! order. The leader publishes the last tid of the batch after the whole
//! batch is visible to readers.
//!
//! A batch whose members are all deferred restores commits without a
//! sync. It is visible at once, and the next durable commit makes it
//! durable. Each deferred member keeps its intent file in `blobs/tmp/`
//! until then, so a crash before it leaves no blob file of a lost commit.
//! A batch with another member commits with a sync, which also makes every
//! earlier deferred commit durable.
//!
//! A member can merge onto the record of a commit in flight that came to
//! it with a lock hand-off (ADR 0044). That commit is in the same batch
//! before the member, or in an earlier batch, so it has its tid when the
//! leader writes the member. The member writes that tid as the previous
//! serial of the record. A member whose commit in flight got no tid fails
//! with `Protocol`.
//!
//! The blob files of a member go into their place before the first write of
//! the batch. A member whose files cannot go there fails alone, and the
//! others commit. Its files stay in the tree under its tid until the next
//! writer open removes them, so no later member gets that tid. A failed
//! sync of a placement fails the batch and halts the store
//! (`blob::Unplaced`).
//!
//! The first commit of a fork that writes a namespace copies the namespace
//! of the base in the backend write of its batch (ADR 0063, section 5). A
//! base that the process shares can write a durable namespace after the
//! fork tid at any time. So the leader checks the generation of each
//! durable namespace that a member writes, after the waits of the batch and
//! before the blob files of the member go into place. A member that fails
//! the check fails alone. A commit of the base between the check and the
//! end of the copy fails the copy, so it fails the batch and halts the
//! store of the fork.
//!
//! The queue mutex is held with no other lock. The leader takes the commit
//! sequencer after it releases the queue mutex. A finish that waits for the
//! end of a batch waits on a waiter of the store clock, so a simulator runs
//! other threads meanwhile. The leader wakes the waiters after it releases
//! the queue mutex.
//!
//! The leader writes the namespace writes of each member after its records,
//! in the same backend write. An ephemeral key expires at the time of that
//! write plus its TTL. Each durable namespace that a member writes gets the
//! tid of the member as its generation.
//!
//! The leader writes the deltas of each member after its namespace writes,
//! in key order. The previous serial of each is the tid of the newest
//! delta of its key: of a member before it in the batch, else from the
//! unfolded table, then the tables. The leader reads it under the commit
//! sequencer and checks no frame, so a delta never fails a finish. The
//! clear deltas of the batch go into the clear deltas in memory before the
//! backend write (`text::Clears`).
//!
//! The write of a batch and its sync run in a `tracing` span `fsync`, with
//! the field `commits`, the number of members that have a tid before their
//! blob files go into place. The span is a child of the span of the
//! leader's finish. A batch of deferred restores commits without a sync, so
//! it has no span `fsync`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::mem;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use super::staging::Staging;
use super::{Finished, Observer, check_restore_tid, next_tid};
use crate::backend::{BatchPlan, TxnMeta, TxnStatus, WriteTxn};
use crate::blob::{PendingBlob, Unplaced};
use crate::clock::{Waiter, timestamp};
use crate::error::{Result, ZoeError};
use crate::format;
use crate::kv::{self, Flavour};
use crate::lock::InFlight;
use crate::store::Store;
use crate::stream::{Note, Touched};
use crate::types::{Oid, Tid};
use crate::undo;

/// The part of a transaction that the leader of its batch writes.
pub(super) struct Member {
    /// The tid of a restore transaction. A normal transaction gets its tid
    /// in the batch.
    pub(super) tid: Option<Tid>,
    /// True for a restore transaction whose finish commits without a sync.
    pub(super) deferred: bool,
    /// True for a deferred restore whose blobs wait for the next durable
    /// commit.
    pub(super) defer_blobs: bool,
    pub(super) staged: Staging,
    pub(super) blobs: BTreeMap<Oid, PendingBlob>,
    pub(super) user: Vec<u8>,
    pub(super) description: Vec<u8>,
    pub(super) extension: Vec<u8>,
    /// The commit in flight of this member, when it handed off a lock. The
    /// leader gives it its tid, and never ends it.
    pub(super) commit: Option<Arc<InFlight>>,
    /// The oids whose records this member merged onto the record of a
    /// commit in flight, with that commit.
    pub(super) onto: BTreeMap<Oid, Arc<InFlight>>,
    /// The lowest tid that the transaction undoes, when it undoes one.
    pub(super) undone: Option<Tid>,
}

/// The outcome of one finish. The member goes back to its transaction. It
/// is `None` only after a panic of the leader.
pub(super) type Outcome = (Option<Member>, Result<Finished>);

/// The finishes of a store that wait for a batch.
#[derive(Default)]
struct Queue {
    /// The finishes that wait for a leader, with their tickets, in arrival
    /// order.
    waiting: Vec<(u64, Member)>,
    /// The outcome of each finish of an ended batch, by ticket.
    ended: HashMap<u64, Outcome>,
    /// True while a leader writes a batch.
    leading: bool,
    /// The ticket of the next finish.
    next: u64,
    /// The waiters of the finishes that wait for the end of a batch.
    sleepers: Vec<Arc<dyn Waiter>>,
}

/// The commit batches of a store.
#[derive(Default)]
pub(crate) struct GroupCommit {
    queue: Mutex<Queue>,
    /// The last tid that a leader gave to a member. It is after the last
    /// tid of the store when that member failed at its blob files. A leader
    /// uses it under the commit sequencer.
    given: AtomicU64,
    /// The time after which a batch of large records comes after a pause, in
    /// nanoseconds of the monotonic time of the store clock: the end of the
    /// last such batch, plus the time that it took. A leader uses it under
    /// the commit sequencer.
    rested_at: AtomicU64,
    /// The observer of the store. A leader tells it the size of each
    /// batch that it made durable.
    pub(super) observer: OnceLock<Arc<dyn Observer>>,
}

impl GroupCommit {
    fn lock(&self) -> MutexGuard<'_, Queue> {
        // The queue stays valid after a panic: `Lead` ends the lead when
        // it unwinds.
        crate::lock(&self.queue)
    }

    /// Commit `member` in a batch of `store`. Return the member and its
    /// outcome when its batch is durable or failed.
    ///
    /// `queued` runs once the member is in the queue, without the queue
    /// mutex, before the finish waits. A finish that starts after it is
    /// later in the commit order.
    pub(super) fn finish<F: FnOnce()>(
        &self,
        store: &Store,
        member: Member,
        queued: Option<F>,
    ) -> Outcome {
        // The waiter comes from the store clock before the member joins the
        // queue: a clock that panics then leaves no member in the queue
        // whose transaction released its locks.
        let waiter = store.clock.waiter();
        let mut queue = self.lock();
        let ticket = queue.next;
        queue.next += 1;
        queue.waiting.push((ticket, member));
        if let Some(queued) = queued {
            drop(queue);
            queued();
            queue = self.lock();
        }
        loop {
            if let Some(outcome) = queue.ended.remove(&ticket) {
                return outcome;
            }
            if !queue.leading {
                // The ticket is still in `waiting`: only a leader takes it
                // out, and a leader gives its outcome before it stops.
                queue.leading = true;
                let batch = mem::take(&mut queue.waiting);
                drop(queue);
                let mut lead = Lead {
                    group: self,
                    store,
                    tickets: batch.iter().map(|(ticket, _)| *ticket).collect(),
                    commits: batch
                        .iter()
                        .filter_map(|(_, member)| member.commit.clone())
                        .collect(),
                    outcomes: None,
                };
                lead.outcomes = Some(write_batch(store, batch));
                drop(lead);
                queue = self.lock();
                continue;
            }
            queue.sleepers.push(Arc::clone(&waiter));
            drop(queue);
            // A wake before the wait is not lost.
            waiter.wait(Duration::MAX);
            queue = self.lock();
        }
    }

    /// Return the number of finishes that joined a batch since the store
    /// opened.
    #[cfg(test)]
    pub(super) fn joined(&self) -> u64 {
        self.lock().next
    }

    /// Return true while a leader writes a batch.
    #[cfg(test)]
    pub(super) fn leading(&self) -> bool {
        self.lock().leading
    }
}

/// The batch of a leader. When it drops, it gives each member its outcome,
/// ends the lead and wakes the waiting finishes. After a panic of the
/// leader, the outcome of each member is unknown. The drop then also ends
/// each commit in flight of the batch, because the finish of the leader
/// unwinds and does not end its own commit. And it halts the store: the
/// batch can be durable, and no skin knows its tids. So no later commit
/// names a commit that nobody publishes.
struct Lead<'a> {
    group: &'a GroupCommit,
    store: &'a Store,
    tickets: Vec<u64>,
    /// The commits in flight of the members.
    commits: Vec<Arc<InFlight>>,
    outcomes: Option<Vec<Outcome>>,
}

impl Drop for Lead<'_> {
    fn drop(&mut self) {
        let outcomes = self.outcomes.take();
        let panicked = outcomes.is_none();
        if panicked {
            *self.store.lock_sequencer() = None;
        }
        let mut queue = self.group.lock();
        match outcomes {
            Some(outcomes) => queue
                .ended
                .extend(self.tickets.iter().copied().zip(outcomes)),
            None => queue.ended.extend(self.tickets.iter().map(|&ticket| {
                let error = "the leader of the commit batch panicked";
                (ticket, (None, Err(ZoeError::Backend(error.into()))))
            })),
        }
        queue.leading = false;
        let sleepers = mem::take(&mut queue.sleepers);
        drop(queue);
        if panicked {
            for commit in &self.commits {
                commit.end(false);
            }
        }
        for sleeper in sleepers {
            sleeper.wake();
        }
    }
}

/// Write the members of a batch under the commit sequencer, and return
/// the outcome of each, in batch order.
///
/// Each member gets its tid in batch order. A tid that fails its check
/// fails only its member, with `Protocol`. An undo of a transaction at or
/// before the pack watermark fails only its member, with `Undo`: a pack
/// that came after the undo read its records can have removed what the
/// undo gives back. A member that fails alone keeps its commit in flight:
/// the store does not hold the members before it yet, and a vote that
/// waits for the end of the commit reads the store next. The finish of the
/// member ends the commit after the batch. A member that merged onto a
/// commit without a tid fails alone with `Protocol`. A member of a fork
/// fails alone with `Fork` when the fork must copy a durable namespace that
/// the base wrote after the fork tid. A member whose blob files cannot go
/// into their place fails alone too, unless a sync failed: that fails the
/// batch and halts the store. The other members go in one backend write
/// transaction. An error of that write fails each of them, and the store
/// halts. The write commits without a sync when each of these members is a
/// deferred restore.
///
/// The sequencer is empty while the leader checks and writes the members.
/// So a panic of the leader halts the store. It can leave a tid in a commit
/// in flight that no write holds, and no later batch may write that tid as
/// a previous serial. The last tid goes back into the sequencer in two
/// cases: no member got a tid, so no write follows, or the write ended
/// without an error. An error of the write leaves the sequencer empty, and
/// a store that halted before the batch stays halted.
fn write_batch(store: &Store, batch: Vec<(u64, Member)>) -> Vec<Outcome> {
    // An error halts the store, so each member fails below.
    let _ = store.leave_pair();
    let mut sequencer = lock_with_room(store, &batch);
    let Some(start) = sequencer.take() else {
        return batch
            .into_iter()
            .map(|(_, member)| (Some(member), Err(ZoeError::Halted)))
            .collect();
    };
    let time = store.clock.now();
    let now = timestamp(time);
    // The expiries of the ephemeral writes of the batch count from here.
    let now_ms = kv::millis(time);
    let mut last = start;
    let given = Tid(store.group.given.load(Ordering::Relaxed));
    // The number of commits that the sync of the batch made durable.
    let mut synced = 0;
    let mut members: Vec<(Member, Result<Finished>)> = batch
        .into_iter()
        .map(|(_, member)| {
            let tid = check_undone(store, member.undone)
                .and_then(|()| super::keep::check_kept(store, &member.staged))
                .and_then(|()| match member.tid {
                    Some(tid) => check_restore_tid(tid, last.max(given)).map(|()| tid),
                    None => next_tid(now, last.max(given)),
                });
            let finished = tid.map(|tid| Finished {
                tid,
                previous: mem::replace(&mut last, tid),
            });
            (member, finished)
        })
        .collect();
    if last == start {
        *sequencer = Some(start);
    } else {
        let deferred = members
            .iter()
            .all(|(member, finished)| member.deferred || finished.is_err());
        // Only a batch that syncs gets the span `fsync`.
        let span = if deferred {
            tracing::Span::none()
        } else {
            let commits = members.iter().filter(|(_, f)| f.is_ok()).count();
            tracing::info_span!("fsync", commits)
        };
        store.group.given.store(last.0, Ordering::Relaxed);
        let written = span.in_scope(|| write(store, &mut members, deferred, now_ms, start));
        match written {
            Ok(intents) => {
                // The last tid of the store: the write can hold no member.
                let committed = members
                    .iter()
                    .rev()
                    .find_map(|(_, finished)| finished.as_ref().ok())
                    .map_or(start, |finished| finished.tid);
                if deferred {
                    // A crash before the next durable commit loses this
                    // batch. The intent files let the next open remove
                    // its blob files.
                    for intent in intents {
                        store.blobs().keep(intent);
                    }
                } else if committed != start {
                    for intent in intents {
                        store.blobs().finished(intent);
                    }
                    // The sync of this batch covers the deferred commits
                    // before it.
                    store.blobs().release_kept();
                }
                for (member, finished) in &members {
                    if let Ok(finished) = finished {
                        // A running pack marks what these records refer to
                        // before its next removal.
                        let oids = member.staged.iter().map(|(oid, _)| oid);
                        let marks = member.staged.mark_ops(finished.tid);
                        store.packing.note(finished.tid, oids, marks);
                        if store.notes.read() {
                            let touched = touched(&member.staged, finished.tid);
                            store.notes.state(Note::Commit(finished.tid, touched));
                        }
                        store.outbox.committed(member.staged.messages().len());
                    }
                }
                *sequencer = Some(committed);
                if !deferred {
                    synced = members.iter().filter(|(_, f)| f.is_ok()).count();
                }
            }
            Err(error) => fail(&mut members, error),
        }
    }
    drop(sequencer);
    if last != start {
        store.notes.wake();
    }
    if synced > 0
        && let Some(observer) = store.observer()
    {
        observer.batch_synced(synced);
    }
    members
        .into_iter()
        .map(|(member, finished)| (Some(member), finished))
        .collect()
}

/// Take the commit sequencer for `batch`.
///
/// While the store waits for its standby, the log can stay full until the
/// store goes on alone. The leader then waits for the room of the batch
/// without the sequencer, because the write of the row `solo` takes it.
fn lock_with_room<'s>(store: &'s Store, batch: &[(u64, Member)]) -> MutexGuard<'s, Option<Tid>> {
    let mut bytes = None;
    loop {
        let sequencer = store.lock_sequencer();
        if sequencer.is_none() || !store.awaits_standby() {
            return sequencer;
        }
        let bytes = *bytes.get_or_insert_with(|| {
            let members = batch.iter().map(|(_, member)| member);
            plan(store, members, false, Tid::ZERO).estimate
        });
        if store.backend.has_room(bytes) {
            return sequencer;
        }
        drop(sequencer);
        // After a fold that failed, the next lock finds a halted store.
        let _ = store.backend.wait_for_room(bytes);
    }
}

/// Return the state that `staged`, the staging of the member with the tid
/// `tid`, writes beside its records and its deltas.
fn touched(staged: &Staging, tid: Tid) -> Touched {
    let mut touched = Touched {
        messages: !staged.messages().is_empty(),
        marks: staged.mark_ops(tid).into_iter().next().is_some(),
        ..Touched::default()
    };
    for (flavour, row, _, _) in staged.kv_lens() {
        if let Some((name, _)) = format::split_kv_key(row) {
            touched.namespace(flavour, name);
        }
    }
    touched
}

/// Check that `undone`, the lowest tid that a member undoes, is after the
/// pack watermark. The caller holds the commit sequencer, so no pack batch
/// commits between the check and the write of the member.
pub(super) fn check_undone(store: &Store, undone: Option<Tid>) -> Result<()> {
    match undone {
        Some(undone) if undone <= store.pack_watermark()? => Err(ZoeError::Undo {
            oid: None,
            reason: undo::PACKED,
        }),
        _ => Ok(()),
    }
}

/// The bytes of the fixed part of an op of an entry of the log, the frame
/// header included, and of the indexes of an op in the backlog (ADR 0056,
/// sections 3 and 7).
const OP_FIXED: u64 = 1 + 8 + 4 + format::HEADER_LEN as u64 + 64;

/// The bytes of the fixed part of an op of an entry on a namespace row,
/// with the indexes of the op: the kind, the key length and the frame
/// length and header.
const KV_OP_FIXED: u64 = 1 + 2 + 4 + format::HEADER_LEN as u64 + 64;

/// Return the plan of the batch of `members` (ADR 0056, section 4): its
/// pickle bytes, the bytes of its large records and its size in the
/// backlog, from the lengths that the index of the staging holds. A plain
/// frame is never longer than its pickle and its header, so the estimate
/// of a plain store is never below the size. On an encrypted store, each
/// seal adds bytes that the estimate does not count. `previous` is the last
/// tid of the store before the batch.
fn plan<'m>(
    store: &Store,
    members: impl Iterator<Item = &'m Member>,
    deferred: bool,
    previous: Tid,
) -> BatchPlan {
    let large_record = store.write_log.large_record;
    // The header of the entry and the zeros of its alignment.
    let mut estimate: u64 = 56 + 7;
    let (mut pickle_bytes, mut large_bytes) = (0u64, 0u64);
    let mut count = 0;
    for member in members {
        count += 1;
        // The transaction row: its status, its count and three lengths.
        let fields = member.user.len() + member.description.len() + member.extension.len();
        estimate += OP_FIXED + 1 + 8 + 12 + fields as u64;
        for (oid, staged) in member.staged.iter() {
            let len = staged.pickle_len() as u64;
            pickle_bytes += len;
            if len >= large_record {
                large_bytes += len;
            }
            estimate += OP_FIXED + len;
            if member.blobs.contains_key(&oid) {
                estimate += OP_FIXED + format::blob::BLOB_RECORD_LEN as u64;
            }
        }
        for (key, staged) in member.staged.texts() {
            // The key of the delta ends in the tid.
            estimate += KV_OP_FIXED + (key.len() + 8 + staged.payload_len()) as u64;
        }
        for message in member.staged.messages() {
            // The key of a message: the topic, the tid and the index.
            let key = 1 + message.topic.len() + 12;
            estimate += KV_OP_FIXED + (key + message.payload_len()) as u64;
        }
        for (key, keep) in member.staged.mark_ops(Tid::ZERO) {
            estimate += if keep {
                KV_OP_FIXED + (key.len() + 8) as u64
            } else {
                1 + 2 + key.len() as u64 + 64
            };
        }
        for (flavour, key, value, delete) in member.staged.kv_lens() {
            let (key, value) = (key.len() as u64, value as u64);
            estimate += if delete {
                1 + 2 + key + 64
            } else {
                KV_OP_FIXED + key + format::KV_U64_LEN as u64 + value
            };
            match flavour {
                // The key of the index of the expiries.
                Flavour::Ephemeral => estimate += 1 + 2 + format::KV_U64_LEN as u64 + key + 64,
                // The generation row of the namespace, at most once for each
                // write.
                Flavour::Durable => estimate += KV_OP_FIXED + key + format::KV_U64_LEN as u64,
            }
        }
    }
    BatchPlan {
        previous,
        pickle_bytes,
        large_bytes,
        estimate,
        deferred,
        alone: count == 1,
        rested: false,
    }
}

/// Tell if the write of the batch of `members` copies a namespace of the
/// base of a fork: the batch makes the first write of the fork to it (ADR
/// 0063, section 5). A store that is not a fork reads nothing here. A fork
/// reads one row of the overlay for each namespace that the batch writes.
///
/// A namespace that does not read counts as a copy. This answer only
/// chooses the path of the batch: `check_namespaces` or the copy gives the
/// error.
fn copies_namespace(store: &Store, members: &[(Member, Result<Finished>)]) -> bool {
    let (Some(link), Some(overlay)) = (&store.backend.fork, store.backend.overlay()) else {
        return false;
    };
    let mut seen = BTreeSet::new();
    for (member, finished) in members {
        if finished.is_err() {
            continue;
        }
        for (flavour, row, _, _) in member.staged.kv_lens() {
            if let Some((name, _)) = format::split_kv_key(row)
                && seen.insert((flavour, name))
                && link.copies(overlay, flavour, name).unwrap_or(true)
            {
                return true;
            }
        }
    }
    false
}

/// Fail with `Fork` when the store is a fork and `staged` writes a durable
/// namespace that the overlay does not hold and that the base wrote after
/// the fork tid. The read of the generation row through the fork makes the
/// check. An ephemeral namespace has no generation, so it has no check. A
/// store that is not a fork reads nothing here.
///
/// The caller holds the commit sequencer of the fork. The read never takes
/// the commit sequencer of the base. It can only wait for the lock of the
/// unfolded table of the base, which a commit or a fold of the base holds
/// for work in memory. The base never takes a lock of the fork.
fn check_namespaces(store: &Store, staged: &Staging) -> Result<()> {
    if store.fork_info().is_none() {
        return Ok(());
    }
    let mut seen = BTreeSet::new();
    for (flavour, row, _, _) in staged.kv_lens() {
        if flavour == Flavour::Durable
            && let Some((name, _)) = format::split_kv_key(row)
            && seen.insert(name)
        {
            let generation = format::kv_key(name, b"");
            store.backend.kv_row(Flavour::Durable, &generation)?;
        }
    }
    Ok(())
}

/// Write the members that have a tid in one write of the backend and commit
/// it, without a sync when `deferred` is true. The write appends the batch
/// to the log, or writes it into the tables, as `Backend::begin_batch`
/// chooses after its waits. The blob files go into place before the write.
/// A member that cannot go into the write gets its error here, and the
/// others go on. With no member left, the call commits nothing. `now_ms` is
/// the time of the write, in milliseconds since the Unix epoch, and
/// `previous` the last tid of the store before the batch. Return the intent
/// files of the blobs.
fn write(
    store: &Store,
    members: &mut [(Member, Result<Finished>)],
    deferred: bool,
    now_ms: u64,
    previous: Tid,
) -> Result<Vec<Option<String>>> {
    let with_tid = members.iter().filter(|(_, finished)| finished.is_ok());
    let mut plan = plan(
        store,
        with_tid.map(|(member, _)| member),
        deferred,
        previous,
    );
    if copies_namespace(store, members) {
        // The staging does not know the bytes of the copy. The largest
        // estimate sends the batch into the tables, not into the log.
        plan.estimate = u64::MAX;
    }
    // Only a batch of large records reads the clock.
    let large_at = plan.is_large().then(|| store.clock.monotonic());
    if let Some(started) = large_at {
        let rested_at = store.group.rested_at.load(Ordering::Relaxed);
        plan.rested = started > Duration::from_nanos(rested_at);
    }
    let mut write = store.backend.begin_batch(&plan)?;
    let mut intents = Vec::new();
    let mut last = previous;
    for (member, finished) in members.iter_mut() {
        let Ok(ready) = finished else { continue };
        // A member commits after each commit that it merged onto.
        if !member.onto.values().all(|commit| commit.tid().is_some()) {
            *finished = Err(ZoeError::Protocol(
                "a commit that this commit merged onto failed",
            ));
            continue;
        }
        // The base can write during the waits of `begin_batch`, so the
        // check comes after them.
        if let Err(error) = check_namespaces(store, &member.staged) {
            *finished = Err(error);
            continue;
        }
        if let Some(oid) = member.staged.last_oid() {
            store.raise_next_oid(oid);
        }
        if member.defer_blobs {
            // The blobs wait, and go into their place before the next
            // durable commit.
            store.blobs().defer(ready.tid, &mut member.blobs);
        } else {
            // The blob files are durable in their place before the backend
            // commit, so a blob record never lacks its file.
            match store.blobs().place(ready.tid, &mut member.blobs) {
                Ok(intent) => intents.push(intent),
                Err(Unplaced { error, halts: true }) => return Err(error),
                Err(Unplaced { error, .. }) => {
                    *finished = Err(error);
                    continue;
                }
            }
        }
        // From here, only an error of the write fails the member. So a
        // later member can write this tid as a previous serial.
        if let Some(commit) = &member.commit {
            commit.assign(ready.tid);
        }
        ready.previous = mem::replace(&mut last, ready.tid);
    }
    if last == previous {
        return Ok(intents);
    }
    let clears = clears_of(members);
    if !clears.is_empty() {
        store.text_clears.begin(&clears);
    }
    let written = put_members(store, &mut *write, members, now_ms).and_then(|()| {
        if deferred {
            return write.commit_deferred();
        }
        // The waiting blobs, those of this batch too, are durable in their
        // place before the commit makes their records durable.
        store.blobs().place_waiting()?;
        write.commit()
    });
    if !clears.is_empty() {
        store.text_clears.end();
    }
    if let Some(started) = large_at {
        let ended = store.clock.monotonic();
        let rested_at = ended.saturating_add(ended.saturating_sub(started));
        let rested_at = u64::try_from(rested_at.as_nanos()).unwrap_or(u64::MAX);
        store.group.rested_at.store(rested_at, Ordering::Relaxed);
    }
    written.map(|()| intents)
}

/// Put the members that have a tid into `write`, in batch order. `now_ms`
/// is the time of the write, in milliseconds since the Unix epoch.
fn put_members(
    store: &Store,
    write: &mut dyn WriteTxn,
    members: &mut [(Member, Result<Finished>)],
    now_ms: u64,
) -> Result<()> {
    // The tid of the newest delta of each key that a member of the batch
    // wrote.
    let mut written: HashMap<Vec<u8>, Tid> = HashMap::new();
    for (member, finished) in members.iter_mut() {
        let Ok(finished) = finished else { continue };
        let tid = finished.tid;
        // The transaction row comes first: an entry of the log starts each
        // commit with it.
        write.put_txn(&TxnMeta {
            tid,
            user: mem::take(&mut member.user),
            description: mem::take(&mut member.description),
            extension: mem::take(&mut member.extension),
            oid_count: member.staged.len() as u64,
            status: TxnStatus::Committed,
        })?;
        // An attached payload goes into its frame as it is. A spilled
        // pickle without one is read back here, one at a time. A record
        // merged onto a commit in flight comes after the record of that
        // commit.
        let onto = &member.onto;
        let mut payloads = member.staged.payloads().map(|record| {
            record.map(|(oid, serial, payload)| {
                let serial = onto
                    .get(&oid)
                    .and_then(|commit| commit.tid())
                    .unwrap_or(serial);
                (oid, serial, payload)
            })
        });
        write.put_payloads(tid, &mut payloads)?;
        for (oid, _) in member.staged.iter() {
            if let Some(blob) = member.blobs.get(&oid) {
                write.put_blob(oid, tid, blob.record())?;
            }
        }
        write_kv(write, &member.staged, tid, now_ms)?;
        write_texts(write, store, &member.staged, tid, &mut written)?;
        write_messages(write, &member.staged, tid)?;
        write_marks(write, &member.staged, tid)?;
    }
    Ok(())
}

/// Write the namespace writes of `staged`, the staging of the member with
/// the tid `tid`, at the time `now_ms`.
///
/// An ephemeral set writes its row with the expiry `now_ms` plus its TTL,
/// and the key of that expiry in the index of the expiries. A delete
/// removes the row: the index key of the row stays, and the sweep removes
/// it. Each durable namespace that the member writes gets `tid` in its
/// generation row.
fn write_kv(write: &mut dyn WriteTxn, staged: &Staging, tid: Tid, now_ms: u64) -> Result<()> {
    let mut durable = BTreeSet::new();
    for entry in staged.kv_writes() {
        let (flavour, row, value, ttl_ms) = entry?;
        match (flavour, value) {
            (_, None) => write.remove_kv(flavour, row)?,
            (Flavour::Ephemeral, Some(value)) => {
                let expiry = now_ms.saturating_add(ttl_ms);
                write.put_kv(flavour, row, &format::encode_kv_ephemeral(expiry, &value))?;
                write.put_kv_expiry(&format::kv_expiry_key(expiry, row))?;
            }
            (Flavour::Durable, Some(value)) => write.put_kv(flavour, row, &value)?,
        }
        if flavour == Flavour::Durable
            && let Some((name, _)) = format::split_kv_key(row)
        {
            durable.insert(name);
        }
    }
    for name in durable {
        let generation = format::encode_kv_generation(tid);
        write.put_kv(Flavour::Durable, &format::kv_key(name, b""), &generation)?;
    }
    Ok(())
}

/// Write the deltas of `staged`, the staging of the member with the tid
/// `tid`, in key order. `written` holds the tid of the newest delta of each
/// key that a member before it in the batch wrote, and gets the deltas of
/// this member.
fn write_texts(
    write: &mut dyn WriteTxn,
    store: &Store,
    staged: &Staging,
    tid: Tid,
    written: &mut HashMap<Vec<u8>, Tid>,
) -> Result<()> {
    for (prefix, delta) in staged.texts() {
        let prev = match written.get(prefix) {
            Some(&prev) => prev,
            None => store.text_previous(prefix)?,
        };
        let payload = staged.text_payload(delta)?;
        let key = format::text::delta_key(prefix, tid);
        write.put_text(&key, prev, payload.as_deref().unwrap_or(&[]))?;
        written.insert(prefix.to_vec(), tid);
    }
    Ok(())
}

/// Write the messages of `staged`, the staging of the member with the tid
/// `tid`, in the order of their calls, after its deltas. The index of a
/// message is its place among them.
fn write_messages(write: &mut dyn WriteTxn, staged: &Staging, tid: Tid) -> Result<()> {
    for (message, index) in staged.messages().iter().zip(0u32..) {
        let key = format::outbox::message_key(format::outbox::MessageKey {
            topic: &message.topic,
            tid,
            index,
        })
        .ok_or(ZoeError::InvalidOutbox("a topic does not encode"))?;
        let payload = staged.message_payload(message)?;
        write.put_message(&key, &payload)?;
    }
    Ok(())
}

/// Write the marks of `staged`, the staging of the member with the tid
/// `tid`, after its messages: the keeps, then the releases. The payload of
/// a mark is `tid`.
fn write_marks(write: &mut dyn WriteTxn, staged: &Staging, tid: Tid) -> Result<()> {
    for (key, keep) in staged.mark_ops(tid) {
        if keep {
            write.put_mark(&key, &format::window::encode_mark(tid))?;
        } else {
            write.remove_mark(&key)?;
        }
    }
    Ok(())
}

/// Return the clear deltas of the members of a batch that have a tid: the
/// key of each without its tid, with the tid of its member.
fn clears_of(members: &[(Member, Result<Finished>)]) -> Vec<(Vec<u8>, Tid)> {
    let mut clears = Vec::new();
    for (member, finished) in members {
        let Ok(finished) = finished else { continue };
        for (key, _) in member.staged.texts() {
            if key.get(8) == Some(&0) {
                clears.push((key.to_vec(), finished.tid));
            }
        }
    }
    clears
}

/// Fail each member that has a tid with `error`. The last such member gets
/// `error` itself, and the others a copy.
fn fail(members: &mut [(Member, Result<Finished>)], error: ZoeError) {
    let mut written = members
        .iter_mut()
        .map(|(_, finished)| finished)
        .filter(|finished| finished.is_ok())
        .peekable();
    let mut error = Some(error);
    while let Some(finished) = written.next() {
        let own = match (written.peek(), error.as_ref()) {
            (Some(_), Some(shared)) => copy(shared),
            _ => error.take().expect("the last member takes the error"),
        };
        *finished = Err(own);
    }
}

/// Return a copy of `error` for another member of a failed batch. The copy
/// has the message of `error`. An I/O error keeps its kind.
fn copy(error: &ZoeError) -> ZoeError {
    match error {
        ZoeError::Io(error) => ZoeError::Io(io::Error::new(error.kind(), error.to_string())),
        ZoeError::Backend(inner) => ZoeError::Backend(inner.to_string().into()),
        other => ZoeError::Backend(other.to_string().into()),
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::BTreeSet;
    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::thread;
    use std::time::Duration;

    use tracing::span::{Attributes, Id, Record};
    use tracing::subscriber::with_default;
    use tracing::{Event, Metadata, Subscriber};
    use zoe_pickle::btrees::new_bucket_state;
    use zoe_pickle::python::{Heap, Value};

    use super::*;
    use crate::commit::Txn;
    use crate::lock::LockCancel;
    use crate::merge::{Resolution, Resolved};
    use crate::store::tests::faulty_store;
    use crate::testing::{CountingVfs, commit_root, record, wait_until};
    use crate::vfs::MemVfs;

    /// Begin a transaction that writes `data` for the new oid `oid`, and
    /// vote.
    pub(in crate::commit) fn voted<'s>(store: &'s Store, oid: Oid, data: &[u8]) -> Txn<&'s Store> {
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, data).unwrap();
        txn.vote().unwrap();
        txn
    }

    /// Finish `txns`, each on a thread of its own, while the test holds the
    /// commit sequencer. The first finish leads a batch of its own and
    /// waits for the sequencer. The others join in the order of `txns`
    /// and wait for the next batch. Call `first` when the first finish
    /// returns. Return the outcomes in the order of `txns`.
    pub(in crate::commit) fn finish_in_two_batches<'s>(
        store: &'s Store,
        txns: Vec<Txn<&'s Store>>,
        first: impl FnOnce(),
    ) -> Vec<Result<Finished>> {
        let sequencer = store.lock_sequencer();
        let joined = store.group.joined();
        thread::scope(|scope| {
            let mut finishes = Vec::new();
            for (n, txn) in (1..).zip(txns) {
                finishes.push(scope.spawn(move || txn.finish_after()));
                wait_until(|| store.group.joined() == joined + n);
            }
            drop(sequencer);
            let mut finishes = finishes.into_iter();
            let mut outcomes = vec![finishes.next().unwrap().join().unwrap()];
            first();
            outcomes.extend(finishes.map(|finish| finish.join().unwrap()));
            outcomes
        })
    }

    #[test]
    fn concurrent_finishes_share_one_sync() {
        const FINISHES: u64 = 16;
        let vfs = CountingVfs::default();
        let store = Store::open_in(vfs.clone(), crate::clock::SystemClock).unwrap();
        let txns = (0..FINISHES)
            .map(|_| voted(&store, store.new_oid().unwrap(), b"pickle"))
            .collect();
        let before = vfs.syncs();
        let finished = finish_in_two_batches(&store, txns, || {});
        let syncs = vfs.syncs() - before;

        // One sync for the first batch, one for the others. A file that
        // grows can add one more.
        assert!(
            syncs <= 3,
            "{FINISHES} concurrent finishes took {syncs} syncs of the database",
        );
        // Each finish committed after the one before it.
        let mut previous = finished[0].as_ref().unwrap().previous;
        for finish in &finished {
            let finish = finish.as_ref().unwrap();
            assert_eq!(finish.previous, previous);
            assert!(finish.tid > previous);
            previous = finish.tid;
        }
        assert_eq!(store.last_transaction(), previous);
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_restore_tid_that_fails_its_check_fails_only_its_member() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        // The restore tid is far after the clock, so it is after the first
        // commit also on a slow build.
        let tid = timestamp(std::time::SystemTime::now() + Duration::from_secs(3600));
        let first = store.new_oid().unwrap();
        let txns = vec![
            voted(&store, first, b"first"),
            restore(&store, tid, Oid(100), b"a"),
            restore(&store, tid, Oid(101), b"b"),
            voted(&store, store.new_oid().unwrap(), b"after"),
        ];
        let finished = finish_in_two_batches(&store, txns, || {});

        assert_eq!(finished[1].as_ref().unwrap().tid, tid);
        assert!(matches!(finished[2], Err(ZoeError::Protocol(_))));
        let after = finished[3].as_ref().unwrap();
        assert_eq!(after.previous, tid);
        assert!(after.tid > tid);
        assert!(matches!(
            store.load(Oid(101)),
            Err(ZoeError::NotFound { .. })
        ));
        assert!(store.locks.is_empty());
        // The store does not halt.
        voted(&store, store.new_oid().unwrap(), b"later")
            .finish()
            .unwrap();
    }

    /// Begin a restore at `tid` that restores `data` for `oid`, and vote.
    fn restore<'s>(store: &'s Store, tid: Tid, oid: Oid, data: &[u8]) -> Txn<&'s Store> {
        let mut txn = store.tpc_begin_restore(tid, b"", b"", b"").unwrap();
        txn.restore(oid, Some(data)).unwrap();
        txn.vote().unwrap();
        txn
    }

    /// Begin a deferred restore at `tid` that restores `data` for `oid`,
    /// and vote.
    fn deferred<'s>(store: &'s Store, tid: Tid, oid: Oid, data: &[u8]) -> Txn<&'s Store> {
        let mut txn = store
            .tpc_begin_restore_deferred(tid, b"", b"", b"")
            .unwrap();
        txn.restore(oid, Some(data)).unwrap();
        txn.vote().unwrap();
        txn
    }

    /// An observer that keeps the size of each synced batch.
    #[derive(Default)]
    struct Batches(std::sync::Mutex<Vec<usize>>);

    impl Observer for Batches {
        fn batch_synced(&self, commits: usize) {
            self.0.lock().unwrap().push(commits);
        }
    }

    #[test]
    fn a_batch_of_deferred_restores_does_not_sync() {
        let vfs = CountingVfs::default();
        let store = Store::open_in(vfs.clone(), crate::clock::SystemClock).unwrap();
        let batches = Arc::new(Batches::default());
        assert!(store.set_observer(batches.clone()));
        // redb syncs the database file when it makes the file longer. The
        // count leaves out these growth syncs.
        let before = vfs.syncs_without_growths();
        for n in 1..=10 {
            deferred(&store, Tid(n), Oid(n), b"pickle")
                .finish()
                .unwrap();
        }
        assert_eq!(vfs.syncs_without_growths(), before);
        assert_eq!(store.last_transaction(), Tid(10));
        assert_eq!(store.load(Oid(10)).unwrap(), (b"pickle".to_vec(), Tid(10)));
        // A batch without a sync and `Store::sync` call no observer method.
        store.sync().unwrap();
        assert!(vfs.syncs_without_growths() > before);
        assert!(batches.0.lock().unwrap().is_empty());
        assert_eq!(store.last_transaction(), Tid(10));
    }

    #[test]
    fn a_batch_with_a_durable_member_makes_its_deferred_members_durable() {
        let vfs = MemVfs::new();
        let store = Store::open_vfs(vfs.clone()).unwrap();
        // The restore tid is far after the clock, so the normal commit
        // after it gets a later tid.
        let tid = timestamp(std::time::SystemTime::now() + Duration::from_secs(3600));
        // The first restore commits in a batch of its own, without a sync.
        // The second one shares its batch with a normal commit.
        let txns = vec![
            deferred(&store, Tid(5), Oid(100), b"alone"),
            deferred(&store, tid, Oid(101), b"shared"),
            voted(&store, store.new_oid().unwrap(), b"durable"),
        ];
        let finished = finish_in_two_batches(&store, txns, || {});
        let last = finished[2].as_ref().unwrap().tid;
        assert!(last > tid);

        let image = vfs.crash_now(|_| 0);
        let reopened = Store::open_vfs(image).unwrap();
        assert_eq!(reopened.last_transaction(), last);
        assert_eq!(reopened.load(Oid(100)).unwrap().1, Tid(5));
        assert_eq!(reopened.load(Oid(101)).unwrap().1, tid);
        drop(store);
    }

    #[test]
    fn a_copy_of_an_error_keeps_its_message() {
        let backend = ZoeError::Backend(Box::new(io::Error::other("disk full")));
        assert_eq!(copy(&backend).to_string(), "backend error: disk full");
        let full = ZoeError::Io(io::Error::new(io::ErrorKind::StorageFull, "disk full"));
        let copied = copy(&full);
        assert!(matches!(&copied, ZoeError::Io(e) if e.kind() == io::ErrorKind::StorageFull));
        assert_eq!(copied.to_string(), full.to_string());
        let corrupt = ZoeError::CorruptTxn { tid: Tid(7) };
        assert_eq!(
            copy(&corrupt).to_string(),
            "backend error: corrupt transaction row: tid Tid(7)"
        );
    }

    #[test]
    fn every_crash_image_keeps_each_acknowledged_batch() {
        // The record of the filesystem starts after the store is created.
        let created = MemVfs::new();
        drop(Store::open_vfs(created.clone()).unwrap());
        let vfs = created.durable_copy();
        let store = Store::open_vfs(vfs.clone()).unwrap();
        let oids: Vec<Oid> = (0..4).map(|_| store.new_oid().unwrap()).collect();
        let txns = oids
            .iter()
            .map(|&oid| voted(&store, oid, b"pickle"))
            .collect();
        // The first batch is acknowledged before the second one ends.
        let mark = || vfs.mark("first acknowledged");
        for finish in finish_in_two_batches(&store, txns, mark) {
            finish.unwrap();
        }
        vfs.mark("acknowledged");

        // A crash does not close the store, so the images end here.
        let images = vfs.crash_images();
        drop(store);
        assert!(images.iter().any(|image| image.is_after("acknowledged")));
        let all: BTreeSet<Oid> = oids.iter().copied().collect();
        let first: BTreeSet<Oid> = oids[..1].iter().copied().collect();
        for image in &images {
            let store = Store::open_vfs(image.vfs())
                .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
            let found: BTreeSet<Oid> = oids
                .iter()
                .copied()
                .filter(|&oid| store.load(oid).is_ok())
                .collect();
            // A batch is whole or absent, and no acknowledged commit is
            // lost.
            if image.is_after("acknowledged") {
                assert_eq!(found, all, "{image:?}");
            } else if image.is_after("first acknowledged") {
                assert!(found == first || found == all, "{image:?}: {found:?}");
            } else {
                assert!(
                    found.is_empty() || found == first || found == all,
                    "{image:?}: {found:?}"
                );
            }
        }
    }

    /// Return the record of a `BTrees.Length.Length` of `value`.
    pub(in crate::commit) fn length(value: i128) -> Vec<u8> {
        let mut heap = Heap::new();
        let class = heap.new_class("BTrees.Length", "Length");
        record(&heap, class, Value::Int(value))
    }

    /// Return the record of an `IIBucket` of `items`.
    fn ii_bucket(items: &[(i128, i128)]) -> Vec<u8> {
        let mut heap = Heap::new();
        let class = heap.new_class("BTrees.IIBTree", "IIBucket");
        let flat = items
            .iter()
            .flat_map(|&(k, v)| [Value::Int(k), Value::Int(v)])
            .collect();
        let state = new_bucket_state(&mut heap, flat, None);
        record(&heap, class, state)
    }

    /// Return the record of an `IOBucket` that maps `key` to a dict of
    /// `entries`. Tier 1 cannot compare two dicts without the posting-dict
    /// rule, so it gives no answer on a change of the dict.
    fn io_dict(key: i128, entries: &[(i128, i128)]) -> Vec<u8> {
        let mut heap = Heap::new();
        let class = heap.new_class("BTrees.IOBTree", "IOBucket");
        let dict = entries
            .iter()
            .map(|&(k, v)| (Value::Int(k), Value::Int(v)))
            .collect();
        let flat = vec![Value::Int(key), heap.new_dict(dict)];
        let state = new_bucket_state(&mut heap, flat, None);
        record(&heap, class, state)
    }

    /// Commit `data` as a new object. Return its oid and its serial.
    pub(in crate::commit) fn created(store: &Store, data: &[u8]) -> (Oid, Tid) {
        let oid = store.new_oid().unwrap();
        let tid = voted(store, oid, data).finish().unwrap();
        (oid, tid)
    }

    /// Begin a transaction that writes `data` for `oid`, read at `serial`.
    pub(in crate::commit) fn writing<'s>(
        store: &'s Store,
        oid: Oid,
        serial: Tid,
        data: &[u8],
    ) -> Txn<&'s Store> {
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, serial, data).unwrap();
        txn
    }

    /// Return the serial of the record before the current record of `oid`,
    /// as the frame of the record gives it.
    fn previous_serial(store: &Store, oid: Oid) -> Tid {
        store
            .backend
            .load_before(oid, Tid::MAX)
            .unwrap()
            .unwrap()
            .prev
    }

    #[test]
    fn a_vote_merges_onto_a_commit_whose_batch_waits() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &length(0));
        let batches = Arc::new(Batches::default());
        store.set_observer(batches.clone());
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        let (first, second) = thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.vote().map(|()| txn)
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            // The batch of the first finish waits for the commit sequencer,
            // so the store does not hold the first commit.
            let sequencer = store.lock_sequencer();
            let joined = store.group.joined();
            let first = scope.spawn(move || first.finish_after());
            let second = second.join().unwrap().unwrap();
            assert_eq!(second.natively_resolved(), [oid]);
            assert!(!first.is_finished());
            // The first finish hands off the lock before it takes the lead.
            // Wait until it leads, so the second finish joins the next
            // batch.
            wait_until(|| store.group.leading());
            let second = scope.spawn(move || second.finish_after());
            wait_until(|| store.group.joined() == joined + 2);
            drop(sequencer);
            (
                first.join().unwrap().unwrap(),
                second.join().unwrap().unwrap(),
            )
        });
        assert_eq!(second.previous, first.tid);
        assert_eq!(store.load(oid).unwrap(), (length(2), second.tid));
        assert_eq!(previous_serial(&store, oid), first.tid);
        assert_eq!(*batches.0.lock().unwrap(), [1, 1]);
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_chain_of_merges_on_a_hot_length_shares_one_sync() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &length(0));
        let batches = Arc::new(Batches::default());
        store.set_observer(batches.clone());
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        let finished = thread::scope(|scope| {
            let voters: Vec<_> = (1..=2)
                .map(|n| {
                    let store = &store;
                    let voter = scope.spawn(move || {
                        let mut txn = writing(store, oid, read, &length(1));
                        txn.vote().unwrap();
                        txn
                    });
                    wait_until(|| store.locks.waiting(oid) == n);
                    voter
                })
                .collect();
            let sequencer = store.lock_sequencer();
            let joined = store.group.joined();
            let mut finishes = vec![scope.spawn(move || first.finish_after())];
            // The first finish hands off the lock before it takes the lead.
            // Wait until it leads, so the finishes after it join the next
            // batch.
            wait_until(|| store.group.leading());
            // Each finish hands the lock to the next vote.
            for (n, voter) in (2..).zip(voters) {
                let txn = voter.join().unwrap();
                finishes.push(scope.spawn(move || txn.finish_after()));
                wait_until(|| store.group.joined() == joined + n);
            }
            drop(sequencer);
            finishes
                .into_iter()
                .map(|finish| finish.join().unwrap().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(store.load(oid).unwrap(), (length(3), finished[2].tid));
        assert_eq!(previous_serial(&store, oid), finished[1].tid);
        assert_eq!(
            store
                .load_before(oid, finished[2].tid)
                .unwrap()
                .unwrap()
                .data,
            length(2)
        );
        // The first commit has a batch of its own. The two merges onto it
        // share the next sync.
        assert_eq!(*batches.0.lock().unwrap(), [1, 2]);
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_refusal_onto_a_commit_in_flight_fails_at_once() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &ii_bucket(&[(1, 1)]));
        let mut first = writing(&store, oid, read, &ii_bucket(&[(1, 2)]));
        first.vote().unwrap();
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &ii_bucket(&[(1, 3)]));
                let voted = txn.vote();
                (voted, txn.conflict_serials(), txn.resolutions().to_vec())
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            let sequencer = store.lock_sequencer();
            let first = scope.spawn(move || first.finish());
            let (voted, serials, resolutions) = second.join().unwrap();
            assert!(matches!(voted, Err(ZoeError::Conflict { oid: o }) if o == oid));
            // The commit in flight has no tid yet.
            assert_eq!(serials, None);
            assert!(matches!(
                resolutions[..],
                [Resolution {
                    outcome: Resolved::Refused(_),
                    applied: true,
                    ..
                }]
            ));
            assert!(!first.is_finished());
            drop(sequencer);
            first.join().unwrap().unwrap();
        });
        assert_eq!(store.load(oid).unwrap().0, ii_bucket(&[(1, 2)]));
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_conflict_that_tier_1_does_not_decide_waits_for_the_durable_commit() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &io_dict(1, &[(1, 1)]));
        let mut first = writing(&store, oid, read, &io_dict(1, &[(1, 1), (2, 1)]));
        first.vote().unwrap();
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &io_dict(1, &[(1, 1), (3, 1)]));
                let conflicts = txn.vote_resolving().unwrap();
                (txn, conflicts)
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            let sequencer = store.lock_sequencer();
            let first = scope.spawn(move || first.finish());
            // The vote has the lock, and waits for the first commit.
            wait_until(|| store.locks.waiting(oid) == 0);
            thread::sleep(Duration::from_millis(50));
            assert!(!second.is_finished());
            drop(sequencer);
            let tid = first.join().unwrap().unwrap();
            let (txn, conflicts) = second.join().unwrap();
            let [(conflict, record)] = &conflicts[..] else {
                panic!("{conflicts:?}");
            };
            // The caller gets the committed record, as without the
            // hand-off.
            assert_eq!(*conflict, oid);
            assert_eq!(record.tid, tid);
            assert_eq!(&record.data[..], &io_dict(1, &[(1, 1), (2, 1)])[..]);
            txn.abort();
        });
        assert!(store.locks.is_empty());
    }

    /// An observer that keeps the lock wait of each vote.
    #[derive(Default)]
    struct Waits(std::sync::Mutex<Vec<Duration>>);

    impl Observer for Waits {
        fn locks_acquired(&self, wait: Duration) {
            self.0.lock().unwrap().push(wait);
        }
    }

    #[test]
    fn the_lock_wait_of_a_vote_counts_its_wait_for_a_durable_commit() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &io_dict(1, &[(1, 1)]));
        let waits = Arc::new(Waits::default());
        store.set_observer(waits.clone());
        let mut first = writing(&store, oid, read, &io_dict(1, &[(1, 1), (2, 1)]));
        first.vote().unwrap();
        let held = Duration::from_millis(100);
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &io_dict(1, &[(1, 1), (3, 1)]));
                txn.vote_resolving().unwrap();
                txn.abort();
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            let sequencer = store.lock_sequencer();
            let first = scope.spawn(move || first.finish());
            // The vote has the lock, and waits for the sync of the first
            // commit, which the sequencer holds.
            wait_until(|| store.locks.waiting(oid) == 0);
            thread::sleep(held);
            drop(sequencer);
            first.join().unwrap().unwrap();
            second.join().unwrap();
        });
        let waits = waits.0.lock().unwrap();
        // The first vote waited for nothing. The second one waited at least
        // as long as the sync was held.
        assert_eq!(waits.len(), 2, "{waits:?}");
        assert!(waits[1] >= held, "{waits:?}");
    }

    #[test]
    fn a_vote_that_fails_after_a_hand_off_passes_it_to_the_next_vote() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &length(0));
        let (other, other_read) = created(&store, &length(0));
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        // A transaction holds the other oid, so the second vote waits for
        // it after the hand-off.
        let mut blocker = writing(&store, other, other_read, &length(5));
        blocker.vote().unwrap();
        let cancel = LockCancel::new();
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.store(other, other_read, &length(1)).unwrap();
                txn.set_lock_cancel(cancel.clone());
                txn.vote()
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            let third = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.vote().map(|()| txn)
            });
            wait_until(|| store.locks.waiting(oid) == 2);
            let sequencer = store.lock_sequencer();
            let joined = store.group.joined();
            let first = scope.spawn(move || first.finish_after());
            wait_until(|| store.locks.waiting(other) == 1);
            cancel.cancel();
            assert!(second.join().unwrap().is_err());
            // The third vote gets the lock with the same hand-off, and
            // merges onto the first commit.
            let third = third.join().unwrap().unwrap();
            assert_eq!(third.natively_resolved(), [oid]);
            let third = scope.spawn(move || third.finish_after());
            wait_until(|| store.group.joined() == joined + 2);
            drop(sequencer);
            let first = first.join().unwrap().unwrap();
            let third = third.join().unwrap().unwrap();
            assert_eq!(previous_serial(&store, oid), first.tid);
            assert_eq!(store.load(oid).unwrap(), (length(2), third.tid));
        });
        blocker.abort();
        assert!(store.locks.is_empty());
    }

    /// A `tracing` subscriber that holds a leader at its gate at the start
    /// of the span `fsync`. The leader checked each member and gave the
    /// tids, and wrote nothing.
    struct AtWrite(Arc<Gate>);

    impl Subscriber for AtWrite {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.name() == "fsync"
        }

        fn new_span(&self, span: &Attributes<'_>) -> Id {
            if span.metadata().name() == "fsync" {
                self.0.pass();
            }
            Id::from_u64(1)
        }

        fn record(&self, _: &Id, _: &Record<'_>) {}

        fn record_follows_from(&self, _: &Id, _: &Id) {}

        fn event(&self, _: &Event<'_>) {}

        fn enter(&self, _: &Id) {}

        fn exit(&self, _: &Id) {}
    }

    #[test]
    fn a_finish_that_fails_alone_ends_its_commit_after_its_batch() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        // The pack needs a root object.
        commit_root(&store);
        // The second transaction undoes the change of `undone`.
        let (undone, serial) = created(&store, &length(0));
        let mut change = writing(&store, undone, serial, &length(1));
        change.vote().unwrap();
        let change = change.finish().unwrap();
        let (oid, read) = created(&store, &length(0));
        // The third transaction also writes `last`, whose lock the blocker
        // holds. So its vote stops after it gets the lock of `oid`.
        let (last, last_read) = created(&store, &length(0));
        let mut blocker = writing(&store, last, last_read, &length(5));
        blocker.vote().unwrap();
        let ahead = voted(&store, store.new_oid().unwrap(), &length(0));
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        let synced = Arc::new(Gate::default());
        store.set_observer(synced.clone());
        let written = Arc::new(Gate::default());
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.undo(change).unwrap();
                txn.vote().map(|()| txn)
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            let third = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(10));
                txn.store(last, last_read, &length(10)).unwrap();
                txn.vote().map(|()| txn)
            });
            wait_until(|| store.locks.waiting(oid) == 2);
            // The leader of an earlier batch stops after its sync, without
            // the commit sequencer. So the first and the second finish
            // share the next batch, and a pack can run.
            synced.armed.store(true, Ordering::SeqCst);
            let ahead = scope.spawn(move || ahead.finish());
            wait_until(|| synced.held.load(Ordering::SeqCst));
            let at_write = AtWrite(Arc::clone(&written));
            let first = scope.spawn(move || with_default(at_write, || first.finish_after()));
            // The second vote merges onto the first commit. Then a pack
            // passes the tid that the transaction undoes.
            let second = second.join().unwrap().unwrap();
            assert_eq!(second.natively_resolved(), [oid]);
            store.pack(change).unwrap();
            let at_write = AtWrite(Arc::clone(&written));
            let second = scope.spawn(move || with_default(at_write, || second.finish_after()));
            // The third vote has the lock of `oid` with the hand-off of the
            // second commit.
            wait_until(|| store.locks.waiting(last) == 1);
            synced.open.store(true, Ordering::SeqCst);
            // The second member failed, and the store does not hold the
            // first commit. The third vote checks `oid` now.
            wait_until(|| written.held.load(Ordering::SeqCst));
            blocker.abort();
            let third = third.join().unwrap().unwrap();
            written.open.store(true, Ordering::SeqCst);
            ahead.join().unwrap().unwrap();
            let first = first.join().unwrap().unwrap();
            let second = second.join().unwrap();
            assert!(
                matches!(second, Err(ZoeError::Undo { oid: None, .. })),
                "{second:?}"
            );
            // The third vote merged onto the second commit, so its finish
            // fails. It does not commit over the state before the first
            // commit.
            let third = third.finish();
            assert!(matches!(third, Err(ZoeError::Protocol(_))), "{third:?}");
            assert_eq!(store.load(oid).unwrap(), (length(1), first.tid));
        });
        // A new try from the same serial merges onto the first commit.
        let mut again = writing(&store, oid, read, &length(10));
        again.vote().unwrap();
        let again = again.finish().unwrap();
        assert_eq!(store.load(oid).unwrap(), (length(11), again));
        assert!(store.locks.is_empty());
    }

    /// An observer that panics after the sync of each batch.
    struct Panics;

    impl Observer for Panics {
        fn batch_synced(&self, _: usize) {
            panic!("the observer fails");
        }
    }

    #[test]
    fn a_panic_of_the_leader_ends_its_commit_in_flight() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &io_dict(1, &[(1, 1)]));
        store.set_observer(Arc::new(Panics));
        let mut first = writing(&store, oid, read, &io_dict(1, &[(1, 1), (2, 1)]));
        first.vote().unwrap();
        thread::scope(|scope| {
            // Tier 1 does not decide, so the vote waits for the end of the
            // first commit.
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &io_dict(1, &[(1, 1), (3, 1)]));
                txn.vote_resolving()
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            // The first finish leads its batch. The batch is visible when
            // the leader panics.
            assert!(scope.spawn(move || first.finish()).join().is_err());
            // The wait ends before the lock deadline, which would fail the
            // vote.
            let conflicts = second.join().unwrap().unwrap();
            let [(conflict, record)] = &conflicts[..] else {
                panic!("{conflicts:?}");
            };
            assert_eq!(*conflict, oid);
            assert_eq!(record.tid, store.last_transaction());
        });
    }

    #[test]
    fn a_panic_of_the_leader_after_its_write_halts_the_store() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let [first, second] = [(); 2].map(|()| store.new_oid().unwrap());
        store.set_observer(Arc::new(Panics));
        let leader = voted(&store, first, b"first");
        thread::scope(|scope| {
            assert!(scope.spawn(move || leader.finish()).join().is_err());
        });
        // The batch is visible, but its finish gave no tid. So no later
        // commit can wait for its publication.
        assert_eq!(store.load(first).unwrap().0, b"first");
        let later = voted(&store, second, b"second").finish();
        assert!(matches!(later, Err(ZoeError::Halted)), "{later:?}");
        assert!(store.locks.is_empty());
    }

    /// An observer that panics after the commit, when the transaction
    /// releases its locks or ends.
    struct PanicsAtTheEnd;

    impl Observer for PanicsAtTheEnd {
        fn long_locks(&self, _: u64) {
            panic!("the observer fails");
        }

        fn slow_transaction(&self) {
            panic!("the observer fails");
        }
    }

    #[test]
    fn a_panic_after_the_commit_does_not_hide_the_commit() {
        let warn = Some(Duration::from_secs(1));
        let long_locks = crate::store::Options {
            lock_warn: warn,
            ..crate::store::Options::default()
        };
        let slow_transaction = crate::store::Options {
            transaction_warn: warn,
            ..crate::store::Options::default()
        };
        for options in [long_locks, slow_transaction] {
            let (store, clock) = crate::testing::open_with_clock(options);
            let oids = [(); 3].map(|()| store.new_oid().unwrap());
            let first = voted(&store, oids[0], b"first").finish().unwrap();
            store.set_observer(Arc::new(PanicsAtTheEnd));
            let second = voted(&store, oids[1], b"second");
            clock.advance(Duration::from_secs(2));
            let second = second.finish_after().unwrap();
            assert_eq!(second.previous, first);
            assert_eq!(
                store.load(oids[1]).unwrap(),
                (b"second".to_vec(), second.tid)
            );
            assert!(store.locks.is_empty());
            // The next commit names this one.
            let third = voted(&store, oids[2], b"third").finish_after().unwrap();
            assert_eq!(third.previous, second.tid);
        }
    }

    /// Return a cancel that ends each wait at once: a request that must
    /// wait then fails.
    fn no_wait() -> LockCancel {
        let cancel = LockCancel::new();
        cancel.cancel();
        cancel
    }

    /// Vote on a transaction that read `oid` at `read` and writes a new
    /// object, then abort it. The vote never waits for a lock.
    fn read_current(store: &Store, oid: Oid, read: Tid) -> Result<()> {
        let mut txn = writing(store, store.new_oid().unwrap(), Tid::ZERO, &length(7));
        txn.check_current_serial(oid, read).unwrap();
        txn.set_lock_cancel(no_wait());
        txn.vote()
    }

    #[test]
    fn a_panic_of_the_leader_settles_its_hand_offs() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &length(0));
        store.set_observer(Arc::new(Panics));
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.vote().map(|()| txn)
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            // The batch is visible when the leader panics.
            assert!(scope.spawn(move || first.finish()).join().is_err());
            // The second vote took the lock with the hand-off, and gives
            // the lock back.
            second.join().unwrap().unwrap().abort();
        });
        let last = store.last_transaction();
        assert_eq!(store.load(oid).unwrap(), (length(1), last));
        // A shared request and an intent request do not wait.
        read_current(&store, oid, last).unwrap();
        let mut intents = crate::IntentLocks::new(&store);
        intents.set_lock_cancel(no_wait());
        assert_eq!(intents.lock(&[oid]).unwrap(), [last]);
        drop(intents);
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_panic_of_the_leader_before_its_write_halts_the_store() {
        let (store, faults) = faulty_store();
        let (oid, read) = created(&store, &length(0));
        let (kept, revision) = created(&store, b"kept");
        let ahead = voted(&store, store.new_oid().unwrap(), b"ahead");
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        // The leader reads the pack watermark for the mark of this member.
        let mut marking = store.tpc_begin(b"", b"", b"").unwrap();
        marking.keep(kept, Some(revision), "owner").unwrap();
        marking.vote().unwrap();
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.vote().map(|()| txn)
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            // The leader of an earlier batch waits for the sequencer. So
            // the first commit and the mark share the next batch, in this
            // order.
            let sequencer = store.lock_sequencer();
            let joined = store.group.joined();
            let ahead = scope.spawn(move || ahead.finish());
            wait_until(|| store.group.leading());
            let first = scope.spawn(move || first.finish());
            let second = second.join().unwrap().unwrap();
            assert_eq!(second.natively_resolved(), [oid]);
            let marking = scope.spawn(move || marking.finish());
            wait_until(|| store.group.joined() == joined + 3);
            faults.watermark.store(true, Ordering::Relaxed);
            drop(sequencer);
            ahead.join().unwrap().unwrap();
            // One of the two finishes leads, and panics. The other one gets
            // an error.
            let outcomes = [first.join(), marking.join()];
            assert_eq!(outcomes.iter().filter(|joined| joined.is_err()).count(), 1);
            for outcome in outcomes.into_iter().flatten() {
                assert!(matches!(outcome, Err(ZoeError::Backend(_))), "{outcome:?}");
            }
            faults.watermark.store(false, Ordering::Relaxed);
            // The first commit has a tid that no write holds. So the merge
            // onto it does not commit.
            let second = second.finish();
            assert!(matches!(second, Err(ZoeError::Halted)), "{second:?}");
        });
        assert_eq!(store.load(oid).unwrap(), (length(0), read));
        assert!(store.locks.is_empty());
    }

    thread_local! {
        /// True on a thread whose waits panic.
        static WAITS_PANIC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// A clock whose waiters panic in a wait of a thread of `WAITS_PANIC`.
    struct PanickingWaits;

    struct PanickingWaiter(Arc<dyn Waiter>);

    impl crate::clock::Clock for PanickingWaits {
        fn now(&self) -> std::time::SystemTime {
            std::time::SystemTime::now()
        }

        fn waiter(&self) -> Arc<dyn Waiter> {
            Arc::new(PanickingWaiter(crate::clock::SystemClock.waiter()))
        }
    }

    impl Waiter for PanickingWaiter {
        fn wait(&self, timeout: Duration) {
            assert!(!WAITS_PANIC.get(), "the wait fails");
            self.0.wait(timeout);
        }

        fn wake(&self) {
            self.0.wake();
        }
    }

    #[test]
    fn a_finish_that_unwinds_in_the_queue_keeps_its_hand_offs() {
        let store = Store::open_in(MemVfs::new(), PanickingWaits).unwrap();
        let (oid, read) = created(&store, &length(0));
        let ahead = voted(&store, store.new_oid().unwrap(), b"ahead");
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.vote().map(|()| txn)
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            let sequencer = store.lock_sequencer();
            let ahead = scope.spawn(move || ahead.finish());
            wait_until(|| store.group.leading());
            // The first finish hands off its lock, then its wait for the
            // batch panics. Its member stays in the queue.
            let first = scope.spawn(move || {
                WAITS_PANIC.set(true);
                first.finish()
            });
            assert!(first.join().is_err());
            second.join().unwrap().unwrap().abort();
            // The store does not hold the first commit, so a check of the
            // serial must wait.
            let voted = read_current(&store, oid, read);
            assert!(
                matches!(voted, Err(ZoeError::Conflict { oid: o }) if o == oid),
                "{voted:?}"
            );
            drop(sequencer);
            ahead.join().unwrap().unwrap();
        });
        // The next batch writes the member.
        voted(&store, store.new_oid().unwrap(), b"next")
            .finish()
            .unwrap();
        assert_eq!(store.load(oid).unwrap().0, length(1));
    }

    #[test]
    fn a_read_current_check_waits_while_a_hand_off_is_in_flight() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &length(0));
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.vote().map(|()| txn)
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            let sequencer = store.lock_sequencer();
            let first = scope.spawn(move || first.finish());
            // The second vote merges, then aborts. The store still does not
            // hold the first commit.
            second.join().unwrap().unwrap().abort();
            let reader = scope.spawn(|| {
                let (other, _) = (store.new_oid().unwrap(), ());
                let mut txn = writing(&store, other, Tid::ZERO, &length(7));
                txn.check_current_serial(oid, read).unwrap();
                txn.vote()
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            thread::sleep(Duration::from_millis(50));
            assert!(!reader.is_finished());
            drop(sequencer);
            first.join().unwrap().unwrap();
            // The reader reads the serial of the first commit.
            assert!(matches!(
                reader.join().unwrap(),
                Err(ZoeError::ReadConflict { oid: o }) if o == oid
            ));
        });
        assert!(store.locks.is_empty());
    }

    /// An observer that holds the leader in `batch_synced` while `armed`:
    /// its batch is visible, and its members have no outcome yet.
    #[derive(Default)]
    struct Gate {
        armed: std::sync::atomic::AtomicBool,
        held: std::sync::atomic::AtomicBool,
        open: std::sync::atomic::AtomicBool,
    }

    impl Gate {
        /// Hold the calling thread until the test opens the gate.
        fn pass(&self) {
            self.held.store(true, Ordering::SeqCst);
            wait_until(|| self.open.load(Ordering::SeqCst));
        }
    }

    impl Observer for Gate {
        fn batch_synced(&self, _: usize) {
            if self.armed.load(Ordering::SeqCst) {
                self.pass();
            }
        }
    }

    /// Hold the first commit visible, before its finish ends its hand-off,
    /// and let a transaction that read it write `third` (`None`: a
    /// deletion). Return the outcome of its vote and the oids that tier 1
    /// merged.
    fn after_a_visible_hand_off(third: Option<Vec<u8>>) -> Result<Vec<Oid>> {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &length(0));
        let gate = Arc::new(Gate::default());
        store.set_observer(gate.clone());
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.vote().map(|()| txn)
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            gate.armed.store(true, Ordering::SeqCst);
            let first = scope.spawn(move || first.finish());
            // The second vote took the hand-off, and gives the lock back
            // with it.
            second.join().unwrap().unwrap().abort();
            wait_until(|| gate.held.load(Ordering::SeqCst));
            let (data, serial) = store.load(oid).unwrap();
            assert_eq!(data, length(1));
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            match &third {
                Some(data) => txn.store(oid, serial, data).unwrap(),
                None => txn.delete(oid, serial).unwrap(),
            }
            let voted = txn.vote().map(|()| txn.natively_resolved());
            gate.open.store(true, Ordering::SeqCst);
            first.join().unwrap().unwrap();
            voted
        })
    }

    #[test]
    fn a_deletion_that_read_a_commit_in_flight_passes() {
        let voted = after_a_visible_hand_off(None);
        assert!(voted.is_ok(), "{voted:?}");
    }

    #[test]
    fn a_store_that_read_a_commit_in_flight_passes_without_a_merge() {
        let voted = after_a_visible_hand_off(Some(length(5)));
        assert_eq!(voted.unwrap(), Vec::<Oid>::new());
    }

    #[test]
    fn a_read_current_check_of_an_oid_with_a_commit_in_flight_fails() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (oid, read) = created(&store, &length(0));
        let mut first = writing(&store, oid, read, &length(1));
        first.vote().unwrap();
        thread::scope(|scope| {
            let second = scope.spawn(|| {
                let mut txn = writing(&store, oid, read, &length(1));
                txn.check_current_serial(oid, read).unwrap();
                txn.vote().map(drop)
            });
            wait_until(|| store.locks.waiting(oid) == 1);
            let sequencer = store.lock_sequencer();
            let first = scope.spawn(move || first.finish());
            let voted = second.join().unwrap();
            drop(sequencer);
            first.join().unwrap().unwrap();
            // The first commit changed the oid after the read.
            assert!(
                matches!(voted, Err(ZoeError::ReadConflict { oid: o }) if o == oid),
                "{voted:?}"
            );
        });
        assert!(store.locks.is_empty());
    }

    #[test]
    fn members_that_first_write_one_namespace_of_a_fork_share_one_copy() {
        const NAME: &str = "queue";
        fn voted_kv<'s>(store: &'s Store, writes: &[(&[u8], Option<&[u8]>)]) -> Txn<&'s Store> {
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            for &(key, value) in writes {
                match value {
                    Some(value) => txn.kv_set(Flavour::Durable, NAME, key, value, None),
                    None => txn.kv_delete(Flavour::Durable, NAME, key),
                }
                .unwrap();
            }
            txn.vote().unwrap();
            txn
        }
        let base = Store::open_vfs(MemVfs::new()).unwrap();
        let rows: [(&[u8], Option<&[u8]>); 3] =
            [(b"a", Some(b"1")), (b"b", Some(b"2")), (b"c", Some(b"3"))];
        voted_kv(&base, &rows).finish().unwrap();
        // No fold starts by itself.
        let options = crate::store::Options {
            write_log: crate::store::WriteLog {
                fold_bytes: 1 << 40,
                fold_age: Duration::from_secs(3600),
                backlog_bytes: 1 << 41,
                ..Default::default()
            },
            ..Default::default()
        };
        let store = base
            .fork_in(MemVfs::new(), crate::clock::SystemClock, options)
            .unwrap();
        let oid = store.new_oid().unwrap();
        let txns = vec![
            voted(&store, oid, b"leads a batch of its own"),
            voted_kv(&store, &[(b"d", Some(b"4"))]),
            voted_kv(&store, &[(b"a", None)]),
            voted_kv(&store, &[(b"b", Some(b"5"))]),
        ];
        for outcome in finish_in_two_batches(&store, txns, || {}) {
            outcome.unwrap();
        }
        // The batch that copies goes into the tables, after the fold of the
        // batch before it.
        assert_eq!(store.backlog_bytes(), 0);
        let expected: [(&[u8], &[u8]); 3] = [(b"b", b"5"), (b"c", b"3"), (b"d", b"4")];
        let found = store
            .kv_scan(Flavour::Durable, NAME, None, None, 10)
            .unwrap();
        assert_eq!(
            found,
            expected.map(|(key, value)| (key.into(), value.into()))
        );
        // The fork holds the namespace, so the next batch goes to the log.
        voted_kv(&store, &[(b"e", Some(b"6"))]).finish().unwrap();
        assert!(store.backlog_bytes() > 0);
    }

    /// Begin a transaction that sets `key` in a durable namespace, the same
    /// one in each call, and vote.
    fn voted_set<'s>(store: &'s Store, key: &[u8], value: &[u8]) -> Txn<&'s Store> {
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.kv_set(Flavour::Durable, "queue", key, value, None)
            .unwrap();
        txn.vote().unwrap();
        txn
    }

    fn fork_of(base: &Store) -> Store {
        let options = crate::store::Options::default();
        base.fork_in(MemVfs::new(), crate::clock::SystemClock, options)
            .unwrap()
    }

    #[test]
    fn a_base_that_writes_a_namespace_before_the_finish_fails_only_that_finish() {
        // The base of the fork writes the namespace, then the base of that
        // base.
        for nearest in [true, false] {
            let root = Store::open_vfs(MemVfs::new()).unwrap();
            voted_set(&root, b"a", b"1").finish().unwrap();
            let base = fork_of(&root);
            let store = fork_of(&base);
            let oids = [(); 3].map(|()| store.new_oid().unwrap());
            let txns = vec![
                voted(&store, oids[0], b"leads a batch of its own"),
                voted_set(&store, b"b", b"2"),
                voted(&store, oids[1], b"in the batch"),
            ];
            let writer = if nearest { &base } else { &root };
            voted_set(writer, b"a", b"3").finish().unwrap();
            let outcomes = finish_in_two_batches(&store, txns, || {});
            let [Ok(first), Err(ZoeError::Fork(_)), Ok(second)] = &outcomes[..] else {
                panic!("nearest: {nearest}, {outcomes:?}");
            };
            assert_eq!(second.previous, first.tid);
            assert_eq!(
                store.load(oids[1]).unwrap(),
                (b"in the batch".to_vec(), second.tid)
            );
            let later = voted(&store, oids[2], b"later").finish_after().unwrap();
            assert_eq!(later.previous, second.tid);
            assert!(store.locks.is_empty());
        }
    }

    #[test]
    fn a_base_that_writes_a_namespace_while_the_leader_waits_fails_only_that_finish() {
        let base = Store::open_vfs(MemVfs::new()).unwrap();
        voted_set(&base, b"a", b"1").finish().unwrap();
        let store = fork_of(&base);
        let txn = voted_set(&store, b"b", b"2");
        let gate = Arc::new(Gate::default());
        let finished = thread::scope(|scope| {
            let at_write = AtWrite(Arc::clone(&gate));
            let finish = scope.spawn(move || with_default(at_write, || txn.finish()));
            wait_until(|| gate.held.load(Ordering::SeqCst));
            // The leader of the fork holds its commit sequencer.
            voted_set(&base, b"a", b"3").finish().unwrap();
            gate.open.store(true, Ordering::SeqCst);
            finish.join().unwrap()
        });
        assert!(matches!(finished, Err(ZoeError::Fork(_))), "{finished:?}");
        let oid = store.new_oid().unwrap();
        voted(&store, oid, b"later").finish().unwrap();
        assert!(store.locks.is_empty());
    }

    /// A clock whose `waiter` panics once it is armed.
    #[derive(Clone, Default)]
    struct PanickingClock(Arc<std::sync::atomic::AtomicBool>);

    impl crate::clock::Clock for PanickingClock {
        fn now(&self) -> std::time::SystemTime {
            std::time::SystemTime::now()
        }

        fn waiter(&self) -> Arc<dyn Waiter> {
            assert!(!self.0.load(Ordering::SeqCst), "the clock fails");
            crate::clock::SystemClock.waiter()
        }
    }

    #[test]
    fn a_clock_that_panics_in_a_finish_leaves_no_member_in_the_queue() {
        let clock = PanickingClock::default();
        let store = Store::open_full(
            MemVfs::new(),
            clock.clone(),
            crate::store::Options::default(),
        )
        .unwrap();
        let (first_oid, second_oid) = (store.new_oid().unwrap(), store.new_oid().unwrap());
        let first = voted(&store, first_oid, b"first");
        let second = voted(&store, second_oid, b"second");
        thread::scope(|scope| {
            // The first finish leads a batch, and waits for the sequencer.
            let sequencer = store.lock_sequencer();
            let joined = store.group.joined();
            let first = scope.spawn(move || first.finish());
            wait_until(|| store.group.joined() == joined + 1);
            clock.0.store(true, Ordering::SeqCst);
            // The second finish panics before it joins the queue, and its
            // transaction releases its locks.
            assert!(scope.spawn(move || second.finish()).join().is_err());
            assert_eq!(store.group.joined(), joined + 1);
            drop(sequencer);
            first.join().unwrap().unwrap();
        });
        assert!(matches!(
            store.load(second_oid),
            Err(ZoeError::NotFound { .. })
        ));
        assert!(store.locks.is_empty());
    }
}
