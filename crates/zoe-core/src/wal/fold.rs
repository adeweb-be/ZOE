//! The fold (ADR 0056, section 9): the thread that writes the commits of
//! the backlog into the tables, in slices.
//!
//! The fold starts when the oldest commit of the backlog reaches
//! `fold_age`, on a request, or when the backlog reaches `fold_bytes`. For
//! the size alone, it waits for a pause of the commits while the backlog is
//! below half of its bound, because a commit takes longer during the sync of
//! a slice.
//!
//! A slice takes the oldest commits at or before the published tid, whole
//! commits, until their cost reaches `slice_bytes`. It takes no commit that
//! waits for the confirmation of a standby (ADR 0075, section 3). It checks
//! each frame, writes the frames as they are in one backend write, waits for
//! the end of a log sync that runs, and commits with a sync. Then its commits
//! leave the table, the segments whose entries are all folded retire, and the
//! waiters wake. The fold also prepares the spares and grows the current
//! segment.
//!
//! The fold never takes the commit sequencer, and holds no lock across a
//! write, a sync or a wait. A failed slice, a failed growth, or a panic of
//! the thread marks the fold failed: the store halts. A spare that the fold
//! cannot prepare halts nothing: the fold tries again after a pause. The
//! observer gets each slice before the waiters wake, and a panic of the
//! observer does not reach that guard.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::backend::{Backend, Framed, WriteTxn};
use crate::clock::Waiter;
use crate::error::{Result, ZoeError};
use crate::format::wal::OpKind;
use crate::format::{self, Frames, KeySpace};
use crate::kv::Flavour;
use crate::redb::RedbBackend;
use crate::types::Tid;

use super::table::{Counters, LogEntry, Picked, Table};
use super::{Core, Ended};

/// The wait of the fold when the backlog holds only commits that the
/// leader did not publish yet.
const UNPUBLISHED: Duration = Duration::from_millis(1);

/// The time without a commit after which the fold of a backlog of
/// `fold_bytes` starts. It is longer than the time between two commits of a
/// series.
const QUIET: Duration = Duration::from_millis(20);

/// The pause after the first preparation of a spare that failed.
const FIRST_RETRY: Duration = Duration::from_secs(1);

/// The longest pause after a preparation of a spare that failed.
const LONGEST_RETRY: Duration = Duration::from_secs(60);

/// What one slice did, for the observer.
pub(super) struct Report {
    commits: usize,
    bytes: u64,
    duration: Duration,
}

/// Run the fold thread on `core` until the close stops it or the fold
/// fails. Then drop `core` and tell `ended`.
pub(super) fn run(core: Arc<Core>, ended: Arc<Ended>) {
    // The signal drops last, also during a panic: the thread drops its
    // reference to the core before the close wakes.
    let _signal = Signal(ended);
    body(core);
}

/// The end of the fold thread.
struct Signal(Arc<Ended>);

impl Drop for Signal {
    fn drop(&mut self) {
        self.0.done.store(true, Ordering::Release);
        self.0.waiter.wake();
    }
}

/// Marks the fold failed when the thread unwinds a panic.
struct Failing<'c> {
    core: &'c Core,
    armed: bool,
}

impl Drop for Failing<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.core.fail(&"the fold thread panicked");
        }
    }
}

/// What the fold does next.
enum Step {
    Folded,
    Wait(Duration),
}

/// The next preparation of a spare, after one that failed.
struct Retry {
    /// Its monotonic time on the store clock.
    at: Duration,
    /// The pause before it.
    pause: Duration,
}

fn body(core: Arc<Core>) {
    let waiter = Arc::clone(&core.fold_waiter);
    let mut retry = None;
    loop {
        if core.requests().stop || core.failed.load(Ordering::Acquire) {
            return;
        }
        let mut guard = Failing {
            core: &core,
            armed: true,
        };
        let step = step(&core, &*waiter, &mut retry);
        guard.armed = false;
        drop(guard);
        match step {
            Err(error) => {
                core.fail(&error);
                return;
            }
            Ok(Step::Folded) => {}
            Ok(Step::Wait(timeout)) => waiter.wait(timeout),
        }
    }
}

/// Give a slice to the observer. A panic of the observer stays here: it
/// does not reach the guard of the fold and does not stop the fold.
fn observe(core: &Core, report: &Report) {
    if let Some(observer) = core.observer.get() {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            observer.slice_folded(report.commits, report.bytes, report.duration);
        }));
    }
}

/// Prepare a spare when the segments want one, and return the time until
/// the next try after a failure.
///
/// A failure does not halt the store: the current segment has room, and no
/// commit depends on the file that failed. The next try comes after a
/// pause, twice as long after each failure in a row. When an entry needs a
/// spare before that, the leader prepares it, and its failure halts the
/// store.
fn prepare_spare(core: &Core, retry: &mut Option<Retry>) -> Duration {
    if !core.segments.wants_spare() {
        *retry = None;
        return Duration::MAX;
    }
    let left = retry
        .as_ref()
        .map(|retry| retry.at.saturating_sub(core.clock.monotonic()))
        .filter(|left| !left.is_zero());
    if let Some(left) = left {
        return left;
    }
    let Err(error) = core.segments.prepare_spare() else {
        *retry = None;
        return Duration::MAX;
    };
    let pause = retry
        .as_ref()
        .map_or(FIRST_RETRY, |retry| (retry.pause * 2).min(LONGEST_RETRY));
    tracing::warn!(
        %error,
        retry_seconds = pause.as_secs(),
        "the fold could not prepare a spare segment of the write-ahead log: the commits go on \
         while the current segment has room"
    );
    *retry = Some(Retry {
        at: core.clock.monotonic().saturating_add(pause),
        pause,
    });
    pause
}

/// Prepare and grow the segments, then fold one slice when one is due.
fn step(core: &Core, waiter: &dyn Waiter, retry: &mut Option<Retry>) -> Result<Step> {
    let next_spare = prepare_spare(core, retry);
    core.segments.grow()?;
    remove_doomed(core);
    match due(core) {
        Some(timeout) => Ok(Step::Wait(timeout.min(next_spare))),
        None => match slice(core, waiter)? {
            Some(_) => Ok(Step::Folded),
            None => Ok(Step::Wait(UNPUBLISHED)),
        },
    }
}

/// Remove the files that wait for it. A failed removal leaves the file to
/// a later pass.
fn remove_doomed(core: &Core) {
    if core.segments.has_doomed()
        && let Err(error) = core.segments.remove_doomed()
    {
        tracing::warn!(%error, "the fold could not remove a segment file of the write-ahead log");
    }
}

/// Return `None` when a slice is due now, else the time until the next look
/// at the backlog: until its oldest commit reaches `fold_age`, or until a
/// pause of the commits is `QUIET` long. A pause ends when the sync of a
/// commit starts. When the oldest commit waits for the confirmation of a
/// standby, the confirmation wakes the fold.
fn due(core: &Core) -> Option<Duration> {
    if core.empty() {
        return Some(Duration::MAX);
    }
    let settings = &core.settings;
    let (front, oldest, newest) = {
        let table = core.read_table();
        (table.front(), table.oldest(), table.newest())
    };
    let (Some(front), Some(oldest), Some(newest)) = (front, oldest, newest) else {
        return Some(Duration::MAX);
    };
    if core.holds(front) {
        return Some(Duration::MAX);
    }
    if front <= core.requests().target {
        return None;
    }
    let now = core.clock.monotonic();
    let left = |time: Duration, since: Duration| {
        let left = time.saturating_sub(now.saturating_sub(since));
        (!left.is_zero()).then_some(left)
    };
    let aged = left(settings.fold_age, oldest)?;
    let backlog = core.backlog_bytes();
    if backlog < settings.fold_bytes {
        return Some(aged);
    }
    if backlog >= settings.backlog_bytes / 2 {
        return None;
    }
    let quiet = if core.mark.runs() {
        Some(QUIET)
    } else {
        left(QUIET, newest)
    };
    quiet.map(|quiet| quiet.min(aged))
}

/// Fold one slice: the oldest commits of the backlog at or before the
/// published tid and the confirmed tid, until their cost reaches
/// `slice_bytes`. Return `None` when there is no such commit. `waiter` is
/// the waiter of the fold, for the wait for the end of a log sync that runs.
///
/// The observer gets the slice before the slice ends and the waiters wake.
/// So a caller of `Store::fold` sees the slice in the observer.
pub(super) fn slice(core: &Core, waiter: &dyn Waiter) -> Result<Option<Report>> {
    core.slicing.store(true, Ordering::SeqCst);
    let folded = fold_slice(core, waiter);
    if let Ok(Some(report)) = &folded {
        observe(core, report);
    }
    core.slicing.store(false, Ordering::SeqCst);
    if let Ok(Some(_)) = folded {
        core.wake_waiters();
    }
    folded
}

fn fold_slice(core: &Core, waiter: &dyn Waiter) -> Result<Option<Report>> {
    let picked = core
        .read_table()
        .pick(core.readable(), core.settings.slice_bytes);
    let Some(last) = picked.last().map(|commit| commit.tid) else {
        return Ok(None);
    };
    let commits = picked.len();
    let bytes = picked.iter().map(|commit| commit.bytes).sum();
    let span = tracing::info_span!("fold", commits);
    let _entered = span.enter();
    let started = core.clock.monotonic();
    check(&picked, core.redb.frames())?;
    let logged = rows(&picked, core.redb.frames());
    let mut write = core.redb.begin_fold(logged)?;
    write_commits(&mut *write, &picked)?;
    // The sync of a slice does not start during the sync of a finish.
    core.mark.wait_end(waiter);
    write.commit()?;
    let duration = core.clock.monotonic().saturating_sub(started);
    drop(picked);
    core.table
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove_front(commits, &core.counters);
    core.segments.retire(last);
    remove_doomed(core);
    Ok(Some(Report {
        commits,
        bytes,
        duration,
    }))
}

/// Fold the commits of `table` up to `tid` into `redb`, the tables of a
/// store that no thread writes, slice by slice, each with a sync. The
/// counters of `table` are `counters`.
pub(super) fn all(
    table: &mut Table,
    counters: &Counters,
    redb: &RedbBackend,
    tid: Tid,
    slice_bytes: u64,
) -> Result<()> {
    loop {
        let picked = table.pick(tid, slice_bytes);
        if picked.is_empty() {
            return Ok(());
        }
        check(&picked, redb.frames())?;
        let mut write = redb.begin_write()?;
        write_commits(&mut *write, &picked)?;
        write.commit()?;
        table.remove_front(picked.len(), counters);
    }
}

/// Return the bytes of the rows that the log of the store whose frames are
/// `frames` counted for `picked`. The write of the slice subtracts them,
/// since it counts the rows that it writes itself.
fn rows(picked: &[Picked], frames: &Frames) -> u64 {
    picked.iter().map(|commit| commit.rows(frames)).sum()
}

/// Check the checksum of each frame of `picked` under its key space and its
/// key, and its flag and its branch id against `frames`, the frames of the
/// store. A frame that fails gives the corruption error of its key space.
pub(super) fn check(picked: &[Picked], frames: &Frames) -> Result<()> {
    for commit in picked {
        let entry: &LogEntry = &commit.entry;
        for op in &entry.ops[commit.ops.clone()] {
            let frame = entry.frame(op);
            let checked = match op.kind {
                OpKind::Txn => frames
                    .verify(KeySpace::Txns, &format::txn_key(op.tid), frame)
                    .map_err(|_| ZoeError::CorruptTxn { tid: op.tid }),
                OpKind::Record => {
                    let key = format::record_key(op.oid, op.tid);
                    frames.verify(KeySpace::Records, &key, frame).map_err(|_| {
                        ZoeError::CorruptRecord {
                            oid: op.oid,
                            tid: op.tid,
                        }
                    })
                }
                OpKind::Blob => {
                    let key = format::record_key(op.oid, op.tid);
                    frames
                        .verify(KeySpace::Blobs, &key, frame)
                        .map_err(|_| ZoeError::CorruptBlob {
                            oid: op.oid,
                            tid: op.tid,
                        })
                }
                OpKind::Ephemeral | OpKind::Durable => {
                    let flavour = op.kind.flavour().expect("a namespace op");
                    let key = entry.key(op);
                    frames
                        .verify(flavour.space(), key, frame)
                        .map_err(|_| crate::kv::corrupt(flavour, key))
                }
                OpKind::RemoveEphemeral | OpKind::RemoveDurable | OpKind::Expiry => Ok(()),
                OpKind::Text => {
                    let key = entry.key(op);
                    frames
                        .verify(KeySpace::TextDeltas, key, frame)
                        .map_err(|_| crate::text::corrupt_key(key))
                }
                OpKind::Message => {
                    let key = entry.key(op);
                    frames
                        .verify(KeySpace::Outbox, key, frame)
                        .map_err(|_| crate::outbox::corrupt_message(key))
                }
                OpKind::Mark => {
                    let key = entry.key(op);
                    frames
                        .verify(KeySpace::PackMarks, key, frame)
                        .map_err(|_| crate::mark::corrupt_mark(key))
                }
                OpKind::Unmark => Ok(()),
            };
            checked?;
        }
    }
    Ok(())
}

/// Stage the frames and the ops of `picked` in `write`, as they are.
pub(super) fn write_commits(write: &mut dyn WriteTxn, picked: &[Picked]) -> Result<()> {
    for commit in picked {
        let entry: &LogEntry = &commit.entry;
        for op in &entry.ops[commit.ops.clone()] {
            let frame = entry.frame(op);
            match op.kind {
                OpKind::Txn => write.put_frame(Framed::Txn(op.tid, frame))?,
                OpKind::Record => write.put_frame(Framed::Record(op.oid, op.tid, frame))?,
                OpKind::Blob => write.put_frame(Framed::Blob(op.oid, op.tid, frame))?,
                OpKind::Ephemeral => {
                    write.put_frame(Framed::Kv(Flavour::Ephemeral, entry.key(op), frame))?;
                }
                OpKind::Durable => {
                    write.put_frame(Framed::Kv(Flavour::Durable, entry.key(op), frame))?;
                }
                OpKind::RemoveEphemeral => write.remove_kv(Flavour::Ephemeral, entry.key(op))?,
                OpKind::RemoveDurable => write.remove_kv(Flavour::Durable, entry.key(op))?,
                OpKind::Expiry => write.put_kv_expiry(entry.key(op))?,
                OpKind::Text => write.put_frame(Framed::Text(entry.key(op), frame))?,
                OpKind::Message => write.put_frame(Framed::Message(entry.key(op), frame))?,
                OpKind::Mark => write.put_frame(Framed::Mark(entry.key(op), frame))?,
                OpKind::Unmark => write.remove_mark(entry.key(op))?,
            }
        }
    }
    Ok(())
}
