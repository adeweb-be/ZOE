//! The segment files of the log (ADR 0056, sections 1, 2 and 6): the
//! preparation of spares, the new uses, the appends, the growth, the
//! retirement, the removal and the headers of the close.
//!
//! One mutex holds the state of the segments. The leader takes it under the
//! commit sequencer, and the fold without it. Nobody takes another lock
//! under it, and nobody writes or syncs a file while holding it.
//!
//! The leader writes an entry only within the length of its segment, so
//! its writes never meet a growth of the fold, which writes beyond that
//! length. A growth is marked in the state while it runs: a leader that
//! needs a growth of the same segment waits for it.

use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use redb::StorageBackend;

use crate::clock::{Clock, Waiter};
use crate::error::{Result, ZoeError};
use crate::format::wal::{
    self, Entry, SEGMENT_HEADER_LEN, SegmentHeader, SegmentState, encode_segment_header,
};
use crate::types::Tid;
use crate::vfs::Dir;

/// The length of a new segment, and the headroom beyond the last entry
/// after a growth of the fold.
pub(super) const HEADROOM: u64 = 8 << 20;

/// The length of a new segment of a fork. Most forks take few commits, and a
/// new fork takes about 2 MB of disk (ADR 0063).
pub(super) const FORK_SEGMENT: u64 = 1 << 20;

/// The headroom below which the fold grows the current segment, at most. The
/// first growth of a short segment comes later. A commit
/// that syncs during a growth waits for its zeros, so growths are rare. An
/// entry that does not fit grows the file itself, and that costs a large
/// entry little.
const LOW_HEADROOM: u64 = 2 << 20;

/// The most spares that stay.
const SPARES: usize = 2;

/// One segment file.
#[derive(Debug)]
pub(super) struct Seg {
    pub(super) number: u64,
    file: Box<dyn StorageBackend>,
    /// The length of the file. It changes under the mutex of the segments,
    /// after the growth is made.
    len: AtomicU64,
}

impl Seg {
    pub(super) fn new(number: u64, file: Box<dyn StorageBackend>, len: u64) -> Self {
        Self {
            number,
            file,
            len: AtomicU64::new(len),
        }
    }

    fn len(&self) -> u64 {
        self.len.load(Ordering::Acquire)
    }

    /// Read `out.len()` bytes of the file at `offset`.
    pub(super) fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        Ok(self.file.read(offset, out)?)
    }

    fn name(&self) -> String {
        wal::segment_name(self.number)
    }
}

/// A segment ready for a new use, with the header that its file holds.
struct Ready {
    seg: Arc<Seg>,
    header: SegmentHeader,
}

/// The segment of the current use.
struct Current {
    seg: Arc<Seg>,
    epoch: u64,
    /// The end of its last entry.
    end: u64,
    /// The last tid of its entries.
    last: Tid,
}

/// A segment of an earlier use whose entries the tables may not hold yet.
struct Used {
    seg: Arc<Seg>,
    epoch: u64,
    /// The last tid of its entries.
    last: Tid,
    /// Its header failed at the open: the file is never used again.
    damaged: bool,
}

/// A use of a segment whose entries the tables may not hold yet, as the
/// scrub reads it.
pub(super) struct Use {
    pub(super) seg: Arc<Seg>,
    pub(super) epoch: u64,
    /// The last tid of its entries.
    pub(super) last: Tid,
    /// The end of its last entry, for the current use. The entries of an
    /// earlier use end at its last tid.
    pub(super) end: Option<u64>,
}

/// The state of the segments.
struct State {
    /// The number of the next new file.
    next_number: u64,
    /// The greatest epoch that the store saw since its open.
    max_epoch: u64,
    current: Option<Current>,
    spares: VecDeque<Ready>,
    /// The segments of earlier uses, in epoch order.
    used: VecDeque<Used>,
    /// The files to remove.
    doomed: Vec<Arc<Seg>>,
    /// The numbers of the segments whose growth runs.
    growing: Vec<u64>,
    /// The leaders that wait for the end of a growth.
    grow_waiters: Vec<Arc<dyn Waiter>>,
}

impl State {
    /// Return a new epoch: one more than each epoch that the store saw.
    fn next_epoch(&mut self) -> Result<u64> {
        let epoch = self.max_epoch.checked_add(1).ok_or_else(|| {
            ZoeError::Io(io::Error::other(
                "no epoch is left for a new use of a segment",
            ))
        })?;
        self.max_epoch = epoch;
        Ok(epoch)
    }

    /// Keep `ready` as a spare. When more than two spares wait, remove the
    /// file of the lowest epoch.
    ///
    /// So a file with the greatest epoch stays in `wal/`, and the next open
    /// gives a greater one to each new use. A removal has no sync, so a
    /// power loss can bring the file back. The replay reads the uses in
    /// epoch order: with a greater epoch, the old file would come after a
    /// new use, and the open would fail.
    fn keep(&mut self, ready: Ready) {
        self.spares.push_back(ready);
        if self.spares.len() > SPARES {
            let epochs = self.spares.iter().map(|spare| spare.header.epoch);
            let lowest = epochs.enumerate().min_by_key(|&(_, epoch)| epoch);
            if let Some(spare) = lowest.and_then(|(at, _)| self.spares.remove(at)) {
                self.doomed.push(spare.seg);
            }
        }
    }
}

/// A segment that the open found, for `Segments::new`.
pub(super) enum Opened {
    /// A segment ready for a new use, with the header of its file.
    Ready(Seg, SegmentHeader),
    /// A segment with commits after the folded tid: its epoch, the last
    /// tid of its entries, and true when its header failed.
    Used(Seg, u64, Tid, bool),
    /// A file to remove.
    Doomed(Seg),
}

/// The mark "a log sync runs" (ADR 0056, sections 5 and 9): an even count
/// while no sync runs. The fold waits for the end of a sync that runs
/// before the commit of a slice.
pub(super) struct SyncMark {
    count: AtomicU64,
    /// The fold waits for the end of a sync.
    fold_waits: AtomicBool,
    /// The waiter of the fold thread.
    fold: Arc<dyn Waiter>,
}

impl SyncMark {
    pub(super) fn new(fold: Arc<dyn Waiter>) -> Self {
        Self {
            count: AtomicU64::new(0),
            fold_waits: AtomicBool::new(false),
            fold,
        }
    }

    /// Mark a sync that starts. The guard clears the mark on each path out,
    /// a panic included.
    fn begin(&self) -> Syncing<'_> {
        self.count.fetch_add(1, Ordering::SeqCst);
        Syncing(self)
    }

    /// Tell if a sync runs.
    pub(super) fn runs(&self) -> bool {
        !self.count.load(Ordering::SeqCst).is_multiple_of(2)
    }

    /// Wait for the end of the sync that runs, if one runs, on `waiter`,
    /// the waiter of the fold. Do not wait for the next one.
    pub(super) fn wait_end(&self, waiter: &dyn Waiter) {
        let at = self.count.load(Ordering::SeqCst);
        if at.is_multiple_of(2) {
            return;
        }
        self.fold_waits.store(true, Ordering::SeqCst);
        while self.count.load(Ordering::SeqCst) == at {
            waiter.wait(Duration::from_millis(10));
        }
        self.fold_waits.store(false, Ordering::SeqCst);
    }
}

/// A log sync that runs.
struct Syncing<'m>(&'m SyncMark);

impl Drop for Syncing<'_> {
    fn drop(&mut self) {
        self.0.count.fetch_add(1, Ordering::SeqCst);
        if self.0.fold_waits.load(Ordering::SeqCst) {
            self.0.fold.wake();
        }
    }
}

/// What an append asks of the fold.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Hints {
    /// The current segment passed half of its size and no spare is ready,
    /// or its headroom is low: the fold should prepare or grow.
    pub(super) housekeeping: bool,
}

/// The segments of the log.
pub(super) struct Segments {
    dir: Arc<dyn Dir>,
    segment_bytes: u64,
    /// The length of a new segment.
    first_len: u64,
    state: Mutex<State>,
}

impl Segments {
    /// Return the segments that the open found. `next_number` is one more
    /// than the greatest number of a file of `wal/`, and `max_epoch` the
    /// greatest epoch that the open read.
    pub(super) fn new(
        dir: Arc<dyn Dir>,
        segment_bytes: u64,
        first_len: u64,
        next_number: u64,
        max_epoch: u64,
        found: Vec<Opened>,
    ) -> Self {
        let mut state = State {
            next_number,
            max_epoch,
            current: None,
            spares: VecDeque::new(),
            used: VecDeque::new(),
            doomed: Vec::new(),
            growing: Vec::new(),
            grow_waiters: Vec::new(),
        };
        let mut used = Vec::new();
        for segment in found {
            match segment {
                Opened::Ready(seg, header) => state.keep(Ready {
                    seg: Arc::new(seg),
                    header,
                }),
                Opened::Used(seg, epoch, last, damaged) => used.push(Used {
                    seg: Arc::new(seg),
                    epoch,
                    last,
                    damaged,
                }),
                Opened::Doomed(seg) => state.doomed.push(Arc::new(seg)),
            }
        }
        used.sort_by_key(|used| (used.epoch, used.seg.number));
        state.used = used.into();
        Self {
            dir,
            segment_bytes,
            first_len,
            state: Mutex::new(state),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        crate::lock(&self.state)
    }

    /// Return the uses whose entries the tables may not hold yet, in epoch
    /// order: each earlier use, then the current use. The scrub reads them.
    pub(super) fn uses(&self) -> Vec<Use> {
        let state = self.lock();
        let used = state.used.iter().map(|used| Use {
            seg: Arc::clone(&used.seg),
            epoch: used.epoch,
            last: used.last,
            end: None,
        });
        let current = state.current.iter().map(|current| Use {
            seg: Arc::clone(&current.seg),
            epoch: current.epoch,
            last: current.last,
            end: Some(current.end),
        });
        used.chain(current).collect()
    }

    /// Tell if the segment `number` still holds the use `epoch`, as an
    /// earlier use or as the current use. A use that the fold retired is
    /// gone: a new use can write over its entries.
    pub(super) fn holds(&self, number: u64, epoch: u64) -> bool {
        let state = self.lock();
        let held = |seg: &Seg, use_epoch: u64| seg.number == number && use_epoch == epoch;
        state.used.iter().any(|used| held(&used.seg, used.epoch))
            || state
                .current
                .as_ref()
                .is_some_and(|current| held(&current.seg, current.epoch))
    }

    /// Tell if a spare is ready.
    pub(super) fn has_spare(&self) -> bool {
        !self.lock().spares.is_empty()
    }

    /// Tell if the fold should prepare a spare: none is ready, and the
    /// current segment passed half of its size.
    pub(super) fn wants_spare(&self) -> bool {
        let state = self.lock();
        state.spares.is_empty()
            && state
                .current
                .as_ref()
                .is_some_and(|current| current.end > self.segment_bytes / 2)
    }

    /// Prepare a new spare, under a new number and with a new epoch.
    ///
    /// The file of a preparation that fails is never used: its sync or the
    /// sync of its name can be the step that failed. It holds no entry, so
    /// it goes, with no sync of `wal/`. When its removal fails or a crash
    /// brings it back, the next open removes a `.new` file and reads a
    /// `.wal` file as the spare that its header says.
    pub(super) fn prepare_spare(&self) -> Result<()> {
        let (number, epoch) = {
            let mut state = self.lock();
            let number = state.next_number;
            state.next_number += 1;
            (number, state.next_epoch()?)
        };
        match self.create_spare(number, epoch) {
            Ok(ready) => {
                self.lock().keep(ready);
                Ok(())
            }
            Err(error) => {
                for name in [wal::new_name(number), wal::segment_name(number)] {
                    let _ = self.dir.remove(&name);
                }
                Err(error)
            }
        }
    }

    /// Create the spare `number` with `epoch`: create `wal/<n>.new`, write a
    /// spare header, grow it and sync it, rename it to `wal/<n>.wal` and
    /// sync `wal/`. So a `.wal` file always had a valid header on the disk.
    fn create_spare(&self, number: u64, epoch: u64) -> Result<Ready> {
        let (new, name) = (wal::new_name(number), wal::segment_name(number));
        let header = SegmentHeader {
            state: SegmentState::Spare,
            epoch,
        };
        let len = self.segment_bytes.clamp(SEGMENT_HEADER_LEN, self.first_len);
        {
            let file = self.dir.open_log(&new)?;
            file.write(0, &encode_segment_header(header))?;
            file.set_len(len)?;
            file.sync_data()?;
        }
        self.dir.rename(&new, &name)?;
        self.dir.sync_dir_at(wal::DIR)?;
        // A handle of the old name would write to the old name in a
        // simulated filesystem, so the file opens again.
        let file = self.dir.open_log(&name)?;
        let seg = Arc::new(Seg::new(number, file, len));
        Ok(Ready { seg, header })
    }

    /// Write `entry`, sealed with its epoch and `previous`, into the
    /// current segment or into a new use of a spare, then sync it. The
    /// leader calls this under the commit sequencer. `mark` covers the
    /// write and the sync. A leader that needs a growth that the fold runs
    /// waits on a waiter of `clock`.
    pub(super) fn append(
        &self,
        entry: &mut Entry,
        previous: Tid,
        mark: &SyncMark,
        clock: &dyn Clock,
    ) -> Result<Hints> {
        let len = (entry.bytes.len() as u64).next_multiple_of(wal::ALIGN);
        let mut waiter: Option<Arc<dyn Waiter>> = None;
        loop {
            let mut state = self.lock();
            let fits = state
                .current
                .as_ref()
                .is_some_and(|current| current.end + len <= self.segment_bytes);
            let (seg, offset, epoch, new_use) = if fits {
                let current = state.current.as_ref().expect("a current segment");
                (Arc::clone(&current.seg), current.end, current.epoch, false)
            } else {
                let Some(spare) = state.spares.pop_front() else {
                    drop(state);
                    // The fold prepares the spares. A fold that falls behind
                    // costs this preparation on the commit path.
                    self.prepare_spare()?;
                    continue;
                };
                let epoch = state.next_epoch()?;
                if let Some(old) = state.current.take() {
                    state.used.push_back(Used {
                        seg: old.seg,
                        epoch: old.epoch,
                        last: old.last,
                        damaged: false,
                    });
                }
                state.current = Some(Current {
                    seg: Arc::clone(&spare.seg),
                    epoch,
                    end: SEGMENT_HEADER_LEN,
                    last: previous,
                });
                (spare.seg, SEGMENT_HEADER_LEN, epoch, true)
            };
            let need = offset + len;
            let grow = seg.len() < need;
            if grow {
                if state.growing.contains(&seg.number) {
                    // The fold grows the current segment now. A new use takes
                    // a spare, which the fold never grows, so only an append
                    // to the current segment waits here.
                    let waiter = waiter.get_or_insert_with(|| clock.waiter());
                    state.grow_waiters.push(Arc::clone(waiter));
                    drop(state);
                    waiter.wait(Duration::from_millis(100));
                    continue;
                }
                state.growing.push(seg.number);
            }
            drop(state);
            let written = self.write(&seg, entry, previous, epoch, offset, new_use, grow, mark);
            let mut state = self.lock();
            if grow {
                state.growing.retain(|&number| number != seg.number);
                if written.is_ok() {
                    seg.len.fetch_max(need, Ordering::AcqRel);
                }
                for waiter in state.grow_waiters.drain(..) {
                    waiter.wake();
                }
            }
            written?;
            let no_spare = state.spares.is_empty();
            let current = state.current.as_mut().expect("the current segment");
            current.end = need;
            current.last = entry.last();
            let low = seg.len() < self.low(current.end);
            let spare = no_spare && current.end > self.segment_bytes / 2;
            return Ok(Hints {
                housekeeping: low || spare,
            });
        }
    }

    /// Seal `entry` with `epoch` and `previous` and write it at `offset` of
    /// `seg`, after the header of a new use when `new_use`. Grow the file
    /// first when `grow`. Then sync the file once.
    #[allow(clippy::too_many_arguments)]
    fn write(
        &self,
        seg: &Seg,
        entry: &mut Entry,
        previous: Tid,
        epoch: u64,
        offset: u64,
        new_use: bool,
        grow: bool,
        mark: &SyncMark,
    ) -> Result<()> {
        if grow {
            let need = offset + (entry.bytes.len() as u64).next_multiple_of(wal::ALIGN);
            seg.file.set_len(need)?;
        }
        entry.seal(epoch, previous);
        let _syncing = mark.begin();
        if new_use {
            let header = SegmentHeader {
                state: SegmentState::InUse,
                epoch,
            };
            seg.file.write(0, &encode_segment_header(header))?;
        }
        seg.file.write(offset, &entry.bytes)?;
        seg.file.sync_data()?;
        Ok(())
    }

    /// Return the length below which the fold grows a segment whose last
    /// entry ends at `end`.
    fn low(&self, end: u64) -> u64 {
        let used = end - SEGMENT_HEADER_LEN;
        let headroom = used.clamp(self.first_len / 4, LOW_HEADROOM);
        (end + headroom).min(self.segment_bytes)
    }

    /// Grow the current segment to `HEADROOM` beyond its last entry when its
    /// length is less than `low`, within the size of a segment. The fold
    /// calls this. Return true when it grew the file.
    pub(super) fn grow(&self) -> Result<bool> {
        let (seg, target) = {
            let mut state = self.lock();
            let Some(current) = &state.current else {
                return Ok(false);
            };
            if state.growing.contains(&current.seg.number) {
                return Ok(false);
            }
            let target = (current.end + HEADROOM).min(self.segment_bytes);
            let low = self.low(current.end);
            if current.seg.len() >= low {
                return Ok(false);
            }
            let seg = Arc::clone(&current.seg);
            state.growing.push(seg.number);
            (seg, target)
        };
        let grown = self.grow_file(seg.number, target);
        let mut state = self.lock();
        state.growing.retain(|&number| number != seg.number);
        if grown.is_ok() {
            seg.len.fetch_max(target, Ordering::AcqRel);
        }
        for waiter in state.grow_waiters.drain(..) {
            waiter.wake();
        }
        grown?;
        Ok(true)
    }

    /// Grow the file of the segment `number` to `len` and sync it, through
    /// an open of its own. Linux reports a write error once to each open of
    /// a file. So this sync takes no error from the sync of an entry that
    /// the leader appends at the same time.
    fn grow_file(&self, number: u64, len: u64) -> Result<()> {
        let file = self.dir.open_log(&wal::segment_name(number))?;
        file.set_len(len)?;
        file.sync_data()?;
        Ok(())
    }

    /// Retire each segment of an earlier use whose entries are all at or
    /// before `folded`: it becomes a spare, or its file goes when two
    /// spares wait or its header failed at the open. The fold calls this
    /// after the commits of a slice left the table.
    pub(super) fn retire(&self, folded: Tid) {
        let mut state = self.lock();
        while state.used.front().is_some_and(|used| used.last <= folded) {
            let used = state.used.pop_front().expect("a used segment");
            if used.damaged {
                state.doomed.push(used.seg);
            } else {
                let header = SegmentHeader {
                    state: SegmentState::InUse,
                    epoch: used.epoch,
                };
                state.keep(Ready {
                    seg: used.seg,
                    header,
                });
            }
        }
    }

    /// Tell if files wait for their removal.
    pub(super) fn has_doomed(&self) -> bool {
        !self.lock().doomed.is_empty()
    }

    /// Remove the files of the retired segments beyond the spares and of
    /// the segments whose header failed, with no sync of `wal/`: a removed
    /// file that a crash brings back holds folded entries only.
    pub(super) fn remove_doomed(&self) -> io::Result<()> {
        let doomed = std::mem::take(&mut self.lock().doomed);
        for seg in doomed {
            let name = seg.name();
            drop(seg);
            match self.dir.remove(&name) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Write the state "spare" into each header that says "in use", with
    /// its epoch, and sync each such file. Then keep two spares and remove
    /// the other files that hold no entry that counts. The close calls this
    /// after it folded the whole backlog.
    pub(super) fn close(&self, folded: Tid) -> io::Result<()> {
        self.retire(folded);
        let mut state = self.lock();
        if let Some(current) = state.current.take() {
            let header = SegmentHeader {
                state: SegmentState::InUse,
                epoch: current.epoch,
            };
            state.spares.push_front(Ready {
                seg: current.seg,
                header,
            });
        }
        let mut spares = std::mem::take(&mut state.spares);
        drop(state);
        for ready in &mut spares {
            if ready.header.state == SegmentState::InUse {
                let header = SegmentHeader {
                    state: SegmentState::Spare,
                    epoch: ready.header.epoch,
                };
                ready.seg.file.write(0, &encode_segment_header(header))?;
                ready.seg.file.sync_data()?;
                ready.header = header;
            }
        }
        let mut state = self.lock();
        while spares.len() > SPARES {
            let ready = spares.pop_back().expect("a spare");
            state.doomed.push(ready.seg);
        }
        state.spares = spares;
        drop(state);
        self.remove_doomed()
    }
}

#[cfg(test)]
mod tests {
    use redb::backends::InMemoryBackend;

    use super::*;

    #[test]
    fn the_spares_have_the_greatest_epochs_whatever_their_order() {
        for order in [[1, 2, 3, 4], [4, 3, 2, 1], [2, 4, 1, 3]] {
            let mut state = State {
                next_number: 5,
                max_epoch: 4,
                current: None,
                spares: VecDeque::new(),
                used: VecDeque::new(),
                doomed: Vec::new(),
                growing: Vec::new(),
                grow_waiters: Vec::new(),
            };
            for epoch in order {
                let file = Box::new(InMemoryBackend::new());
                state.keep(Ready {
                    seg: Arc::new(Seg::new(epoch, file, 0)),
                    header: SegmentHeader {
                        state: SegmentState::InUse,
                        epoch,
                    },
                });
            }
            let mut kept: Vec<u64> = state.spares.iter().map(|s| s.header.epoch).collect();
            kept.sort_unstable();
            assert_eq!(kept, [3, 4], "{order:?}");
            let mut removed: Vec<u64> = state.doomed.iter().map(|seg| seg.number).collect();
            removed.sort_unstable();
            assert_eq!(removed, [1, 2], "{order:?}");
        }
    }
}
