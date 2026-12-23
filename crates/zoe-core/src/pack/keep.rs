//! The marks in a pack (ADR 0066, section 7): the read of the marks of the
//! records that a batch selects, the sweep of the kept revisions that no
//! mark names, and the removal of the marks of a pack with `pack_keep`
//! false.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};

use super::{Pack, Removal, StepKind, class_name};
use crate::backend::Windowed;
use crate::error::{Result, ZoeError};
use crate::format;
use crate::mark;
use crate::types::{Oid, Tid};

/// The number of rows of `pack_kept` that one read of the sweep asks for.
const KEPT_CHUNK: usize = 1024;

/// Where a scan of `pack_marks` or of `pack_kept` is.
#[derive(Clone, Debug, Default)]
enum Cursor<K> {
    /// No row read yet.
    #[default]
    Start,
    /// After the row with this key.
    After(K),
    /// At the end.
    Done,
}

/// The scans of a pack over `pack_marks` and `pack_kept`.
#[derive(Default)]
pub(super) struct Sweep {
    marks: Cursor<Vec<u8>>,
    kept: Cursor<[u8; 16]>,
}

impl Pack<'_> {
    /// Read the marks of the table that name the records of `removals`,
    /// when the pack obeys them and the store has marks.
    pub(super) fn read_marks(&self, removals: &mut [Removal]) -> Result<()> {
        let (Some(first), Some(last)) = (removals.first(), removals.last()) else {
            return Ok(());
        };
        let rows = self.rows();
        if !self.keeping.table || !rows.has_marks()? {
            return Ok(());
        }
        let keys = mark::mark_keys(rows, (first.oid, first.tid), (last.oid, last.tid))?;
        for removal in removals {
            removal.marks = mark::keys_of(&keys, removal.oid, removal.tid);
        }
        Ok(())
    }

    /// Select the next marks of the table to remove, at most `batch`, in
    /// key order. Only a pack with `pack_keep` false calls it.
    pub(super) fn plan_marks(&mut self, batch: usize) -> Result<Vec<Vec<u8>>> {
        let after = match &self.sweep.marks {
            Cursor::Start => None,
            Cursor::After(key) => Some(key.as_slice()),
            Cursor::Done => return Ok(Vec::new()),
        };
        let keys = mark::keys_after(self.rows(), after, batch)?;
        self.sweep.marks = match keys.last() {
            Some(last) if keys.len() == batch => Cursor::After(last.clone()),
            _ => Cursor::Done,
        };
        Ok(keys)
    }

    /// Remove the marks `keys` in one backend write under the commit
    /// sequencer. A mark that a finish during the pack set stays. Without
    /// a window, the write leaves the watermark to the batches of the
    /// records.
    pub(super) fn remove_marks(&mut self, keys: Vec<Vec<u8>>) -> Result<()> {
        let store = self.store;
        self.mark_written()?;
        let mut sequencer = store.lock_sequencer();
        if sequencer.is_none() {
            return Err(ZoeError::Halted);
        }
        // No finish runs from here to the commit below.
        self.mark_written()?;
        let removed: Vec<Vec<u8>> = keys
            .into_iter()
            .filter(|key| !self.keeping.noted_keep(key))
            .collect();
        store.packing.step(StepKind::Marks, removed.len());
        // With a window, the marks move into it, so this batch writes the
        // header of a new window and the watermark when they are due.
        let written = (|| {
            let mut write = store.backend.begin_write()?;
            for key in &removed {
                match self.window {
                    Some(pack) => write.window_move(Windowed::Mark(key), pack)?,
                    None => write.remove_mark(key)?,
                }
            }
            if self.window.is_some() {
                self.stage_due(&mut *write)?;
            }
            write.commit()
        })();
        if let Err(error) = written {
            // The outcome of the write is unknown, as for a batch of
            // records.
            *sequencer = None;
            return Err(error);
        }
        if self.window.is_some() {
            self.staged_due();
        }
        self.report.marks += removed.len() as u64;
        Ok(())
    }

    /// Select the next kept revisions to remove, at most `batch`, in key
    /// order: those that no mark names, of the table when the pack obeys
    /// it, or of a finish noted so far. A kept revision whose frames do not
    /// read stops the pack with `CorruptRecord` or `CorruptBlob`, also when
    /// a mark names it.
    pub(super) fn plan_kept(&mut self, batch: usize) -> Result<Vec<Removal>> {
        let rows = self.rows();
        let frames = rows.frames();
        let mut removals = Vec::new();
        loop {
            let after = match self.sweep.kept {
                Cursor::Start => None,
                Cursor::After(key) => Some(key),
                Cursor::Done => return Ok(removals),
            };
            let from = after.as_ref().map_or(Unbounded, Excluded);
            let chunk = rows.kept_rows(from, Unbounded, KEPT_CHUNK)?;
            let (Some(first), Some(last)) = (chunk.first(), chunk.last()) else {
                self.sweep.kept = Cursor::Done;
                return Ok(removals);
            };
            let span = (
                format::split_record_key(&first.0),
                format::split_record_key(&last.0),
            );
            let marks = if self.keeping.table && rows.has_marks()? {
                mark::mark_keys(rows, span.0, span.1)?
            } else {
                BTreeSet::new()
            };
            let full = chunk.len() == KEPT_CHUNK;
            let mut previous = after;
            for (key, bytes) in &chunk {
                self.look()?;
                let (oid, tid) = format::split_record_key(key);
                if previous.is_some_and(|previous| *key <= previous) {
                    return Err(ZoeError::CorruptRecord { oid, tid });
                }
                previous = Some(*key);
                self.sweep.kept = Cursor::After(*key);
                // A kept revision that does not read stops the pack, also
                // when a mark keeps it.
                let kept = mark::decode_kept(oid, tid, bytes, frames)?;
                let named = mark::keys_of(&marks, oid, tid);
                if !self.keeping.marked(oid, tid, &named) {
                    removals.push(Removal {
                        oid,
                        tid,
                        newest: false,
                        no_later: false,
                        size: kept.data.len() as u64,
                        class: class_name(&kept.data),
                        blob: kept.blob.map(|blob| blob.size),
                        marks: named,
                        kept: false,
                    });
                    if removals.len() == batch {
                        return Ok(removals);
                    }
                }
            }
            if !full {
                self.sweep.kept = Cursor::Done;
            }
        }
    }

    /// Return the kept revisions of `planned` that the pack removes: a
    /// finish can set a mark on one after the plan.
    pub(super) fn confirm_kept(&self, planned: Vec<Removal>) -> Vec<Removal> {
        planned
            .into_iter()
            .filter(|r| !self.keeping.marked(r.oid, r.tid, &r.marks))
            .collect()
    }

    /// Remove the kept revisions `removals` in one backend write under the
    /// commit sequencer, then their blob files, as `remove` removes
    /// records.
    pub(super) fn remove_kept(&mut self, removals: Vec<Removal>) -> Result<()> {
        let store = self.store;
        let blobs = store.blobs();
        // With a window, the kept revisions move into it, and their blob
        // files stay.
        let windowed = self.window.is_some();
        let mut by_tid: BTreeMap<Tid, Vec<Oid>> = BTreeMap::new();
        for removal in removals.iter().filter(|r| r.blob.is_some() && !windowed) {
            by_tid.entry(removal.tid).or_default().push(removal.oid);
        }
        let mut intents = Vec::new();
        for (tid, oids) in &by_tid {
            intents.push(blobs.intend_removal(*tid, oids)?);
        }
        self.mark_written()?;
        let removed = {
            let mut sequencer = store.lock_sequencer();
            if sequencer.is_none() {
                return Err(ZoeError::Halted);
            }
            // No finish runs from here to the commit below.
            self.mark_written()?;
            let removed = self.confirm_kept(removals);
            store.packing.step(StepKind::Kept, removed.len());
            let written = (|| {
                let mut write = store.backend.begin_write()?;
                for removal in &removed {
                    match self.window {
                        Some(pack) => {
                            write.window_move(Windowed::Kept(removal.oid, removal.tid), pack)?
                        }
                        None => write.remove_kept(removal.oid, removal.tid)?,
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
        self.account(&removed);
        let files: Vec<(Oid, Tid)> = removed
            .iter()
            .filter(|r| r.blob.is_some() && !windowed)
            .map(|r| (r.oid, r.tid))
            .collect();
        blobs.remove_files(&files)?;
        for intent in intents {
            blobs.finished(Some(intent));
        }
        Ok(())
    }
}
