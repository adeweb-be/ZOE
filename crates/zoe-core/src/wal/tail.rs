//! The commits that only the log of a closed store holds (ADR 0075, section
//! 5): the cut of an old leader reads them, folds a part of them and
//! removes the rest. No thread runs, and no other part of the log is open.

use std::collections::BTreeMap;

use crate::backend::WriteTxn;
use crate::error::Result;
use crate::format::Frames;
use crate::format::wal::{self, FileName, OpKind};
use crate::redb::RedbBackend;
use crate::types::{Oid, Tid};
use crate::vfs::Dir;

use super::replay::{self, Kind};
use super::table::{Counters, Table};
use super::{fold, new_table};

/// The commits of the log after the last tid of the tables.
pub(crate) struct Tail {
    table: Table,
    counters: Counters,
    /// The last tid of the store: of the log, or of the tables when the log
    /// holds no commit after them.
    last: Tid,
    /// The segments that hold these commits, the newest use first.
    segments: Vec<u64>,
}

impl Tail {
    /// Read the log of the store in `dir` after `folded`, the last tid of
    /// its tables. Change nothing. A damaged log fails as it fails an open.
    pub(crate) fn read(dir: &dyn Dir, folded: Tid, frames: &Frames) -> Result<Self> {
        let mut files = Vec::new();
        if dir.exists(wal::DIR)? {
            for name in dir.list_files(wal::DIR)? {
                if let Some(FileName::Segment(number)) = wal::parse_name(&name) {
                    files.push((number, dir.open_log(&wal::segment_name(number))?));
                }
            }
        }
        let replayed = replay::replay(files, folded, true)?;
        let mut used: Vec<(u64, u64)> = replayed
            .files
            .iter()
            .filter_map(|found| match found.kind {
                Kind::InUse {
                    epoch,
                    unfolded: true,
                    ..
                } => Some((epoch, found.number)),
                _ => None,
            })
            .collect();
        used.sort_unstable();
        let (table, counters) = new_table(replayed.entries, frames);
        Ok(Self {
            table,
            counters,
            last: replayed.last,
            segments: used.into_iter().rev().map(|(_, number)| number).collect(),
        })
    }

    /// Return the last tid of the store.
    pub(crate) fn last(&self) -> Tid {
        self.last
    }

    /// Tell if the log holds the commit `tid`.
    pub(crate) fn holds(&self, tid: Tid) -> bool {
        self.table.commit(tid, Tid::MAX).is_some()
    }

    /// Write the commits up to `tid` into `redb`, the tables of the store,
    /// slice by slice, each with a sync. The other commits stay.
    pub(crate) fn fold(&mut self, redb: &RedbBackend, tid: Tid, slice_bytes: u64) -> Result<()> {
        fold::all(&mut self.table, &self.counters, redb, tid, slice_bytes)
    }

    /// Return the oids of the blobs of each commit.
    pub(crate) fn blobs(&self) -> BTreeMap<Tid, Vec<Oid>> {
        let mut blobs: BTreeMap<Tid, Vec<Oid>> = BTreeMap::new();
        for (oid, tid) in self.table.first_blobs(usize::MAX, Tid::MAX) {
            blobs.entry(tid).or_default().push(oid);
        }
        blobs
    }

    /// Stage in `write` the removal of what the tables derived from the
    /// commits: the derivations of their records and the vectors of their
    /// text deltas. The tables can hold these before the fold.
    pub(crate) fn remove_derived(&self, write: &mut dyn WriteTxn) -> Result<()> {
        for commit in self.table.pick(Tid::MAX, u64::MAX) {
            for op in &commit.entry.ops[commit.ops.clone()] {
                match op.kind {
                    OpKind::Record => {
                        write.remove_derivations(op.oid, op.tid)?;
                    }
                    OpKind::Text => write.remove_vectors(commit.entry.key(op))?,
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// Remove the commits from the log of the store in `dir`: remove each
    /// segment that holds one, the newest first, each with a sync. So a
    /// crash leaves the commits as a prefix of them, a log that reads.
    ///
    /// The segments go away and never become spares: the entries of a
    /// spare are at or before the last tid of the tables.
    pub(crate) fn remove(&self, dir: &dyn Dir) -> Result<()> {
        for &number in &self.segments {
            dir.remove(&wal::segment_name(number))?;
            dir.sync_dir_at(wal::DIR)?;
        }
        Ok(())
    }
}
