//! Where Loupe reads: a store folder or a running server, and the calls of
//! the screens on either one.
//!
//! A [`Source`] gives the reads that the screens need: the last tid, a
//! record before a tid, the record of a serial, the revisions of an
//! object, the current records, the transactions and the size of a blob.
//! Each screen reads only through them. So the same object at the same tid gives the same answer from a
//! folder and from a server. `zoe mcp` also reads the records of the
//! transactions through [`Source::commits`].
//!
//! The calls of the screens are methods of `dyn Source`: a view as of a
//! tid, the history, the diff and the space.

use std::ops::ControlFlow;

use zoe_core::{CurrentRecord, Oid, RecordInfo, Tid};

use crate::diff::{self, Change};
use crate::folder::HISTORY_LIMIT;
use crate::model::Revision;
use crate::snapshot::Snapshot;
use crate::space::{self, Growth, PathReach, PathSpace, Progress, REACH_LIMIT, Space};
use crate::{Result, state};

/// The transactions of a source, each with the bytes that it wrote.
pub type Transactions<'a> = Box<dyn Iterator<Item = Result<Growth>> + 'a>;

/// The transactions of a source, each with its records.
pub type Commits<'a> = Box<dyn Iterator<Item = Result<Commit>> + 'a>;

/// A transaction of a source and the records that it wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    /// The tid of the transaction.
    pub tid: Tid,
    /// The user of the transaction, as the store holds it.
    pub user: Vec<u8>,
    /// The description of the transaction, as the store holds it.
    pub description: Vec<u8>,
    /// The records that the transaction wrote, in oid order. The data of
    /// a deletion is `None`.
    pub records: Vec<RecordInfo>,
}

/// Where Loupe reads: a store folder ([`Folder`](crate::Folder)) or a
/// running server ([`Server`](crate::Server)).
///
/// The reads of the screens go through these calls only.
pub trait Source: Send + Sync {
    /// Return the tid of the last transaction.
    fn last_transaction(&self) -> Result<Tid>;

    /// Return the newest record of `oid` before `before`, and its serial.
    /// This is `loadBefore` of ZODB.
    ///
    /// Return `None` when `oid` has records, but none before `before`.
    /// Fail with the store error `NotFound` when `oid` has no record, or
    /// when the newest record before `before` is a deletion.
    fn load_before(&self, oid: Oid, before: Tid) -> Result<Option<(Vec<u8>, Tid)>>;

    /// Return the record of `oid` that the transaction `serial` wrote. This
    /// is `loadSerial` of ZODB, and it also reads a kept revision (ADR
    /// 0069, section 6). Fail with the store error `NotFound` when `oid`
    /// has no such record.
    fn load_serial(&self, oid: Oid, serial: Tid) -> Result<Vec<u8>>;

    /// Return at most `size` revisions of `oid`, newest first: its records
    /// and its kept revisions. A deletion has size 0. Fail with the store
    /// error `NotFound` when `oid` has no record and no kept revision.
    fn revisions(&self, oid: Oid, size: usize) -> Result<Vec<Revision>>;

    /// Return the current record of the first oid at or after `next` that
    /// has one, and the oid after it. `None` starts at the first oid. This
    /// is `record_iternext` of ZODB. A deleted oid has no current record.
    /// Return `None` when no oid at or after `next` has a current record.
    fn record_iternext(&self, next: Option<Oid>) -> Result<Option<CurrentRecord>>;

    /// Return the transactions up to the tid `stop`, `stop` included, in
    /// tid order. Each one gives its tid and the bytes of the records that
    /// it wrote. A deletion adds 0.
    fn transactions(&self, stop: Tid) -> Result<Transactions<'_>>;

    /// Return the size of the blob file that `tid` wrote for `oid`, or
    /// `None` when that record has no blob. `record` is the record. A
    /// blob record without its file is `CorruptBlob`.
    fn blob_size(&self, oid: Oid, tid: Tid, record: &[u8]) -> Result<Option<u64>>;

    /// Return the transactions from `start` to `stop`, both included, in
    /// tid order, each with its user, its description and its records.
    /// `None` leaves that end open. This is `iterator` of ZODB.
    fn commits(&self, start: Option<Tid>, stop: Option<Tid>) -> Result<Commits<'_>>;
}

impl dyn Source + '_ {
    /// Return a view as of `tid`: each object as it was after the last
    /// transaction at or before `tid`.
    pub fn as_of(&self, tid: Tid) -> Snapshot<'_> {
        Snapshot::new(self, tid)
    }

    /// Return the view as of the last transaction.
    pub fn latest(&self) -> Result<Snapshot<'_>> {
        Ok(self.as_of(self.last_transaction()?))
    }

    /// Return the revisions of `oid`, newest first. Give at most
    /// [`HISTORY_LIMIT`] of them.
    ///
    /// The user and the description are text. Bytes that are not UTF-8
    /// become U+FFFD. A text longer than 4 KiB shows its start and ends
    /// with `…`. An oid without a record is an error.
    pub fn history(&self, oid: Oid) -> Result<Vec<Revision>> {
        self.revisions(oid, HISTORY_LIMIT)
    }

    /// Return the changes from the state of `oid` as of `before` to its
    /// state as of `after`.
    ///
    /// The diff compares the decoded trees, not the bytes. The module
    /// documentation of `diff` gives the rules and the limits.
    ///
    /// A deletion has no state. Against a deletion, the diff is one change
    /// of the whole state, `""`, without a value on the side of the
    /// deletion. Two deletions give no change. The call fails when the
    /// object has no record as of one of the tids, or when zoe-pickle
    /// refuses one of the two records.
    pub fn diff(&self, oid: Oid, before: Tid, after: Tid) -> Result<Vec<Change>> {
        let before = self.as_of(before).tree_or_deletion(oid)?;
        let after = self.as_of(after).tree_or_deletion(oid)?;
        let whole = |tree: &zoe_pickle::Tree| state::state(tree).0;
        Ok(match (before, after) {
            (Some(before), Some(after)) => diff::diff(&before, &after),
            (None, None) => Vec::new(),
            (before, after) => vec![Change {
                path: String::new(),
                before: before.as_ref().map(whole),
                after: after.as_ref().map(whole),
            }],
        })
    }

    /// Return the space of the source as of the last transaction: the
    /// number of current records and their bytes for each class, the
    /// current blob files, the `largest` largest current records and what
    /// each transaction wrote.
    ///
    /// The call reads every current record and every transaction. A record
    /// with a blob record and no blob file fails it with `CorruptBlob`.
    pub fn space(&self, largest: usize) -> Result<Space> {
        self.space_with(largest, |_| ControlFlow::Continue(()))
    }

    /// Return the space as [`space`](Self::space) does. Call `progress`
    /// after each record and each transaction that the call reads. When it
    /// gives `Break`, the call stops with `Stopped`.
    ///
    /// The call reads as of the last transaction at its start. A record
    /// that a later commit wrote counts as it was at that tid.
    pub fn space_with(
        &self,
        largest: usize,
        progress: impl FnMut(Progress) -> ControlFlow<()>,
    ) -> Result<Space> {
        space::space(self, largest, progress)
    }

    /// Return the size of the Plone path `path` as of the last
    /// transaction: the bytes of the current records of every object that
    /// the object at `path` reaches through its strong references, itself
    /// included, each object once.
    pub fn path_size(&self, path: &str) -> Result<u64> {
        space::path_size(self.latest()?, path)
    }

    /// Return the space of the Plone path `path` and of its items as of the
    /// last transaction. The module documentation of `space` gives the
    /// rules.
    ///
    /// Call `progress` after each object and each BTree node that the call
    /// reads. When it gives `Break`, the call stops with `Stopped`.
    pub fn path_space(
        &self,
        path: &str,
        progress: impl FnMut(Progress) -> ControlFlow<()>,
    ) -> Result<PathSpace> {
        space::path_space(self.latest()?, path, progress)
    }

    /// Return the objects that the Plone path `path` reaches as of the last
    /// transaction: the oids of the walk of [`path_size`](Self::path_size),
    /// at most [`REACH_LIMIT`].
    ///
    /// Call `progress` after each object that the call reads. When it gives
    /// `Break`, the call stops with `Stopped`.
    pub fn path_reach(
        &self,
        path: &str,
        progress: impl FnMut(Progress) -> ControlFlow<()>,
    ) -> Result<PathReach> {
        space::path_reach(self.latest()?, path, REACH_LIMIT, progress)
    }
}
