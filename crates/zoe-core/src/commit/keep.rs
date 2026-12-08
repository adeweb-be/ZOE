//! The marks of a transaction (ADR 0066, section 7): `keep` and `release`
//! stage them, the vote checks each keep, and the finish checks again each
//! keep of a revision at or before the pack watermark.

use std::ops::Deref;

use super::Txn;
use super::staging::Staging;
use crate::error::{Result, ZoeError};
use crate::store::Store;
use crate::types::{Oid, Tid};

impl<S: Deref<Target = Store>> Txn<S> {
    /// Stage a mark of `owner` on the revision of `oid` at `tid`, so that
    /// no pack removes it. `tid` `None` names the record that this commit
    /// writes for `oid`. A pack moves a marked revision that it would
    /// remove into `pack_kept`, where `load_serial` and `load_blob` still
    /// read it. The mark keeps the record and its blob, nothing that the
    /// record refers to.
    ///
    /// The mark takes no lock and never conflicts. The vote fails with
    /// `NotFound` when the revision is not there or is a deletion, and the
    /// finish fails with `NotFound` when a pack removed it after the vote.
    ///
    /// An owner of 0 or of more than 255 bytes is `InvalidMark`. A
    /// read-only store refuses the call with `ReadOnly`, and a fork with
    /// `Fork`. A call after the vote, or in a restore transaction, is
    /// `Protocol`. A refused call stages nothing.
    pub fn keep(&mut self, oid: Oid, tid: Option<Tid>, owner: &str) -> Result<()> {
        self.check_mark(owner)?;
        self.staged.put_mark(oid, tid, owner, true);
        Ok(())
    }

    /// Stage the release of the mark of `owner` on the revision of `oid` at
    /// `tid`. A release of a mark that is not there does nothing. The next
    /// pack removes a kept revision that no mark names. The release never
    /// fails at the vote or at the finish. It refuses the calls that `keep`
    /// refuses.
    pub fn release(&mut self, oid: Oid, tid: Tid, owner: &str) -> Result<()> {
        self.check_mark(owner)?;
        self.staged.put_mark(oid, Some(tid), owner, false);
        Ok(())
    }

    /// Refuse a keep or a release that this transaction cannot take.
    fn check_mark(&self, owner: &str) -> Result<()> {
        self.check_thread()?;
        self.store.writable()?;
        if self.store.fork_info().is_some() {
            return Err(ZoeError::Fork("a fork takes no mark".to_owned()));
        }
        if self.is_restore() {
            return Err(ZoeError::Protocol("a mark in a restore transaction"));
        }
        if self.locked() {
            return Err(ZoeError::Protocol("a mark after vote"));
        }
        crate::mark::check_owner(owner)
    }

    /// Check each keep after the resolution of the conflicts of the vote:
    /// the revision is in `records`, in the write-ahead log or in
    /// `pack_kept`, and is not a deletion. A keep without a tid names the
    /// record that the commit writes: the transaction stages a record of
    /// the oid that is not a deletion. Else the vote fails with `NotFound`.
    pub(super) fn check_keeps(&self) -> Result<()> {
        for (oid, tid) in self.staged.keeps() {
            let found = match tid {
                Some(tid) => self
                    .store
                    .backend
                    .load_serial(oid, tid)?
                    .is_some_and(|data| !data.is_empty()),
                None => self
                    .staged
                    .record(oid)
                    .is_some_and(|staged| staged.pickle_len() > 0),
            };
            if !found {
                return Err(ZoeError::NotFound { oid });
            }
        }
        Ok(())
    }
}

/// Check again each keep of `staged` whose revision is at or before the
/// pack watermark: the revision must still be in `records` or in
/// `pack_kept`. A pack between the vote and the finish can have removed
/// it. The caller holds the commit sequencer, so no pack batch commits
/// between the check and the write of the member.
pub(super) fn check_kept(store: &Store, staged: &Staging) -> Result<()> {
    let mut watermark = None;
    for (oid, tid) in staged.keeps() {
        let Some(tid) = tid else { continue };
        let watermark = match watermark {
            Some(watermark) => watermark,
            None => *watermark.insert(store.pack_watermark()?),
        };
        if tid <= watermark
            && store
                .backend
                .load_serial(oid, tid)?
                .is_none_or(|data| data.is_empty())
        {
            return Err(ZoeError::NotFound { oid });
        }
    }
    Ok(())
}
