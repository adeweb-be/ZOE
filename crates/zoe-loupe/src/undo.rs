//! The undo of a transaction in expert mode.
//!
//! `undo_preview` reads the transaction and tells, for each object that it
//! wrote, what the undo of the core does with it:
//!
//! - `Current`: the current record is byte for byte the record of the
//!   transaction. The undo writes the record before the transaction, or a
//!   deletion for an object that the transaction created.
//! - `Merge`: a later transaction changed the object. The undo goes
//!   through the merge tiers of the core, which can merge it or refuse it.
//! - `Fails`: the undo of the core refuses the object, for example the
//!   creation of an object that a later transaction changed.
//!
//! The rules are those of `Txn::undo` of the core. The preview reads only
//! the source, and on a server with its admin address the lock table, for
//! the locks of other clients on the objects of the preview. `undo` writes
//! through [`Editor::write_undo`], which checks at the vote that the
//! current serial of each object is still the serial of the preview. So
//! what the preview marks current is undone plainly, or the undo fails
//! with `Conflict` and writes nothing.
//!
//! The preview lists the records of the transaction only, not its text
//! deltas. The undo of the core also stages, for each text delta of the
//! transaction, the text of its key before the transaction, and the vote
//! checks these keys with `TextConflict`. So an undo can write text
//! changes that the preview does not list. The core refuses the undo with
//! `Undo` only for a clear delta, in the transaction or after it, and for
//! a text that a later transaction changed.
//!
//! Known limits: the preview reads a record before the transaction that a
//! pack removed as a creation. The core then refuses the undo, and Loupe
//! writes nothing. A blob that a later transaction wrote again is `Fails`,
//! also when its bytes did not change: the preview does not compare the
//! blob records.

use serde::Serialize;
use zoe_core::{Oid, Tid, ZoeError};

use crate::admin::Lock;
use crate::ids::{serialize_oid, serialize_tid};
use crate::model::note;
use crate::source::{Commit, Source};
use crate::write::{Editor, check_commit, is_blob, read_locks};
use crate::{Error, Result};

/// The reason of an undo of a transaction at or before the last pack, as
/// the core gives it.
const PACKED: &str = "the transaction is at or before the last pack";

/// The reason of an undo of a transaction that the source does not have,
/// as the core gives it.
const NO_TRANSACTION: &str = "the store has no such transaction";

/// The reason of an undo of the creation of an object that a later
/// transaction changed, as the core gives it.
const CREATION_CHANGED: &str =
    "Can't undo an add transaction followed by conflicting transactions.";

/// The reason of an undo that a later change stops, as the core gives it.
const CHANGED_LATER: &str = "Some data were modified by a later transaction";

/// What the undo does with one object of the transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum UndoKind {
    /// The record of the transaction is still current: a plain undo.
    Current,
    /// A later transaction changed the object: the merge tiers decide.
    Merge,
    /// The undo of the object fails, so the undo writes nothing.
    Fails,
}

/// One object of the transaction to undo.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UndoObject {
    /// The oid of the object.
    #[serde(serialize_with = "serialize_oid")]
    pub oid: Oid,
    /// The class of the record of the transaction, as `module.name`, or
    /// `None` for a deletion or a class pickle that names no class.
    pub class: Option<String>,
    /// The serial of the current record of the object, a deletion
    /// included. The undo checks it at the vote.
    #[serde(serialize_with = "serialize_tid")]
    pub serial: Tid,
    /// What the undo does with the object.
    pub kind: UndoKind,
    /// Why the undo of the object fails, for `Fails` only.
    pub reason: Option<String>,
}

/// The preview of the undo of one transaction.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct UndoPreview {
    /// The tid of the transaction to undo.
    #[serde(serialize_with = "serialize_tid")]
    pub tid: Tid,
    /// The user of the transaction, empty when the source does not have
    /// the transaction.
    pub user: String,
    /// The description of the transaction, empty when the source does not
    /// have the transaction.
    pub description: String,
    /// False for a transaction at or before the last pack: it has no undo.
    pub undoable: bool,
    /// The objects that the transaction wrote, in oid order. Empty when
    /// the transaction has no undo.
    pub objects: Vec<UndoObject>,
    /// The locks that the voted transactions of the server hold on the
    /// objects of the preview, with their holders, as the admin port lists
    /// them: in oid order. The undo writes each object, so it waits for
    /// them. `None` when the source cannot tell: a folder, a server without
    /// its admin address, a transaction without an undo, or a read of the
    /// lock table that failed (see `locks_error`).
    pub locks: Option<Vec<Lock>>,
    /// The error of the read of the lock table, when it failed or gave no
    /// reply within 5 seconds. The preview itself does not fail.
    pub locks_error: Option<String>,
}

impl UndoPreview {
    /// Fail with `Undo` when the preview has no undo, or when one of its
    /// objects fails. The window checks a preview with it before a folder
    /// opens for writes.
    pub fn check(&self) -> Result<()> {
        if !self.undoable {
            return Err(Error::Undo {
                oid: None,
                reason: PACKED.to_owned(),
            });
        }
        match self
            .objects
            .iter()
            .find(|object| object.kind == UndoKind::Fails)
        {
            Some(object) => Err(Error::Undo {
                oid: Some(object.oid),
                reason: object.reason.clone().unwrap_or_default(),
            }),
            None => Ok(()),
        }
    }

    /// Tell if the preview lists the object `oid`.
    pub(crate) fn holds(&self, oid: Oid) -> bool {
        self.objects.iter().any(|object| object.oid == oid)
    }
}

/// Return the description of the undo of the transaction `tid`:
/// `loupe:undo <tid>: <description>`, with the tid in ZODB form.
pub fn undo_description(tid: Tid, description: &str) -> String {
    format!("loupe:undo {}: {description}", tid.repr())
}

impl dyn Editor + '_ {
    /// Return the preview of the undo of the transaction `tid`. A
    /// transaction at or before the last pack gives a preview without
    /// objects and with `undoable` false. A transaction after it that the
    /// source does not have fails with `Undo`. On a server, the preview
    /// also gives the locks of other clients on its objects.
    pub fn undo_preview(&self, tid: Tid) -> Result<UndoPreview> {
        self.check_expert()?;
        let undoable = self.undoable(tid)?;
        let source: &dyn Source = self;
        let commit = source
            .commits(Some(tid), Some(tid))?
            .find(|commit| commit.as_ref().map_or(true, |commit| commit.tid == tid))
            .transpose()?;
        let (user, description) = commit.as_ref().map_or_else(Default::default, |commit| {
            (note(&commit.user), note(&commit.description))
        });
        let mut preview = UndoPreview {
            tid,
            user,
            description,
            undoable,
            objects: Vec::new(),
            locks: None,
            locks_error: None,
        };
        if !undoable {
            return Ok(preview);
        }
        let Some(commit) = commit else {
            return Err(Error::Undo {
                oid: None,
                reason: NO_TRANSACTION.to_owned(),
            });
        };
        preview.objects = objects(source, &commit)?;
        let oids: Vec<Oid> = preview.objects.iter().map(|object| object.oid).collect();
        (preview.locks, preview.locks_error) = read_locks(self, &oids);
        Ok(preview)
    }

    /// Undo the transaction of `preview` in one transaction of Loupe, and
    /// return its tid. The call fails with `NotExpert` while expert mode
    /// is off and with `EmptyDescription` for an empty `description`. A
    /// preview without an undo, or with an object that fails, fails with
    /// `Undo`. Each of these writes nothing. Then the write goes through
    /// [`Editor::write_undo`].
    pub fn undo(&self, preview: &UndoPreview, description: &str) -> Result<Tid> {
        check_commit(self.expert(), description)?;
        preview.check()?;
        self.write_undo(preview, description)
    }
}

/// A record of an object as the source reads it: a pickle, a deletion, or
/// no record.
enum Read {
    Pickle(Vec<u8>),
    Deletion,
    Nothing,
}

/// Return the object of each record of `commit`, with what the undo does
/// with it.
fn objects(source: &dyn Source, commit: &Commit) -> Result<Vec<UndoObject>> {
    commit
        .records
        .iter()
        .map(|record| {
            let undone = record.data.as_deref().unwrap_or_default();
            let (current, serial) = current(source, record.oid)?;
            let before = before(source, record.oid, commit.tid)?;
            let (kind, reason) = classify(undone, &current, serial == commit.tid, &before);
            Ok(UndoObject {
                oid: record.oid,
                class: zoe_pickle::decode_class_name(undone)
                    .ok()
                    .flatten()
                    .map(|(module, name)| format!("{module}.{name}")),
                serial,
                kind,
                reason: reason.map(str::to_owned),
            })
        })
        .collect()
}

/// Tell what the undo of the core does with an object, from the record of
/// the transaction (`undone`, empty for a deletion), the current record and
/// the record before the transaction. `own` tells that the current record
/// is the record of the transaction itself.
fn classify(
    undone: &[u8],
    current: &[u8],
    own: bool,
    before: &Read,
) -> (UndoKind, Option<&'static str>) {
    if current == undone {
        // The revisions of a blob have one pickle: only the record of the
        // transaction itself tells that the blob did not change.
        if !own && is_blob(current) {
            return (UndoKind::Fails, Some(CHANGED_LATER));
        }
        return (UndoKind::Current, None);
    }
    let before = match before {
        Read::Pickle(before) => before,
        Read::Deletion => return (UndoKind::Fails, Some(CHANGED_LATER)),
        Read::Nothing => return (UndoKind::Fails, Some(CREATION_CHANGED)),
    };
    if undone.is_empty() || current.is_empty() || is_blob(undone) || is_blob(before) {
        return (UndoKind::Fails, Some(CHANGED_LATER));
    }
    (UndoKind::Merge, None)
}

/// Return the current record of `oid`, empty for a deletion, and its
/// serial.
fn current(source: &dyn Source, oid: Oid) -> Result<(Vec<u8>, Tid)> {
    match source.load_before(oid, Tid::MAX) {
        Ok(Some((record, serial))) => Ok((record, serial)),
        // A deletion: the history gives its serial.
        Ok(None) | Err(Error::Store(ZoeError::NotFound { .. })) => {
            match source.revisions(oid, 1)?.first() {
                Some(revision) if revision.size == 0 => Ok((Vec::new(), revision.tid)),
                _ => Err(Error::Store(ZoeError::NotFound { oid })),
            }
        }
        Err(error) => Err(error),
    }
}

/// Return the record of `oid` before the transaction `tid`.
fn before(source: &dyn Source, oid: Oid, tid: Tid) -> Result<Read> {
    match source.load_before(oid, tid) {
        Ok(Some((record, _))) => Ok(Read::Pickle(record)),
        Ok(None) => Ok(Read::Nothing),
        Err(Error::Store(ZoeError::NotFound { .. })) => Ok(Read::Deletion),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BLOB: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03}q\x01.";

    #[test]
    fn the_kinds_follow_the_rules_of_the_core() {
        let old = Read::Pickle(b"old".to_vec());
        assert_eq!(classify(b"a", b"a", true, &old), (UndoKind::Current, None));
        assert_eq!(classify(b"a", b"a", false, &old), (UndoKind::Current, None));
        assert_eq!(classify(b"a", b"b", false, &old), (UndoKind::Merge, None));
        // An undo of a creation or of a deletion that nothing changed.
        assert_eq!(
            classify(b"a", b"a", true, &Read::Nothing),
            (UndoKind::Current, None)
        );
        assert_eq!(classify(b"", b"", true, &old), (UndoKind::Current, None));
        // A later change of a creation, a deletion before, a deletion of
        // the transaction and a current deletion.
        assert_eq!(
            classify(b"a", b"b", false, &Read::Nothing),
            (UndoKind::Fails, Some(CREATION_CHANGED))
        );
        assert_eq!(
            classify(b"a", b"b", false, &Read::Deletion),
            (UndoKind::Fails, Some(CHANGED_LATER))
        );
        assert_eq!(
            classify(b"", b"b", false, &old),
            (UndoKind::Fails, Some(CHANGED_LATER))
        );
        assert_eq!(
            classify(b"a", b"", false, &old),
            (UndoKind::Fails, Some(CHANGED_LATER))
        );
    }

    #[test]
    fn a_blob_is_current_only_in_its_own_record() {
        let old = Read::Pickle(BLOB.to_vec());
        assert_eq!(classify(BLOB, BLOB, true, &old), (UndoKind::Current, None));
        assert_eq!(
            classify(BLOB, BLOB, false, &old),
            (UndoKind::Fails, Some(CHANGED_LATER))
        );
        let plain = Read::Pickle(b"old".to_vec());
        assert_eq!(
            classify(BLOB, b"b", false, &plain),
            (UndoKind::Fails, Some(CHANGED_LATER))
        );
        assert_eq!(
            classify(b"a", b"b", false, &old),
            (UndoKind::Fails, Some(CHANGED_LATER))
        );
    }

    #[test]
    fn the_description_names_the_undone_tid() {
        assert_eq!(
            undo_description(Tid(0x0102), "put it back"),
            "loupe:undo 0x0102: put it back"
        );
    }
}
