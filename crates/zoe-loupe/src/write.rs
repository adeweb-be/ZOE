//! The write path of Loupe: the edit of an object, its dry run and its
//! commit, in expert mode only.
//!
//! An [`Editor`] is a [`Source`] that also writes: a store folder that
//! [`Folder::into_writer`](crate::Folder::into_writer) opened for writes,
//! or a server connection that registered read-write. The calls run in
//! this order:
//!
//! 1. `update`, `revert` or `replace_blob` gives a [`Draft`]: the new
//!    record of one object, from the serial that the pane read.
//! 2. `dry_run` gives the diff of the decoded states, the bytes that
//!    change, whether another transaction changed the object since the
//!    pane read it, and the catalog of the object.
//! 3. `commit` writes the draft in one transaction with the user
//!    `loupe:<user>`, the description of the operator and the extension
//!    `{"tool": "loupe", "version": VERSION}`.
//!
//! The guards:
//!
//! - Expert mode is off at each open. Each call of the write path fails
//!   with `NotExpert` while it is off. A read-only server connection
//!   cannot switch it on.
//! - The commit refuses an empty description before it begins a
//!   transaction.
//! - The commit stores the draft over the serial that the pane read. A
//!   change of the object since that serial fails the vote with
//!   `Conflict`, and the commit writes nothing. A vote that merges the
//!   record with a later change also fails with `Conflict`: the editor
//!   never commits a record that the operator did not see. The operator
//!   reads the new state and makes the edit again.

use std::io::{Read, Write};

use serde::Serialize;
use zoe_core::{Oid, Tid, ZoeError};

use crate::diff::{self, Change};
use crate::edit::{self, Edit, Field};
use crate::ids::{serialize_oid, serialize_tid};
use crate::source::Source;
use crate::{Error, Folder, Result, Server, path};

/// The version of Loupe, in the extension of each commit.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The module and the name of the class of a blob record.
pub(crate) const BLOB_CLASS: (&str, &str) = ("ZODB.blob", "Blob");

/// Return the user of each commit of Loupe: `loupe:` and the user of the
/// operating system, from `USER` or `USERNAME`, or `unknown`.
pub fn commit_user() -> String {
    let user = ["USER", "USERNAME"]
        .iter()
        .find_map(|name| {
            std::env::var(name)
                .ok()
                .filter(|user| !user.trim().is_empty())
        })
        .unwrap_or_else(|| "unknown".to_owned());
    format!("loupe:{user}")
}

/// The new record of one object, before its commit.
#[derive(Clone, Debug, PartialEq)]
pub struct Draft {
    /// The oid of the object.
    pub oid: Oid,
    /// The serial that the pane read. The commit stores over it.
    pub serial: Tid,
    /// The new record.
    pub record: Vec<u8>,
    /// The new blob file, for a blob.
    pub blob: Option<Vec<u8>>,
}

/// What a commit of a draft would change.
///
/// In JSON, the oid and the tids are ZODB-form strings.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct DryRun {
    /// The oid of the object.
    #[serde(serialize_with = "serialize_oid")]
    pub oid: Oid,
    /// The serial that the pane read.
    #[serde(serialize_with = "serialize_tid")]
    pub serial: Tid,
    /// The serial of the current record, or `None` when the object has no
    /// current record.
    #[serde(serialize_with = "serialize_current")]
    pub current: Option<Tid>,
    /// Tell if another transaction changed the object since the pane read
    /// it. The commit then fails with `Conflict`.
    pub changed: bool,
    /// The diff of the decoded state that the pane read and the decoded
    /// state of the draft, as [`Source::diff`] gives it.
    pub changes: Vec<Change>,
    /// The number of record bytes that change: the bytes between the
    /// longest common start and the longest common end of the two
    /// records, on the longer side.
    pub bytes: u64,
    /// The size of the new record in bytes.
    pub size: u64,
    /// The size of the new blob file, for a blob.
    pub blob: Option<u64>,
    /// The catalog that indexes the object, when the dry run has its path.
    pub catalog: Option<Catalogued>,
}

fn serialize_current<S: serde::Serializer>(
    tid: &Option<Tid>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match tid {
        Some(tid) => serialize_tid(tid, serializer),
        None => serializer.serialize_none(),
    }
}

/// The catalog of an object. The commit does not reindex it: the operator
/// reindexes the listed oids by hand.
///
/// In JSON, the oids are ZODB-form strings.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Catalogued {
    /// The oid of the catalog tool.
    #[serde(serialize_with = "serialize_oid")]
    pub catalog: Oid,
    /// The names of the indexes of the catalog, in order.
    pub indexes: Vec<String>,
    /// The oids to reindex after the commit.
    #[serde(serialize_with = "serialize_oids")]
    pub reindex: Vec<Oid>,
}

fn serialize_oids<S: serde::Serializer>(
    oids: &[Oid],
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_seq(oids.iter().map(|oid| oid.repr()))
}

/// A source that writes: the calls that the write path needs from a
/// folder or a server. The methods of `dyn Editor` give the write path.
pub trait Editor: Source {
    /// Tell if expert mode is on.
    fn expert(&self) -> bool;

    /// Switch expert mode on or off. A read-only server connection fails
    /// with `ReadOnly` and stays off.
    fn set_expert(&self, on: bool) -> Result<()>;

    /// Write `draft` in one transaction with the user, the description and
    /// the extension of Loupe. The description is not empty. A stale
    /// serial, and a vote that merges the record, fail with `Conflict`,
    /// and the call writes nothing.
    fn write(&self, draft: &Draft, description: &str) -> Result<Tid>;

    /// Return the bytes of the blob file that `tid` wrote for `oid`, or
    /// `None` when that record has no blob file.
    fn read_blob(&self, oid: Oid, tid: Tid) -> Result<Option<Vec<u8>>>;
}

impl dyn Editor + '_ {
    /// Fail with `NotExpert` while expert mode is off.
    fn check_expert(&self) -> Result<()> {
        if self.expert() {
            Ok(())
        } else {
            Err(Error::NotExpert)
        }
    }

    /// Return the record that `serial` wrote for `oid`. A deletion is
    /// refused.
    fn record(&self, oid: Oid, serial: Tid) -> Result<Vec<u8>> {
        let record = self.load_serial(oid, serial)?;
        if record.is_empty() {
            return Err(Error::Edit {
                at: String::new(),
                reason: format!(
                    "the record of oid {} at tid {} is a deletion",
                    oid.repr(),
                    serial.repr()
                ),
            });
        }
        Ok(record)
    }

    /// Apply `edits` to the record that `serial` wrote for `oid`, and
    /// return the draft. A new reference reads the class of its target in
    /// the last transaction.
    pub fn update(&self, oid: Oid, serial: Tid, edits: &[Edit]) -> Result<Draft> {
        self.check_expert()?;
        let record = self.record(oid, serial)?;
        let source: &dyn Source = self;
        let view = source.latest()?;
        let class_of = |target: Oid| -> std::result::Result<Option<(String, String)>, String> {
            match view.record(target) {
                Ok(Some((record, _))) => Ok(zoe_pickle::decode_class_name(&record).ok().flatten()),
                Ok(None) => Err(format!("oid {}: no current record", target.repr())),
                Err(error) => Err(error.to_string()),
            }
        };
        let record = edit::apply(&record, edits, &class_of)?;
        Ok(Draft {
            oid,
            serial,
            record,
            blob: None,
        })
    }

    /// Return what the editor can do with the value at the pointer `at` of
    /// the state that `serial` wrote for `oid`: its kind, its typed value
    /// and a refusal. The call reads only, so it needs no expert mode.
    pub fn field(&self, oid: Oid, serial: Tid, at: &str) -> Result<Field> {
        edit::field(&self.record(oid, serial)?, at)
    }

    /// Return the draft that stores the record of the tid `to` of `oid` as
    /// a new record over the serial `from`, with its blob file for a blob.
    pub fn revert(&self, oid: Oid, from: Tid, to: Tid) -> Result<Draft> {
        self.check_expert()?;
        let record = self.record(oid, to)?;
        let blob = if is_blob(&record) {
            let blob = self.read_blob(oid, to)?.ok_or_else(|| Error::Edit {
                at: String::new(),
                reason: format!(
                    "the blob of oid {} at tid {} has no file",
                    oid.repr(),
                    to.repr()
                ),
            })?;
            Some(blob)
        } else {
            None
        };
        Ok(Draft {
            oid,
            serial: from,
            record,
            blob,
        })
    }

    /// Return the draft that gives the blob `oid` the new file `bytes`, over
    /// the serial `serial`. The record stays as it is. An object that is
    /// not a blob is refused.
    pub fn replace_blob(&self, oid: Oid, serial: Tid, bytes: &[u8]) -> Result<Draft> {
        self.check_expert()?;
        let record = self.record(oid, serial)?;
        if !is_blob(&record) {
            return Err(Error::Edit {
                at: String::new(),
                reason: format!("oid {} is not a blob", oid.repr()),
            });
        }
        Ok(Draft {
            oid,
            serial,
            record,
            blob: Some(bytes.to_vec()),
        })
    }

    /// Return what the commit of `draft` would change. With the path of
    /// the object, also return the catalog that indexes it.
    pub fn dry_run(&self, draft: &Draft, path: Option<&str>) -> Result<DryRun> {
        self.check_expert()?;
        let old = self.record(draft.oid, draft.serial)?;
        let refused = |source| Error::Refused {
            oid: draft.oid,
            source,
        };
        let changes = diff::diff(
            &zoe_pickle::decode_record(&old).map_err(refused)?,
            &zoe_pickle::decode_record(&draft.record).map_err(refused)?,
        );
        let source: &dyn Source = self;
        let view = source.latest()?;
        let current = view.record(draft.oid)?.map(|(_, serial)| serial);
        let catalog = match path {
            Some(path) => path::catalog(&view, path)?.map(|found| Catalogued {
                catalog: found.tool,
                indexes: found.indexes,
                reindex: vec![draft.oid],
            }),
            None => None,
        };
        Ok(DryRun {
            oid: draft.oid,
            serial: draft.serial,
            current,
            changed: current != Some(draft.serial),
            changes,
            bytes: changed_bytes(&old, &draft.record),
            size: draft.record.len() as u64,
            blob: draft.blob.as_ref().map(|blob| blob.len() as u64),
            catalog,
        })
    }

    /// Commit `draft` in one transaction with the description
    /// `description`, and return its tid. An empty description fails with
    /// `EmptyDescription` before the transaction begins. A change of the
    /// object since the pane read it fails with `Conflict`, and the call
    /// writes nothing.
    pub fn commit(&self, draft: &Draft, description: &str) -> Result<Tid> {
        self.check_expert()?;
        if description.trim().is_empty() {
            return Err(Error::EmptyDescription);
        }
        self.write(draft, description)
    }
}

/// Tell if a record is the record of a blob.
fn is_blob(record: &[u8]) -> bool {
    zoe_pickle::decode_class_name(record)
        .ok()
        .flatten()
        .is_some_and(|(module, name)| (module.as_str(), name.as_str()) == BLOB_CLASS)
}

/// Return the number of bytes between the longest common start and the
/// longest common end of `old` and `new`, on the longer side.
fn changed_bytes(old: &[u8], new: &[u8]) -> u64 {
    let start = old.iter().zip(new).take_while(|(a, b)| a == b).count();
    let room = old.len().min(new.len()) - start;
    let end = old
        .iter()
        .rev()
        .zip(new.iter().rev())
        .take(room)
        .take_while(|(a, b)| a == b)
        .count();
    (old.len().max(new.len()) - start - end) as u64
}

/// Return the pickle of the extension of a commit of Loupe: a dict of
/// `tool` and `version`, with protocol 3, as `zoe serve` writes the map
/// of a client.
fn extension_pickle() -> Vec<u8> {
    let mut pickle = b"\x80\x03}(".to_vec();
    for text in ["tool", "loupe", "version", VERSION] {
        pickle.push(b'X');
        pickle.extend((text.len() as u32).to_le_bytes());
        pickle.extend(text.as_bytes());
    }
    pickle.extend(b"u.");
    pickle
}

/// Return the msgpack map of the extension of a commit of Loupe, as a
/// client of a server sends it.
fn extension_map() -> Vec<u8> {
    let map = rmpv::Value::Map(vec![
        ("tool".into(), "loupe".into()),
        ("version".into(), VERSION.into()),
    ]);
    let mut bytes = Vec::new();
    rmpv::encode::write_value(&mut bytes, &map).expect("a write to a Vec does not fail");
    bytes
}

impl Editor for Folder {
    fn expert(&self) -> bool {
        self.expert.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn set_expert(&self, on: bool) -> Result<()> {
        self.expert.store(on, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    fn write(&self, draft: &Draft, description: &str) -> Result<Tid> {
        if !self.is_writer() {
            return Err(Error::ReadOnly);
        }
        let store = self.store();
        let mut txn = store.tpc_begin(
            commit_user().as_bytes(),
            description.as_bytes(),
            &extension_pickle(),
        )?;
        match &draft.blob {
            Some(blob) => {
                let mut file = store.new_blob_file()?;
                file.write_all(blob).map_err(ZoeError::Io)?;
                txn.store_blob(draft.oid, draft.serial, &draft.record, file)?;
            }
            None => txn.store(draft.oid, draft.serial, &draft.record)?,
        }
        match txn.vote() {
            Ok(()) => {}
            Err(ZoeError::Conflict { oid }) => {
                return Err(Error::Conflict {
                    oid,
                    serials: txn.conflict_serials(),
                });
            }
            Err(error) => return Err(error.into()),
        }
        if let Some(&oid) = txn.natively_resolved().first() {
            txn.abort();
            return Err(Error::Conflict { oid, serials: None });
        }
        Ok(txn.finish()?)
    }

    fn read_blob(&self, oid: Oid, tid: Tid) -> Result<Option<Vec<u8>>> {
        let mut reader = match self.store().open_blob(oid, tid) {
            Ok(reader) => reader,
            Err(ZoeError::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).map_err(ZoeError::Io)?;
        Ok(Some(bytes))
    }
}

impl Editor for Server {
    fn expert(&self) -> bool {
        self.expert.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn set_expert(&self, on: bool) -> Result<()> {
        if on && self.read_only() {
            return Err(Error::ReadOnly);
        }
        self.expert.store(on, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    fn write(&self, draft: &Draft, description: &str) -> Result<Tid> {
        if self.read_only() {
            return Err(Error::ReadOnly);
        }
        let user = commit_user().into_bytes();
        let description = description.as_bytes().to_vec();
        let draft = draft.clone();
        self.commit_with(move |client| async move {
            let mut txn = client.begin(&user, &description, &extension_map()).await?;
            match &draft.blob {
                Some(blob) => {
                    txn.store_blob(draft.oid, draft.serial, &draft.record, blob)
                        .await?
                }
                None => txn.store(draft.oid, draft.serial, &draft.record).await?,
            }
            let resolved = txn.vote_resolved().await?;
            if let Some(&oid) = resolved.first() {
                txn.abort().await?;
                return Ok(Err(oid));
            }
            txn.finish().await.map(Ok)
        })
    }

    fn read_blob(&self, oid: Oid, tid: Tid) -> Result<Option<Vec<u8>>> {
        self.blob(oid, tid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_changed_bytes_lie_between_the_common_start_and_end() {
        assert_eq!(changed_bytes(b"abcdef", b"abcdef"), 0);
        assert_eq!(changed_bytes(b"abcdef", b"abXdef"), 1);
        assert_eq!(changed_bytes(b"abcdef", b"abXYZdef"), 3);
        assert_eq!(changed_bytes(b"aaaa", b"aa"), 2);
        assert_eq!(changed_bytes(b"", b"abc"), 3);
    }

    #[test]
    fn the_extension_map_holds_the_tool_and_its_version() {
        let map = rmpv::decode::read_value(&mut &extension_map()[..]).unwrap();
        assert_eq!(
            map,
            rmpv::Value::Map(vec![
                ("tool".into(), "loupe".into()),
                ("version".into(), VERSION.into()),
            ])
        );
        assert!(commit_user().starts_with("loupe:"));
    }
}
