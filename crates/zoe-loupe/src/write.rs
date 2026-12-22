//! The write path of Loupe: the edit of an object, its dry run and its
//! commit, in expert mode only.
//!
//! An [`Editor`] is a [`Source`] that also writes: a store folder that
//! [`Folder::into_writer`](crate::Folder::into_writer) opened for writes,
//! or a server connection to `zoe serve` that registered read-write. The
//! calls run in this order:
//!
//! 1. `update`, `revert`, `replace_blob` or `replace_blob_file` gives a
//!    [`Draft`]: the new record of one object, from the serial that the
//!    pane read.
//! 2. `dry_run` or `dry_run_file` gives the diff of the decoded states,
//!    the bytes that change, whether another transaction changed the
//!    object since the pane read it, the new references to objects without
//!    a current record, and the catalog of the object.
//! 3. `commit` or `commit_file` writes the draft in one transaction with
//!    the user `loupe:<user>`, the description of the operator and the
//!    extension `{"tool": "loupe", "version": VERSION}`.
//!
//! The undo of a transaction takes the same path: `undo_preview` gives an
//! [`UndoPreview`], and `undo` writes it in one transaction of Loupe, with
//! the description `loupe:undo <tid>: <description>`. The module `undo`
//! gives the preview.
//!
//! While the store holds the marker of the reindex queue of `zoe.plone`,
//! each commit, undo and commit of a plan also stages one key of the queue
//! for each object that it writes, and a second key for each object whose
//! security it changes, in its own transaction (the module `reindex`). The
//! dry run tells if the store holds the marker.
//!
//! The guards:
//!
//! - Expert mode is off at each open. Each call of the write path fails
//!   with `NotExpert` while it is off. A read-only server connection, and
//!   a classic ZEO server, cannot switch it on.
//! - Each [`Editor::write`] checks expert mode and the description itself,
//!   before it begins a transaction: an empty description fails with
//!   `EmptyDescription`.
//! - The commit stores the draft over the serial that the pane read. A
//!   change of the object since that serial fails the vote with
//!   `Conflict`, and the commit writes nothing. A vote that merges the
//!   record with a later change also fails with `Conflict`: the editor
//!   never commits a record that the operator did not see. The operator
//!   reads the new state and makes the edit again.
//! - A new blob file from a path is an [`Upload`]: its size and its hash
//!   are those that the dry run read. The commit reads the file again, a
//!   chunk at a time, and fails with `FileChanged` when the size or the
//!   hash differs, before the vote.
//! - The undo checks at the vote that the current serial of each object
//!   is the serial of the preview, so a change since the preview fails
//!   with `Conflict`. An undone object that the preview does not list
//!   fails with `Conflict` too. The undo merges only the objects that the
//!   preview marked as a merge. A refusal of the undo fails with `Undo`.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::Serialize;
use zoe_client::{Error as ClientError, Transaction};
use zoe_core::{Flavour, Oid, Store, Tid, Txn, ZoeError};

use crate::admin::Lock;
use crate::crud::{Plan, check_provisional};
use crate::diff::{self, Change};
use crate::edit::{self, Edit, Field};
use crate::ids::{serialize_oid, serialize_tid};
use crate::reindex::{self, REINDEX_MARKER, REINDEX_NAMESPACE, ReindexQueue};
use crate::snapshot::bounded_references;
use crate::source::Source;
use crate::undo::{UndoPreview, undo_description};
use crate::{Error, Folder, Result, Server, path};

/// The version of Loupe, in the extension of each commit.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The module and the name of the class of a blob record.
pub(crate) const BLOB_CLASS: (&str, &str) = ("ZODB.blob", "Blob");

/// The bytes of a new blob file that a read takes at a time.
const CHUNK: usize = 64 * 1024;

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
    /// The bytes of the new blob file, for the revert of a blob or a new
    /// blob file in memory.
    pub blob: Option<Vec<u8>>,
}

/// A new blob file that a commit reads from its path, with the size and
/// the BLAKE3 hash that the dry run read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Upload {
    /// The path of the file.
    pub path: PathBuf,
    /// The size of the file in bytes.
    pub size: u64,
    /// The BLAKE3 hash of the file, in hex.
    pub hash: String,
}

impl Upload {
    /// Read the file at `path` a chunk at a time, and return it with its
    /// size and its hash.
    pub fn read(path: &Path) -> Result<Upload> {
        let mut reader = Hashing::open(path)?;
        let mut chunk = vec![0; CHUNK];
        while reader
            .read(&mut chunk)
            .map_err(|source| file_error(path, source))?
            > 0
        {}
        Ok(Upload {
            path: path.to_owned(),
            size: reader.size,
            hash: reader.hasher.finalize().to_hex().to_string(),
        })
    }

    /// Read the file again, and fail with `FileChanged` when its size or
    /// its hash is not the one of this upload.
    pub fn check(&self) -> Result<()> {
        let read = Upload::read(&self.path)?;
        self.matches(read.size, &read.hash)
    }

    /// Fail with `FileChanged` unless `size` and `hash` are those of this
    /// upload.
    fn matches(&self, size: u64, hash: &str) -> Result<()> {
        if size == self.size && hash == self.hash {
            Ok(())
        } else {
            Err(Error::FileChanged {
                path: self.path.display().to_string(),
            })
        }
    }

    /// Copy the file into `sink` a chunk at a time, and check its size and
    /// its hash at the end. A failed write of the sink is `error`.
    fn copy_into(
        &self,
        sink: &mut dyn Write,
        error: impl Fn(std::io::Error) -> Error,
    ) -> Result<()> {
        let mut reader = Hashing::open(&self.path)?;
        let mut chunk = vec![0; CHUNK];
        loop {
            let n = reader
                .read(&mut chunk)
                .map_err(|source| file_error(&self.path, source))?;
            if n == 0 {
                break;
            }
            sink.write_all(&chunk[..n]).map_err(&error)?;
        }
        reader.check(self)
    }
}

/// The error of a new blob file that does not read.
fn file_error(path: &Path, source: std::io::Error) -> Error {
    Error::File {
        path: path.display().to_string(),
        source,
    }
}

/// A reader of a new blob file that counts and hashes the bytes that it
/// reads.
///
/// A read that the system interrupts runs again, so `Interrupted` never
/// fails a read. The reader keeps the error of a read that fails, with
/// the message of the system, and gives the caller a copy of it.
struct Hashing {
    file: Box<dyn Read + Send>,
    size: u64,
    hasher: blake3::Hasher,
    /// The error of the read that failed.
    failed: Option<std::io::Error>,
}

impl Hashing {
    fn open(path: &Path) -> Result<Hashing> {
        let file = File::open(path).map_err(|source| file_error(path, source))?;
        Ok(Hashing::new(Box::new(file)))
    }

    fn new(file: Box<dyn Read + Send>) -> Hashing {
        Hashing {
            file,
            size: 0,
            hasher: blake3::Hasher::new(),
            failed: None,
        }
    }

    /// Fail with `FileChanged` unless the bytes read so far are the file
    /// of `upload`.
    fn check(&self, upload: &Upload) -> Result<()> {
        upload.matches(self.size, self.hasher.finalize().to_hex().as_str())
    }
}

impl Read for Hashing {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            match self.file.read(buf) {
                Ok(n) => {
                    self.hasher.update(&buf[..n]);
                    self.size += n as u64;
                    return Ok(n);
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => {
                    let copy = std::io::Error::new(error.kind(), error.to_string());
                    self.failed = Some(error);
                    return Err(copy);
                }
            }
        }
    }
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
    /// The BLAKE3 hash of the new blob file in hex, for a blob. The commit
    /// of an [`Upload`] checks the file against it.
    pub hash: Option<String>,
    /// The objects that the new record refers to and the current record
    /// does not, and that have no current record, in oid order: deleted
    /// objects, and objects that a pack removed. Only strong references
    /// count. The commit writes the references as they are. Empty when
    /// `dangling_error` holds an error.
    #[serde(serialize_with = "serialize_oids")]
    pub dangling: Vec<Oid>,
    /// Why the dry run cannot tell the objects of `dangling`: zoe-pickle
    /// refuses the references of a record, or the read of an object
    /// failed. The dry run itself does not fail.
    pub dangling_error: Option<String>,
    /// The catalog that indexes the object, when the dry run has its path.
    pub catalog: Option<Catalogued>,
    /// The locks that the voted transactions of the server hold on the
    /// object, with their holders, as the admin port lists them. A commit
    /// waits for them. `None` when the source cannot tell: a folder, a
    /// server without its admin address, or a read of the lock table that
    /// failed (see `locks_error`).
    pub locks: Option<Vec<Lock>>,
    /// The error of the read of the lock table, when it failed or gave no
    /// reply within 5 seconds. The dry run itself does not fail.
    pub locks_error: Option<String>,
    /// The reindex queue of `zoe.plone`, when the store holds its marker.
    /// The commit then stages the key of the object in the queue, and
    /// Plone reindexes the object when the catalog of a site indexes it at
    /// its path. `None` when the store holds no marker, or when the read of
    /// the marker failed.
    pub reindex: Option<ReindexQueue>,
    /// The error of the read of the marker of the reindex queue, when it
    /// failed. The dry run itself does not fail, and the commit reads the
    /// marker again.
    pub reindex_error: Option<String>,
}

pub(crate) fn serialize_current<S: serde::Serializer>(
    tid: &Option<Tid>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match tid {
        Some(tid) => serialize_tid(tid, serializer),
        None => serializer.serialize_none(),
    }
}

/// The catalog of an object. The commit writes no catalog. Without the
/// reindex queue of `zoe.plone`, the operator reindexes the listed oids by
/// hand.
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

pub(crate) fn serialize_oids<S: serde::Serializer>(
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

    /// Return the locks that the voted transactions of other clients hold
    /// on the objects `oids`, or `None` when the source has no lock table.
    /// The call reads the lock table once for all of `oids`. A read of the
    /// lock table that fails gives the text of its error.
    fn locks_on(&self, oids: &[Oid]) -> std::result::Result<Option<Vec<Lock>>, String> {
        let _ = oids;
        Ok(None)
    }

    /// Switch expert mode on or off. A read-only server connection fails
    /// with `ReadOnly`, and a classic ZEO server with `ClassicServer`, and
    /// both stay off.
    fn set_expert(&self, on: bool) -> Result<()>;

    /// Return the reindex queue of `zoe.plone` of the store, or `None` when
    /// the store holds no marker of the queue. A server that did not accept
    /// the extension `kv` has no queue. The call reads only, so it needs no
    /// expert mode.
    fn reindex_queue(&self) -> Result<Option<ReindexQueue>>;

    /// Write `draft` in one transaction with the user, the description and
    /// the extension of Loupe, with the blob file of `upload` when it is
    /// given. The call fails with `NotExpert` while expert mode is off and
    /// with `EmptyDescription` for an empty description, before it begins
    /// a transaction. A stale serial, and a vote that merges the record,
    /// fail with `Conflict`. A file of `upload` that changed fails with
    /// `FileChanged`. A failed call writes nothing.
    fn write(&self, draft: &Draft, upload: Option<&Upload>, description: &str) -> Result<Tid>;

    /// Write the undo of the transaction of `preview` in one transaction
    /// with the user and the extension of Loupe, and the description
    /// `loupe:undo <tid>: <description>`. The call fails with `NotExpert`
    /// while expert mode is off and with `EmptyDescription` for an empty
    /// `description`, before it begins a transaction. The vote checks that
    /// the current serial of each object of the preview is the serial of
    /// the preview: a change since the preview fails with `Conflict`. An
    /// undone object that the preview does not list, and a vote that merges
    /// an object outside the undo, fail with `Conflict` too. A refusal of
    /// the undo fails with `Undo`. A failed call writes nothing.
    fn write_undo(&self, preview: &UndoPreview, description: &str) -> Result<Tid>;

    /// Write `plan` in one transaction with the user, the description and
    /// the extension of Loupe: a read-current mark for each object of
    /// `reads`, each record of `stores` over its serial, and the deletion
    /// of each object of `deletes`. The gates and the conflicts are those
    /// of `write`. A plan with provisional oids fails with `Edit` before
    /// the transaction begins. A failed call writes nothing.
    fn write_plan(&self, plan: &Plan, description: &str) -> Result<Tid>;

    /// Return `n` new oids. A source that cannot write fails with
    /// `ReadOnly`, and a source without expert mode with `NotExpert`.
    fn new_oids(&self, n: usize) -> Result<Vec<Oid>>;

    /// Tell if an undo can undo the transaction `tid`: a transaction after
    /// the last pack.
    fn undoable(&self, tid: Tid) -> Result<bool>;

    /// Return the bytes of the blob file that `tid` wrote for `oid`, or
    /// `None` when that record has no blob file.
    fn read_blob(&self, oid: Oid, tid: Tid) -> Result<Option<Vec<u8>>>;
}

/// Fail with `NotExpert` while expert mode is off, then with
/// `EmptyDescription` for an empty description.
pub(crate) fn check_commit(expert: bool, description: &str) -> Result<()> {
    if !expert {
        return Err(Error::NotExpert);
    }
    if description.trim().is_empty() {
        return Err(Error::EmptyDescription);
    }
    Ok(())
}

impl dyn Editor + '_ {
    /// Fail with `NotExpert` while expert mode is off.
    pub(crate) fn check_expert(&self) -> Result<()> {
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
    /// the current record of the target. A target without a current record
    /// is refused.
    pub fn update(&self, oid: Oid, serial: Tid, edits: &[Edit]) -> Result<Draft> {
        self.check_expert()?;
        let record = self.record(oid, serial)?;
        let last = self.last_transaction()?;
        let class_of = |target: Oid| -> std::result::Result<Option<(String, String)>, String> {
            match current_record(self, target, last) {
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
    /// The draft holds the bytes of that blob file in memory.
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
        let mut draft = self.replace_blob_file(oid, serial)?;
        draft.blob = Some(bytes.to_vec());
        Ok(draft)
    }

    /// Return the draft that gives the blob `oid` a new file from a path,
    /// over the serial `serial`. The record stays as it is, and the draft
    /// holds no bytes: `dry_run_file` and `commit_file` take the file as an
    /// [`Upload`]. An object that is not a blob is refused.
    pub fn replace_blob_file(&self, oid: Oid, serial: Tid) -> Result<Draft> {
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
            blob: None,
        })
    }

    /// Return what the commit of `draft` would change. With the path of
    /// the object, also return the catalog that indexes it.
    pub fn dry_run(&self, draft: &Draft, path: Option<&str>) -> Result<DryRun> {
        let blob = draft.blob.as_ref().map(|blob| {
            let hash = blake3::hash(blob).to_hex().to_string();
            (blob.len() as u64, hash)
        });
        self.review(draft, blob, path)
    }

    /// Return what the commit of `draft` with the blob file of `upload`
    /// would change, as `dry_run` does.
    pub fn dry_run_file(
        &self,
        draft: &Draft,
        upload: &Upload,
        path: Option<&str>,
    ) -> Result<DryRun> {
        self.review(draft, Some((upload.size, upload.hash.clone())), path)
    }

    /// Return the dry run of `draft` with the size and the hash of its new
    /// blob file.
    fn review(
        &self,
        draft: &Draft,
        blob: Option<(u64, String)>,
        path: Option<&str>,
    ) -> Result<DryRun> {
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
        let current = current_record(self, draft.oid, view.tid())?;
        let record = current.as_ref().map(|(record, _)| &record[..]);
        let (dangling, dangling_error) = match self.dangling(&draft.record, record, view.tid()) {
            Ok(oids) => (oids, None),
            Err(error) => (Vec::new(), Some(error)),
        };
        let current = current.map(|(_, serial)| serial);
        let catalog = match path {
            Some(path) => path::catalog(&view, path)?.map(|found| Catalogued {
                catalog: found.tool,
                indexes: found.indexes,
                reindex: vec![draft.oid],
            }),
            None => None,
        };
        let (blob, hash) = blob.unzip();
        let (locks, locks_error) = read_locks(self, &[draft.oid]);
        let (reindex, reindex_error) = read_queue(self);
        Ok(DryRun {
            oid: draft.oid,
            serial: draft.serial,
            current,
            changed: current != Some(draft.serial),
            changes,
            bytes: changed_bytes(&old, &draft.record),
            size: draft.record.len() as u64,
            blob,
            hash,
            dangling,
            dangling_error,
            catalog,
            locks,
            locks_error,
            reindex,
            reindex_error,
        })
    }

    /// Return the oids that the record `new` refers to and the record
    /// `current` does not, and that have no current record at the last tid
    /// `last`, in oid order. Return the reason as text when zoe-pickle
    /// refuses the references of one of the records, or when the read of an
    /// object fails.
    fn dangling(
        &self,
        new: &[u8],
        current: Option<&[u8]>,
        last: Tid,
    ) -> std::result::Result<Vec<Oid>, String> {
        let known = match current {
            Some(record) => references(record)?,
            None => BTreeSet::new(),
        };
        let mut dangling = Vec::new();
        for &oid in references(new)?.difference(&known) {
            match current_record(self, oid, last) {
                Ok(Some(_)) => {}
                Ok(None) => dangling.push(oid),
                Err(error) => return Err(error.to_string()),
            }
        }
        Ok(dangling)
    }

    /// Commit `draft` in one transaction with the description
    /// `description`, and return its tid. An empty description fails with
    /// `EmptyDescription` before the transaction begins. A change of the
    /// object since the pane read it fails with `Conflict`, and the call
    /// writes nothing.
    pub fn commit(&self, draft: &Draft, description: &str) -> Result<Tid> {
        check_commit(self.expert(), description)?;
        self.write(draft, None, description)
    }

    /// Commit `draft` with the blob file of `upload`, as `commit` does. The
    /// commit reads the file a chunk at a time, and fails with
    /// `FileChanged` when its size or its hash is not the one of `upload`.
    pub fn commit_file(&self, draft: &Draft, upload: &Upload, description: &str) -> Result<Tid> {
        check_commit(self.expert(), description)?;
        self.write(draft, Some(upload), description)
    }
}

/// Return the current record of `oid` and its serial at the last tid
/// `last`, or `None` when `oid` has no record or its record is a deletion.
///
/// A kept revision is not a current record. `load_before` never gives one,
/// but a view gives one for an object that a pack removed. So a view does
/// not tell if an object has a current record.
pub(crate) fn current_record(
    source: &dyn Source,
    oid: Oid,
    last: Tid,
) -> Result<Option<(Vec<u8>, Tid)>> {
    match source.load_before(oid, Tid(last.0.saturating_add(1))) {
        Err(Error::Store(ZoeError::NotFound { .. })) => Ok(None),
        found => found,
    }
}

/// Tell if a record is the record of a blob.
pub(crate) fn is_blob(record: &[u8]) -> bool {
    zoe_pickle::decode_class_name(record)
        .ok()
        .flatten()
        .is_some_and(|(module, name)| (module.as_str(), name.as_str()) == BLOB_CLASS)
}

/// Return the oids of the strong references of `record`, or the refusal of
/// zoe-pickle as text.
fn references(record: &[u8]) -> std::result::Result<BTreeSet<Oid>, String> {
    Ok(bounded_references(record)?.into_iter().collect())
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

    fn reindex_queue(&self) -> Result<Option<ReindexQueue>> {
        let marker = self
            .store()
            .kv_get(Flavour::Durable, REINDEX_NAMESPACE, REINDEX_MARKER)?;
        Ok(marker.map(|value| ReindexQueue::from_marker(&value)))
    }

    fn write(&self, draft: &Draft, upload: Option<&Upload>, description: &str) -> Result<Tid> {
        check_commit(self.expert(), description)?;
        let queue = store_queue(self, [(draft.oid, draft.serial, &draft.record[..])])?;
        let mut txn = self.begin(description)?;
        let store = self.store();
        match (&draft.blob, upload) {
            (None, None) => txn.store(draft.oid, draft.serial, &draft.record)?,
            (Some(blob), None) => {
                let mut file = store.new_blob_file()?;
                file.write_all(blob).map_err(ZoeError::Io)?;
                txn.store_blob(draft.oid, draft.serial, &draft.record, file)?;
            }
            (None, Some(upload)) => {
                let mut file = store.new_blob_file()?;
                upload.copy_into(&mut file, |error| ZoeError::Io(error).into())?;
                txn.store_blob(draft.oid, draft.serial, &draft.record, file)?;
            }
            (Some(_), Some(_)) => return Err(both_blobs()),
        }
        stage_keys(&mut txn, &queue, [draft.oid])?;
        end(txn)
    }

    fn write_undo(&self, preview: &UndoPreview, description: &str) -> Result<Tid> {
        check_commit(self.expert(), description)?;
        let queue = undo_queue(self, preview)?;
        let mut txn = self.begin(&undo_description(preview.tid, description))?;
        // The vote checks each serial that the preview read, so the undo
        // reads the state that the preview showed, or fails.
        for object in &preview.objects {
            txn.check_current_serial(object.oid, object.serial)?;
        }
        let undone = txn.undo(preview.tid).map_err(failure)?;
        // An oid outside the preview has no read-current mark, so the
        // tiers could merge it unseen. The server path aborts the same
        // way at its vote.
        if let Some(&oid) = undone.oids.iter().find(|&&oid| !preview.holds(oid)) {
            txn.abort();
            return Err(Error::Conflict { oid, serials: None });
        }
        if let Some(conflict) = undone.conflicts.first() {
            return Err(Error::Undo {
                oid: Some(conflict.oid),
                reason: NO_TIER.to_owned(),
            });
        }
        stage_keys(&mut txn, &queue, undone.oids.iter().copied())?;
        end(txn)
    }

    fn write_plan(&self, plan: &Plan, description: &str) -> Result<Tid> {
        check_commit(self.expert(), description)?;
        check_provisional(plan)?;
        // `plan` never deletes the root. A plan that a caller builds by
        // hand gets the same refusal here.
        if plan.deletes.iter().any(|&(oid, _)| oid == Oid(0)) {
            return Err(Error::Edit {
                at: String::new(),
                reason: "oid 0x00 is the root of the database: Loupe does not delete it".into(),
            });
        }
        let queue = store_queue(self, plan.records())?;
        let mut txn = self.begin(description)?;
        // The vote checks each serial of the plan, so the commit writes
        // this plan, or nothing. The caller compares the plan with the one
        // that the operator saw.
        for &(oid, serial) in &plan.reads {
            txn.check_current_serial(oid, serial)?;
        }
        for stored in &plan.stores {
            txn.store(stored.oid, stored.serial, &stored.record)?;
        }
        for &(oid, serial) in &plan.deletes {
            txn.delete(oid, serial)?;
        }
        stage_keys(&mut txn, &queue, plan.written())?;
        end(txn)
    }

    fn new_oids(&self, n: usize) -> Result<Vec<Oid>> {
        if !self.is_writer() {
            return Err(Error::ReadOnly);
        }
        if !self.expert() {
            return Err(Error::NotExpert);
        }
        (0..n)
            .map(|_| self.store().new_oid().map_err(Error::from))
            .collect()
    }

    fn undoable(&self, tid: Tid) -> Result<bool> {
        Ok(tid > self.store().pack_watermark()?)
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

/// The reason of an undo of an object whose merge no tier gives. Loupe
/// runs no Python, so it has no other resolution.
const NO_TIER: &str = "no merge tier gives an answer for the object";

impl Folder {
    /// Begin a transaction of Loupe with the description `description`.
    /// A folder that [`Folder::into_writer`] did not open fails with
    /// `ReadOnly`.
    fn begin(&self, description: &str) -> Result<Txn<&Store>> {
        if !self.is_writer() {
            return Err(Error::ReadOnly);
        }
        Ok(self.store().tpc_begin(
            commit_user().as_bytes(),
            description.as_bytes(),
            &extension_pickle(),
        )?)
    }
}

/// Return the locks of other clients on the objects `oids` and the error
/// of the read of the lock table, so a dry run does not fail for the lock
/// table.
pub(crate) fn read_locks(editor: &dyn Editor, oids: &[Oid]) -> (Option<Vec<Lock>>, Option<String>) {
    match editor.locks_on(oids) {
        Ok(locks) => (locks, None),
        Err(error) => (None, Some(error)),
    }
}

/// Return the reindex queue of `editor` and the error of the read of its
/// marker, so a dry run does not fail for the marker.
pub(crate) fn read_queue(editor: &dyn Editor) -> (Option<ReindexQueue>, Option<String>) {
    match editor.reindex_queue() {
        Ok(queue) => (queue, None),
        Err(error) => (None, Some(error.to_string())),
    }
}

/// What a commit stages in the reindex queue: `None` when the store holds
/// no marker of the queue, else the oids whose security the commit changes.
/// The commit stages the key of each object that it writes, and the
/// security key of each of these oids.
type Queue = Option<BTreeSet<Oid>>;

/// Return the queue of a commit that stores each record of `stores` over
/// its serial. An object without a record at its serial is new, and gets no
/// security key. Call it before the transaction begins.
///
/// A folder holds the store lock, so the marker does not change before the
/// commit. On a server, another client can change it. The commit then stages
/// a key without the marker, or no key with it.
fn store_queue<'r>(
    editor: &dyn Editor,
    stores: impl IntoIterator<Item = (Oid, Tid, &'r [u8])>,
) -> Result<Queue> {
    if editor.reindex_queue()?.is_none() {
        return Ok(None);
    }
    let mut security = BTreeSet::new();
    for (oid, serial, record) in stores {
        let before = current_record(editor, oid, serial)?;
        if before.is_some_and(|(before, _)| reindex::changes_security(&before, record)) {
            security.insert(oid);
        }
    }
    Ok(Some(security))
}

/// Return the queue of the undo of `preview`, as `store_queue` does. The
/// undo puts back what its transaction changed, also when it merges the
/// object with a later change. So the records of the transaction and those
/// before it tell what changes. An object that the undo creates or deletes
/// gets no security key.
fn undo_queue(editor: &dyn Editor, preview: &UndoPreview) -> Result<Queue> {
    if editor.reindex_queue()?.is_none() {
        return Ok(None);
    }
    let mut security = BTreeSet::new();
    for object in &preview.objects {
        let undone = current_record(editor, object.oid, preview.tid)?;
        let before = current_record(editor, object.oid, Tid(preview.tid.0.saturating_sub(1)))?;
        if let (Some((undone, _)), Some((before, _))) = (undone, before)
            && reindex::changes_security(&undone, &before)
        {
            security.insert(object.oid);
        }
    }
    Ok(Some(security))
}

/// Return the keys that a commit with the queue `queue` stages for the
/// objects `oids`.
fn queue_keys(queue: &Queue, oids: impl IntoIterator<Item = Oid>) -> Vec<Vec<u8>> {
    let Some(security) = queue else {
        return Vec::new();
    };
    let mut keys = Vec::new();
    for oid in oids {
        keys.push(reindex::key(oid).to_vec());
        if security.contains(&oid) {
            keys.push(reindex::security_key(oid).to_vec());
        }
    }
    keys
}

/// Stage the keys of `queue` for the objects `oids` in `txn`. The keys then
/// commit or abort with the transaction.
fn stage_keys(
    txn: &mut Txn<&Store>,
    queue: &Queue,
    oids: impl IntoIterator<Item = Oid>,
) -> Result<()> {
    let value = reindex::value();
    for key in queue_keys(queue, oids) {
        txn.kv_set(Flavour::Durable, REINDEX_NAMESPACE, &key, &value, None)?;
    }
    Ok(())
}

/// Stage the keys of `queue` for the objects `oids` in the transaction
/// `txn` of a server.
async fn stage_server_keys(
    txn: &mut Transaction,
    queue: &Queue,
    oids: &[Oid],
) -> std::result::Result<(), ClientError> {
    let value = reindex::value();
    for key in queue_keys(queue, oids.iter().copied()) {
        txn.kv_set(Flavour::Durable, REINDEX_NAMESPACE, &key, &value, None)
            .await?;
    }
    Ok(())
}

/// Vote and finish `txn`, and return its tid. A stale serial fails with
/// `Conflict`. A vote that merges a record aborts the transaction and
/// fails with `Conflict` too, because the operator did not see the merged
/// record.
pub(crate) fn end(mut txn: Txn<&Store>) -> Result<Tid> {
    match txn.vote() {
        Ok(()) => {}
        Err(ZoeError::Conflict { oid } | ZoeError::ReadConflict { oid }) => {
            return Err(Error::Conflict {
                oid,
                serials: txn.conflict_serials(),
            });
        }
        Err(error) => return Err(failure(error)),
    }
    if let Some(&oid) = txn.natively_resolved().first() {
        txn.abort();
        return Err(Error::Conflict { oid, serials: None });
    }
    txn.finish().map_err(failure)
}

/// Return the error of Loupe for the error `error` of the store. A refused
/// undo is `Undo`.
fn failure(error: ZoeError) -> Error {
    match error {
        ZoeError::Undo { oid, reason } => Error::Undo {
            oid,
            reason: reason.to_owned(),
        },
        other => Error::Store(other),
    }
}

/// The refusal of a draft that holds the bytes of a blob file and also
/// gets an upload.
fn both_blobs() -> Error {
    Error::Edit {
        at: String::new(),
        reason: "a commit takes the bytes of a blob file or an upload, not both".into(),
    }
}

impl Editor for Server {
    fn expert(&self) -> bool {
        self.expert.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn locks_on(&self, oids: &[Oid]) -> std::result::Result<Option<Vec<Lock>>, String> {
        Server::locks_on(self, oids)
    }

    fn set_expert(&self, on: bool) -> Result<()> {
        if on && self.read_only() {
            return Err(Error::ReadOnly);
        }
        if on && !self.is_zoe() {
            return Err(Error::ClassicServer {
                address: self.address().to_owned(),
            });
        }
        self.expert.store(on, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    fn reindex_queue(&self) -> Result<Option<ReindexQueue>> {
        Server::reindex_queue(self)
    }

    fn write(&self, draft: &Draft, upload: Option<&Upload>, description: &str) -> Result<Tid> {
        self.check_write(description)?;
        if draft.blob.is_some() && upload.is_some() {
            return Err(both_blobs());
        }
        let queue = store_queue(self, [(draft.oid, draft.serial, &draft.record[..])])?;
        let user = commit_user().into_bytes();
        let description = description.as_bytes().to_vec();
        let draft = draft.clone();
        let mut reader = match upload {
            Some(upload) => Some((Hashing::open(&upload.path)?, upload.clone())),
            None => None,
        };
        self.commit_with(move |client| async move {
            let mut txn = client.begin(&user, &description, &extension_map()).await?;
            let (oid, serial, record) = (draft.oid, draft.serial, &draft.record);
            match (&draft.blob, &mut reader) {
                (Some(blob), _) => txn.store_blob(oid, serial, record, blob).await?,
                (None, Some((reader, upload))) => {
                    let stored = txn.store_blob_from(oid, serial, record, reader).await;
                    if let Some(source) = reader.failed.take() {
                        return Ok(Err(file_error(&upload.path, source)));
                    }
                    stored?;
                    if let Err(changed) = reader.check(upload) {
                        txn.abort().await?;
                        return Ok(Err(changed));
                    }
                }
                (None, None) => txn.store(oid, serial, record).await?,
            }
            stage_server_keys(&mut txn, &queue, &[oid]).await?;
            let resolved = txn.vote_resolved().await?;
            if let Some(&oid) = resolved.first() {
                txn.abort().await?;
                return Ok(Err(Error::Conflict { oid, serials: None }));
            }
            txn.finish().await.map(Ok)
        })
    }

    fn write_undo(&self, preview: &UndoPreview, description: &str) -> Result<Tid> {
        self.check_write(description)?;
        let queue = undo_queue(self, preview)?;
        let user = commit_user().into_bytes();
        let description = undo_description(preview.tid, description).into_bytes();
        let id = zoe_core::undo_id(preview.tid);
        let reads: Vec<(Oid, Tid)> = preview
            .objects
            .iter()
            .map(|object| (object.oid, object.serial))
            .collect();
        // The undo writes the objects of the preview only: another oid
        // fails the vote below.
        let undone: Vec<Oid> = reads.iter().map(|&(oid, _)| oid).collect();
        self.commit_with(move |client| async move {
            let mut txn = client.begin(&user, &description, &extension_map()).await?;
            // The vote checks each serial that the preview read, so the
            // undo reads the state that the preview showed, or fails.
            for &(oid, serial) in &reads {
                txn.check_current_serial(oid, serial).await?;
            }
            txn.undo(&id).await?;
            stage_server_keys(&mut txn, &queue, &undone).await?;
            // The vote lists the oids of the undo as resolved. Another oid
            // is a merge of the vote.
            let resolved = txn.vote_resolved().await?;
            let merged = resolved
                .into_iter()
                .find(|oid| !reads.iter().any(|(read, _)| read == oid));
            if let Some(oid) = merged {
                txn.abort().await?;
                return Ok(Err(Error::Conflict { oid, serials: None }));
            }
            txn.finish().await.map(Ok)
        })
    }

    fn write_plan(&self, plan: &Plan, description: &str) -> Result<Tid> {
        self.check_write(description)?;
        check_provisional(plan)?;
        // A delete needs the reverse-reference index, and a server has
        // none. So a server writes no plan with a deletion, whatever index
        // made the plan.
        if !plan.deletes.is_empty() {
            return Err(Error::Edit {
                at: String::new(),
                reason: "a server has no reverse-reference index: Loupe deletes no object on a server, it unlinks only".into(),
            });
        }
        let queue = store_queue(self, plan.records())?;
        let user = commit_user().into_bytes();
        let description = description.as_bytes().to_vec();
        let written: Vec<Oid> = plan.written().collect();
        let plan = plan.clone();
        self.commit_with(move |client| async move {
            let mut txn = client.begin(&user, &description, &extension_map()).await?;
            // The vote checks each serial of the plan, so the commit writes
            // this plan, or nothing. The caller compares the plan with the
            // one that the operator saw.
            for &(oid, serial) in &plan.reads {
                txn.check_current_serial(oid, serial).await?;
            }
            for stored in &plan.stores {
                txn.store(stored.oid, stored.serial, &stored.record).await?;
            }
            stage_server_keys(&mut txn, &queue, &written).await?;
            let resolved = txn.vote_resolved().await?;
            if let Some(&oid) = resolved.first() {
                txn.abort().await?;
                return Ok(Err(Error::Conflict { oid, serials: None }));
            }
            txn.finish().await.map(Ok)
        })
    }

    fn new_oids(&self, n: usize) -> Result<Vec<Oid>> {
        if self.read_only() {
            return Err(Error::ReadOnly);
        }
        if !self.expert() {
            return Err(Error::NotExpert);
        }
        self.allocate_oids(n)
    }

    fn undoable(&self, tid: Tid) -> Result<bool> {
        self.in_undo_log(tid)
    }

    fn read_blob(&self, oid: Oid, tid: Tid) -> Result<Option<Vec<u8>>> {
        self.blob(oid, tid)
    }
}

impl Server {
    /// Fail with `ReadOnly` on a read-only connection, then as
    /// `check_commit` does. A read-only connection sends nothing, whatever
    /// the other checks.
    fn check_write(&self, description: &str) -> Result<()> {
        if self.read_only() {
            return Err(Error::ReadOnly);
        }
        check_commit(self.expert(), description)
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

    #[test]
    fn an_upload_reads_its_size_and_hash_and_finds_a_change() {
        let dir = crate::fresh_dir("upload");
        let path = dir.join("file");
        // More than one chunk.
        let bytes: Vec<u8> = (0..CHUNK * 2 + 7).map(|i| i as u8).collect();
        std::fs::write(&path, &bytes).unwrap();
        let upload = Upload::read(&path).unwrap();
        assert_eq!(upload.size, bytes.len() as u64);
        assert_eq!(upload.hash, blake3::hash(&bytes).to_hex().to_string());
        upload.check().unwrap();
        let mut copy = Vec::new();
        upload
            .copy_into(&mut copy, |error| ZoeError::Io(error).into())
            .unwrap();
        assert_eq!(copy, bytes);

        // One byte changes: the size stays, the hash does not.
        let mut changed = bytes.clone();
        changed[CHUNK] ^= 1;
        std::fs::write(&path, &changed).unwrap();
        assert!(matches!(upload.check(), Err(Error::FileChanged { .. })));
        let refused = upload.copy_into(&mut Vec::new(), |error| ZoeError::Io(error).into());
        assert!(matches!(refused, Err(Error::FileChanged { .. })));

        std::fs::remove_file(&path).unwrap();
        assert!(matches!(upload.check(), Err(Error::File { .. })));
    }

    /// A file that gives its reads from a list, in order.
    struct Script(std::collections::VecDeque<std::io::Result<Vec<u8>>>);

    impl Read for Script {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            match self.0.pop_front() {
                Some(Ok(bytes)) => {
                    buf[..bytes.len()].copy_from_slice(&bytes);
                    Ok(bytes.len())
                }
                Some(Err(error)) => Err(error),
                None => Ok(0),
            }
        }
    }

    #[test]
    fn an_interrupted_read_runs_again_and_a_failed_read_keeps_its_message() {
        use std::io::ErrorKind;

        let interrupted = || std::io::Error::from(ErrorKind::Interrupted);
        let script = Script(
            [
                Err(interrupted()),
                Ok(b"abc".to_vec()),
                Err(interrupted()),
                Err(interrupted()),
                Ok(b"de".to_vec()),
            ]
            .into(),
        );
        let mut reader = Hashing::new(Box::new(script));
        let mut chunk = [0; 8];
        // Each read gives bytes: the interruptions do not reach the caller.
        assert_eq!(reader.read(&mut chunk).unwrap(), 3);
        assert_eq!(reader.read(&mut chunk).unwrap(), 2);
        assert_eq!(reader.read(&mut chunk).unwrap(), 0);
        assert_eq!(reader.size, 5);
        assert!(reader.failed.is_none());
        let upload = Upload {
            path: PathBuf::from("file"),
            size: 5,
            hash: blake3::hash(b"abcde").to_hex().to_string(),
        };
        reader.check(&upload).unwrap();

        let failed = std::io::Error::other("the disk is gone");
        let script = Script([Ok(b"ab".to_vec()), Err(failed)].into());
        let mut reader = Hashing::new(Box::new(script));
        assert_eq!(reader.read(&mut chunk).unwrap(), 2);
        let copy = reader.read(&mut chunk).unwrap_err();
        assert_eq!(copy.kind(), ErrorKind::Other);
        assert_eq!(copy.to_string(), "the disk is gone");
        let source = reader.failed.take().unwrap();
        assert_eq!(source.to_string(), "the disk is gone");
        let error = file_error(Path::new("file"), source);
        assert_eq!(
            error.to_string(),
            "file: the file does not read: the disk is gone"
        );
    }
}
