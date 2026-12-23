//! [`StreamBackup`]: write the next dump of a store that another process
//! holds, from the parts of its stream (ADR 0075, section 9).
//!
//! The caller reads the stream (`zoe_core::Stream`) and hands over its
//! parts. The dump and its chain are those of [`super::backup`], so a chain
//! can hold dumps of both.
//!
//! The dump holds the transactions of the stream up to the end of the
//! state, and that state. The state is as of one tid, the last tid of the
//! dump. A dump has no ephemeral namespace, no outbox, no consumer and no
//! derivation (ADR 0030), so the backup drops these rows.

use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use zoe_core::crypt::WrappingKey;
use zoe_core::{BlobRecord, Commit, Item, Oid, Rows, RowsOf, Tid, ZoeError};

use super::Backup;
use super::backup::{TEMP_SUFFIX, not_reverted, same_kind, start};
use super::chain::{DumpFile, dump_name};
use super::dump::{DumpWriter, Entries};
use super::scratch::Scratch;
use crate::Error;
use crate::fsutil::{io_error, outside_blob_dirs, sibling, sync_dir};

/// What the holder of a store says of it before its stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Source {
    /// The last tid of the store.
    pub last: Tid,
    /// The pack watermark of the store.
    pub watermark: Tid,
    /// True when the store is encrypted.
    pub encrypted: bool,
    /// True when the stream starts after the last tid of the dumps, and
    /// false when it starts at the first transaction of the store.
    pub follows: bool,
}

/// A backup whose dump comes from a stream.
///
/// The caller makes it with [`StreamBackup::open`], asks for the stream
/// after [`StreamBackup::after`], and calls [`StreamBackup::begin`]. Then it
/// hands over each part of the stream in its order, until
/// [`StreamBackup::rows`] returns true, and calls [`StreamBackup::finish`].
/// A drop before that leaves the backup directory as it was.
///
/// The transactions wait in a scratch file in the backup directory, because
/// a dump starts with its state. So the backup needs twice the bytes of its
/// dump there while it runs.
pub struct StreamBackup {
    dir: PathBuf,
    key: Option<WrappingKey>,
    /// The lock of `dir`.
    _lock: File,
    dumps: Vec<DumpFile>,
    report: Backup,
    /// The tid of the last transaction of the stream.
    position: Tid,
    scratch: Option<Scratches>,
    sequences: BTreeMap<String, u64>,
    blobs: Blobs,
    /// The watermark of the state, after its last rows.
    watermark: Option<Tid>,
}

/// The transactions of the dump, and its durable rows, marks and kept
/// revisions.
struct Scratches {
    transactions: Scratch,
    state: Scratch,
}

impl StreamBackup {
    /// Lock the backup directory `dir` and read its chain. Create `dir`
    /// when it is missing, and remove what a stopped backup left. The dump
    /// is sealed under `key` when there is one.
    ///
    /// A `dir` in a blob directory fails with `InBlobDir`: a dump there
    /// makes the next open of its store for writes fail. The call cannot
    /// tell the other directories of a store that another process holds.
    pub fn open(dir: &Path, key: Option<WrappingKey>) -> Result<Self, Error> {
        outside_blob_dirs(&dir.join(dump_name(Tid::ZERO, Tid::ZERO)))?;
        let (lock, dumps) = start(dir)?;
        let after = dumps.last().map_or(Tid::ZERO, |dump| dump.last);
        Ok(Self {
            dir: dir.to_owned(),
            key,
            _lock: lock,
            dumps,
            report: Backup::empty(after, after),
            position: after,
            scratch: None,
            sequences: BTreeMap::new(),
            blobs: Blobs::default(),
            watermark: None,
        })
    }

    /// Return the last tid of the dumps, or `Tid::ZERO` without a dump. The
    /// stream starts after it.
    pub fn after(&self) -> Tid {
        self.report.after
    }

    /// Check that the store of `source` continues the dumps, as `backup`
    /// does, with the same errors. An encrypted store without a key fails
    /// with `KeyRequired`, and a plain store with a key with `NotEncrypted`.
    /// Return the report when the store has nothing after the dumps: then
    /// the caller reads no stream.
    pub fn begin(&mut self, source: Source) -> Result<Option<Backup>, Error> {
        match (source.encrypted, &self.key) {
            (true, None) => return Err(ZoeError::KeyRequired.into()),
            (false, Some(_)) => return Err(ZoeError::NotEncrypted.into()),
            _ => {}
        }
        let after = self.after();
        let key = self.key.as_ref();
        if let (Some(full), Some(dump)) = (self.dumps.first(), self.dumps.last()) {
            same_kind(key, &self.dir, dump)?;
            if source.last != after && after != Tid::ZERO && !source.follows {
                return Err(match source.last > after && source.watermark > after {
                    true => Error::BackupPacked {
                        path: self.dir.clone(),
                        last: after,
                        watermark: source.watermark,
                    },
                    false => Error::BackupDiverged {
                        path: self.dir.clone(),
                        last: after,
                    },
                });
            }
            not_reverted(source.watermark, key, &self.dir, full)?;
            if source.last == after {
                return Ok(Some(self.report.clone()));
            }
        }
        self.scratch = Some(Scratches {
            transactions: Scratch::new(&self.dir, 0, key)?,
            state: Scratch::new(&self.dir, 1, key)?,
        });
        Ok(None)
    }

    /// Take the part `bytes` of the blob of `oid` at `tid`, after its first
    /// `offset` bytes.
    pub fn blob(&mut self, oid: Oid, tid: Tid, offset: u64, bytes: &[u8]) -> Result<(), Error> {
        self.blobs.part(oid, tid, offset, bytes)?;
        // The blob of a kept revision comes with the state. Its transaction
        // is not after the last one.
        let scratch = scratch(&mut self.scratch)?;
        match tid > self.position {
            true => scratch.transactions.blob_bytes(bytes),
            false => scratch.state.blob_bytes(bytes),
        }
    }

    /// Take the new end `end` of the sequence `name`.
    pub fn sequence(&mut self, name: String, end: u64) {
        let last = self.sequences.entry(name).or_default();
        *last = end.max(*last);
    }

    /// Take a whole transaction, after every part of its blobs.
    pub fn transaction(&mut self, commit: &Commit) -> Result<(), Error> {
        if commit.tid <= self.position {
            return Err(broken("a transaction is not after the one before it"));
        }
        self.position = commit.tid;
        let out = &mut scratch(&mut self.scratch)?.transactions;
        let report = &mut self.report;
        let records = commit.items.iter();
        let records = records.filter(|item| matches!(item, Item::Record { .. }));
        let row = [&commit.user[..], &commit.description, &commit.extension];
        out.transaction(commit.tid, row, records.count())?;
        // The records come before the deltas in the stream too.
        for item in &commit.items {
            match item {
                Item::Record { oid, data, blob } => {
                    let blob = blob.filter(|_| data.is_some());
                    out.record(*oid, data.as_deref(), blob)?;
                    if let Some(blob) = blob {
                        self.blobs.take(*oid, commit.tid, blob)?;
                        out.blob(blob.size)?;
                        report.blobs += 1;
                        report.blob_bytes += blob.size;
                    }
                    report.records += 1;
                }
                Item::Text(delta) => {
                    out.delta(delta)?;
                    report.deltas += 1;
                }
                // The state holds the rest as of its tid.
                _ => {}
            }
        }
        report.transactions += 1;
        self.blobs.none_left()
    }

    /// Take rows outside a transaction. Return true after the last rows of
    /// the state: the caller then calls `finish`.
    ///
    /// The vectors of a delta come after its transaction. Vectors that a
    /// put writes for a delta of an earlier transaction are in no dump, as
    /// for `backup`.
    pub fn rows(&mut self, rows: &Rows) -> Result<bool, Error> {
        let scratch = scratch(&mut self.scratch)?;
        let report = &mut self.report;
        for item in &rows.items {
            match item {
                Item::Durable(row) => {
                    scratch.state.durable(row)?;
                    report.durable_rows += 1;
                }
                Item::Mark(mark) => {
                    scratch.state.mark(mark)?;
                    report.marks += 1;
                }
                Item::Kept {
                    oid,
                    tid,
                    pack,
                    data,
                    blob,
                } => {
                    scratch.state.kept(*oid, *tid, *pack, data, *blob)?;
                    if let Some(blob) = *blob {
                        self.blobs.take(*oid, *tid, blob)?;
                        scratch.state.blob(blob.size)?;
                        report.blobs += 1;
                        report.blob_bytes += blob.size;
                    }
                    report.kept += 1;
                }
                Item::Vectors {
                    catalog,
                    index,
                    rid,
                    tid,
                    model,
                    payloads,
                } if *tid == self.position && report.transactions > 0 => {
                    let payloads = payloads.iter().map(Vec::as_slice);
                    let out = &mut scratch.transactions;
                    report.vectors += out.vectors(*catalog, index, *rid, model, payloads)?;
                }
                Item::Watermark(watermark) => self.watermark = Some(*watermark),
                _ => {}
            }
        }
        if rows.of != RowsOf::Watermark {
            return Ok(false);
        }
        if rows.tid < self.position || self.watermark.is_none() {
            return Err(broken("the state is not as of the last transaction"));
        }
        self.report.last = rows.tid;
        self.blobs.none_left()?;
        Ok(true)
    }

    /// Write the dump, and return what it holds.
    pub fn finish(mut self) -> Result<Backup, Error> {
        let (Some(watermark), Some(scratch)) = (self.watermark, self.scratch.take()) else {
            return Err(broken("the stream ended before the end of the state"));
        };
        let (after, last) = (self.report.after, self.report.last);
        if last == after && !self.dumps.is_empty() {
            return Ok(Backup::empty(after, last));
        }
        let path = self.dir.join(dump_name(after, last));
        let temp = sibling(&path, TEMP_SUFFIX)?;
        let written = self
            .write(&temp, watermark, scratch)
            .and_then(|()| fs::rename(&temp, &path).map_err(|source| io_error(&path, source)))
            .and_then(|()| sync_dir(&self.dir));
        if written.is_err() {
            let _ = fs::remove_file(&temp);
        }
        written?;
        self.report.dump = Some(path);
        Ok(self.report)
    }

    /// Write the dump into the new file `path`, and sync it.
    fn write(&mut self, path: &Path, watermark: Tid, scratch: Scratches) -> Result<(), Error> {
        let key = self.key.as_ref();
        let (after, last) = (self.report.after, self.report.last);
        let mut out = DumpWriter::create(path, key, after, last, watermark)?;
        for (name, end) in &self.sequences {
            out.sequence(name, *end)?;
            self.report.sequences += 1;
        }
        scratch.state.copy_into(&mut out, key)?;
        scratch.transactions.copy_into(&mut out, key)?;
        out.finish()
    }
}

/// Return the error of a stream that breaks its rules.
fn broken(reason: &str) -> Error {
    Error::Stream(reason.to_owned())
}

/// Return the scratches, which `begin` makes.
fn scratch(scratch: &mut Option<Scratches>) -> Result<&mut Scratches, Error> {
    let scratch = scratch.as_mut();
    scratch.ok_or_else(|| broken("a part before the check of the store"))
}

/// The blobs whose parts came and whose record did not.
#[derive(Default)]
struct Blobs {
    /// The blob whose parts still come.
    open: Option<Open>,
    whole: VecDeque<(Oid, Tid, BlobRecord)>,
}

/// A blob whose parts still come.
struct Open {
    oid: Oid,
    tid: Tid,
    size: u64,
    hasher: blake3::Hasher,
}

impl Blobs {
    fn part(&mut self, oid: Oid, tid: Tid, offset: u64, bytes: &[u8]) -> Result<(), Error> {
        if offset == 0 {
            self.close();
            self.open = Some(Open {
                oid,
                tid,
                size: 0,
                hasher: blake3::Hasher::new(),
            });
        }
        match &mut self.open {
            Some(open) if (open.oid, open.tid, open.size) == (oid, tid, offset) => {
                open.hasher.update(bytes);
                open.size += bytes.len() as u64;
                Ok(())
            }
            _ => Err(broken(
                "a part of a blob does not follow the part before it",
            )),
        }
    }

    fn close(&mut self) {
        if let Some(open) = self.open.take() {
            let record = BlobRecord {
                hash: *open.hasher.finalize().as_bytes(),
                size: open.size,
            };
            self.whole.push_back((open.oid, open.tid, record));
        }
    }

    /// Check that the next blob that came is the blob `record` of `oid` at
    /// `tid`. A blob of no bytes has no part.
    fn take(&mut self, oid: Oid, tid: Tid, record: BlobRecord) -> Result<(), Error> {
        self.close();
        if record.size == 0 {
            return Ok(());
        }
        match self.whole.pop_front() {
            Some(came) if came == (oid, tid, record) => Ok(()),
            _ => Err(ZoeError::CorruptBlob { oid, tid }.into()),
        }
    }

    /// Check that each blob that came has its record.
    fn none_left(&mut self) -> Result<(), Error> {
        self.close();
        match self.whole.is_empty() {
            true => Ok(()),
            false => Err(broken("a blob has no record")),
        }
    }
}
