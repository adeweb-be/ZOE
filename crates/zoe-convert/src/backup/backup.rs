//! [`backup`]: write the next dump of a store into a backup directory.

use std::fs::{self, File};
use std::path::{Path, PathBuf};

use zoe_core::crypt::WrappingKey;
use zoe_core::{Store, Tid, ZoeError};

use super::chain::{DumpFile, Kind, chain, dump_name, parse_name};
use super::dump::{DumpReader, write_dump};
use crate::Error;
use crate::fsutil::{
    create_dirs, io_error, outside_open_store, sibling, sync_dir, try_lock, whole,
};

/// The suffix of a dump file that a backup still writes.
pub(super) const TEMP_SUFFIX: &str = ".tmp";

/// What a backup wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backup {
    /// The dump file that the backup wrote. It is `None` when the store
    /// has no transaction after the dumps.
    pub dump: Option<PathBuf>,
    /// The last tid of the dump before this one. It is `Tid::ZERO` for the
    /// full dump.
    pub after: Tid,
    /// The last tid of the dump: the last tid of the store at the start of
    /// the backup.
    pub last: Tid,
    /// The transactions of the dump.
    pub transactions: u64,
    /// The records of the dump, deletions too.
    pub records: u64,
    /// The blobs of the dump.
    pub blobs: u64,
    /// The bytes of the blobs of the dump.
    pub blob_bytes: u64,
    /// The sequences of the dump.
    pub sequences: u64,
    /// The durable rows of the KV namespaces of the dump, the generation
    /// rows included.
    pub durable_rows: u64,
    /// The text deltas, the unindexes and the clear deltas of the dump.
    pub deltas: u64,
    /// The marks of the dump.
    pub marks: u64,
    /// The kept revisions of the dump. `blobs` and `blob_bytes` count
    /// their blobs too.
    pub kept: u64,
    /// The rows of `vectors` of the dump: the vectors of its text deltas.
    pub vectors: u64,
}

impl Backup {
    /// Return the report of a backup that wrote nothing.
    pub(super) fn empty(after: Tid, last: Tid) -> Self {
        Self {
            dump: None,
            after,
            last,
            transactions: 0,
            records: 0,
            blobs: 0,
            blob_bytes: 0,
            sequences: 0,
            durable_rows: 0,
            deltas: 0,
            marks: 0,
            kept: 0,
            vectors: 0,
        }
    }
}

/// Write a dump of `store` into the backup directory `dir`, and return
/// what it wrote.
///
/// The first dump of `dir` is the full dump. A later dump holds the
/// transactions after the last tid of the dumps, up to the last tid of the
/// store at the start of the call. The call reads the end of each sequence
/// after it reads that last tid. So each value of a sequence that a
/// transaction of the dump holds is below its end in the dump. When the
/// dumps end at the last tid of the store, the call writes nothing.
///
/// The call creates `dir` when it is missing. It takes a lock on `dir`, so
/// two backups never write into one directory together. It removes the
/// temporary dump files that a stopped backup left. It never changes a dump
/// file. A dump that does not follow the dump before it fails the call with
/// `Dump`. When the last tid of the dumps is not a tid of the store, the
/// call fails with `BackupDiverged` and writes nothing. When the store was
/// packed after that tid, it fails with `BackupPacked` and writes nothing.
/// A pack at that tid removes only history that the dumps hold, so the
/// backup goes on. When a revert gave back rows of a pack that ran before
/// the first dump, the dumps do not hold them: the call fails with
/// `BackupReverted` and writes nothing, also when the store has no
/// transaction after the dumps. The three errors ask for a new full dump in
/// a new directory.
///
/// For an exact dump, no writer changes the store during the call. A
/// read-only open makes sure of this.
///
/// A dump holds the vectors of the text deltas of each of its
/// transactions, as the store holds them when the call reads that
/// transaction (ADR 0071, section 10). The call reads the rows of each
/// delta in one snapshot. A vector that a put writes later for a delta of
/// an earlier dump is in no dump.
///
/// A fork fails with `Fork` before the call creates or reads anything in
/// `dir` (ADR 0063, section 10): a dump of the overlay alone does not
/// restore.
///
/// `dir` is outside the directories of the store (`Store::directories`). A
/// dump there is lost with the store, and a dump in a new blob directory
/// makes the next open for writes fail. Such a `dir` fails with `InStore`
/// before the call creates or reads anything in it.
///
/// The dump of an encrypted store is a sealed dump under the wrapping key
/// that opened the store (ADR 0065, section 11). An encrypted store that
/// opened without its key fails with `KeyRequired` before the call
/// creates or reads anything in `dir`. A chain holds one kind of dump and
/// one key id: sealed dumps and a plain store, or plain dumps and an
/// encrypted store, fail the call with `BackupKind`, and a last dump under
/// another key id than the key of the store fails it with `BackupKey`.
/// Both write nothing, also when the store has no transaction after the
/// dumps.
///
/// A standby that is not whole fails with `NotWhole` before the call
/// creates or reads anything in `dir`. A whole standby is a source as any
/// other store.
pub fn backup(store: &Store, dir: &Path) -> Result<Backup, Error> {
    if let Some(info) = store.fork_info() {
        return Err(Error::Store(ZoeError::Fork(format!(
            "the store is a fork of {} at the tid {}, and a backup of a fork does not restore: \
             zoe convert --to-data-fs keeps the whole fork in one Data.fs",
            info.base.display(),
            info.tid.repr()
        ))));
    }
    whole(store)?;
    if store.is_encrypted() && store.wrapping_key().is_none() {
        return Err(Error::Store(ZoeError::KeyRequired));
    }
    outside_open_store(store, dir)?;
    let (_lock, dumps) = start(dir)?;
    let after = dumps.last().map_or(Tid::ZERO, |dump| dump.last);
    let last = store.last_transaction();
    let mut report = Backup::empty(after, last);
    if let (Some(full), Some(dump)) = (dumps.first(), dumps.last()) {
        same_kind(store.wrapping_key(), dir, dump)?;
        if last != after {
            continues(store, dir, after, last)?;
        }
        not_reverted(store.pack_watermark()?, store.wrapping_key(), dir, full)?;
        if last == after {
            return Ok(report);
        }
    }

    let path = dir.join(dump_name(after, last));
    let temp = sibling(&path, TEMP_SUFFIX)?;
    let written = write_dump(store, &temp, after, last, &mut report)
        .and_then(|()| fs::rename(&temp, &path).map_err(|source| io_error(&path, source)))
        .and_then(|()| sync_dir(dir));
    if written.is_err() {
        let _ = fs::remove_file(&temp);
    }
    written?;
    report.dump = Some(path);
    Ok(report)
}

/// Check that the store continues the dumps that end at `after`: `after`
/// is a tid of the store, before its last tid `last`, and no pack of the
/// store went past `after`.
///
/// The pack watermark does not tell one store from another, so a missing
/// transaction always refuses: a store restored from a part of the dumps,
/// or another store, never continues them.
fn continues(store: &Store, dir: &Path, after: Tid, last: Tid) -> Result<(), Error> {
    let diverged = || Error::BackupDiverged {
        path: dir.to_owned(),
        last: after,
    };
    if after == Tid::ZERO {
        return Ok(());
    }
    if last < after {
        return Err(diverged());
    }
    match store.iterator(Some(after), Some(after))?.next() {
        Some(Ok(txn)) if txn.tid == after => {}
        Some(Err(error)) => return Err(error.into()),
        _ => return Err(diverged()),
    }
    // A pack after `after` changed history that the next dump must hold.
    // A pack at `after` removed only history that the dumps hold.
    let watermark = store.pack_watermark()?;
    if watermark > after {
        return Err(Error::BackupPacked {
            path: dir.to_owned(),
            last: after,
            watermark,
        });
    }
    Ok(())
}

/// Check that no revert of a pack gave back rows that the chain of the
/// full dump `full` lacks. `watermark` is the pack watermark of the store,
/// and `key` the key of the dumps.
///
/// Only a revert lowers the pack watermark. The full dump lacks what a pack
/// at or before its watermark removed, and the later dumps hold only their
/// range. A chain that started before the pack holds the rows: the
/// watermark of its full dump is at or before the one that the revert gives
/// back. Neither the store nor a dump tells whether the pack removed
/// something, so the revert of an empty pack refuses too.
pub(super) fn not_reverted(
    watermark: Tid,
    key: Option<&WrappingKey>,
    dir: &Path,
    full: &DumpFile,
) -> Result<(), Error> {
    let dumps = DumpReader::open(full, key)?.watermark;
    if watermark < dumps {
        return Err(Error::BackupReverted {
            path: dir.to_owned(),
            dumps,
            watermark,
        });
    }
    Ok(())
}

/// Check that the next dump of a store has the kind of the last dump
/// `dump` of `dir`: plain for a plain store, sealed under the wrapping key
/// `key` for an encrypted store. The chain holds one kind and one key id,
/// so the last dump gives them.
pub(super) fn same_kind(
    key: Option<&WrappingKey>,
    dir: &Path,
    dump: &DumpFile,
) -> Result<(), Error> {
    let kind = |sealed| Error::BackupKind {
        path: dir.to_owned(),
        sealed,
    };
    match (dump.kind, key) {
        (Kind::Plain, None) => Ok(()),
        (Kind::Plain, Some(_)) => Err(kind(false)),
        (Kind::Sealed(_), None) => Err(kind(true)),
        (Kind::Sealed(dumps), Some(key)) if dumps != key.key_id() => Err(Error::BackupKey {
            path: dir.to_owned(),
            dumps,
            store: key.key_id(),
        }),
        (Kind::Sealed(_), Some(_)) => Ok(()),
    }
}

/// Create the backup directory `dir` when it is missing, take its lock,
/// remove what a stopped backup left, and return the lock and the chain.
pub(super) fn start(dir: &Path) -> Result<(File, Vec<DumpFile>), Error> {
    create_dirs(dir).map_err(|source| io_error(dir, source))?;
    let lock = lock_dir(dir)?;
    remove_temp_files(dir)?;
    Ok((lock, chain(dir)?))
}

/// Take the lock of the backup directory `dir`: an exclusive `flock` on a
/// descriptor of the directory itself. The lock adds no file.
pub(super) fn lock_dir(dir: &Path) -> Result<File, Error> {
    let file = File::open(dir).map_err(|source| io_error(dir, source))?;
    try_lock(file, dir)
}

/// Remove the temporary dump files of `dir`, which a stopped backup left.
/// The caller holds the lock of `dir`.
fn remove_temp_files(dir: &Path) -> Result<(), Error> {
    let entries = fs::read_dir(dir).map_err(|source| io_error(dir, source))?;
    for entry in entries {
        let entry = entry.map_err(|source| io_error(dir, source))?;
        let temp = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_suffix(TEMP_SUFFIX))
            .is_some_and(|name| parse_name(name).is_some());
        if temp {
            let path = entry.path();
            fs::remove_file(&path).map_err(|source| io_error(&path, source))?;
        }
    }
    Ok(())
}
