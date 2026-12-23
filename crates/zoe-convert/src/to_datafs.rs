//! The conversion of a ZOE store to a `Data.fs`, the exit path.
//!
//! The conversion writes the transactions of the store that come after the
//! last tid of the file. It writes them into a temporary file beside the
//! file: a copy of the file, or a new file when there is no file. It writes
//! the blob of each record into the blob directory. Then it syncs the
//! temporary file, verifies it against the store, renames it to the final
//! name and syncs the directory. So the final name holds the old file or
//! the whole new file, never a part of it.
//!
//! The conversion holds one transaction of the store at a time, and the
//! offset of the newest record of each oid. The transaction iterator of
//! the store holds one transaction and a slice of tids at a time, whatever
//! the size of the store.

use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use zoe_core::{Oid, Store, Tid, ZoeError};

use crate::blobs::{BlobDir, LAYOUT_FILE, Layout};
use crate::compare::{BLOB_SAMPLE_STRIDE, TxnJoin, TxnPair, check_blob, compare_txn, stop_problem};
use crate::filestorage::Reader;
use crate::fsutil::{
    CHUNK, create_dirs, exists, io_error, outside_open_store, parent, sibling, sync_dir, try_lock,
    whole,
};
use crate::report::Problems;
use crate::walk::each_durable_row;
use crate::writer::{Writer, tail};
use crate::{Error, ProblemKind, Report};

/// The suffix of the temporary file beside the `Data.fs`.
const TEMP_SUFFIX: &str = ".new";

/// The suffix of the lock file of FileStorage.
const LOCK_SUFFIX: &str = ".lock";

/// The temporary directory in a blob directory. ZODB uses the same name.
const BLOB_TEMP_DIR: &str = "tmp";

/// The layout that the converter writes.
const BUSHY: &[u8] = b"bushy";

/// Convert the store `source` into the FileStorage file `data_fs` and the
/// blob directory `blob_dir`, then verify the file against the store.
///
/// The file has the magic `FS30`. Each transaction of the store becomes a
/// transaction record with the same tid, user, description and extension
/// bytes. Its status is `p` at or before the pack watermark of the store,
/// and ` ` after it, so FileStorage refuses each undo that the store
/// refuses as packed. Each record becomes a data record that holds its
/// pickle, and a deletion becomes a data record with a back pointer of 0.
/// The blob of each record goes to `blob_dir` in the bushy layout,
/// read-only, as ZODB writes it. The converter writes no `.index` file:
/// FileStorage builds the index when it opens the file.
///
/// A `data_fs` or a `blob_dir` in a directory of the store fails with
/// `InStore` before the call writes anything (`outside_open_store`). The
/// store and the output give their blob files the same names, so an output
/// there would replace the blob files of the store.
///
/// The conversion resumes after the last tid of an existing `data_fs`.
/// That tid must be a tid of the store, else the call fails with
/// `DataFsDiverged` and changes nothing. A file that does not end with a
/// whole transaction fails with `Corrupt`. The conversion never changes
/// the bytes of an existing file: it only adds transactions after them. A
/// resumed file is the file that one run writes. A resume that adds
/// transactions copies the whole file first, so it needs free space of the
/// size of the file. A `data_fs` that is a symbolic link, and a read-only
/// file that needs new transactions, fail with `Io`.
///
/// The conversion takes the lock of FileStorage, `data_fs` with the suffix
/// `.lock`. A lock that another process holds fails with `Locked`. The
/// conversion writes to `data_fs` with the suffix `.new`, and renames that
/// file at the end. A failed conversion removes it.
///
/// The verification reads the file and compares it with every transaction
/// of the store: the tids, the metadata and every pickle, byte for byte. It
/// checks that the blob directory has every blob of the store with its
/// size, and compares the first blob and then one blob in 16 byte for
/// byte. A difference fails the call with `Mismatch`, which lists the
/// differences. A transaction of an existing file at or before the pack
/// watermark without the status `p` is a difference too, because the
/// conversion does not change the status of a transaction of the file.
/// After a difference, the conversion keeps the old file and removes the
/// file that it wrote. A blob that the store does not read is not written.
/// This is not a difference: `Report.problems` names each such blob.
///
/// A `Data.fs` holds no KV namespace, so the conversion leaves the durable
/// rows out, and `Report.durable_keys` counts their keys. It leaves the
/// ephemeral rows out too, and counts none. A `Data.fs` holds no text
/// delta either: the conversion leaves the deltas out, never fails for
/// them, and `Report.deltas` counts them, with no text. It leaves the
/// outbox out too, and `Report.messages` counts the messages that a live
/// consumer did not pass. It leaves the marks and the kept revisions out,
/// and `Report.marks` and `Report.kept` count them. It leaves the
/// retention windows out, and `Report.windows` counts them. It leaves the
/// vectors of the text deltas out, and `Report.vectors` counts them.
///
/// A standby that is not whole fails with `NotWhole`, and the call writes
/// nothing.
pub fn to_datafs(source: &Store, data_fs: &Path, blob_dir: &Path) -> Result<Report, Error> {
    whole(source)?;
    outside_open_store(source, data_fs)?;
    outside_open_store(source, blob_dir)?;
    let _lock = lock(&sibling(data_fs, LOCK_SUFFIX)?)?;
    let temp = sibling(data_fs, TEMP_SUFFIX)?;
    // A crash can leave the temporary file.
    remove_if_exists(&temp)?;
    let result = convert(source, data_fs, &temp, blob_dir).and_then(|mut report| {
        report.durable_keys = durable_keys(source)?;
        report.messages = source.verify_outbox()?.pending;
        let marks = source.verify_marks()?;
        (report.marks, report.kept) = (marks.marks, marks.kept);
        report.windows = source.pack_windows()?.len() as u64;
        Ok(report)
    });
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

/// Return the keys of the durable namespaces of `source`, without the
/// generation rows.
fn durable_keys(source: &Store) -> Result<u64, Error> {
    let mut keys = 0;
    each_durable_row(source, |row| {
        keys += u64::from(!row.key.is_empty());
        Ok(())
    })?;
    Ok(keys)
}

/// Do the conversion of `to_datafs` through the temporary file `temp`.
fn convert(source: &Store, data_fs: &Path, temp: &Path, blob_dir: &Path) -> Result<Report, Error> {
    let last = source.last_transaction();
    let packed = source.pack_watermark()?;
    let existing = match fs::symlink_metadata(data_fs) {
        // The rename would put a file in place of the link, and the target
        // of the link would keep the old file.
        Ok(meta) if meta.file_type().is_symlink() => {
            let message = "a symbolic link: give the path of the file that it points to";
            return Err(io_error(
                data_fs,
                io::Error::new(ErrorKind::InvalidInput, message),
            ));
        }
        Ok(_) => Some(tail(data_fs)?),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => return Err(io_error(data_fs, error)),
    };

    let start = existing.as_ref().map(|tail| tail.last);
    let mut txns = source.iterator(start, Some(last))?.peekable();
    // A file with transactions continues the store only when its last tid
    // is a tid of the store.
    if let Some(file_last) = start.filter(|&tid| tid != Tid::ZERO) {
        match txns.next() {
            Some(Ok(txn)) if txn.tid == file_last => {}
            Some(Err(error)) => return Err(error.into()),
            _ => {
                return Err(Error::DataFsDiverged {
                    path: data_fs.to_owned(),
                    last: file_last,
                });
            }
        }
    }
    let blobs = OutBlobs::prepare(blob_dir)?;

    let mut copied = 0;
    let written = if existing.is_some() && txns.peek().is_none() {
        false
    } else {
        let mut writer = match existing {
            Some(tail) => {
                copy(data_fs, temp, tail.end)?;
                Writer::append(temp, tail)?
            }
            None => Writer::create(temp)?,
        };
        for txn in txns.by_ref() {
            let txn = txn?;
            for record in txn.records.iter().filter(|record| record.data.is_some()) {
                blobs.write(source, record.oid, txn.tid)?;
            }
            let status = if txn.tid <= packed { b'p' } else { b' ' };
            writer.write_txn(&txn, status)?;
            copied += 1;
        }
        writer.finish()?;
        true
    };
    drop(txns);

    let file = if written { temp } else { data_fs };
    let (mut report, differences) = verify(file, &blobs.dir, source, last, packed)?;
    if !differences.is_empty() {
        // The caller removes the temporary file.
        return Err(Error::Mismatch {
            path: data_fs.to_owned(),
            problems: differences,
        });
    }
    report.copied = copied;
    if written {
        fs::rename(temp, data_fs).map_err(|source| io_error(data_fs, source))?;
        sync_dir(parent(data_fs))?;
    }
    Ok(report)
}

/// Take the lock of FileStorage at `path`. ZODB locks this file with
/// `flock` while a FileStorage has the file open for writing.
fn lock(path: &Path) -> Result<File, Error> {
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(|source| io_error(path, source))?;
    try_lock(file, path)
}

/// Copy the file `from` to `to`. The copy must have `len` bytes.
///
/// A read-only `from` is refused. The copy keeps the mode of `from`, so the
/// append to the copy would fail with a less clear error.
fn copy(from: &Path, to: &Path, len: u64) -> Result<(), Error> {
    let mode = fs::metadata(from)
        .map_err(|source| io_error(from, source))?
        .permissions()
        .mode();
    if mode & 0o200 == 0 {
        let message = format!(
            "the file is read-only (mode {:04o}), so the conversion does not add transactions to it",
            mode & 0o7777
        );
        let error = io::Error::new(ErrorKind::PermissionDenied, message);
        return Err(io_error(from, error));
    }
    let copied = fs::copy(from, to).map_err(|source| io_error(to, source))?;
    if copied != len {
        let message = format!("the file changed: it has {copied} bytes, not {len}");
        return Err(io_error(from, io::Error::other(message)));
    }
    Ok(())
}

/// The blob directory of the output.
struct OutBlobs {
    dir: BlobDir,
    /// The directory of the temporary blob files.
    temp: PathBuf,
}

impl OutBlobs {
    /// Create the blob directory `root` with the bushy layout, or open it.
    ///
    /// The `.layout` file comes before the `tmp` directory. A directory
    /// that has `tmp` and no `.layout` gets the lawn layout from ZODB. An
    /// existing directory with another layout than bushy is refused with
    /// `NotBushy`.
    fn prepare(root: &Path) -> Result<Self, Error> {
        let io = |source| io_error(root, source);
        create_dirs(root).map_err(io)?;
        let dir = BlobDir::open(root)?;
        if dir.layout() != Layout::Bushy {
            return Err(Error::NotBushy {
                path: root.to_owned(),
            });
        }
        let layout = root.join(LAYOUT_FILE);
        if !exists(&layout)? {
            let temp = sibling(&layout, TEMP_SUFFIX)?;
            let mut file = File::create(&temp).map_err(|source| io_error(&temp, source))?;
            file.write_all(BUSHY)
                .and_then(|()| file.sync_all())
                .map_err(|source| io_error(&temp, source))?;
            fs::rename(&temp, &layout).map_err(|source| io_error(&layout, source))?;
            sync_dir(root)?;
        }
        let temp = root.join(BLOB_TEMP_DIR);
        create_dirs(&temp).map_err(|source| io_error(&temp, source))?;
        Ok(Self { dir, temp })
    }

    /// Copy the blob of `oid` at `tid` from `store` into the directory.
    ///
    /// The blob goes into a temporary file, which is made read-only and
    /// synced. Then the file is renamed into place, and its directory is
    /// synced. A record without a blob writes nothing. A blob that the
    /// store does not read writes nothing too: a missing file, or a size or
    /// a hash that does not match. The verification reports it.
    fn write(&self, store: &Store, oid: Oid, tid: Tid) -> Result<(), Error> {
        let mut blob = match store.open_blob(oid, tid) {
            Ok(blob) => blob,
            Err(ZoeError::NotFound { .. } | ZoeError::CorruptBlob { .. }) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let temp = self
            .temp
            .join(format!("{:016x}-{:016x}.blob", oid.0, tid.0));
        match write_blob_file(&mut blob, &temp) {
            Ok(true) => {}
            result => {
                let _ = fs::remove_file(&temp);
                return result.map(|_| ());
            }
        }
        let path = self.dir.path(oid, tid);
        let dir = parent(&path);
        create_dirs(dir).map_err(|source| io_error(dir, source))?;
        fs::rename(&temp, &path).map_err(|source| io_error(&path, source))?;
        sync_dir(dir)?;
        Ok(())
    }
}

/// Copy `blob` into a new file at `path`. Make the file read-only, as ZODB
/// makes a committed blob file, and sync it.
///
/// A crash can leave a read-only file at `path`, so the call removes it
/// first. Return false when `blob` fails its check of the size and the
/// hash. Any other error of `blob` is a `Store` error.
fn write_blob_file(blob: &mut impl Read, path: &Path) -> Result<bool, Error> {
    let io = |source| io_error(path, source);
    remove_if_exists(path)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(io)?;
    let mut buf = vec![0; CHUNK];
    loop {
        let n = match blob.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == ErrorKind::InvalidData => return Ok(false),
            Err(error) => return Err(Error::Store(error.into())),
        };
        file.write_all(&buf[..n]).map_err(io)?;
    }
    let mut permissions = file.metadata().map_err(io)?.permissions();
    permissions.set_mode(permissions.mode() & !0o222);
    file.set_permissions(permissions).map_err(io)?;
    file.sync_all().map_err(io)?;
    Ok(true)
}

/// Compare the FileStorage file at `path` with every transaction of
/// `store` up to `last`. Return the report and the differences. `packed` is
/// the pack watermark of the store.
///
/// The counts of the report describe the store. `Report.problems` lists
/// each blob that the store does not read and that the blob directory does
/// not have: the copy skips such a blob, so it is not a difference. Each
/// other finding is a difference: a transaction of the store that the file
/// does not have and the reverse, a record or a metadata field that
/// differs, a blob file that is missing or differs, a transaction at or
/// before `packed` without the status `p`, and a transaction that the store
/// does not read.
fn verify(
    path: &Path,
    blobs: &BlobDir,
    store: &Store,
    last: Tid,
    packed: Tid,
) -> Result<(Report, Vec<String>), Error> {
    let mut report = Report::empty();
    let mut unread = Problems::default();
    let mut differences = Problems::default();
    let mut reader = Reader::open(path)?;
    let mut join = TxnJoin::new(&mut reader, store.iterator(None, Some(last))?);
    while let Some(pair) = join.next()? {
        let txn = match pair {
            TxnPair::Both((header, records), txn) => {
                compare_txn(&header, &records, &txn, &mut differences);
                // A `p` after the watermark is no difference: FileStorage
                // then only refuses more undos than the store.
                if txn.tid <= packed && header.status != b'p' {
                    differences.add(
                        ProblemKind::MetadataDiffers,
                        format!(
                            "transaction {}: the store is packed up to {}, \
                             and the Data.fs does not mark the transaction as packed",
                            txn.tid.hex(),
                            packed.hex()
                        ),
                    );
                }
                txn
            }
            TxnPair::FileOnly((header, _)) => {
                differences.add(ProblemKind::MissingTransaction, not_in_store(header.tid));
                continue;
            }
            TxnPair::StoreOnly(Ok(txn)) => {
                differences.add(
                    ProblemKind::MissingTransaction,
                    format!("the Data.fs lacks transaction {}", txn.tid.hex()),
                );
                txn
            }
            TxnPair::StoreOnly(Err(error)) => {
                differences.add(
                    ProblemKind::UnreadableStore,
                    format!("the store does not read: {error}"),
                );
                continue;
            }
        };
        report.transactions += 1;
        report.records += txn.records.len() as u64;
        report.last_tid = txn.tid;
        // The deltas of the transaction stay out of the file. The read
        // gives their keys only, never a text. Their vectors stay out too.
        let deltas = store.text_changed(Tid(txn.tid.0 - 1), txn.tid)?;
        report.deltas += deltas.len() as u64;
        for delta in &deltas {
            if let Some(rid) = delta.rid {
                let models = store.delta_vectors(delta.catalog, &delta.index, rid, delta.tid)?;
                report.vectors += models.iter().map(|m| m.rows.len() as u64).sum::<u64>();
            }
        }

        for record in txn.records.iter().filter(|record| record.data.is_some()) {
            let (oid, tid) = (record.oid, txn.tid);
            let at = format!("oid {} at {}", oid.hex(), tid.hex());
            match store.blob_path(oid, tid) {
                Ok(_) => {}
                Err(ZoeError::NotFound { .. }) => continue,
                Err(error) => {
                    unread.add(
                        ProblemKind::UnreadableBlob,
                        format!("{at}: the store does not read the blob: {error}"),
                    );
                    continue;
                }
            }
            let sample = report.blobs.is_multiple_of(BLOB_SAMPLE_STRIDE);
            report.blobs += 1;
            let copy = blobs.path(oid, tid);
            let size = match fs::metadata(&copy) {
                Ok(meta) => meta.len(),
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    match store.verify_blob(oid, tid) {
                        Err(error) => unread.add(
                            ProblemKind::UnreadableBlob,
                            format!("{at}: the store does not read the blob: {error}"),
                        ),
                        Ok(()) => differences.add(
                            ProblemKind::MissingBlobFile,
                            format!(
                                "{at}: the blob directory has no blob file {}",
                                copy.display()
                            ),
                        ),
                    }
                    continue;
                }
                Err(error) => return Err(io_error(&copy, error)),
            };
            if let Some((kind, problem)) = check_blob(store, oid, tid, &copy, size, sample)? {
                differences.add(kind, format!("{at}: {problem}"));
            }
        }
    }
    if let Some(problem) = reader.end().and_then(stop_problem) {
        differences.add_summary(ProblemKind::Stopped, problem);
    }
    unread.finish_into(&mut report);
    Ok((report, differences.finish()))
}

fn not_in_store(tid: Tid) -> String {
    format!(
        "the Data.fs has transaction {}, which the store does not have",
        tid.hex()
    )
}

/// Remove the file at `path`, if it exists.
fn remove_if_exists(path: &Path) -> Result<(), Error> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(path, error)),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use zoe_core::Options;
    use zoe_core::crypt::WrappingKey;

    use super::*;
    use crate::compare::read_txn;
    use crate::filestorage::tests::test_dir;
    use crate::from_datafs;

    /// The record of a blob.
    const BLOB: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

    #[test]
    fn a_conversion_leaves_the_namespaces_out_and_counts_the_durable_keys() {
        use zoe_core::Flavour::{Durable, Ephemeral};
        let dir = test_dir("to-data-fs-namespaces");
        let store = Store::open(dir.join("store")).unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(Oid(0), Tid::ZERO, b"\x80\x03cm\nC\nq\x00.\x80\x03}.")
            .unwrap();
        txn.kv_set(Durable, "registry", b"a", b"1", None).unwrap();
        txn.kv_set(Durable, "registry", b"b", b"2", None).unwrap();
        let hour = Some(std::time::Duration::from_secs(3600));
        txn.kv_set(Ephemeral, "sessions", b"s", b"v", hour).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        let report = to_datafs(&store, &dir.join("Data.fs"), &dir.join("blobs")).unwrap();
        // Two keys; the generation row is no key, and an ephemeral key is
        // not counted.
        assert_eq!(report.durable_keys, 2);
        assert_eq!(report.transactions, 1);
        assert_eq!(report.problem_count(), 0, "{:?}", report.problems);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Commit `writes` and the blobs `blobs` in one transaction of `store`,
    /// with the description `description`.
    fn commit(
        store: &Store,
        description: &[u8],
        writes: &[(u64, &[u8])],
        blobs: &[(u64, &[u8])],
    ) -> Tid {
        let serial = |oid| match store.load(Oid(oid)) {
            Ok((_, serial)) => serial,
            Err(_) => Tid::ZERO,
        };
        let mut txn = store.tpc_begin(b"user", description, b"").unwrap();
        for &(oid, data) in writes {
            txn.store(Oid(oid), serial(oid), data).unwrap();
        }
        for &(oid, bytes) in blobs {
            let mut file = store.new_blob_file().unwrap();
            file.write_all(bytes).unwrap();
            txn.store_blob(Oid(oid), serial(oid), BLOB, file).unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap()
    }

    /// A directory for the test `name` with a store in it.
    fn setup(name: &str) -> (PathBuf, Store) {
        let dir = test_dir(name);
        let store = Store::open(dir.join("store")).unwrap();
        (dir, store)
    }

    fn convert(store: &Store, dir: &Path) -> Result<Report, Error> {
        to_datafs(store, &dir.join("Data.fs"), &dir.join("blobs"))
    }

    /// The transactions of a file: the tid, the metadata and the data of
    /// the last record of each oid.
    type Txns = Vec<(Tid, [Vec<u8>; 3], BTreeMap<Oid, Option<Vec<u8>>>)>;

    fn read_file(path: &Path) -> Txns {
        let mut reader = Reader::open(path).unwrap();
        let mut txns = Vec::new();
        while let Some((header, records)) = read_txn(&mut reader).unwrap() {
            let records = records.into_iter().map(|r| (r.oid, r.data)).collect();
            let meta = [header.user, header.description, header.extension];
            txns.push((header.tid, meta, records));
        }
        txns
    }

    #[test]
    fn an_output_in_a_directory_of_the_store_is_refused() {
        for key in [None, Some(WrappingKey::from_bytes([7; 32]))] {
            let dir = test_dir("exit-inside");
            let folder = dir.join("store");
            let options = Options {
                encryption_key: key,
                ..Options::default()
            };
            let store = Store::open_with(&folder, options).unwrap();
            let tid = commit(&store, b"a blob", &[(0, b"root")], &[(1, b"a blob")]);
            let blob = store.blob_path(Oid(1), tid).unwrap();
            let before = fs::read(&blob).unwrap();

            let (data_fs, blobs) = (dir.join("Data.fs"), dir.join("blobs"));
            for (data_fs, blobs, inside) in [
                (&data_fs, &folder.join("blobs"), &folder.join("blobs")),
                (&folder.join("Data.fs"), &blobs, &folder.join("Data.fs")),
            ] {
                let error = to_datafs(&store, data_fs, blobs).unwrap_err();
                assert!(
                    matches!(&error, Error::InStore { path, .. } if path == inside),
                    "{error:?}"
                );
            }
            assert_eq!(fs::read(&blob).unwrap(), before);
            // No lock file, no file of the output and no blob directory.
            let names: Vec<_> = fs::read_dir(&dir)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect();
            assert_eq!(names, std::slice::from_ref(&folder));
            assert!(!folder.join("Data.fs.lock").exists());
            to_datafs(&store, &data_fs, &blobs).unwrap();
        }
    }

    #[test]
    fn a_data_fs_round_trips_through_zoe_with_the_same_transactions() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data-fs");
        let (dir, store) = setup("exit-round-trip");
        let read = from_datafs(
            &fixture.join("Data.fs"),
            Some(&fixture.join("blobs-bushy")),
            &store,
        )
        .unwrap();
        assert!(read.problems.is_empty(), "{read:?}");
        let report = convert(&store, &dir).unwrap();
        assert!(report.problems.is_empty(), "{report:?}");

        // Both files hold the same transactions and pickles. The source
        // holds some of them behind back pointers.
        let source = read_file(&fixture.join("Data.fs"));
        assert_eq!(read_file(&dir.join("Data.fs")), source);
        assert_eq!(report.transactions, source.len() as u64);
        // Both blob directories hold the same blob files.
        let (from, to) = (
            BlobDir::open(&fixture.join("blobs-bushy")).unwrap(),
            BlobDir::open(&dir.join("blobs")).unwrap(),
        );
        let mut blobs = 0;
        for (tid, _, records) in &source {
            for (oid, data) in records {
                if data.as_deref() == Some(BLOB) {
                    let bytes = fs::read(from.path(*oid, *tid)).unwrap();
                    assert_eq!(fs::read(to.path(*oid, *tid)).unwrap(), bytes);
                    blobs += 1;
                }
            }
        }
        assert_eq!((report.blobs, blobs), (2, 2));
    }

    #[test]
    fn the_blob_directory_is_bushy_and_its_files_are_read_only() {
        let (dir, store) = setup("exit-blob-dir");
        let tid = commit(&store, b"", &[(1, b"a")], &[(2, b"blob")]);
        let report = convert(&store, &dir).unwrap();
        assert!(report.problems.is_empty(), "{report:?}");
        assert_eq!(report.blobs, 1);

        let blobs = dir.join("blobs");
        assert_eq!(fs::read(blobs.join(".layout")).unwrap(), b"bushy");
        assert!(blobs.join("tmp").is_dir());
        assert_eq!(fs::read_dir(blobs.join("tmp")).unwrap().count(), 0);
        let path = BlobDir::open(&blobs).unwrap().path(Oid(2), tid);
        assert!(path.ends_with(format!(
            "0x00/0x00/0x00/0x00/0x00/0x00/0x00/0x02/0x{:016x}.blob",
            tid.0
        )));
        assert_eq!(fs::read(&path).unwrap(), b"blob");
        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o222, 0, "{mode:o}");
    }

    #[test]
    fn an_empty_store_gives_a_file_with_only_the_magic() {
        let (dir, store) = setup("exit-empty");
        let report = convert(&store, &dir).unwrap();
        assert_eq!((report.transactions, report.copied), (0, 0));
        assert!(report.problems.is_empty(), "{report:?}");
        assert_eq!(fs::read(dir.join("Data.fs")).unwrap(), b"FS30");
    }

    #[test]
    fn a_file_that_the_store_does_not_continue_is_refused_and_kept() {
        let (dir, store) = setup("exit-diverged");
        commit(&store, b"", &[(1, b"a")], &[]);
        convert(&store, &dir).unwrap();
        let data_fs = dir.join("Data.fs");
        let before = fs::read(&data_fs).unwrap();

        // Another store with other tids.
        let other = Store::open(dir.join("other")).unwrap();
        let mut txn = other
            .tpc_begin_restore(Tid(store.last_transaction().0 - 1), b"", b"", b"")
            .unwrap();
        txn.restore(Oid(1), Some(b"x")).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        let error = convert(&other, &dir).unwrap_err();
        let last = store.last_transaction();
        assert!(
            matches!(&error, Error::DataFsDiverged { last: found, .. } if *found == last),
            "{error:?}"
        );
        assert!(
            error.to_string().contains(&format!("{:#018x}", last.0)),
            "{error}"
        );
        // An empty store does not continue the file either.
        let empty = Store::open(dir.join("empty")).unwrap();
        let error = convert(&empty, &dir).unwrap_err();
        assert!(matches!(error, Error::DataFsDiverged { .. }), "{error:?}");

        assert_eq!(fs::read(&data_fs).unwrap(), before);
        assert!(!dir.join("Data.fs.new").exists());
    }

    #[test]
    fn a_file_that_is_not_a_whole_data_fs_is_refused_and_kept() {
        let (dir, store) = setup("exit-not-data-fs");
        commit(&store, b"", &[(1, b"a")], &[]);
        let data_fs = dir.join("Data.fs");
        fs::write(&data_fs, b"not a Data.fs").unwrap();
        let error = convert(&store, &dir).unwrap_err();
        assert!(matches!(error, Error::NotDataFs { .. }), "{error:?}");
        assert_eq!(fs::read(&data_fs).unwrap(), b"not a Data.fs");

        // A file that ends inside a transaction.
        fs::remove_file(&data_fs).unwrap();
        convert(&store, &dir).unwrap();
        let mut bytes = fs::read(&data_fs).unwrap();
        bytes.pop();
        fs::write(&data_fs, &bytes).unwrap();
        let error = convert(&store, &dir).unwrap_err();
        assert!(matches!(error, Error::Corrupt { pos: 4, .. }), "{error:?}");
        assert_eq!(fs::read(&data_fs).unwrap(), bytes);
        assert!(!dir.join("Data.fs.new").exists());
    }

    #[test]
    fn a_failed_conversion_leaves_no_file() {
        let (dir, store) = setup("exit-failed");
        commit(&store, b"", &[(1, b"a")], &[]);
        commit(&store, &vec![b'x'; 65536], &[(1, b"b")], &[]);
        let error = convert(&store, &dir).unwrap_err();
        assert!(
            matches!(
                error,
                Error::TooLong {
                    field: "description",
                    len: 65536,
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(!dir.join("Data.fs").exists());
        assert!(!dir.join("Data.fs.new").exists());
    }

    #[test]
    fn a_failed_resume_keeps_the_file() {
        let (dir, store) = setup("exit-failed-resume");
        commit(&store, b"", &[(1, b"a")], &[]);
        convert(&store, &dir).unwrap();
        let before = fs::read(dir.join("Data.fs")).unwrap();
        commit(&store, b"", &[(1, b"b")], &[]);
        commit(&store, &vec![b'x'; 65536], &[(1, b"c")], &[]);
        let error = convert(&store, &dir).unwrap_err();
        assert!(matches!(error, Error::TooLong { .. }), "{error:?}");
        assert_eq!(fs::read(dir.join("Data.fs")).unwrap(), before);
        assert!(!dir.join("Data.fs.new").exists());
    }

    #[test]
    fn a_file_that_does_not_mark_the_last_pack_is_refused_and_kept() {
        let mapping = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01.";
        let (dir, store) = setup("exit-packed-later");
        let tid = commit(&store, b"", &[(0, mapping)], &[]);
        convert(&store, &dir).unwrap();
        let data_fs = dir.join("Data.fs");
        let before = fs::read(&data_fs).unwrap();

        // The pack removes nothing, so only the status differs.
        store.pack(tid).unwrap();
        assert_eq!(store.pack_watermark().unwrap(), tid);
        for _ in 0..2 {
            let error = convert(&store, &dir).unwrap_err();
            let Error::Mismatch { problems, .. } = &error else {
                panic!("not a mismatch: {error:?}");
            };
            assert_eq!(problems.len(), 1, "{problems:?}");
            assert!(problems[0].contains(&tid.hex()), "{problems:?}");
            assert_eq!(fs::read(&data_fs).unwrap(), before);
            assert!(!dir.join("Data.fs.new").exists());
            // The second run has a transaction to add.
            commit(&store, b"", &[(1, mapping)], &[]);
        }

        // A new file marks the pack.
        fs::remove_file(&data_fs).unwrap();
        convert(&store, &dir).unwrap();
        let mut reader = Reader::open(&data_fs).unwrap();
        let mut statuses = Vec::new();
        while let Some(txn) = reader.next_txn().unwrap() {
            statuses.push(txn.status);
        }
        assert_eq!(statuses, [b'p', b' ', b' ']);
    }

    #[test]
    fn the_temporary_files_of_a_crash_are_replaced() {
        let (dir, store) = setup("exit-leftover");
        let tid = commit(&store, b"", &[(1, b"a")], &[(2, b"blob")]);
        fs::write(dir.join("Data.fs.new"), b"the rest of a crash").unwrap();
        // A crash after the sync of a blob file and before its rename
        // leaves a read-only file.
        let temp = dir.join(format!("blobs/tmp/{:016x}-{:016x}.blob", 2, tid.0));
        fs::create_dir_all(temp.parent().unwrap()).unwrap();
        fs::write(dir.join("blobs/.layout"), "bushy").unwrap();
        fs::write(&temp, b"half").unwrap();
        fs::set_permissions(&temp, fs::Permissions::from_mode(0o444)).unwrap();

        let report = convert(&store, &dir).unwrap();
        assert!(report.problems.is_empty(), "{report:?}");
        assert_eq!(read_file(&dir.join("Data.fs")).len(), 1);
        assert!(!dir.join("Data.fs.new").exists());
        assert!(!temp.exists());
        let blobs = BlobDir::open(&dir.join("blobs")).unwrap();
        assert_eq!(fs::read(blobs.path(Oid(2), tid)).unwrap(), b"blob");
    }

    #[test]
    fn a_lock_that_is_held_is_refused() {
        let (dir, store) = setup("exit-locked");
        commit(&store, b"", &[(1, b"a")], &[]);
        let lock = File::create(dir.join("Data.fs.lock")).unwrap();
        lock.try_lock().unwrap();
        let error = convert(&store, &dir).unwrap_err();
        assert!(matches!(error, Error::Locked { .. }), "{error:?}");
        assert!(!dir.join("Data.fs").exists());
        drop(lock);
        convert(&store, &dir).unwrap();
    }

    #[test]
    fn a_lawn_blob_directory_is_refused() {
        let (dir, store) = setup("exit-lawn");
        commit(&store, b"", &[(1, b"a")], &[]);
        fs::create_dir(dir.join("blobs")).unwrap();
        fs::write(dir.join("blobs/.layout"), "lawn").unwrap();
        let error = convert(&store, &dir).unwrap_err();
        assert!(matches!(error, Error::NotBushy { .. }), "{error:?}");
        assert!(!dir.join("Data.fs").exists());
    }

    #[test]
    fn a_blob_that_the_store_does_not_read_is_reported_and_not_written() {
        let (dir, store) = setup("exit-bad-blob");
        let tid = commit(&store, b"", &[], &[(1, b"good"), (2, b"bad!")]);
        // A blob file of the store changes, and keeps its size.
        let path = store.blob_path(Oid(2), tid).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        fs::write(&path, b"evil").unwrap();

        let at = format!("oid 0x0000000000000002 at {}", tid.hex());
        // A first run and a run with nothing to add give the same report.
        for copied in [1, 0] {
            let report = convert(&store, &dir).unwrap();
            assert_eq!(report.copied, copied);
            assert_eq!(report.problems.len(), 1, "{report:?}");
            assert!(
                report.problems[0].starts_with(&format!("{at}: the store does not read the blob")),
                "{report:?}"
            );
            assert_eq!(report.count(ProblemKind::UnreadableBlob), 1);
            assert_eq!(report.problem_count(), 1);
            assert_eq!(report.blobs, 2);
        }
        let blobs = BlobDir::open(&dir.join("blobs")).unwrap();
        assert_eq!(fs::read(blobs.path(Oid(1), tid)).unwrap(), b"good");
        assert!(!blobs.path(Oid(2), tid).exists());
    }

    #[test]
    fn a_file_that_differs_from_the_store_fails_the_verification() {
        let (dir, store) = setup("exit-differs");
        let tid = commit(&store, b"", &[(1, b"a"), (2, b"b")], &[]);
        // A file with the tid of the store and other records.
        let data_fs = dir.join("Data.fs");
        let mut writer = Writer::create(&data_fs).unwrap();
        writer
            .write_txn(
                &zoe_core::TxnInfo {
                    tid,
                    user: b"other".to_vec(),
                    description: b"".to_vec(),
                    extension: b"".to_vec(),
                    records: vec![zoe_core::RecordInfo {
                        oid: Oid(1),
                        tid,
                        data: Some(b"x".to_vec()),
                    }],
                },
                b' ',
            )
            .unwrap();
        writer.finish().unwrap();

        let before = fs::read(&data_fs).unwrap();
        let error = convert(&store, &dir).unwrap_err();
        let Error::Mismatch { path, problems } = &error else {
            panic!("not a mismatch: {error:?}");
        };
        assert_eq!(path, &data_fs);
        let txn = format!("transaction {}", tid.hex());
        assert_eq!(
            problems,
            &[
                format!("{txn}: the user differs"),
                format!("{txn}: the record of oid 0x0000000000000001 differs"),
                format!(
                    "{txn}: the store has a record of oid 0x0000000000000002, \
                     which the Data.fs does not have"
                ),
            ]
        );
        assert!(error.to_string().ends_with(&problems[0]), "{error}");
        assert_eq!(fs::read(&data_fs).unwrap(), before);
    }

    /// One transaction to restore: its tid and its records.
    type Restore<'a> = (Tid, &'a [(u64, &'a [u8])]);

    /// Restore the transactions `txns` in `store`.
    fn restore(store: &Store, txns: &[Restore<'_>]) {
        for &(tid, records) in txns {
            let mut txn = store.tpc_begin_restore(tid, b"", b"", b"").unwrap();
            for &(oid, data) in records {
                txn.restore(Oid(oid), Some(data)).unwrap();
            }
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
    }

    #[test]
    fn a_store_that_differs_before_the_last_tid_of_the_file_is_refused() {
        let dir = test_dir("exit-differs-before");
        let (t1, t2, t3) = (Tid(0x10), Tid(0x20), Tid(0x30));
        let s1 = Store::open(dir.join("s1")).unwrap();
        restore(&s1, &[(t1, &[(1, b"a")]), (t2, &[(2, b"b")])]);
        let report = convert(&s1, &dir).unwrap();
        assert!(report.problems.is_empty(), "{report:?}");
        let data_fs = dir.join("Data.fs");
        let before = fs::read(&data_fs).unwrap();

        // S2 has the last tid of the file, another record at an earlier tid
        // and one more transaction.
        let s2 = Store::open(dir.join("s2")).unwrap();
        restore(
            &s2,
            &[(t1, &[(1, b"x")]), (t2, &[(2, b"b")]), (t3, &[(1, b"c")])],
        );
        let difference = format!(
            "transaction {}: the record of oid 0x0000000000000001 differs",
            t1.hex()
        );
        let error = convert(&s2, &dir).unwrap_err();
        assert!(
            matches!(&error, Error::Mismatch { problems, .. } if problems == std::slice::from_ref(&difference)),
            "{error:?}"
        );
        assert_eq!(fs::read(&data_fs).unwrap(), before);
        assert!(!dir.join("Data.fs.new").exists());

        // Without the transaction to add, the file stays and the call fails
        // the same way.
        let s3 = Store::open(dir.join("s3")).unwrap();
        restore(&s3, &[(t1, &[(1, b"x")]), (t2, &[(2, b"b")])]);
        let error = convert(&s3, &dir).unwrap_err();
        assert!(
            matches!(&error, Error::Mismatch { problems, .. } if problems == &[difference]),
            "{error:?}"
        );
        assert_eq!(fs::read(&data_fs).unwrap(), before);
    }

    #[test]
    fn a_missing_blob_file_of_the_output_blocks_the_rename() {
        let (dir, store) = setup("exit-missing-blob");
        let tid = commit(&store, b"", &[], &[(1, b"blob")]);
        convert(&store, &dir).unwrap();
        let data_fs = dir.join("Data.fs");
        let before = fs::read(&data_fs).unwrap();
        let blob = BlobDir::open(&dir.join("blobs")).unwrap().path(Oid(1), tid);
        fs::remove_file(&blob).unwrap();

        commit(&store, b"", &[(2, b"a")], &[]);
        let error = convert(&store, &dir).unwrap_err();
        let Error::Mismatch { problems, .. } = &error else {
            panic!("not a mismatch: {error:?}");
        };
        let at = format!("oid 0x0000000000000001 at {}", tid.hex());
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(
            problems[0].starts_with(&format!("{at}: the blob directory has no blob file")),
            "{problems:?}"
        );
        assert_eq!(fs::read(&data_fs).unwrap(), before);
        assert!(!dir.join("Data.fs.new").exists());
    }

    #[test]
    fn a_symbolic_link_is_refused() {
        let (dir, store) = setup("exit-symlink");
        commit(&store, b"", &[(1, b"a")], &[]);
        let target = dir.join("target");
        fs::create_dir(&target).unwrap();
        convert(&store, &target).unwrap();
        std::os::unix::fs::symlink(target.join("Data.fs"), dir.join("Data.fs")).unwrap();
        let error = convert(&store, &dir).unwrap_err();
        assert!(
            matches!(&error, Error::Io { source, .. } if source.kind() == ErrorKind::InvalidInput),
            "{error:?}"
        );
        assert!(error.to_string().contains("symbolic link"), "{error}");
        assert!(
            fs::symlink_metadata(dir.join("Data.fs"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[test]
    fn a_read_only_file_that_needs_new_transactions_is_refused() {
        let (dir, store) = setup("exit-read-only");
        commit(&store, b"", &[(1, b"a")], &[]);
        convert(&store, &dir).unwrap();
        let data_fs = dir.join("Data.fs");
        fs::set_permissions(&data_fs, fs::Permissions::from_mode(0o444)).unwrap();
        // With nothing to add, the conversion only reads the file.
        assert_eq!(convert(&store, &dir).unwrap().copied, 0);

        commit(&store, b"", &[(1, b"b")], &[]);
        let error = convert(&store, &dir).unwrap_err();
        let message = error.to_string();
        assert!(
            message.starts_with(&format!("{}: ", data_fs.display())),
            "{message}"
        );
        assert!(message.contains("read-only (mode 0444)"), "{message}");
        assert!(!dir.join("Data.fs.new").exists());
    }
}
