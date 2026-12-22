//! [`restore`]: rebuild a store from the dumps of a backup directory.

use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use zoe_core::crypt::WrappingKey;
use zoe_core::{Mark, Oid, Options, RestoredKept, Store, TextDelta, Tid, Txn, ZoeError};

use super::chain::{DumpFile, Kind, chain};
use super::dump::{DumpReader, DumpedVector, Entry, Head, check_hash};
use crate::Error;
use crate::fsutil::{create_dirs, exists, io_error, parent, sibling, sync_dir};

/// The suffix of the work directory of a restore, beside the target.
pub(super) const WORK_SUFFIX: &str = ".restore";

/// The most marks and kept revisions that one backend write of a restore
/// takes.
const MARK_BATCH: usize = 1024;

/// The most kept revisions with a blob that one backend write of a restore
/// takes. Each holds an open blob file until the write.
const BLOB_BATCH: usize = 64;

/// The most bytes of pickles of kept revisions that one backend write of a
/// restore takes.
const MARK_BYTES: usize = 64 << 20;

/// The database file in the directory of a store. A restore refuses a
/// target with any entry of this name, also a directory or a link.
pub(super) const DATABASE: &str = "zoe.redb";

/// What a restore read and wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restored {
    /// The dump files.
    pub dumps: u64,
    /// The transactions.
    pub transactions: u64,
    /// The records, deletions too.
    pub records: u64,
    /// The blobs.
    pub blobs: u64,
    /// The sequences.
    pub sequences: u64,
    /// The durable rows of the KV namespaces of the last dump, the
    /// generation rows included.
    pub durable_rows: u64,
    /// The text deltas, the unindexes and the clear deltas.
    pub deltas: u64,
    /// The marks of the last dump.
    pub marks: u64,
    /// The kept revisions of the last dump that the restore wrote. A kept
    /// revision whose record an earlier dump holds is that record.
    pub kept: u64,
    /// The rows of `vectors` that the restore wrote.
    pub vectors: u64,
    /// The rows of `vectors` of the dumps that a restore into an encrypted
    /// store left out: an encrypted store holds no vector.
    pub vectors_left_out: u64,
    /// The last tid of the last dump.
    pub last_tid: Tid,
}

/// Restore the store in the backup directory `dir` into `target`, and
/// return what the restore read and wrote.
///
/// The restore reads the dumps in order and commits each transaction
/// under its own tid, with its records and its blobs. It checks the BLAKE3
/// hash of each blob. Each sequence restarts at or above its end in the
/// dumps. It writes the durable rows, the marks and the kept revisions of
/// the last dump, which holds each of them as the store held it. It puts
/// the vectors of the text deltas of each transaction after the commit of
/// that transaction, byte for byte, with `Store::vector_restore`: one put
/// for each delta and model. A restore into an encrypted store leaves the
/// vectors out and counts them.
///
/// The new store gets the pack watermark of the last dump, or the one of
/// the full dump when it is higher. So it refuses each undo that the store
/// refused as packed when the last dump was written, and each undo that
/// needs history that the dumps lack.
///
/// `target` must not exist, or be an empty directory on the filesystem of
/// its parent: a directory that holds a store or other files, or a mount
/// point, fails the call with `Target`. The call checks the hash of every
/// dump file before it writes anything, in a pass that reads each file as
/// a stream. A damaged dump file, or a dump that does not follow the dump
/// before it, fails the call with `Dump`. A directory without a dump fails
/// with `NoDump`. A file whose hash matches but that breaks the layout
/// fails the call while it builds the store.
///
/// The restore builds the store in a work directory beside `target`: the
/// name of `target` with the suffix `.restore`. At the end it makes the
/// whole store durable with `Store::sync`, then renames the work directory
/// to `target`. When the call fails, it removes the work directory. A work
/// directory that exists fails the call, because another restore can be
/// writing into it.
pub fn restore(dir: &Path, target: &Path) -> Result<Restored, Error> {
    restore_with(dir, target, None)
}

/// Restore the store in the backup directory `dir` into `target`, as
/// [`restore`] does. With the wrapping key `key`, the new store is
/// encrypted (ADR 0065, section 11): plain dumps and a key give an
/// encrypted store.
///
/// Sealed dumps need the key that seals them. Without a key, the call
/// fails with `KeyRequired` before it reads a dump. With another key, it
/// fails with `WrongKey`, which names the full dump, after the check of
/// the hashes. Both come before the call writes anything.
///
/// The call is [`restore_with_keys`] without a new key.
pub fn restore_with(
    dir: &Path,
    target: &Path,
    key: Option<&WrappingKey>,
) -> Result<Restored, Error> {
    restore_with_keys(dir, target, key, None)
}

/// Restore the store in the backup directory `dir` into `target`, as
/// [`restore`] does, with the key of the dumps `key` and the key of the
/// new store `new_key` (ADR 0065, the amendment of a restore under a new
/// key).
///
/// With `new_key`, the new store is encrypted, and only `new_key` wraps
/// its data key. `key` then opens the sealed dumps and nothing else.
/// Without `new_key`, the call is [`restore_with`]: `key` also seals the
/// new store. A `new_key` equal to `key` gives the store of
/// [`restore_with`].
///
/// | Dumps | `key` | `new_key` | New store |
/// | --- | --- | --- | --- |
/// | sealed | A | B | encrypted under B |
/// | sealed | A | none | encrypted under A |
/// | sealed | none | any | fails with `KeyRequired` |
/// | plain | none | B | encrypted under B |
/// | plain | A | none | encrypted under A |
/// | plain | A | B | fails with `PlainDumps` |
/// | plain | none | none | plain |
///
/// Every refusal comes before the call writes anything: `KeyRequired`
/// and `PlainDumps` before the check of the hashes, `WrongKey` after it.
pub fn restore_with_keys(
    dir: &Path,
    target: &Path,
    key: Option<&WrappingKey>,
    new_key: Option<&WrappingKey>,
) -> Result<Restored, Error> {
    restore_opened(dir, target, key, new_key, |work, options| {
        Store::open_with(work, options)
    })
}

/// Restore as [`restore_with_keys`] does, into the new store that `open`
/// makes in the work directory with the options that it gets.
fn restore_opened(
    dir: &Path,
    target: &Path,
    key: Option<&WrappingKey>,
    new_key: Option<&WrappingKey>,
    open: impl FnOnce(&Path, Options) -> zoe_core::Result<Store>,
) -> Result<Restored, Error> {
    check_target(target)?;
    let dumps = chain(dir)?;
    if dumps.is_empty() {
        return Err(Error::NoDump {
            path: dir.to_owned(),
        });
    }
    // The chain holds one kind and one key id: the full dump gives them.
    let sealed = match dumps[0].kind {
        Kind::Plain if key.is_some() && new_key.is_some() => {
            return Err(Error::PlainDumps {
                path: dir.to_owned(),
            });
        }
        Kind::Plain => None,
        Kind::Sealed(sealed) => Some((sealed, key.ok_or(ZoeError::KeyRequired)?)),
    };
    for dump in &dumps {
        check_hash(dump)?;
    }
    // After the check of the hashes, so a damaged key id is a damaged dump.
    if let Some((sealed, key)) = sealed.filter(|(sealed, key)| *sealed != key.key_id()) {
        return Err(Error::Store(ZoeError::WrongKey {
            store: sealed,
            given: key.key_id(),
            folder: Some(dumps[0].path.clone()),
        }));
    }
    // The key of the dumps opens the sealed dumps only. The new key, else
    // the key of the call, seals the new store.
    let opener = sealed.map(|(_, key)| key);
    let sealer = new_key.or(key);

    let parent = parent(target);
    create_dirs(parent).map_err(|source| io_error(parent, source))?;
    let work = sibling(target, WORK_SUFFIX)?;
    match fs::create_dir(&work) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            return Err(Error::Target {
                path: work,
                reason: "exists: another restore writes into it, or a restore stopped; \
                         remove it when no restore runs",
            });
        }
        Err(error) => return Err(io_error(&work, error)),
    }
    let options = Options {
        encryption_key: sealer.cloned(),
        ..Options::default()
    };
    let restored = open(&work, options)
        .map_err(Error::Store)
        .and_then(|store| build(&dumps, store, opener))
        .and_then(|report| {
            fs::rename(&work, target).map_err(|source| io_error(target, source))?;
            Ok(report)
        })
        .and_then(|report| sync_dir(parent).map(|()| report));
    if restored.is_err() {
        let _ = fs::remove_dir_all(&work);
    }
    restored
}

/// Build the new store `store` from `dumps`, which the caller checked, and
/// close it. The wrapping key `opener` opens sealed dumps. Every write of
/// the build is durable when the call returns.
fn build(
    dumps: &[DumpFile],
    store: Store,
    opener: Option<&WrappingKey>,
) -> Result<Restored, Error> {
    let mut report = Restored {
        dumps: 0,
        transactions: 0,
        records: 0,
        blobs: 0,
        sequences: 0,
        durable_rows: 0,
        deltas: 0,
        marks: 0,
        kept: 0,
        vectors: 0,
        vectors_left_out: 0,
        last_tid: Tid::ZERO,
    };
    let mut names = BTreeSet::new();
    let mut watermark = Tid::ZERO;
    // The durable rows of the last dump: each dump holds every row.
    let mut rows = Vec::new();
    for (at, dump) in dumps.iter().enumerate() {
        let last = at + 1 == dumps.len();
        let mut reader = DumpReader::open(dump, opener)?;
        // The last dump holds the watermark of the store. The full dump
        // lacks what a pack at or before its own watermark removed, also
        // when a revert of that pack lowered the watermark of the store
        // after it. Each later dump holds its whole range.
        if at == 0 || last {
            watermark = watermark.max(reader.watermark);
        }
        rows.clear();
        // The marks and the kept revisions of the last dump that wait for
        // their write. The kept revisions are at or before the last tid of
        // the dump before, so the store holds each record that the dumps
        // before give when they go.
        let mut marks = Marks::default();
        // The restore transaction whose deltas the reader can still give.
        let mut open: Option<Txn<&Store>> = None;
        // The tid of the last transaction, and the rows of the vectors of
        // one of its deltas and one model that wait for their put.
        let mut tid = Tid::ZERO;
        let mut vectors = Vectors::default();
        loop {
            match reader.next()? {
                Entry::Sequence { name, end } => {
                    store.sequence(&name).restore_end(end)?;
                    names.insert(name);
                }
                Entry::Durable(row) => rows.push(row),
                Entry::Mark(mark) if last => marks.mark(&store, mark, &mut report)?,
                Entry::Kept {
                    oid,
                    tid,
                    pack,
                    data,
                    blob,
                } if last => {
                    let blob = match blob {
                        Some(_) => {
                            let mut file = store.new_blob_file()?;
                            reader.blob(&mut file)?;
                            Some(file)
                        }
                        None => None,
                    };
                    let kept = RestoredKept {
                        oid,
                        tid,
                        pack,
                        data,
                        blob,
                    };
                    marks.kept(&store, kept, &mut report)?;
                }
                // The marks and the kept revisions of a dump before the
                // last one do not count. The reader checks a blob that the
                // restore does not read.
                Entry::Mark(_) | Entry::Kept { .. } => {}
                Entry::Transaction(head) => {
                    marks.write(&store, &mut report)?;
                    commit(open.take(), &mut report)?;
                    vectors.put(&store, tid, &mut report)?;
                    tid = head.tid;
                    open = Some(restore_txn(&store, &mut reader, &head, &mut report)?);
                }
                Entry::Delta(delta) => match open.as_mut() {
                    Some(txn) => {
                        restore_delta(txn, &delta)?;
                        report.deltas += 1;
                    }
                    None => {
                        return Err(reader.damaged("a delta outside a transaction".to_owned()));
                    }
                },
                // The vectors come after the deltas of their transaction.
                // The put of a vector checks its delta in the store, so the
                // transaction commits at its first vector.
                Entry::Vector(vector) => {
                    commit(open.take(), &mut report)?;
                    vectors.add(&store, tid, vector, &mut report)?;
                }
                Entry::Record { .. } => {
                    return Err(reader.damaged("a record outside a transaction".to_owned()));
                }
                Entry::End => {
                    marks.write(&store, &mut report)?;
                    commit(open.take(), &mut report)?;
                    vectors.put(&store, tid, &mut report)?;
                    break;
                }
            }
        }
        report.dumps += 1;
        report.last_tid = dump.last;
    }
    // After the last transaction: the watermark never goes past the last
    // tid of the store.
    store.restore_pack_watermark(watermark)?;
    report.sequences = names.len() as u64;
    // One backend write holds them all.
    store.kv_restore_durable(&rows)?;
    report.durable_rows = rows.len() as u64;
    // The puts of the vectors make no sync. The close of the store makes
    // one, but it gives no error.
    store.sync()?;
    Ok(report)
}

/// The rows of the vectors of one text delta and one model that wait for
/// their put. The reader checks that the rows of one delta and one model
/// follow each other, with the numbers 0 to n − 1.
#[derive(Default)]
struct Vectors {
    /// The catalog, the index id, the rid and the model of the rows.
    key: Option<(Oid, String, i32, String)>,
    payloads: Vec<Vec<u8>>,
}

impl Vectors {
    /// Add the row `vector` of the transaction `tid`. Put the rows of the
    /// delta and the model before it first, when it starts another one.
    fn add(
        &mut self,
        store: &Store,
        tid: Tid,
        vector: DumpedVector,
        report: &mut Restored,
    ) -> Result<(), Error> {
        let key = (vector.catalog, vector.index, vector.rid, vector.model);
        if self.key.as_ref() != Some(&key) {
            self.put(store, tid, report)?;
            self.key = Some(key);
        }
        self.payloads.push(vector.payload);
        Ok(())
    }

    /// Put the rows that wait, in one put of the transaction `tid`. An
    /// encrypted store takes no vector: the rows are left out and counted.
    fn put(&mut self, store: &Store, tid: Tid, report: &mut Restored) -> Result<(), Error> {
        let Some((catalog, index, rid, model)) = self.key.take() else {
            return Ok(());
        };
        let rows = self.payloads.len() as u64;
        if store.is_encrypted() {
            report.vectors_left_out += rows;
        } else {
            store.vector_restore(catalog, &index, rid, tid, &model, &self.payloads)?;
            report.vectors += rows;
        }
        self.payloads.clear();
        Ok(())
    }
}

/// The marks and the kept revisions that wait for their write.
#[derive(Default)]
struct Marks {
    marks: Vec<Mark>,
    kept: Vec<RestoredKept>,
    /// The kept revisions with a blob in `kept`.
    files: usize,
    /// The bytes of the pickles of `kept`.
    bytes: usize,
}

impl Marks {
    /// Add `mark`, and write the batch when it is full.
    fn mark(&mut self, store: &Store, mark: Mark, report: &mut Restored) -> Result<(), Error> {
        self.marks.push(mark);
        self.write_full(store, report)
    }

    /// Add `kept`, and write the batch when it is full.
    fn kept(
        &mut self,
        store: &Store,
        kept: RestoredKept,
        report: &mut Restored,
    ) -> Result<(), Error> {
        if kept.blob.is_some() {
            report.blobs += 1;
            self.files += 1;
        }
        self.bytes += kept.data.len();
        self.kept.push(kept);
        self.write_full(store, report)
    }

    fn write_full(&mut self, store: &Store, report: &mut Restored) -> Result<(), Error> {
        if self.marks.len() + self.kept.len() >= MARK_BATCH
            || self.files >= BLOB_BATCH
            || self.bytes >= MARK_BYTES
        {
            self.write(store, report)?;
        }
        Ok(())
    }

    /// Write the marks and the kept revisions that wait, in one backend
    /// write.
    fn write(&mut self, store: &Store, report: &mut Restored) -> Result<(), Error> {
        report.kept += store.restore_marks(&self.marks, std::mem::take(&mut self.kept))?;
        report.marks += self.marks.len() as u64;
        self.marks.clear();
        (self.files, self.bytes) = (0, 0);
        Ok(())
    }
}

/// Begin the restore of the transaction `head`, and restore its records
/// from `reader`. Its deltas follow in the dump: the caller stages them,
/// then commits the transaction with `commit`.
fn restore_txn<'s>(
    store: &'s Store,
    reader: &mut DumpReader,
    head: &Head,
    report: &mut Restored,
) -> Result<Txn<&'s Store>, Error> {
    let mut txn =
        store.tpc_begin_restore(head.tid, &head.user, &head.description, &head.extension)?;
    for _ in 0..head.records {
        let Entry::Record { oid, data, blob } = reader.next()? else {
            return Err(reader.damaged("a transaction without all its records".to_owned()));
        };
        match (data, blob) {
            (None, _) => txn.restore(oid, None)?,
            (Some(data), None) => txn.restore(oid, Some(&data))?,
            (Some(data), Some(_)) => {
                let mut file = store.new_blob_file()?;
                reader.blob(&mut file)?;
                txn.restore_blob(oid, &data, file)?;
                report.blobs += 1;
            }
        }
        report.records += 1;
    }
    Ok(txn)
}

/// Stage `delta` in the restore transaction `txn`, at its tid.
fn restore_delta(txn: &mut Txn<&Store>, delta: &TextDelta) -> Result<(), Error> {
    match (delta.rid, &delta.text) {
        (None, _) => txn.restore_clear(delta.catalog, &delta.index)?,
        (Some(rid), Some(text)) => txn.restore_text(
            delta.catalog,
            &delta.index,
            rid,
            &text.language,
            Some(&text.text),
        )?,
        (Some(rid), None) => txn.restore_text(delta.catalog, &delta.index, rid, "", None)?,
    }
    Ok(())
}

/// Commit the restore transaction `txn`, if any.
fn commit(txn: Option<Txn<&Store>>, report: &mut Restored) -> Result<(), Error> {
    let Some(mut txn) = txn else {
        return Ok(());
    };
    txn.vote()?;
    txn.finish()?;
    report.transactions += 1;
    Ok(())
}

/// Refuse a target that holds a store or other files. A target that does
/// not exist, or an empty directory, passes.
fn check_target(target: &Path) -> Result<(), Error> {
    let refuse = |reason| {
        Err(Error::Target {
            path: target.to_owned(),
            reason,
        })
    };
    match fs::symlink_metadata(target) {
        Ok(meta) if !meta.is_dir() => refuse("not a directory"),
        Ok(_) if exists(&target.join(DATABASE))? => {
            refuse("holds a store; a restore never writes into a store")
        }
        // The restore builds the store beside the target and renames it,
        // and a rename never crosses a filesystem.
        Ok(meta) if meta.dev() != parent_device(target)? => refuse(
            "a mount point; a restore builds the store beside its target, so give a directory inside it",
        ),
        Ok(_) => {
            let mut entries = fs::read_dir(target).map_err(|source| io_error(target, source))?;
            match entries.next() {
                None => Ok(()),
                Some(_) => {
                    refuse("not empty; a restore writes only into a new or an empty directory")
                }
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(target, error)),
    }
}

/// Return the device of the parent directory of `path`.
fn parent_device(path: &Path) -> Result<u64, Error> {
    let parent = parent(path);
    fs::metadata(parent)
        .map(|meta| meta.dev())
        .map_err(|source| io_error(parent, source))
}

#[cfg(test)]
mod tests {
    use std::io::{self, Read};
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use zoe_core::testing::Growth;
    use zoe_core::vfs::{DirLock, OsFile, OsVfs, Vfs, WriteFile};
    use zoe_core::{Passage, SystemClock, VectorEncoding};

    use super::*;
    use crate::filestorage::tests::test_dir;

    /// A directory of the system whose database file fails each sync that
    /// the store asks for while `fails` is true. A growth sync passes: redb
    /// makes it when the file becomes longer, also in a write with no sync.
    struct FailingVfs {
        vfs: OsVfs,
        fails: Arc<AtomicBool>,
    }

    /// A file of `FailingVfs`.
    #[derive(Debug)]
    struct FailingFile {
        file: OsFile,
        /// The switch of the database file, `None` for another file.
        fails: Option<Arc<AtomicBool>>,
        growth: Growth,
    }

    impl FailingVfs {
        fn file(&self, name: &str, file: OsFile) -> FailingFile {
            FailingFile {
                file,
                fails: (name == DATABASE).then(|| Arc::clone(&self.fails)),
                growth: Growth::default(),
            }
        }
    }

    impl redb::StorageBackend for FailingFile {
        fn len(&self) -> Result<u64, redb::BackendError> {
            self.file.len()
        }

        fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), redb::BackendError> {
            self.file.read(offset, out)
        }

        fn set_len(&self, len: u64) -> Result<(), redb::BackendError> {
            self.growth.set_len(self.file.len()?, len);
            self.file.set_len(len)
        }

        fn sync_data(&self) -> Result<(), redb::BackendError> {
            let grown = self.growth.sync();
            if let Some(fails) = &self.fails
                && fails.load(Ordering::SeqCst)
                && !grown
            {
                return Err(io::Error::other("an injected sync failure").into());
            }
            self.file.sync_data()
        }

        fn write(&self, offset: u64, data: &[u8]) -> Result<(), redb::BackendError> {
            self.file.write(offset, data)
        }

        fn close(&self) -> Result<(), redb::BackendError> {
            self.file.close()
        }
    }

    impl Vfs for FailingVfs {
        type File = FailingFile;

        fn exists(&self, name: &str) -> io::Result<bool> {
            self.vfs.exists(name)
        }

        fn open(&self, name: &str) -> io::Result<FailingFile> {
            Ok(self.file(name, self.vfs.open(name)?))
        }

        fn create_new(&self, name: &str) -> io::Result<FailingFile> {
            Ok(self.file(name, self.vfs.create_new(name)?))
        }

        fn open_log(&self, name: &str) -> io::Result<FailingFile> {
            Ok(self.file(name, self.vfs.open_log(name)?))
        }

        fn rename(&self, from: &str, to: &str) -> io::Result<()> {
            self.vfs.rename(from, to)
        }

        fn hard_link(&self, from: &str, to: &str) -> io::Result<()> {
            self.vfs.hard_link(from, to)
        }

        fn remove(&self, name: &str) -> io::Result<()> {
            self.vfs.remove(name)
        }

        fn sync_dir(&self) -> io::Result<()> {
            self.vfs.sync_dir()
        }

        fn sync_dir_at(&self, dir: &str) -> io::Result<()> {
            self.vfs.sync_dir_at(dir)
        }

        fn create_dir(&self, name: &str) -> io::Result<()> {
            self.vfs.create_dir(name)
        }

        fn list_files(&self, dir: &str) -> io::Result<Vec<String>> {
            self.vfs.list_files(dir)
        }

        fn list_entries(&self, dir: &str) -> io::Result<Vec<String>> {
            self.vfs.list_entries(dir)
        }

        fn create_file(&self, name: &str) -> io::Result<Box<dyn WriteFile>> {
            self.vfs.create_file(name)
        }

        fn read_file(&self, name: &str) -> io::Result<Box<dyn Read + Send>> {
            self.vfs.read_file(name)
        }

        fn sync_file(&self, name: &str) -> io::Result<()> {
            self.vfs.sync_file(name)
        }

        fn sync_many(&self, files: &[String], dirs: &[String]) -> io::Result<()> {
            self.vfs.sync_many(files, dirs)
        }

        fn set_read_only(&self, name: &str) -> io::Result<()> {
            self.vfs.set_read_only(name)
        }

        fn lock_dir(&self, name: &str) -> io::Result<DirLock> {
            self.vfs.lock_dir(name)
        }

        fn path(&self, name: &str) -> PathBuf {
            self.vfs.path(name)
        }
    }

    const CATALOG: Oid = Oid(1);
    const INDEX: &str = "SearchableText";
    const TID: Tid = Tid(100);

    /// Write a full dump of one transaction into `dumps`: a text and its
    /// vector, and no other row that a restore writes with a sync of its
    /// own.
    fn dump_a_vector(source: &Path, dumps: &Path) {
        let store = Store::open(source).unwrap();
        let mut txn = store.tpc_begin_restore(TID, b"", b"", b"").unwrap();
        txn.restore(CATALOG, Some(b"a catalog")).unwrap();
        txn.restore_text(CATALOG, INDEX, 1, "en", Some("a text"))
            .unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        let passage = Passage {
            start: 0,
            end: 6,
            vector: &[1.0, 0.5],
        };
        let encoding = VectorEncoding::Float32;
        store
            .vector_put(CATALOG, INDEX, 1, TID, "model", &[passage], encoding)
            .unwrap();
        super::super::backup(&store, dumps).unwrap();
    }

    #[test]
    fn a_restore_whose_last_sync_fails_fails_and_leaves_no_store() {
        let dir = test_dir("restore-last-sync");
        let dumps = dir.join("dumps");
        dump_a_vector(&dir.join("source"), &dumps);
        // The commits of the build go to the log, and the put of the vector
        // makes no sync. So the last sync is the first one of the database
        // file after the open.
        let restore_failing = |target: &Path, fail: bool| {
            restore_opened(&dumps, target, None, None, |work, options| {
                let fails = Arc::new(AtomicBool::new(false));
                let vfs = FailingVfs {
                    vfs: OsVfs::new(work)?,
                    fails: Arc::clone(&fails),
                };
                let store = Store::open_full(vfs, SystemClock, options)?;
                fails.store(fail, Ordering::SeqCst);
                Ok(store)
            })
        };

        let target = dir.join("failed");
        let failed = restore_failing(&target, true);
        assert!(matches!(failed, Err(Error::Store(_))), "{failed:?}");
        assert!(!target.exists());
        assert!(!sibling(&target, WORK_SUFFIX).unwrap().exists());

        let target = dir.join("restored");
        let report = restore_failing(&target, false).unwrap();
        assert_eq!((report.transactions, report.vectors), (1, 1));
        let store = Store::open(&target).unwrap();
        let rows = store.delta_vectors(CATALOG, INDEX, 1, TID).unwrap();
        assert_eq!(rows.len(), 1);
        drop(store);
        fs::remove_dir_all(&dir).unwrap();
    }
}
