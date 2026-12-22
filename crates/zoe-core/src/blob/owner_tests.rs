//! The tests of the check of the owner: an open refuses the blob directory
//! of another store, and keeps a directory of the store whatever it lost.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Write};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::recover::{OWNER_DIRS, OWNER_RECORDS};
use crate::clock::SystemClock;
use crate::crypt::WrappingKey;
use crate::error::{Result, ZoeError};
use crate::format::blob::{BLOB_DIR, TMP_DIR, blob_name, encode_intent, intent_name, oid_dir};
use crate::store::{Options, Store, WriteLog};
use crate::testing::fresh_dir;
use crate::types::{Oid, Tid};
use crate::vfs::{DirLock, MemFile, MemVfs, Vfs, WriteFile};

const PICKLE: &[u8] = b"pickle";

/// Commit a new revision of the blob `oid` after `base`, that holds `bytes`.
fn commit_blob(store: &Store, oid: Oid, base: Tid, bytes: &[u8]) -> Tid {
    let mut file = store.new_blob_file().unwrap();
    file.write_all(bytes).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store_blob(oid, base, PICKLE, file).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Commit the first revision of a blob for each oid of `oids`, in one
/// transaction.
fn commit_blobs(store: &Store, oids: RangeInclusive<u64>) -> Tid {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for oid in oids {
        let mut file = store.new_blob_file().unwrap();
        file.write_all(b"blob").unwrap();
        txn.store_blob(Oid(oid), Tid::ZERO, PICKLE, file).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Return each entry in `dir` and below it: the bytes of a file, `None` for
/// a directory.
fn tree(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let bytes = if path.is_dir() {
                dirs.push(path.clone());
                None
            } else {
                Some(fs::read(&path).unwrap())
            };
            entries.insert(path, bytes);
        }
    }
    entries
}

/// Return `options` with the blob directory `blob_dir`.
fn with_dir(options: &Options, blob_dir: &Path) -> Options {
    Options {
        blob_dir: Some(blob_dir.to_path_buf()),
        ..options.clone()
    }
}

/// Tell if `result` is the refusal of the blob directory `blobs` as the one
/// of another store.
fn is_refusal<T>(result: Result<T>, blobs: &Path) -> bool {
    match result {
        Ok(_) => false,
        Err(ZoeError::ForeignBlobDir { path }) => path == blobs,
        Err(e) => panic!("another error: {e}"),
    }
}

/// Make another store in `dir`, as a crash leaves it after a commit: its
/// blob directory holds the intent file of a blob that has its record, and a
/// temporary file. Return its blob directory.
fn another_store(dir: &Path) -> PathBuf {
    let store = Store::open(dir).unwrap();
    let tid = commit_blob(&store, Oid(1), Tid::ZERO, b"theirs");
    commit_blob(&store, Oid(2), Tid::ZERO, b"theirs too");
    drop(store);
    fs::write(dir.join(intent_name(tid)), encode_intent(tid, &[Oid(1)])).unwrap();
    fs::write(dir.join(TMP_DIR).join("7.tmp"), b"temporary").unwrap();
    dir.join(BLOB_DIR)
}

/// Write `bytes` to the new file `name` of `vfs`, with its directories.
fn write(vfs: &MemVfs, name: &str, bytes: &[u8]) {
    let ends = name.match_indices('/').map(|(end, _)| end);
    for dir in ends.map(|end| &name[..end]) {
        if !Vfs::exists(vfs, dir).unwrap() {
            Vfs::create_dir(vfs, dir).unwrap();
        }
    }
    let mut file = Vfs::create_file(vfs, name).unwrap();
    file.write_all(bytes).unwrap();
}

#[test]
fn each_writer_open_refuses_the_blob_directory_of_another_store() {
    let root = fresh_dir("blob-owner");
    let theirs = another_store(&root.join("theirs"));
    let expected = tree(&theirs);
    let direct = WriteLog {
        enabled: false,
        ..WriteLog::default()
    };
    let window = Options {
        pack_gc: false,
        pack_retention: 1,
        ..Options::default()
    };
    let kinds = [
        ("plain", Options::default()),
        (
            "direct",
            Options {
                write_log: direct,
                ..Options::default()
            },
        ),
        (
            "encrypted",
            Options {
                encryption_key: Some(WrappingKey::from_bytes([7; 32])),
                ..Options::default()
            },
        ),
        ("window", window),
    ];
    for (name, options) in kinds {
        let ours = root.join(name);
        let store = Store::open_with(&ours, options.clone()).unwrap();
        let first = commit_blob(&store, Oid(1), Tid::ZERO, b"first");
        let second = commit_blob(&store, Oid(1), first, b"second");
        if options.pack_retention > 0 {
            store.pack(second).unwrap();
        }
        drop(store);
        let blobs = tree(&ours.join(BLOB_DIR));

        let wrong = with_dir(&options, &theirs);
        assert!(is_refusal(Store::open_with(&ours, wrong.clone()), &theirs));
        if options.pack_retention > 0 {
            let revert = Options {
                pack_revert: true,
                ..wrong.clone()
            };
            assert!(is_refusal(Store::open_with(&ours, revert), &theirs));
        }

        // A read-only open makes the check on demand, also without the key
        // of an encrypted store.
        let keyless = Options {
            encryption_key: None,
            without_key: options.encryption_key.is_some(),
            ..wrong.clone()
        };
        for options in [wrong, keyless] {
            let store = Store::open_read_only_with(&ours, options).unwrap();
            assert!(is_refusal(store.check_blob_dir(), &theirs), "{name}");
        }
        assert!(tree(&theirs) == expected, "{name}: a refused open wrote");
        assert!(tree(&ours.join(BLOB_DIR)) == blobs, "{name}");

        // The store opens with its own directory.
        let store = Store::open_with(&ours, options).unwrap();
        store.check_blob_dir().unwrap();
        store.verify_blob(Oid(1), second).unwrap();
    }
    // The other store takes its leftovers itself.
    let store = Store::open(root.join("theirs")).unwrap();
    let tid = store.load_before(Oid(1), Tid::MAX).unwrap().unwrap().serial;
    store.verify_blob(Oid(1), tid).unwrap();
}

#[test]
fn a_fork_refuses_the_blob_directory_of_its_base_and_of_another_store() {
    let root = fresh_dir("blob-owner-fork");
    let (base, fork) = (root.join("base"), root.join("fork"));
    let theirs = another_store(&root.join("theirs"));
    let store = Store::open(&base).unwrap();
    let tid = commit_blob(&store, Oid(1), Tid::ZERO, b"base");
    drop(store);
    Store::create_fork(&base, &fork, None, None).unwrap();
    // The overlay has no blob record yet, so nothing tells the directories
    // apart.
    let store = Store::open(&fork).unwrap();
    let changed = commit_blob(&store, Oid(1), tid, b"fork");
    drop(store);

    let base_blobs = base.join(BLOB_DIR);
    for blobs in [&theirs, &base_blobs] {
        let expected = tree(blobs);
        let options = with_dir(&Options::default(), blobs);
        assert!(is_refusal(Store::open_with(&fork, options), blobs));
        assert!(tree(blobs) == expected, "{blobs:?}");
    }
    let store = Store::open(&fork).unwrap();
    store.check_blob_dir().unwrap();
    store.verify_blob(Oid(1), tid).unwrap();
    store.verify_blob(Oid(1), changed).unwrap();
}

#[test]
fn a_store_that_lost_its_blob_files_opens() {
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    let last = OWNER_RECORDS as u64 + 3;
    let tid = commit_blobs(&store, 1..=last);
    drop(store);
    let orphan = blob_name(Oid(0), Tid(tid.0 + 1));
    let opens = |what: &str| {
        let store = Store::open_vfs(vfs.clone()).unwrap_or_else(|e| panic!("{what}: {e}"));
        store.check_blob_dir().unwrap();
        assert_eq!(Vfs::exists(&vfs, &orphan).unwrap(), what != "all lost");
    };

    // The files of the records that the check reads are lost, and one that
    // comes later is in its place. A blob file without a record is no proof
    // then, and it stays.
    for oid in 1..last {
        Vfs::remove(&vfs, &blob_name(Oid(oid), tid)).unwrap();
    }
    write(&vfs, &orphan, b"orphan");
    opens("a part lost");

    Vfs::remove(&vfs, &blob_name(Oid(last), tid)).unwrap();
    Vfs::remove(&vfs, &orphan).unwrap();
    opens("all lost");

    // Other files say nothing about the store.
    let dir = oid_dir(Oid(1));
    for name in ["notes.txt", "0x01.blob", "0x03F0000000000010.blob"] {
        write(&vfs, &format!("{dir}/{name}"), b"another file");
    }
    write(&vfs, &format!("{BLOB_DIR}/0x1/file.blob"), b"another file");
    let store = Store::open_vfs(vfs.clone()).unwrap();
    store.check_blob_dir().unwrap();
    drop(store);

    // One blob file without a record, and none with one.
    write(&vfs, &orphan, b"orphan");
    let blobs = Vfs::path(&vfs, BLOB_DIR);
    assert!(is_refusal(Store::open_vfs(vfs.clone()), &blobs));
}

#[test]
fn a_blob_file_that_the_store_knows_without_a_blob_record_is_its_own() {
    // The key of the blob record is damaged: the record knows the file.
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    let tid = commit_blobs(&store, 1..=1);
    store.fold().unwrap();
    let blob = store.backend.load_blob(Oid(1), tid).unwrap().unwrap();
    let mut write = store.backend.begin_write().unwrap();
    write.remove_blob(Oid(1), tid).unwrap();
    write.put_blob(Oid(1), Tid(tid.0 ^ 1), &blob).unwrap();
    write.commit().unwrap();
    drop(store);
    Store::open_vfs(vfs).unwrap().check_blob_dir().unwrap();

    // The current revision lost its file. The older one is a kept revision,
    // or a row of a retention window.
    for days in [0, 1] {
        let vfs = MemVfs::new();
        let options = Options {
            pack_gc: false,
            pack_retention: days,
            ..Options::default()
        };
        let open = || Store::open_full(vfs.clone(), SystemClock, options.clone());
        let store = open().unwrap();
        let first = commit_blob(&store, Oid(1), Tid::ZERO, b"first");
        let mut file = store.new_blob_file().unwrap();
        file.write_all(b"second").unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store_blob(Oid(1), first, PICKLE, file).unwrap();
        if days == 0 {
            txn.keep(Oid(1), Some(first), "versions").unwrap();
        }
        txn.vote().unwrap();
        let second = txn.finish().unwrap();
        store.pack(second).unwrap();
        drop(store);
        assert!(Vfs::exists(&vfs, &blob_name(Oid(1), first)).unwrap());
        Vfs::remove(&vfs, &blob_name(Oid(1), second)).unwrap();
        open().unwrap().check_blob_dir().unwrap();
    }
}

#[test]
fn the_check_reads_the_blob_records_of_the_log_and_of_the_tables() {
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    let folded = commit_blobs(&store, 2..=3);
    store.fold().unwrap();
    let logged = commit_blobs(&store, 1..=1);
    let all = [(Oid(1), logged), (Oid(2), folded), (Oid(3), folded)];
    for limit in 0..5 {
        let keys = store.backend.first_blobs(limit).unwrap();
        assert_eq!(keys, all[..limit.min(3)], "limit {limit}");
    }

    // The process stops, and the log alone holds the only blob record.
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    let tid = commit_blobs(&store, 1..=1);
    let image = vfs.crash_now(|_| 0);
    drop(store);
    Store::open_vfs(image.durable_copy()).unwrap();
    Vfs::remove(&image, &blob_name(Oid(1), tid)).unwrap();
    write(&image, &blob_name(Oid(1), Tid(tid.0 + 1)), b"theirs");
    let blobs = Vfs::path(&image, BLOB_DIR);
    assert!(is_refusal(Store::open_vfs(image), &blobs));
}

/// A `MemVfs` that counts what a store reads in its blob directory: the
/// directories that it lists, and the entries that it gets, with the blob
/// files that it looks for.
struct Listing {
    vfs: MemVfs,
    dirs: Arc<AtomicUsize>,
    entries: Arc<AtomicUsize>,
}

impl Listing {
    fn count(&self, dir: &str, names: io::Result<Vec<String>>) -> io::Result<Vec<String>> {
        let names = names?;
        if dir.starts_with(BLOB_DIR) {
            self.dirs.fetch_add(1, Ordering::SeqCst);
            self.entries.fetch_add(names.len(), Ordering::SeqCst);
        }
        Ok(names)
    }
}

impl Vfs for Listing {
    type File = MemFile;

    fn exists(&self, name: &str) -> io::Result<bool> {
        if name.ends_with(".blob") {
            self.entries.fetch_add(1, Ordering::SeqCst);
        }
        self.vfs.exists(name)
    }

    fn open(&self, name: &str) -> io::Result<MemFile> {
        self.vfs.open(name)
    }

    fn create_new(&self, name: &str) -> io::Result<MemFile> {
        self.vfs.create_new(name)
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
        self.count(dir, self.vfs.list_files(dir))
    }

    fn list_entries(&self, dir: &str) -> io::Result<Vec<String>> {
        self.count(dir, self.vfs.list_entries(dir))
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

/// Open the store in `vfs`. Return the two counts of `Listing`.
fn listed(vfs: &MemVfs) -> (usize, usize) {
    let (dirs, entries) = (Arc::default(), Arc::default());
    let listing = Listing {
        vfs: vfs.clone(),
        dirs: Arc::clone(&dirs),
        entries: Arc::clone(&entries),
    };
    drop(Store::open_in(listing, SystemClock).unwrap());
    (dirs.load(Ordering::SeqCst), entries.load(Ordering::SeqCst))
}

#[test]
fn the_check_reads_a_bounded_number_of_entries() {
    let [small, large] = [1, 300].map(|count| {
        let vfs = MemVfs::new();
        let store = Store::open_vfs(vfs.clone()).unwrap();
        let tid = commit_blobs(&store, 1..=count);
        drop(store);
        (vfs, tid)
    });
    let usual = listed(&small.0);
    assert_eq!(usual.1, 1, "the open looks for one blob file");
    assert_eq!(listed(&large.0), usual);

    // The store lost its only file, and the tree holds more empty
    // directories than the walk lists, as after a pack.
    let (vfs, tid) = small;
    Vfs::remove(&vfs, &blob_name(Oid(1), tid)).unwrap();
    for oid in 0..=OWNER_DIRS as u64 {
        let name = blob_name(Oid(oid), tid);
        write(&vfs, &name, b"packed");
        Vfs::remove(&vfs, &name).unwrap();
    }
    assert_eq!(listed(&vfs).0, usual.0 + OWNER_DIRS);
}

#[test]
fn each_crash_image_of_a_store_with_blobs_opens() {
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    let first = commit_blob(&store, Oid(1), Tid::ZERO, b"first");
    drop(store);
    // The crash images start with a durable store that holds one blob.
    let vfs = vfs.durable_copy();
    let options = Options {
        pack_gc: false,
        ..Options::default()
    };
    let store = Store::open_full(vfs.clone(), SystemClock, options).unwrap();
    let second = commit_blob(&store, Oid(1), first, b"second");
    for n in 1..=2 {
        let mut file = store.new_blob_file().unwrap();
        file.write_all(b"restored").unwrap();
        let tid = Tid(second.0 + n);
        let mut txn = store
            .tpc_begin_restore_deferred_blobs(tid, b"", b"", b"")
            .unwrap();
        txn.restore_blob(Oid(1 + n), PICKLE, file).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
    }
    store.sync().unwrap();
    store.pack(second).unwrap();
    drop(store);
    for image in vfs.crash_images() {
        let store = Store::open_vfs(image.vfs()).unwrap_or_else(|e| panic!("{image:?}: {e}"));
        store.check_blob_dir().unwrap();
    }
}
