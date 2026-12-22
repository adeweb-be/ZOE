//! The tests of the members whose blob files cannot go into their place.

use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use super::group::tests::{created, finish_in_two_batches, length, voted, writing};
use super::{Finished, Txn};
use crate::error::{Result, ZoeError};
use crate::format::blob::{TMP_DIR, blob_name, oid_dir};
use crate::store::{Options, Store};
use crate::testing::{ManualClock, wait_until};
use crate::types::{Oid, Tid};
use crate::vfs::{DirLock, MemFile, MemVfs, Vfs, WriteFile, parent};

const PICKLE: &[u8] = b"pickle";

/// The oid of the blob that each store starts with.
const BASE: Oid = Oid(1);
/// The oid of the blob whose placement fails.
const FAILED: Oid = Oid(0x100);
/// The oid of another blob of the batch. The two oids share seven levels of
/// their directories, and `BASE` shares six of them.
const OTHER: Oid = Oid(0x101);

/// One operation of the filesystem that a placement makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    CreateFile,
    Write,
    Sync,
    SyncDir,
    Exists,
    CreateDir,
    Rename,
    SetReadOnly,
}

/// Tells if a step on a name fails.
type Fails = Box<dyn FnMut(Step, &str) -> bool + Send>;

/// The fault of a `Failing`.
#[derive(Default)]
struct Fault {
    fails: Option<Fails>,
    code: i32,
    /// The step that failed, with its name.
    hit: Option<(Step, String)>,
}

/// A `MemVfs` that fails one step of the blob store once.
#[derive(Clone, Default)]
struct Failing {
    vfs: MemVfs,
    fault: Arc<Mutex<Fault>>,
}

impl Failing {
    /// Fail the first step for which `fails` is true, with the error `code`
    /// of the system.
    fn arm(&self, code: i32, fails: impl FnMut(Step, &str) -> bool + Send + 'static) {
        *self.fault.lock().unwrap() = Fault {
            fails: Some(Box::new(fails)),
            code,
            hit: None,
        };
    }

    /// Fail the step after `steps` steps.
    fn arm_after(&self, code: i32, steps: usize) {
        let mut seen = 0;
        self.arm(code, move |_, _| {
            seen += 1;
            seen > steps
        });
    }

    /// Return the step that failed since the last `arm`.
    fn hit(&self) -> Option<(Step, String)> {
        self.fault.lock().unwrap().hit.take()
    }

    fn step(&self, step: Step, name: &str) -> io::Result<()> {
        if !name.starts_with("blobs/") {
            return Ok(());
        }
        let mut fault = self.fault.lock().unwrap();
        if fault.fails.as_mut().is_some_and(|fails| fails(step, name)) {
            fault.fails = None;
            fault.hit = Some((step, name.to_owned()));
            return Err(io::Error::from_raw_os_error(fault.code));
        }
        Ok(())
    }
}

/// A file of a `Failing`.
struct FailingFile {
    file: Box<dyn WriteFile>,
    name: String,
    vfs: Failing,
}

impl Write for FailingFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.vfs.step(Step::Write, &self.name)?;
        self.file.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl WriteFile for FailingFile {
    fn sync(&mut self) -> io::Result<()> {
        self.vfs.step(Step::Sync, &self.name)?;
        self.file.sync()
    }
}

impl Vfs for Failing {
    type File = MemFile;

    fn exists(&self, name: &str) -> io::Result<bool> {
        self.step(Step::Exists, name)?;
        Vfs::exists(&self.vfs, name)
    }

    fn open(&self, name: &str) -> io::Result<MemFile> {
        Vfs::open(&self.vfs, name)
    }

    fn create_new(&self, name: &str) -> io::Result<MemFile> {
        Vfs::create_new(&self.vfs, name)
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.step(Step::Rename, to)?;
        Vfs::rename(&self.vfs, from, to)
    }

    fn hard_link(&self, from: &str, to: &str) -> io::Result<()> {
        Vfs::hard_link(&self.vfs, from, to)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        Vfs::remove(&self.vfs, name)
    }

    fn sync_dir(&self) -> io::Result<()> {
        Vfs::sync_dir(&self.vfs)
    }

    fn sync_dir_at(&self, dir: &str) -> io::Result<()> {
        self.step(Step::SyncDir, dir)?;
        Vfs::sync_dir_at(&self.vfs, dir)
    }

    fn create_dir(&self, name: &str) -> io::Result<()> {
        self.step(Step::CreateDir, name)?;
        Vfs::create_dir(&self.vfs, name)
    }

    fn list_files(&self, dir: &str) -> io::Result<Vec<String>> {
        Vfs::list_files(&self.vfs, dir)
    }

    fn list_entries(&self, dir: &str) -> io::Result<Vec<String>> {
        Vfs::list_entries(&self.vfs, dir)
    }

    fn create_file(&self, name: &str) -> io::Result<Box<dyn WriteFile>> {
        self.step(Step::CreateFile, name)?;
        Ok(Box::new(FailingFile {
            file: Vfs::create_file(&self.vfs, name)?,
            name: name.to_owned(),
            vfs: self.clone(),
        }))
    }

    fn read_file(&self, name: &str) -> io::Result<Box<dyn Read + Send>> {
        Vfs::read_file(&self.vfs, name)
    }

    fn sync_file(&self, name: &str) -> io::Result<()> {
        Vfs::sync_file(&self.vfs, name)
    }

    fn sync_many(&self, files: &[String], dirs: &[String]) -> io::Result<()> {
        Vfs::sync_many(&self.vfs, files, dirs)
    }

    fn set_read_only(&self, name: &str) -> io::Result<()> {
        self.step(Step::SetReadOnly, name)?;
        Vfs::set_read_only(&self.vfs, name)
    }

    fn lock_dir(&self, name: &str) -> io::Result<DirLock> {
        Vfs::lock_dir(&self.vfs, name)
    }

    fn path(&self, name: &str) -> PathBuf {
        Vfs::path(&self.vfs, name)
    }
}

/// Return the bytes of the blob of `oid`.
fn contents(oid: Oid) -> Vec<u8> {
    format!("the blob of {oid:?}").into_bytes()
}

/// Stage the blob of `oid`, a new object, in `txn`.
fn stage_blob(store: &Store, txn: &mut Txn<&Store>, oid: Oid) {
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&contents(oid)).unwrap();
    txn.store_blob(oid, Tid::ZERO, PICKLE, file).unwrap();
}

/// Begin a transaction that creates `oid` with its blob, and vote.
fn voted_blob(store: &Store, oid: Oid) -> Txn<&Store> {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    stage_blob(store, &mut txn, oid);
    txn.vote().unwrap();
    txn
}

/// Begin a restore of the blob of `oid` at `tid`, and vote. A deferred
/// restore can also defer its blob.
fn restored_blob(store: &Store, tid: Tid, oid: Oid, kind: Restore) -> Txn<&Store> {
    let mut txn = match kind {
        Restore::Durable => store.tpc_begin_restore(tid, b"", b"", b""),
        Restore::Deferred => store.tpc_begin_restore_deferred(tid, b"", b"", b""),
        Restore::DeferredBlobs => store.tpc_begin_restore_deferred_blobs(tid, b"", b"", b""),
    }
    .unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&contents(oid)).unwrap();
    txn.restore_blob(oid, PICKLE, file).unwrap();
    txn.vote().unwrap();
    txn
}

/// How a restore commits.
#[derive(Clone, Copy)]
enum Restore {
    Durable,
    Deferred,
    DeferredBlobs,
}

/// Return a filesystem with a store that holds the blob of `BASE`, all
/// durable, and the tid of that blob.
fn base() -> (MemVfs, Tid) {
    let vfs = MemVfs::new();
    let store = Store::open_full(vfs.clone(), ManualClock::new(), Options::default()).unwrap();
    let tid = voted_blob(&store, BASE).finish().unwrap();
    drop(store);
    (vfs.durable_copy(), tid)
}

/// Open the store in a copy of `base`, on a clock that stands still. So
/// each new tid is the one after the tid before it.
fn open(base: &MemVfs) -> (Store, Failing) {
    let vfs = Failing {
        vfs: base.durable_copy(),
        fault: Arc::default(),
    };
    let store = Store::open_full(vfs.clone(), ManualClock::new(), Options::default()).unwrap();
    (store, vfs)
}

/// Check that `finished` is the error of the step that failed.
fn assert_fault(finished: Result<Finished>, code: i32) {
    match finished {
        Err(ZoeError::Io(error)) => assert_eq!(error.raw_os_error(), Some(code)),
        other => panic!("{other:?} is not the error of the step"),
    }
}

/// Open the store in `vfs`, the state after a crash. It must hold each
/// commit up to `last` and each blob of `blobs`. No blob file without a
/// blob record and no temporary file may stay.
fn check(vfs: &MemVfs, last: Tid, blobs: &[(Oid, Tid)], what: &str) {
    let store = Store::open_vfs(vfs.clone()).unwrap_or_else(|e| panic!("{what}: {e}"));
    assert!(store.last_transaction() >= last, "{what}: a commit is lost");
    for &(oid, tid) in blobs {
        let mut bytes = Vec::new();
        store
            .open_blob(oid, tid)
            .and_then(|mut blob| Ok(blob.read_to_end(&mut bytes)?))
            .unwrap_or_else(|e| panic!("{what}: the blob of {oid:?}: {e}"));
        assert_eq!(bytes, contents(oid), "{what}");
    }
    let mut expected: Vec<String> = [BASE, FAILED, OTHER]
        .into_iter()
        .filter_map(|oid| Some(blob_name(oid, store.load(oid).ok()?.1)))
        .collect();
    expected.sort();
    let names = vfs.names();
    let found: Vec<&String> = names
        .iter()
        .filter(|name| name.ends_with(".blob"))
        .collect();
    assert_eq!(found, expected.iter().collect::<Vec<_>>(), "{what}");
    let temp = format!("{TMP_DIR}/");
    assert!(
        !names.iter().any(|name| name.starts_with(&temp)),
        "{what}: {names:?}"
    );
}

/// Check the states that a crash now leaves, as `check` does: each prefix
/// of the pending operations lands.
fn check_now(vfs: &MemVfs, last: Tid, blobs: &[(Oid, Tid)], what: &str) {
    let mut pending = 0;
    let mut lands = 0;
    while lands <= pending {
        let image = vfs.crash_now(|n| {
            pending = n;
            lands
        });
        let what = format!("{what}, {lands} pending operations land");
        check(&image, last, blobs, &what);
        lands += 1;
    }
}

/// Fail each step of the placement of a member in turn, with the error
/// `code`. A failed sync fails the batch and halts the store. Each other
/// step fails only its member.
fn fail_each_step(code: i32) {
    let (base, base_tid) = base();
    let mut seen = Vec::new();
    loop {
        let (store, vfs) = open(&base);
        let ahead = voted(&store, store.new_oid().unwrap(), b"ahead");
        let txns = vec![ahead, voted_blob(&store, FAILED), voted_blob(&store, OTHER)];
        vfs.vfs.mark("armed");
        vfs.arm_after(code, seen.len());
        let finished = finish_in_two_batches(&store, txns, || {});
        let (step, name) = vfs.hit().unwrap();
        let [ahead, failed, other] = <[_; 3]>::try_from(finished).unwrap();
        let ahead = ahead.unwrap();
        if failed.is_ok() {
            // The placement of the member has no step left.
            break;
        }
        let what = format!("{step:?} of {name} fails with {code}");
        seen.push(step);

        // The open of a directory gives `EMFILE`, before the sync.
        let halts = step == Step::Sync || (step == Step::SyncDir && code != libc::EMFILE);
        if halts {
            for member in [failed, other] {
                assert!(matches!(member, Err(ZoeError::Io(_))), "{what}: {member:?}");
            }
            let later = voted_blob(&store, FAILED).finish();
            assert!(matches!(later, Err(ZoeError::Halted)), "{what}: {later:?}");
            check_now(&vfs.vfs, ahead.tid, &[(BASE, base_tid)], &what);
            continue;
        }
        assert_fault(failed, code);
        let other = other.unwrap();
        assert_eq!(other.previous, ahead.tid, "{what}");
        // The failed member keeps its tid from the others.
        assert_eq!(other.tid, Tid(ahead.tid.0 + 2), "{what}");
        assert!(store.load(FAILED).is_err(), "{what}");
        vfs.vfs.mark("other");
        let mut blobs = vec![(BASE, base_tid), (OTHER, other.tid)];
        check_now(&vfs.vfs, other.tid, &blobs, &what);

        // The same blob goes into the same directory in a later commit.
        let later = voted_blob(&store, FAILED).finish_after().unwrap();
        assert_eq!(later.previous, other.tid, "{what}");
        vfs.vfs.mark("later");
        blobs.push((FAILED, later.tid));
        check_now(&vfs.vfs, later.tid, &blobs, &what);
        assert!(store.locks.is_empty());

        // The last step leaves the most files. Its run checks each crash
        // image.
        if step == Step::SyncDir && name == oid_dir(FAILED) {
            for image in vfs.vfs.crash_images() {
                let (last, blobs) = if image.is_after("later") {
                    (later.tid, &blobs[..])
                } else if image.is_after("other") {
                    (other.tid, &blobs[..2])
                } else if image.is_after("armed") {
                    (base_tid, &blobs[..1])
                } else {
                    continue;
                };
                check(&image.vfs(), last, blobs, &format!("{what}, {image:?}"));
            }
        }
    }
    seen.sort();
    seen.dedup();
    let steps = [
        Step::CreateFile,
        Step::Write,
        Step::Sync,
        Step::SyncDir,
        Step::Exists,
        Step::CreateDir,
        Step::Rename,
        Step::SetReadOnly,
    ];
    assert_eq!(seen, steps);
}

#[test]
fn a_placement_without_a_free_descriptor_fails_only_its_member() {
    fail_each_step(libc::EMFILE);
}

#[test]
fn a_failed_sync_of_a_placement_halts_the_store() {
    fail_each_step(libc::EIO);
}

/// Commit a member that hands off the lock of a `Length` and whose blob
/// file cannot go into its place. A second member merges onto the length.
/// It joins the batch of the first one when `together` is true, else a
/// later batch.
fn merge_onto_a_failed_placement(together: bool) {
    let (base, _) = base();
    let (store, vfs) = open(&base);
    let (oid, read) = created(&store, &length(0));
    let ahead = voted(&store, store.new_oid().unwrap(), b"ahead");
    let mut first = writing(&store, oid, read, &length(1));
    stage_blob(&store, &mut first, FAILED);
    first.vote().unwrap();
    let (first, second) = thread::scope(|scope| {
        let second = scope.spawn(|| {
            let mut txn = writing(&store, oid, read, &length(1));
            txn.vote().map(|()| txn)
        });
        wait_until(|| store.locks.waiting(oid) == 1);
        let sequencer = store.lock_sequencer();
        let joined = store.group.joined();
        let ahead = scope.spawn(move || ahead.finish());
        wait_until(|| store.group.leading());
        vfs.arm(libc::EMFILE, |step, _| step == Step::SetReadOnly);
        let first = scope.spawn(move || first.finish_after());
        let second = second.join().unwrap().unwrap();
        assert_eq!(second.natively_resolved(), [oid]);
        wait_until(|| store.group.joined() == joined + 2);
        if together {
            let second = scope.spawn(move || second.finish());
            wait_until(|| store.group.joined() == joined + 3);
            drop(sequencer);
            ahead.join().unwrap().unwrap();
            (first.join().unwrap(), second.join().unwrap())
        } else {
            drop(sequencer);
            ahead.join().unwrap().unwrap();
            (first.join().unwrap(), second.finish())
        }
    });
    assert!(vfs.hit().is_some());
    assert_fault(first, libc::EMFILE);
    assert!(matches!(second, Err(ZoeError::Protocol(_))), "{second:?}");
    assert_eq!(store.load(oid).unwrap(), (length(0), read));
    assert!(store.locks.is_empty());

    // The store goes on.
    let last = store.last_transaction();
    let mut later = writing(&store, oid, read, &length(1));
    later.vote().unwrap();
    let later = later.finish_after().unwrap();
    assert_eq!(later.previous, last);
    assert_eq!(store.load(oid).unwrap(), (length(1), later.tid));
}

#[test]
fn a_member_of_the_batch_that_merged_onto_a_failed_placement_fails() {
    merge_onto_a_failed_placement(true);
}

#[test]
fn a_member_of_a_later_batch_that_merged_onto_a_failed_placement_fails() {
    merge_onto_a_failed_placement(false);
}

#[test]
fn the_tid_of_a_failed_placement_is_free_only_after_the_next_open() {
    let (base, base_tid) = base();
    let (store, vfs) = open(&base);
    let tid = Tid(base_tid.0 + 5);
    let failed = restored_blob(&store, tid, FAILED, Restore::Durable);
    vfs.arm(libc::EMFILE, |step, _| step == Step::SetReadOnly);
    assert_fault(failed.finish_after(), libc::EMFILE);
    assert_eq!(store.last_transaction(), base_tid);
    // The blob file stays in the tree under the tid.
    assert!(vfs.vfs.names().contains(&blob_name(FAILED, tid)));
    let again = restored_blob(&store, tid, FAILED, Restore::Durable).finish();
    assert!(matches!(again, Err(ZoeError::Protocol(_))), "{again:?}");
    let later = voted_blob(&store, OTHER).finish_after().unwrap();
    assert_eq!((later.previous, later.tid), (base_tid, Tid(tid.0 + 1)));
    drop(store);

    let (store, vfs) = open(&base);
    let failed = restored_blob(&store, tid, FAILED, Restore::Durable);
    vfs.arm(libc::EMFILE, |step, _| step == Step::SetReadOnly);
    assert_fault(failed.finish_after(), libc::EMFILE);
    drop(store);
    let store = Store::open_vfs(vfs.vfs.clone()).unwrap();
    assert_eq!(
        restored_blob(&store, tid, FAILED, Restore::Durable)
            .finish()
            .unwrap(),
        tid
    );
    drop(store);
    check_now(
        &vfs.vfs,
        tid,
        &[(BASE, base_tid), (FAILED, tid)],
        "restored",
    );
}

#[test]
fn a_batch_with_no_member_left_does_not_cover_the_deferred_commits() {
    let (base, base_tid) = base();
    let (store, vfs) = open(&base);
    restored_blob(&store, Tid(base_tid.0 + 1), OTHER, Restore::Deferred)
        .finish()
        .unwrap();
    let failed = voted_blob(&store, FAILED);
    vfs.arm(libc::EMFILE, |step, _| step == Step::CreateFile);
    assert_fault(failed.finish_after(), libc::EMFILE);
    // A crash loses the deferred commit, and its blob file goes with it.
    check_now(&vfs.vfs, base_tid, &[(BASE, base_tid)], "no member left");
}

#[test]
fn waiting_blobs_sync_a_level_that_a_failed_placement_left() {
    let (base, base_tid) = base();
    let (store, vfs) = open(&base);
    let failed = voted_blob(&store, FAILED);
    // The placement creates the level that the two oids share, and does not
    // sync its parent.
    let level = parent(&oid_dir(FAILED)).to_owned();
    let above = parent(&level).to_owned();
    vfs.arm(libc::EMFILE, move |step, name| {
        step == Step::SyncDir && name == above
    });
    assert_fault(failed.finish_after(), libc::EMFILE);
    assert!(Vfs::exists(&vfs.vfs, &level).unwrap());

    let tid = Tid(base_tid.0 + 5);
    restored_blob(&store, tid, OTHER, Restore::DeferredBlobs)
        .finish()
        .unwrap();
    store.sync().unwrap();
    check_now(&vfs.vfs, tid, &[(BASE, base_tid), (OTHER, tid)], "synced");
}

#[test]
fn a_clear_delta_of_a_failed_placement_clears_nothing() {
    const CATALOG: Oid = Oid(42);
    const INDEX: &str = "SearchableText";
    let (base, _) = base();
    let (store, vfs) = open(&base);
    let snapshot = || Tid(store.last_transaction().0 + 1);
    let text = || store.text_before(CATALOG, INDEX, 1, snapshot()).unwrap();
    let clear = || {
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.text_clear(CATALOG, INDEX).unwrap();
        txn
    };
    let mut first = clear();
    first.vote().unwrap();
    first.finish().unwrap();
    let mut set = store.tpc_begin(b"", b"", b"").unwrap();
    set.text_set(CATALOG, INDEX, 1, "en", "a text", snapshot())
        .unwrap();
    set.vote().unwrap();
    set.finish().unwrap();
    // The read keeps the clear deltas of the index in memory.
    let live = text();
    assert!(live.is_some());

    let mut failed = clear();
    stage_blob(&store, &mut failed, FAILED);
    failed.vote().unwrap();
    vfs.arm(libc::EMFILE, |step, _| step == Step::CreateFile);
    assert_fault(failed.finish_after(), libc::EMFILE);
    // The snapshot of the next read is after the tid of the failed member.
    created(&store, b"later");
    assert_eq!(text(), live);
}
