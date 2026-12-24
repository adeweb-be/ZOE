//! Acceptance test of the write errors of the log: a growth of a segment
//! hides no write error from a commit.
//!
//! The fold grows the segment of the current use while the leader appends
//! to it. Linux reports a writeback error once to each open of a file. The
//! file system of this test does the same, for a write that the operating
//! system took and the disk refused. The sync of the growth comes between
//! the write of an entry and its sync. The finish of that entry must fail,
//! so no client gets an acknowledgement for it.

mod common;

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, ThreadId};
use std::time::Duration;

use common::stores::held_options;
use zoe_core::testing::{commit_all, new_oid, try_commit};
use zoe_core::vfs::{DirLock, MemFile, MemVfs, Vfs, WriteFile};
use zoe_core::{Oid, Store, SystemClock, Tid, ZoeError};

/// The step of the race between the growth and the commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    /// No growth waits.
    Idle,
    /// The next growth of a segment waits for an entry.
    Armed,
    /// The growth of this thread waits for the write of an entry.
    Growing,
    /// The entry is written, and the disk refused it.
    Written,
    /// The growth has synced the segment.
    Synced,
}

#[derive(Debug)]
struct Race {
    step: Mutex<(Step, Option<ThreadId>)>,
    changed: Condvar,
    /// The write errors of each file until now.
    errors: Mutex<HashMap<String, Arc<AtomicU64>>>,
}

impl Race {
    fn new() -> Self {
        Self {
            step: Mutex::new((Step::Idle, None)),
            changed: Condvar::new(),
            errors: Mutex::new(HashMap::new()),
        }
    }

    fn set(&self, step: Step) {
        self.step.lock().unwrap().0 = step;
        self.changed.notify_all();
    }

    /// Wait until the race is at `step` or after it.
    fn wait(&self, step: Step) {
        let guard = self.step.lock().unwrap();
        let (guard, _) = self
            .changed
            .wait_timeout_while(guard, Duration::from_secs(30), |now| now.0 < step)
            .unwrap();
        assert!(guard.0 >= step, "the race stays at {:?}", guard.0);
    }
}

/// A directory in memory whose files report a write error once to each
/// open.
#[derive(Clone)]
struct OnceEach {
    vfs: MemVfs,
    race: Arc<Race>,
}

#[derive(Debug)]
struct OnceEachFile {
    file: MemFile,
    log: bool,
    race: Arc<Race>,
    /// The errors of the file, and those that this open reported.
    errors: Arc<AtomicU64>,
    seen: AtomicU64,
}

impl redb::StorageBackend for OnceEachFile {
    fn len(&self) -> Result<u64, redb::BackendError> {
        self.file.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), redb::BackendError> {
        self.file.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), redb::BackendError> {
        if self.log {
            let mut step = self.race.step.lock().unwrap();
            if step.0 == Step::Armed {
                *step = (Step::Growing, Some(thread::current().id()));
                drop(step);
                self.race.changed.notify_all();
                self.race.wait(Step::Written);
            }
        }
        self.file.set_len(len)
    }

    fn sync_data(&self) -> Result<(), redb::BackendError> {
        let (step, growth) = *self.race.step.lock().unwrap();
        let grows = growth == Some(thread::current().id());
        if self.log && step == Step::Written && !grows {
            self.race.wait(Step::Synced);
        }
        let errors = self.errors.load(Ordering::SeqCst);
        let failed = self.seen.swap(errors, Ordering::SeqCst) < errors;
        if self.log && step == Step::Written && grows {
            self.race.set(Step::Synced);
        }
        if failed {
            return Err(io::Error::other("an injected writeback error").into());
        }
        self.file.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), redb::BackendError> {
        self.file.write(offset, data)?;
        let step = *self.race.step.lock().unwrap();
        if self.log && step.0 == Step::Growing && step.1 != Some(thread::current().id()) {
            self.errors.fetch_add(1, Ordering::SeqCst);
            self.race.set(Step::Written);
        }
        Ok(())
    }

    fn close(&self) -> Result<(), redb::BackendError> {
        self.file.close()
    }
}

impl OnceEach {
    fn wrap(&self, name: &str, file: MemFile) -> OnceEachFile {
        let mut errors = self.race.errors.lock().unwrap();
        let errors = Arc::clone(errors.entry(name.to_owned()).or_default());
        OnceEachFile {
            file,
            log: name.ends_with(".wal"),
            race: Arc::clone(&self.race),
            seen: AtomicU64::new(errors.load(Ordering::SeqCst)),
            errors,
        }
    }
}

impl Vfs for OnceEach {
    type File = OnceEachFile;

    fn exists(&self, name: &str) -> io::Result<bool> {
        self.vfs.exists(name)
    }

    fn open(&self, name: &str) -> io::Result<OnceEachFile> {
        Ok(self.wrap(name, self.vfs.open(name)?))
    }

    fn open_log(&self, name: &str) -> io::Result<OnceEachFile> {
        Ok(self.wrap(name, self.vfs.open_log(name)?))
    }

    fn create_new(&self, name: &str) -> io::Result<OnceEachFile> {
        Ok(self.wrap(name, self.vfs.create_new(name)?))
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

    fn read_file(&self, name: &str) -> io::Result<Box<dyn io::Read + Send>> {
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

#[test]
fn a_growth_hides_no_write_error_from_a_commit() {
    let vfs = OnceEach {
        vfs: MemVfs::new(),
        race: Arc::new(Race::new()),
    };
    let race = Arc::clone(&vfs.race);
    let store = Store::open_full(vfs, SystemClock, held_options()).unwrap();
    let oid = new_oid(&store);

    // Commits of 200 KB in small records, until the fold wants to grow the
    // segment.
    race.set(Step::Armed);
    let others: Vec<Oid> = (0..10).map(|_| new_oid(&store)).collect();
    let mut commits = 0;
    let mut tid = Tid::ZERO;
    while race.step.lock().unwrap().0 == Step::Armed {
        let writes: Vec<_> = others
            .iter()
            .map(|&o| (o, tid, vec![7; 20 << 10]))
            .collect();
        tid = commit_all(&store, &writes);
        commits += 1;
        assert!(commits < 400, "no growth after {commits} commits");
        thread::sleep(Duration::from_millis(1));
    }

    // The disk refuses this entry. The growth syncs before the commit does.
    let finished = try_commit(&store, oid, Tid::ZERO, b"refused");
    race.wait(Step::Synced);
    assert!(
        finished.is_err(),
        "the commit was acknowledged: {finished:?}"
    );
    // The store halts: it acknowledges no later commit.
    assert_eq!(store.last_transaction(), tid);
    assert!(matches!(
        try_commit(&store, oid, Tid::ZERO, b"later"),
        Err(ZoeError::Halted)
    ));
}
