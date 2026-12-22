//! Acceptance test of a spare segment of the write-ahead log that cannot be
//! prepared (ADR 0056, sections 6 and 20; N1, N2).
//!
//! The fold prepares the next spare while the current segment still has
//! room, and no commit depends on that file. So a preparation that fails,
//! at any of its steps, does not halt the store: the finishes go on in the
//! current segment, the failed file goes, and the fold tries again after a
//! pause that doubles from 1 to 60 seconds, with one WARN event for each
//! failure. An entry that needs a spare that cannot be prepared halts the
//! store. No crash image loses an acknowledged commit.
//!
//! The time of the store moves only when a test moves it.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use support::{MeteredVfs, SpareStep, wal};
use zoe_core::testing::{self, commit, new_oid, try_commit, wait_until};
use zoe_core::vfs::{MemVfs, Vfs};
use zoe_core::{Clock, Oid, Options, Store, SystemClock, Tid, Waiter, WriteLog, ZoeError};

/// The size of a segment in the tests. The entries of `new_object` fill it
/// after 12 to 15 commits, and half of it after 6 to 8.
const SEGMENT: u64 = 16 << 10;

/// The size of the pickle of `new_object`.
const RECORD: usize = 1 << 10;

/// Commits that pass half of a segment and leave room for three more.
const PAST_HALF: usize = 9;

/// The pause after the first preparation that failed.
const FIRST_PAUSE: Duration = Duration::from_secs(1);

/// A clock whose monotonic time moves only when the test moves it. A wait
/// also ends when its time passes on the clock of the system: the caller
/// then finds that no time passed on this clock, and waits again.
#[derive(Clone, Default)]
struct SteppedClock(Arc<Stepped>);

#[derive(Default)]
struct Stepped {
    time: Mutex<Duration>,
    waiters: Mutex<Vec<Arc<dyn Waiter>>>,
    waits: AtomicUsize,
}

/// A waiter of a `SteppedClock`.
struct SteppedWaiter {
    inner: Arc<dyn Waiter>,
    clock: Arc<Stepped>,
}

impl Clock for SteppedClock {
    fn now(&self) -> SystemTime {
        SystemClock.now()
    }

    fn monotonic(&self) -> Duration {
        *self.0.time.lock().unwrap()
    }

    fn waiter(&self) -> Arc<dyn Waiter> {
        let inner = SystemClock.waiter();
        self.0.waiters.lock().unwrap().push(Arc::clone(&inner));
        Arc::new(SteppedWaiter {
            inner,
            clock: Arc::clone(&self.0),
        })
    }
}

impl Waiter for SteppedWaiter {
    fn wait(&self, timeout: Duration) {
        self.clock.waits.fetch_add(1, Ordering::SeqCst);
        self.inner.wait(timeout);
    }

    fn wake(&self) {
        self.inner.wake();
    }
}

impl SteppedClock {
    /// Move the time forward by `by`, then let the fold see it.
    fn advance(&self, by: Duration) {
        *self.0.time.lock().unwrap() += by;
        self.settle();
    }

    /// Wait until the fold ran one whole turn. The first wait can end a turn
    /// that ran at the call, so the second one ends a turn that began after
    /// it. Only the fold waits in these tests.
    fn settle(&self) {
        for _ in 0..2 {
            let waits = self.0.waits.load(Ordering::SeqCst);
            for waiter in self.0.waiters.lock().unwrap().iter() {
                waiter.wake();
            }
            wait_until(|| self.0.waits.load(Ordering::SeqCst) > waits);
        }
    }
}

/// Settings under which no fold starts by itself, by size or by age.
fn settings(segment_bytes: u64) -> WriteLog {
    WriteLog {
        segment_bytes,
        fold_bytes: 1 << 40,
        fold_age: Duration::from_secs(1 << 30),
        backlog_bytes: 1 << 41,
        ..WriteLog::default()
    }
}

fn options(segment_bytes: u64) -> Options {
    Options {
        write_log: settings(segment_bytes),
        ..Options::default()
    }
}

fn open(vfs: &MeteredVfs, clock: &SteppedClock, segment_bytes: u64) -> Store {
    Store::open_full(vfs.clone(), clock.clone(), options(segment_bytes)).unwrap()
}

/// Commit a new object with a record of `size` bytes.
fn new_object(store: &Store, size: usize) -> (Oid, Tid) {
    let oid = new_oid(store);
    (oid, commit(store, oid, Tid::ZERO, &vec![7; size]))
}

/// Check that `store` holds each commit of `commits`.
fn check(store: &Store, commits: &[(Oid, Tid)]) {
    for &(oid, tid) in commits {
        assert_eq!(store.load(oid).unwrap().1, tid, "{oid:?}");
    }
}

/// Open the store in `vfs` again and check that it holds `commits`.
fn check_reopened(vfs: &MemVfs, commits: &[(Oid, Tid)]) {
    let store = Store::open_full(vfs.clone(), SystemClock, options(SEGMENT)).unwrap();
    check(&store, commits);
}

#[test]
fn a_spare_that_cannot_be_prepared_does_not_halt_the_store() {
    for step in SpareStep::ALL {
        let (metered, clock) = (MeteredVfs::default(), SteppedClock::default());
        let store = open(&metered, &clock, SEGMENT);
        let files = || metered.vfs.list_files("wal").unwrap();
        metered.meter.fail_spares(step, "no spare");
        let mut commits: Vec<_> = (0..PAST_HALF).map(|_| new_object(&store, RECORD)).collect();
        wait_until(|| metered.meter.spare_failures() > 0);

        // The fold still folds, and the finishes go on.
        store.fold().unwrap_or_else(|e| panic!("{step:?}: {e}"));
        assert_eq!(store.backlog_bytes(), 0, "{step:?}");
        commits.push(new_object(&store, RECORD));
        // Each of these finishes wakes the fold. It does not try again
        // before its time, and the failed file is gone.
        clock.settle();
        assert_eq!(metered.meter.spare_failures(), 1, "{step:?}");
        assert_eq!(files().len(), 1, "{step:?}: {:?}", files());

        // The next try prepares the spare, and the log rotates into it.
        metered.meter.repair_spares();
        clock.advance(FIRST_PAUSE);
        assert_eq!(files().len(), 2, "{step:?}: {:?}", files());
        assert_eq!(wal::files(&metered.vfs).len(), 2, "{step:?}");
        commits.extend((0..PAST_HALF).map(|_| new_object(&store, RECORD)));
        let (first, last) = (commits[0].1, commits.last().unwrap().1);
        let segment = |tid| wal::find(&metered.vfs, tid).unwrap().0;
        assert_ne!(segment(first), segment(last), "{step:?}");
        check(&store, &commits);
        drop(store);
        check_reopened(&metered.vfs, &commits);
    }
}

#[test]
fn the_fold_tries_again_after_a_pause_that_doubles_and_logs_each_failure() {
    const ERROR: &str = "the disk of the test of the pauses is full";
    testing::capture_events();
    let (metered, clock) = (MeteredVfs::default(), SteppedClock::default());
    let store = open(&metered, &clock, SEGMENT);
    metered.meter.fail_spares(SpareStep::Create, ERROR);
    for _ in 0..PAST_HALF {
        new_object(&store, RECORD);
    }
    clock.settle();
    assert_eq!(metered.meter.spare_failures(), 1);

    let pauses = [1, 2, 4, 8, 16, 32, 60, 60];
    let instant = Duration::from_millis(1);
    for (n, pause) in pauses.into_iter().enumerate() {
        clock.advance(Duration::from_secs(pause) - instant);
        assert_eq!(metered.meter.spare_failures(), n + 1, "before {pause} s");
        clock.advance(instant);
        assert_eq!(metered.meter.spare_failures(), n + 2, "after {pause} s");
    }

    let logged: Vec<u64> = testing::events()
        .iter()
        .filter(|event| {
            let error = event.fields.get("error");
            error.is_some_and(|error| error.contains(ERROR))
        })
        .map(|event| {
            assert_eq!(event.level, tracing::Level::WARN);
            assert!(event.message().contains("could not prepare a spare"));
            event.number("retry_seconds").unwrap()
        })
        .collect();
    assert_eq!(logged[..pauses.len()], pauses);
    assert_eq!(logged.len(), pauses.len() + 1);
}

#[test]
fn an_entry_that_needs_a_spare_that_cannot_be_prepared_halts_the_store() {
    let (metered, clock) = (MeteredVfs::default(), SteppedClock::default());
    let store = open(&metered, &clock, SEGMENT);
    metered.meter.fail_spares(SpareStep::Create, "no spare");
    let mut commits = Vec::new();
    loop {
        // The fold ends its turn, a preparation that fails included, before
        // the next finish.
        clock.settle();
        let oid = new_oid(&store);
        match try_commit(&store, oid, Tid::ZERO, &[7; RECORD]) {
            Ok(tid) => commits.push((oid, tid)),
            Err(_) => break,
        }
        assert!(commits.len() < 100, "the segment never fills");
    }
    // The next entry did not fit the current segment.
    let (_, last) = wal::find(&metered.vfs, commits.last().unwrap().1).unwrap();
    assert!(
        last.end() + (last.end() - last.offset) > SEGMENT,
        "the store halted while the segment had room, after {} commits",
        commits.len()
    );
    let next = new_oid(&store);
    assert!(matches!(
        try_commit(&store, next, Tid::ZERO, b"refused"),
        Err(ZoeError::Halted)
    ));
    check(&store, &commits);

    metered.meter.repair_spares();
    drop(store);
    check_reopened(&metered.vfs, &commits);
}

#[test]
fn every_crash_image_after_a_spare_that_failed_keeps_each_acknowledged_commit() {
    // Two entries fill a segment of this size, and the second one passes
    // half of it.
    const SMALL: u64 = 4096;
    for step in SpareStep::ALL {
        let vfs = MemVfs::new();
        drop(Store::open_full(vfs.clone(), SystemClock, options(SMALL)).unwrap());
        let metered = MeteredVfs::over(vfs.durable_copy());
        let clock = SteppedClock::default();
        let store = open(&metered, &clock, SMALL);
        metered.meter.fail_spares(step, "no spare");
        let mut commits = Vec::new();
        for n in 0..4 {
            if n == 2 {
                // The first try failed. The second one passes, and the next
                // entry takes its spare.
                clock.settle();
                assert_eq!(metered.meter.spare_failures(), 1, "{step:?}");
                metered.meter.repair_spares();
                clock.advance(FIRST_PAUSE);
            }
            commits.push(new_object(&store, 1500));
            metered.vfs.mark(&format!("acknowledged {n}"));
        }
        clock.settle();
        let images = metered.vfs.crash_images();
        drop(store);

        assert!(images.iter().any(|image| image.is_after("acknowledged 3")));
        for image in &images {
            let store = Store::open_full(image.vfs(), SystemClock, options(SMALL))
                .unwrap_or_else(|e| panic!("{step:?}: {image:?} does not open: {e}"));
            let held: Vec<bool> = commits
                .iter()
                .map(|&(oid, tid)| match store.load(oid) {
                    Ok((_, serial)) => {
                        assert_eq!(serial, tid, "{step:?}: {image:?}");
                        true
                    }
                    Err(ZoeError::NotFound { .. }) => false,
                    Err(e) => panic!("{step:?}: {image:?}: {e}"),
                })
                .collect();
            assert!(
                held.is_sorted_by(|a, b| a >= b),
                "{step:?}: {image:?}: {held:?}"
            );
            for (n, &held) in held.iter().enumerate() {
                let acknowledged = image.is_after(&format!("acknowledged {n}"));
                assert!(
                    held || !acknowledged,
                    "{step:?}: {image:?}: commit {n} is lost"
                );
            }
        }
    }
}
