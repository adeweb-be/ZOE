//! The observer of a store: a hook for the metrics of a skin.
//!
//! The core calls the observer of a store after a sync of a commit batch,
//! at the end of each vote that takes locks, after a finish that handed off
//! locks, and after each call that takes early write-intent locks. The core
//! keeps no metric and has no metrics dependency: the skin counts what it
//! gets. Each method has a default that does nothing.

use std::sync::Arc;
use std::time::Duration;

use crate::store::Store;

/// What a store tells its observer. The calls come from the threads that
/// commit, so a method must be fast and must not block. A method must not
/// panic: the leader of a batch calls `batch_synced` before it gives the
/// members of the batch their outcomes and wakes the waiting finishes. A
/// panic there halts the store.
pub trait Observer: Send + Sync {
    /// One backend commit, with one sync, made `commits` commits durable.
    /// The leader of the batch calls it after it released the commit
    /// sequencer.
    fn batch_synced(&self, commits: usize) {
        let _ = commits;
    }

    /// A vote spent `wait` to take its locks, measured on the monotonic
    /// time of the store clock (`Clock::monotonic`), with its waits for the
    /// durability of commits in flight (ADR 0044). A vote that waited past
    /// the lock timeout calls it too.
    fn locks_acquired(&self, wait: Duration) {
        let _ = wait;
    }

    /// The finish of a transaction handed `locks` locks to the votes at the
    /// head of their queues (ADR 0044). The finish calls it after its
    /// commit is durable or failed.
    fn locks_handed_off(&self, locks: usize) {
        let _ = locks;
    }

    /// An intent owner took `locks` early write-intent locks in one call
    /// (ADR 0045), after a wait of `wait` on the monotonic time of the store
    /// clock. A call that failed calls it with 0 locks.
    fn intent_locks_acquired(&self, locks: usize, wait: Duration) {
        let _ = (locks, wait);
    }

    /// One slice of the fold wrote `commits` commits of the log, `bytes`
    /// bytes of log entries, into the tables in one backend write, which
    /// took `duration` on the monotonic time of the store clock (ADR 0056).
    /// The thread of the fold calls it after the backend commit of the
    /// slice.
    fn slice_folded(&self, commits: usize, bytes: u64, duration: Duration) {
        let _ = (commits, bytes, duration);
    }

    /// The leader of a commit batch waited `wait` for the fold, on the
    /// monotonic time of the store clock: the backlog was full, or the
    /// batch goes into the tables and waited for an empty backlog (ADR
    /// 0056). The leader calls it after the wait.
    fn backlog_waited(&self, wait: Duration) {
        let _ = wait;
    }

    /// A release logged `locks` locks held longer than `lock-warn`. The
    /// thread that released them calls it after the release and its log
    /// lines.
    fn long_locks(&self, locks: u64) {
        let _ = locks;
    }

    /// A transaction that was open longer than `transaction-warn` ended,
    /// and the store logged it. The thread that ends the transaction calls
    /// it after the log line.
    fn slow_transaction(&self) {}
}

impl Store {
    /// Give the store its observer. Only the first call sets it. Return
    /// false when the store has an observer already.
    pub fn set_observer(&self, observer: Arc<dyn Observer>) -> bool {
        if self.group.observer.set(Arc::clone(&observer)).is_err() {
            return false;
        }
        // The fold of the log tells the observer of its slices.
        self.backend.set_observer(observer);
        true
    }

    /// Return the observer of the store, if it has one.
    pub(crate) fn observer(&self) -> Option<&dyn Observer> {
        self.group.observer.get().map(|observer| &**observer)
    }
}

/// A stopwatch on the monotonic time of the store clock, for the
/// observer. A store without an observer reads no clock for it. The
/// monotonic time is the time of the lock timeout, so a simulator gives it
/// on simulated time.
pub(crate) struct Stopwatch<'s> {
    store: &'s Store,
    started: Option<Duration>,
}

impl<'s> Stopwatch<'s> {
    /// Start a stopwatch on the clock of `store`.
    pub(crate) fn start(store: &'s Store) -> Self {
        let started = store.observer().map(|_| store.clock.monotonic());
        Stopwatch { store, started }
    }

    /// Return the time since the start, or `None` when the store has no
    /// observer.
    pub(crate) fn elapsed(&self) -> Option<Duration> {
        self.started
            .map(|started| self.store.clock.monotonic().saturating_sub(started))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::types::Tid;
    use crate::vfs::MemVfs;

    /// An observer that keeps what it gets.
    #[derive(Default)]
    struct Kept {
        batches: Mutex<Vec<usize>>,
        waits: Mutex<Vec<Duration>>,
        long_locks: Mutex<Vec<u64>>,
        slow_transactions: Mutex<usize>,
    }

    impl Observer for Kept {
        fn batch_synced(&self, commits: usize) {
            self.batches.lock().unwrap().push(commits);
        }

        fn locks_acquired(&self, wait: Duration) {
            self.waits.lock().unwrap().push(wait);
        }

        fn long_locks(&self, locks: u64) {
            self.long_locks.lock().unwrap().push(locks);
        }

        fn slow_transaction(&self) {
            *self.slow_transactions.lock().unwrap() += 1;
        }
    }

    #[test]
    fn the_observer_gets_each_batch_and_each_lock_acquisition() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let kept = Arc::new(Kept::default());
        assert!(store.set_observer(kept.clone()));
        assert!(!store.set_observer(Arc::new(Kept::default())));

        let oid = store.new_oid().unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, b"a").unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        assert_eq!(*kept.batches.lock().unwrap(), [1]);
        assert_eq!(kept.waits.lock().unwrap().len(), 1);

        // A vote that fails on a stale serial took its locks. Its
        // transaction syncs nothing.
        let mut stale = store.tpc_begin(b"", b"", b"").unwrap();
        stale.store(oid, Tid::ZERO, b"b").unwrap();
        assert!(stale.vote().is_err());
        assert_eq!(kept.waits.lock().unwrap().len(), 2);
        assert_eq!(*kept.batches.lock().unwrap(), [1]);
    }

    #[test]
    fn a_wait_past_the_lock_timeout_is_observed_with_its_length() {
        let mut store = Store::open_vfs(MemVfs::new()).unwrap();
        store.lock_timeout = Duration::from_millis(50);
        let kept = Arc::new(Kept::default());
        store.set_observer(kept.clone());
        let oid = store.new_oid().unwrap();
        let mut holder = store.tpc_begin(b"", b"", b"").unwrap();
        holder.store(oid, Tid::ZERO, b"a").unwrap();
        holder.vote().unwrap();

        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let mut waiter = store.tpc_begin(b"", b"", b"").unwrap();
                    waiter.store(oid, Tid::ZERO, b"b").unwrap();
                    assert!(waiter.vote().is_err());
                })
                .join()
                .unwrap();
        });
        let waits = kept.waits.lock().unwrap();
        assert_eq!(waits.len(), 2);
        assert!(waits[1] >= Duration::from_millis(50), "{waits:?}");
    }

    #[test]
    fn the_observer_gets_the_long_locks_and_the_slow_transactions() {
        let (store, clock) = crate::testing::open_with_clock(crate::store::Options {
            lock_warn: Some(Duration::from_secs(1)),
            transaction_warn: Some(Duration::from_secs(1)),
            ..crate::store::Options::default()
        });
        let kept = Arc::new(Kept::default());
        store.set_observer(kept.clone());
        let (a, b) = (store.new_oid().unwrap(), store.new_oid().unwrap());

        // A quick commit tells nothing.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(a, Tid::ZERO, b"a").unwrap();
        txn.vote().unwrap();
        let serial = txn.finish().unwrap();
        assert!(kept.long_locks.lock().unwrap().is_empty());
        assert_eq!(*kept.slow_transactions.lock().unwrap(), 0);

        // Two locks held past lock-warn, released by a finish.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(a, serial, b"b").unwrap();
        txn.store(b, Tid::ZERO, b"b").unwrap();
        txn.vote().unwrap();
        clock.advance(Duration::from_secs(2));
        txn.finish().unwrap();
        assert_eq!(*kept.long_locks.lock().unwrap(), [2]);
        assert_eq!(*kept.slow_transactions.lock().unwrap(), 1);

        // One lock held past lock-warn, released by an abort.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(b, store.load(b).unwrap().1, b"c").unwrap();
        txn.vote().unwrap();
        clock.advance(Duration::from_secs(2));
        txn.abort();
        assert_eq!(*kept.long_locks.lock().unwrap(), [2, 1]);
        assert_eq!(*kept.slow_transactions.lock().unwrap(), 2);
    }
}
