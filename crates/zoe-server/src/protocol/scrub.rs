//! The scrub of the stores on a schedule (N13).
//!
//! With a scrub interval, the server walks each store with
//! `Store::scrub`, one store after the other, on a thread of its own: never
//! on the read pool and never on a thread of the runtime. The first walk
//! starts one interval after the start of the server, and each next one
//! one interval after the end of the one before. A walk reads at most the
//! scrub rate in bytes in a second: it waits after each chunk until the
//! rate lets it read on.
//!
//! A walk logs each fault at ERROR, once, with the storage, the key space
//! and the key, never a payload. It adds the frames that it reads to
//! `zoe_scrub_frames_total`. A whole walk sets `zoe_scrub_faults` and
//! `zoe_scrub_last_end_seconds`.
//!
//! The thread keeps only weak references to the stores between two walks,
//! and a strong one during the walk of a store. The stop of the server
//! ends a walk after its current chunk, and waits for the thread before the
//! stores close.

use std::ops::ControlFlow;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex, PoisonError, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use zoe_core::{Pace, Progress, Scrubbed, Store};

use super::metrics::Metrics;
use super::{NamedStorage, Storages};

/// A store that the scrub walks.
pub(crate) struct Target {
    name: String,
    store: Weak<Store>,
    metrics: Arc<Metrics>,
}

/// Return each store of `storages`, with its name and its metrics. The
/// scrub writes nothing, so it walks the read-only stores too.
pub(crate) fn stores(storages: &Storages) -> Vec<Target> {
    let storages = storages.storages.iter();
    storages.map(|storage| target(storage)).collect()
}

/// Return the store of `storage`, with its name and its metrics.
pub(crate) fn target(storage: &NamedStorage) -> Target {
    Target {
        name: storage.name.clone(),
        store: Arc::downgrade(&storage.store),
        metrics: Arc::clone(&storage.metrics),
    }
}

/// The stop of the thread of the scrub.
#[derive(Default)]
struct Stop {
    stopped: Mutex<bool>,
    wake: Condvar,
}

impl Stop {
    /// Stop the thread and wake it.
    fn set(&self) {
        *self.stopped.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.wake.notify_all();
    }

    /// Wait for `time`, or until the stop. Return true on the stop.
    fn wait(&self, time: Duration) -> bool {
        let deadline = Instant::now().checked_add(time);
        let mut stopped = self.stopped.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if *stopped {
                return true;
            }
            stopped = match deadline {
                Some(deadline) => {
                    let Some(rest) = deadline.checked_duration_since(Instant::now()) else {
                        return false;
                    };
                    if rest.is_zero() {
                        return false;
                    }
                    self.wake
                        .wait_timeout(stopped, rest)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
                // An interval past the range of the clock waits for the
                // stop alone.
                None => self
                    .wake
                    .wait(stopped)
                    .unwrap_or_else(PoisonError::into_inner),
            };
        }
    }
}

/// The thread of the scrub of a server.
pub(crate) struct Scrubber {
    stop: Arc<Stop>,
    /// Disconnects when the thread ends, also after a panic. The mutex
    /// makes the scrubber `Sync`, and so `Server` too.
    ended: Mutex<mpsc::Receiver<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Scrubber {
    /// Start the thread that walks each store of `stores` every
    /// `interval`, at `pace`. Return `None` and start nothing when
    /// `interval` is zero or no store is given.
    pub(crate) fn start(
        stores: Vec<Target>,
        interval: Duration,
        pace: Pace,
    ) -> std::io::Result<Option<Self>> {
        if interval.is_zero() || stores.is_empty() {
            return Ok(None);
        }
        let stop = Arc::new(Stop::default());
        let (ended, receiver) = mpsc::channel::<()>();
        let thread = thread::Builder::new().name("zoe-scrub".to_owned()).spawn({
            let stop = Arc::clone(&stop);
            move || {
                let _ended = ended;
                run(&stores, interval, pace, &stop);
            }
        })?;
        Ok(Some(Self {
            stop,
            ended: Mutex::new(receiver),
            thread: Some(thread),
        }))
    }

    /// Stop the walks: a walk ends after its current chunk.
    pub(crate) fn signal(&self) {
        self.stop.set();
    }

    /// Stop the walks and wait for the end of the thread until `deadline`.
    /// Return true when the thread ended.
    pub(crate) fn wait(mut self, deadline: Instant) -> bool {
        self.stop.set();
        let rest = deadline.saturating_duration_since(Instant::now());
        let ended = self.ended.get_mut().unwrap_or_else(PoisonError::into_inner);
        match ended.recv_timeout(rest) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => {
                if let Some(thread) = self.thread.take() {
                    let _ = thread.join();
                }
                true
            }
            Err(RecvTimeoutError::Timeout) => false,
        }
    }
}

/// Walk each store of `stores` every `interval` at `pace`, until `stop`.
fn run(stores: &[Target], interval: Duration, pace: Pace, stop: &Stop) {
    loop {
        if stop.wait(interval) {
            return;
        }
        for scrubbed in stores {
            // A store that closed is not walked.
            let Some(store) = scrubbed.store.upgrade() else {
                continue;
            };
            if !walk(&scrubbed.name, &store, &scrubbed.metrics, pace, stop) {
                return;
            }
        }
    }
}

/// Walk `store`, the store of the storage `name`, at `pace`, until `stop`.
/// Count its frames and its faults in `metrics`, and log each fault. Return
/// false when the stop ended the walk.
fn walk(name: &str, store: &Store, metrics: &Metrics, pace: Pace, stop: &Stop) -> bool {
    let start = Instant::now();
    let mut frames = 0;
    let scrubbed = store.scrub(&mut |progress: &Progress<'_>| {
        metrics
            .scrub_frames
            .fetch_add(progress.frames - frames, Ordering::Relaxed);
        frames = progress.frames;
        for fault in progress.found {
            tracing::error!(
                storage = name,
                space = %fault.space,
                key = %fault.row,
                problem = %fault.problem,
                "the scrub found a fault"
            );
        }
        if stop.wait(pace.delay(progress.bytes, start.elapsed())) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    match scrubbed {
        Scrubbed::Done(report) => {
            let end = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since| since.as_secs());
            metrics
                .scrub_faults
                .store(report.faults.len() as u64, Ordering::Relaxed);
            metrics.scrub_last_end.store(end, Ordering::Relaxed);
            true
        }
        Scrubbed::Stopped(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use zoe_core::testing::{self, Key};
    use zoe_core::vfs::MemVfs;
    use zoe_core::{Oid, Tid};

    use super::*;

    fn pace(rate: u64) -> Pace {
        Pace::new(NonZeroU64::new(rate).unwrap())
    }

    /// A store in memory with `n` records, one in each transaction, and
    /// the tid of each.
    fn store(n: u64) -> (Store, Vec<Tid>) {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let tids = (1..=n)
            .map(|oid| testing::commit(&store, Oid(oid), Tid::ZERO, &[b'x'; 100]))
            .collect();
        (store, tids)
    }

    #[test]
    fn a_whole_walk_counts_its_frames_and_sets_the_faults_and_the_end() {
        let (store, tids) = store(20);
        let tid = store.last_transaction();
        let key = Key::Record(Oid(3), tids[2]);
        let mut frame = testing::read_frame(&store, key).unwrap();
        *frame.last_mut().unwrap() ^= 1;
        testing::write_frame(&store, key, &frame).unwrap();
        let metrics = Metrics::default();
        let stop = Stop::default();
        assert!(walk("1", &store, &metrics, pace(u64::MAX), &stop));
        // 20 records and 20 transaction rows.
        assert!(metrics.scrub_frames.load(Ordering::Relaxed) >= 40);
        assert_eq!(metrics.scrub_faults.load(Ordering::Relaxed), 1);
        assert!(metrics.scrub_last_end.load(Ordering::Relaxed) > 0);
        assert_eq!(store.last_transaction(), tid);
    }

    #[test]
    fn the_stop_ends_a_walk_that_waits_for_the_pace() {
        let (store, _) = store(20);
        let metrics = Metrics::default();
        let stop = Arc::new(Stop::default());
        let start = Instant::now();
        let stopper = thread::spawn({
            let stop = Arc::clone(&stop);
            move || {
                thread::sleep(Duration::from_millis(50));
                stop.set();
            }
        });
        // One byte in a second: the walk waits after its first chunk.
        assert!(!walk("1", &store, &metrics, pace(1), &stop));
        stopper.join().unwrap();
        assert!(start.elapsed() < Duration::from_secs(10));
        assert_eq!(metrics.scrub_last_end.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_long_interval_waits_for_the_stop() {
        let stop = Arc::new(Stop::default());
        let waiter = thread::spawn({
            let stop = Arc::clone(&stop);
            move || stop.wait(Duration::MAX)
        });
        thread::sleep(Duration::from_millis(20));
        stop.set();
        assert!(waiter.join().unwrap());
        assert!(!Stop::default().wait(Duration::ZERO));
    }
}
