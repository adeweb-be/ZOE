//! The sweep of the ephemeral KV namespaces and of the outbox of the
//! stores (ADR 0043, ADR 0064).
//!
//! Once a minute, the server runs a sweep step for each writable store, on
//! a blocking thread. A step removes the expired keys without a pack, then
//! drops the consumers of the outbox that `outbox-max-age` bounds and
//! removes the messages that every live consumer passed. When a step takes
//! `SWEEP_LIMIT` keys or removes `SWEEP_LIMIT` messages, the next step runs
//! at once. A read-only store and a halted store run no step. Each consumer
//! that a step drops gets one WARN line. After the steps, the runner reads
//! the consumers of a store with an outbox for `zoe_outbox_behind`.
//!
//! After the steps, the runner closes the retention windows of the store
//! that are due (ADR 0066, section 6): `Store::close_windows_until` removes
//! their headers, then their rows and their blob files, in steps of
//! `pack-step` rows with a pause of `pack-pause` after each. It skips the
//! close while a pack runs. The stop ends the close between two steps, and
//! logs nothing. The stop of the server wakes the pause, so the close ends
//! at once. A failed close logs one WARN line. Then the runner walks
//! the rows of the windows for `zoe_pack_window_bytes`, when the pack
//! watermark changed, the close removed something or a pack of a client
//! took a step since its last walk. A pack at the tid of an open window,
//! such as a pack that goes on after a stop, adds rows to that window and
//! leaves the watermark as it is: `zoe_pack_steps_total` shows it.
//!
//! After the stop, the runner starts no round, and a round reads nothing
//! more after its sweep steps or its close. A walk reads every row of every
//! window, and the stop ends it too: a standby that takes the lead waits for
//! the end of its round.
//!
//! Between two rounds, the task keeps only weak references to the stores.
//! A round holds the store of its steps. The task is not a task of the
//! stop: the stop of the runtime drops it, and waits until the shutdown
//! timeout for a step that runs. A step that still runs then counts in
//! `Storages::held`.
//!
//! The task of a standby runs the rounds of its storage
//! (`NamedStorage::sweep`), on its own threads. The storage closes and
//! opens again under that task (`replication::standby`). A step there
//! drops no consumer (`Store::sweep`).

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use zoe_core::{ConsumerState, SWEEP_INTERVAL, SWEEP_LIMIT, Store, ZoeError};

use super::metrics::Metrics;
use super::{NamedStorage, Pool, Stopping, Storages};
use crate::runtime::Runtime;

/// A writable store of the sweep: its name, the store, the metrics of its
/// storage, and the steps of the packs of its clients before the last
/// walk of its retention windows.
pub(crate) type Swept = (String, Weak<Store>, Arc<Metrics>, Arc<AtomicU64>);

/// Return the writable stores of `storages`.
pub(crate) fn stores(storages: &Storages) -> Vec<Swept> {
    storages
        .storages
        .iter()
        .filter(|storage| !storage.read_only)
        .map(|storage| {
            let store = Arc::downgrade(&storage.store);
            let walked = Arc::new(AtomicU64::new(0));
            (
                storage.name.clone(),
                store,
                Arc::clone(&storage.metrics),
                walked,
            )
        })
        .collect()
}

/// Run a sweep step of each store of `stores` once a minute on `runtime`,
/// until the stop.
pub(crate) async fn run(stores: Vec<Swept>, stopping: Stopping, runtime: Arc<dyn Runtime>) {
    if stores.is_empty() {
        return;
    }
    let pool = Pool::new(NonZeroUsize::MIN);
    loop {
        runtime.sleep(SWEEP_INTERVAL).await;
        if stopping.is_set() {
            return;
        }
        for (name, store, metrics, walked) in &stores {
            if stopping.is_set() {
                return;
            }
            let Some(store) = store.upgrade() else {
                continue;
            };
            let name = name.clone();
            let (stopping, metrics, walked) =
                (stopping.clone(), Arc::clone(metrics), Arc::clone(walked));
            // A step that panics ends only its thread.
            let work = move || round(&name, &store, &metrics, &walked, &stopping);
            pool.run(&*runtime, work).await;
        }
    }
}

impl NamedStorage {
    /// Run one round of the sweep on the store of the storage, as `round`
    /// does.
    pub(crate) fn sweep(&self, walked: &AtomicU64, stopping: &Stopping) {
        round(&self.name, &self.store, &self.metrics, walked, stopping);
    }
}

/// Run one round of the sweep on the store `name`: the sweep steps, the
/// close of the retention windows that are due, then the reads of the
/// metrics. `walked` holds the steps of the packs of the clients before
/// the last walk of the windows. The stop ends the round after a sweep
/// step, after a step of the close or in the walk.
pub(super) fn round(
    name: &str,
    store: &Store,
    metrics: &Metrics,
    walked: &AtomicU64,
    stopping: &Stopping,
) {
    sweep(name, store, stopping);
    if stopping.is_set() {
        return;
    }
    let closed = close(name, store, stopping);
    if stopping.is_set() {
        return;
    }
    measure(name, store, metrics);
    measure_windows(name, store, metrics, walked, closed, stopping);
}

/// Run sweep steps on `store` while each reaches `SWEEP_LIMIT`, until the
/// stop. Log each consumer of the outbox that a step dropped, and an error
/// of a step, except for a halted store, which runs no step.
fn sweep(name: &str, store: &Store, stopping: &Stopping) {
    loop {
        match store.sweep(SWEEP_LIMIT) {
            Ok(swept) => {
                for (topic, consumer) in &swept.dropped {
                    tracing::warn!(
                        storage = name,
                        topic = topic.as_str(),
                        consumer = consumer.as_str(),
                        "a sweep step dropped a consumer of the outbox: it fell behind by more than outbox-max-age"
                    );
                }
                if !swept.full(SWEEP_LIMIT) || stopping.is_set() {
                    return;
                }
            }
            Err(ZoeError::Halted) => return,
            Err(error) => {
                tracing::warn!(storage = name, error = %error, "a sweep step failed");
                return;
            }
        }
    }
}

/// Close the retention windows of `store` that are due, in steps, until
/// the stop. Return true when the close removed a header or a row. A halted
/// store and a stop log nothing.
fn close(name: &str, store: &Store, stopping: &Stopping) -> bool {
    match store.close_windows_until(|| stopping.is_set()) {
        Ok(closed) => !closed.windows.is_empty() || closed.rows > 0,
        Err(ZoeError::Halted | ZoeError::Closed) => false,
        Err(error) => {
            tracing::warn!(storage = name, error = %error, "the close of the retention windows failed");
            false
        }
    }
}

/// Give `metrics` the bytes of the rows of the retention windows of
/// `store`, when `closed` is true, or when the pack watermark or the steps
/// of the packs of the clients changed since the last walk. `walked` holds
/// the steps before the last walk.
///
/// A pack counts a step after the write of the step. The walk reads the
/// count before it reads the rows, so a step that the walk does not see
/// makes the next round walk again. The stop ends the walk.
fn measure_windows(
    name: &str,
    store: &Store,
    metrics: &Metrics,
    walked: &AtomicU64,
    closed: bool,
    stopping: &Stopping,
) {
    let Ok(watermark) = store.pack_watermark() else {
        return;
    };
    let steps = metrics.pack_steps.load(Ordering::Relaxed);
    if !closed
        && metrics.pack_window_seen() == Some(watermark)
        && walked.load(Ordering::Relaxed) == steps
    {
        return;
    }
    match store.pack_windows_until(|| stopping.is_set()) {
        Ok(windows) => {
            let bytes = windows.iter().map(|window| window.bytes).sum();
            metrics.set_pack_window_bytes(watermark, bytes);
            walked.store(steps, Ordering::Relaxed);
        }
        Err(ZoeError::Closed) => {}
        Err(error) => {
            tracing::warn!(storage = name, error = %error, "the retention windows do not read");
        }
    }
}

/// Log the WARN line of a subscribe that made the dropped consumer
/// `consumer` of `topic` of the storage `storage` live again (ADR 0064,
/// section 4). The empty topic is the topic of the feed. A subscribe of
/// the extension `outbox` and of the admin port log it.
pub(crate) fn revived(storage: &str, topic: &str, consumer: &str) {
    tracing::warn!(
        storage,
        topic,
        consumer,
        "a subscribe made a dropped consumer of the outbox live again"
    );
}

/// Give `metrics` the messages after the position of each live consumer
/// of the outbox of `store`. A store without an outbox reads nothing.
fn measure(name: &str, store: &Store, metrics: &Metrics) {
    if !store.has_outbox().unwrap_or(false) {
        return;
    }
    match store.outbox_consumers() {
        Ok(consumers) => metrics.set_outbox_behind(
            consumers
                .into_iter()
                .filter(|consumer| consumer.state == ConsumerState::Live)
                .map(|consumer| (consumer.topic, consumer.name, consumer.behind))
                .collect(),
        ),
        Err(error) => {
            tracing::warn!(storage = name, error = %error, "the consumers of the outbox do not read");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use zoe_core::testing::ManualClock;
    use zoe_core::vfs::MemVfs;
    use zoe_core::{Flavour, Oid, Options, Tid};

    use super::*;

    #[test]
    fn the_sweep_closes_a_retention_window_at_its_close_time() {
        let clock = ManualClock::new();
        let options = Options {
            pack_retention: 1,
            ..Options::default()
        };
        let store = Store::open_full(MemVfs::new(), clock.clone(), options).unwrap();
        let (_signal, stopping) = Stopping::new();
        zoe_core::testing::commit_root(&store);
        let first = zoe_core::testing::commit(&store, Oid(1), Tid::ZERO, b"one");
        zoe_core::testing::commit(&store, Oid(1), first, b"two");
        let report = store.pack(store.last_transaction()).unwrap();
        assert_eq!(report.window, Some(store.last_transaction()));
        let metrics = Metrics::default();
        let walked = AtomicU64::new(0);
        measure_windows("1", &store, &metrics, &walked, false, &stopping);
        let bytes = metrics.pack_window_bytes();
        assert!(bytes > 0);

        // Before its close time, the window stays.
        clock.advance(Duration::from_secs(86_399));
        assert!(!close("1", &store, &stopping));
        measure_windows("1", &store, &metrics, &walked, false, &stopping);
        assert_eq!(metrics.pack_window_bytes(), bytes);
        assert_eq!(store.pack_windows().unwrap().len(), 1);

        // At its close time, the sweep removes it.
        clock.advance(Duration::from_secs(1));
        assert!(close("1", &store, &stopping));
        measure_windows("1", &store, &metrics, &walked, true, &stopping);
        assert_eq!(metrics.pack_window_bytes(), 0);
        assert!(store.pack_windows().unwrap().is_empty());
        assert!(store.pack_revert().is_err());
    }

    /// A standby that takes the lead waits for the end of its round.
    #[test]
    fn a_stop_ends_the_walk_of_the_windows() {
        let options = Options {
            pack_retention: 1,
            ..Options::default()
        };
        let store = Store::open_full(MemVfs::new(), ManualClock::new(), options).unwrap();
        let root = zoe_core::testing::commit_root(&store);
        store.pack(root).unwrap();
        let (signal, stopping) = Stopping::new();
        let (metrics, walked) = (Metrics::default(), AtomicU64::new(0));
        signal.send_replace(true);
        measure_windows("1", &store, &metrics, &walked, false, &stopping);
        assert_eq!(metrics.pack_window_seen(), None);
        let (_signal, stopping) = Stopping::new();
        measure_windows("1", &store, &metrics, &walked, false, &stopping);
        assert_eq!(metrics.pack_window_seen(), Some(root));
    }

    /// A stop during the close of the windows ends the close between two
    /// of its steps, and then the round. The round walks no window after
    /// the stop: a walk reads every row of every window, and the stop of
    /// the server does not wait for it. The next close ends the work.
    #[test]
    fn a_stop_during_the_close_ends_the_round_without_a_walk() {
        let clock = ManualClock::new();
        let options = Options {
            pack_retention: 1,
            pack_step: 10,
            pack_pause: Duration::from_secs(1),
            ..Options::default()
        };
        let store = Store::open_full(MemVfs::new(), clock.clone(), options).unwrap();
        let store = Arc::new(store);
        zoe_core::testing::commit_root(&store);
        // Objects that nothing refers to: the pack moves each of them into
        // its window.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for oid in 1..=200 {
            txn.store(Oid(oid), Tid::ZERO, b"garbage").unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
        // The full pack takes no pause.
        store.pack_full(store.last_transaction()).unwrap();
        let rows =
            |store: &Store| -> u64 { store.pack_windows().unwrap().iter().map(|w| w.rows).sum() };
        assert_eq!(rows(&store), 200);
        clock.advance(Duration::from_secs(86_400));

        let (signal, stopping) = Stopping::new();
        let metrics = Arc::new(Metrics::default());
        let thread = std::thread::spawn({
            let (store, metrics) = (Arc::clone(&store), Arc::clone(&metrics));
            move || round("1", &store, &metrics, &AtomicU64::new(0), &stopping)
        });
        // The close removes the header first, then pauses 1 second. The
        // stop comes in that pause, and wakes it, as the stop of the
        // server does.
        let start = Instant::now();
        while store.pack_windows().unwrap()[0].header.is_some() {
            assert!(start.elapsed() < Duration::from_secs(10), "no close");
            std::thread::sleep(Duration::from_millis(1));
        }
        signal.send_replace(true);
        store.pack_waker().wake();
        let stopped = Instant::now();
        thread.join().unwrap();
        let took = stopped.elapsed();
        assert!(took < Duration::from_millis(500), "the round took {took:?}");
        assert_eq!(metrics.pack_window_seen(), None, "the round walked");
        assert!(rows(&store) > 0, "the close did not stop");

        // The next close goes on to the end. This one takes no pause.
        let closed = store.close_windows_in_batches(1_000).unwrap();
        assert!(closed.windows.is_empty(), "{closed:?}");
        assert!(closed.rows > 0, "{closed:?}");
        assert!(store.pack_windows().unwrap().is_empty());
    }

    #[test]
    fn a_sweep_runs_steps_until_a_step_takes_fewer_keys_than_the_limit() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        // More keys than one step takes, with a TTL that ends at once.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for i in 0..(SWEEP_LIMIT as u32 + 10) {
            let key = i.to_be_bytes();
            txn.kv_set(
                Flavour::Ephemeral,
                "s",
                &key,
                b"v",
                Some(Duration::from_millis(1)),
            )
            .unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let (_signal, stopping) = Stopping::new();
        sweep("1", &store, &stopping);
        assert_eq!(store.sweep(SWEEP_LIMIT).unwrap().taken, 0);
        assert!(
            store
                .kv_scan(Flavour::Ephemeral, "s", None, None, 10)
                .unwrap()
                .is_empty()
        );
    }
}
