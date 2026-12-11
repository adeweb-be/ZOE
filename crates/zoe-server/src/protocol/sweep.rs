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
//! watermark changed or the close removed something since its last walk.
//!
//! The task keeps only weak references to the stores, so it never keeps a
//! store open, and `Storages::held` does not count it. It is not a task of
//! the stop: the stop of the runtime drops it, and a step that runs ends
//! first.

use std::sync::{Arc, Weak};

use zoe_core::{ConsumerState, SWEEP_INTERVAL, SWEEP_LIMIT, Store, ZoeError};

use super::metrics::Metrics;
use super::{Stopping, Storages};

/// A writable store of the sweep: its name, the store, and the metrics of
/// its storage.
pub(crate) type Swept = (String, Weak<Store>, Arc<Metrics>);

/// Return the writable stores of `storages`.
pub(crate) fn stores(storages: &Storages) -> Vec<Swept> {
    storages
        .storages
        .iter()
        .filter(|storage| !storage.read_only)
        .map(|storage| {
            let store = Arc::downgrade(&storage.store);
            (storage.name.clone(), store, Arc::clone(&storage.metrics))
        })
        .collect()
}

/// Run a sweep step of each store of `stores` once a minute, until the
/// stop.
pub(crate) async fn run(stores: Vec<Swept>, stopping: Stopping) {
    if stores.is_empty() {
        return;
    }
    loop {
        tokio::time::sleep(SWEEP_INTERVAL).await;
        if stopping.is_set() {
            return;
        }
        for (name, store, metrics) in &stores {
            let Some(store) = store.upgrade() else {
                continue;
            };
            let (name, stopping, metrics) = (name.clone(), stopping.clone(), Arc::clone(metrics));
            // A step that panics ends only its thread.
            let _ = tokio::task::spawn_blocking(move || {
                sweep(&name, &store, &stopping);
                let closed = close(&name, &store, &stopping);
                measure(&name, &store, &metrics);
                measure_windows(&name, &store, &metrics, closed);
            })
            .await;
        }
    }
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
/// `store`, when the pack watermark changed or `closed` is true since the
/// last walk.
fn measure_windows(name: &str, store: &Store, metrics: &Metrics, closed: bool) {
    let Ok(watermark) = store.pack_watermark() else {
        return;
    };
    if !closed && metrics.pack_window_seen() == Some(watermark) {
        return;
    }
    match store.pack_windows() {
        Ok(windows) => {
            let bytes = windows.iter().map(|window| window.bytes).sum();
            metrics.set_pack_window_bytes(watermark, bytes);
        }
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
    use std::time::Duration;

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
        let first = zoe_core::testing::commit(&store, Oid(1), Tid::ZERO, b"one");
        zoe_core::testing::commit(&store, Oid(1), first, b"two");
        let report = store.pack(store.last_transaction()).unwrap();
        assert_eq!(report.window, Some(store.last_transaction()));
        let metrics = Metrics::default();
        measure_windows("1", &store, &metrics, false);
        let bytes = metrics.pack_window_bytes();
        assert!(bytes > 0);

        // Before its close time, the window stays.
        clock.advance(Duration::from_secs(86_399));
        assert!(!close("1", &store, &stopping));
        measure_windows("1", &store, &metrics, false);
        assert_eq!(metrics.pack_window_bytes(), bytes);
        assert_eq!(store.pack_windows().unwrap().len(), 1);

        // At its close time, the sweep removes it.
        clock.advance(Duration::from_secs(1));
        assert!(close("1", &store, &stopping));
        measure_windows("1", &store, &metrics, true);
        assert_eq!(metrics.pack_window_bytes(), 0);
        assert!(store.pack_windows().unwrap().is_empty());
        assert!(store.pack_revert().is_err());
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
