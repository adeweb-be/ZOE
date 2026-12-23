//! What a server tells of the replication of its storages in `/metrics`
//! (ADR 0075, section 10): the role and the term of each storage, and how
//! far a standby is behind its leader.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use zoe_core::{Store, Tid};

use crate::protocol::metrics::{Exported, escape};

/// What a standby knows of its leader.
#[derive(Default)]
pub(crate) struct Lag {
    /// The last tid of the leader, as its last beat gave it. 0 before the
    /// first beat.
    leader: AtomicU64,
    /// The time of the last message of the leader, in seconds since the
    /// Unix epoch. 0 before the first message.
    heard: AtomicU64,
    /// The transactions and the bytes that wait for the apply.
    transactions: AtomicU64,
    bytes: AtomicU64,
    /// The tid of the last pack that the standby ran after its leader. 0
    /// before the first one since the open.
    packed: AtomicU64,
}

impl Lag {
    /// Record that a message of the leader came now.
    pub(super) fn heard(&self) {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let now = now.map_or(0, |since| since.as_secs());
        self.heard.store(now, Ordering::Relaxed);
    }

    /// Record `last`, the last tid of the leader.
    pub(super) fn leader(&self, last: Tid) {
        self.leader.store(last.0, Ordering::Relaxed);
    }

    /// Record that `transactions` and `bytes` more wait for the apply.
    pub(super) fn waits(&self, transactions: u64, bytes: u64) {
        self.transactions.fetch_add(transactions, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Record that `transactions` and `bytes` do not wait any more.
    pub(super) fn applied(&self, transactions: u64, bytes: u64) {
        self.transactions.fetch_sub(transactions, Ordering::Relaxed);
        self.bytes.fetch_sub(bytes, Ordering::Relaxed);
    }

    /// Record the end of the pack at `tid`.
    pub(super) fn packed(&self, tid: Tid) {
        self.packed.store(tid.0, Ordering::Relaxed);
    }

    /// Record that nothing waits: a stream ended.
    pub(super) fn ended(&self) {
        self.transactions.store(0, Ordering::Relaxed);
        self.bytes.store(0, Ordering::Relaxed);
    }
}

/// Return the metrics of the replication of `storages` in the Prometheus
/// text format. A storage that is no standby has no sample of the lag.
pub(crate) fn render(storages: &[Exported]) -> String {
    let mut out = String::new();
    let mut gauge = |name: &str, help: &str, value: &dyn Fn(&Exported) -> Option<u64>| {
        let _ = writeln!(out, "# HELP {name} {help}");
        let _ = writeln!(out, "# TYPE {name} gauge");
        for storage in storages {
            if let Some(value) = value(storage) {
                let storage = escape(&storage.name);
                let _ = writeln!(out, "{name}{{storage=\"{storage}\"}} {value}");
            }
        }
    };
    let lag = |of: fn(&Lag) -> &AtomicU64| {
        move |storage: &Exported| {
            let lag = storage.metrics.standby.get()?;
            Some(of(lag).load(Ordering::Relaxed))
        }
    };
    let store = |of: fn(&Store) -> u64| {
        move |storage: &Exported| Some(storage.store.upgrade().map_or(0, |store| of(&store)))
    };
    gauge(
        "zoe_replication_role",
        "1 when the server leads the storage, 0 when the storage is a standby.",
        &|storage| Some(u64::from(storage.metrics.standby.get().is_none())),
    );
    gauge(
        "zoe_replication_term",
        "The last term of the storage; 0 before the first promotion.",
        &store(|store| store.terms().last().map_or(0, |term| term.term)),
    );
    gauge(
        "zoe_replication_applied_tid",
        "The last tid that the standby holds.",
        &|storage| {
            storage.metrics.standby.get()?;
            store(|store| store.last_transaction().0)(storage)
        },
    );
    gauge(
        "zoe_replication_leader_tid",
        "The last tid of the leader, as its last beat gave it; 0 before the first beat.",
        &lag(|lag| &lag.leader),
    );
    gauge(
        "zoe_replication_last_message_seconds",
        "The time of the last message of the leader, in seconds since the Unix epoch; 0 before the first message.",
        &lag(|lag| &lag.heard),
    );
    gauge(
        "zoe_replication_lag_tids",
        "The number of transactions that the standby received and that wait for its store.",
        &lag(|lag| &lag.transactions),
    );
    gauge(
        "zoe_replication_waiting_bytes",
        "The bytes that the standby received and that wait for its store.",
        &lag(|lag| &lag.bytes),
    );
    gauge(
        "zoe_replication_packed_tid",
        "The tid of the last pack that the standby ran after its leader; 0 before the first one since the open of the store.",
        &lag(|lag| &lag.packed),
    );
    out
}
