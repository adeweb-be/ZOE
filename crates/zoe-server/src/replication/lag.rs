//! What a server tells of the replication of its storages in `/metrics`
//! (ADR 0075, section 10): the role and the term of each storage, and how
//! far a standby is behind its leader.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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
    /// The server took the lead, so the storage is a standby no more.
    leads: AtomicBool,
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

    /// Record that the server took the lead.
    pub(crate) fn leads(&self) {
        self.leads.store(true, Ordering::Relaxed);
    }

    /// Return the lag of `storage`, or `None` when it is no standby.
    fn of(storage: &Exported) -> Option<&Self> {
        let lag = storage.metrics.standby.get()?;
        (!lag.leads.load(Ordering::Relaxed)).then_some(lag)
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
            let lag = Lag::of(storage)?;
            Some(of(lag).load(Ordering::Relaxed))
        }
    };
    let store = |of: fn(&Store) -> u64| {
        move |storage: &Exported| Some(storage.store.upgrade().map_or(0, |store| of(&store)))
    };
    gauge(
        "zoe_replication_role",
        "1 when the server leads the storage, 0 when the storage is a standby.",
        &|storage| Some(u64::from(Lag::of(storage).is_none())),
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
            Lag::of(storage)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::metrics::tests::exported;

    #[test]
    fn a_standby_has_a_sample_of_each_family_and_a_leader_two() {
        let (leads, follows) = (exported("1"), exported("2"));
        let lag = follows.metrics.standby.get_or_init(Lag::default);
        lag.leader(Tid(0x040c_8044_0de1_d2aa));
        lag.waits(3, 700);
        lag.applied(1, 200);
        lag.packed(Tid(9));
        let text = render(&[leads, follows.clone()]);
        assert_eq!(text.matches("# TYPE ").count(), 8);
        assert_eq!(text.matches("{storage=\"1\"} ").count(), 2, "{text}");
        for line in [
            "zoe_replication_role{storage=\"1\"} 1\n",
            "zoe_replication_role{storage=\"2\"} 0\n",
            "zoe_replication_term{storage=\"1\"} 0\n",
            "zoe_replication_term{storage=\"2\"} 0\n",
            "zoe_replication_applied_tid{storage=\"2\"} 0\n",
            // Each digit of a tid.
            "zoe_replication_leader_tid{storage=\"2\"} 291749105651274410\n",
            "zoe_replication_last_message_seconds{storage=\"2\"} 0\n",
            "zoe_replication_lag_tids{storage=\"2\"} 2\n",
            "zoe_replication_waiting_bytes{storage=\"2\"} 500\n",
            "zoe_replication_packed_tid{storage=\"2\"} 9\n",
        ] {
            assert!(text.contains(line), "{line}: {text}");
        }
        // A promotion keeps the storage.
        lag.leads();
        let text = render(&[follows]);
        assert!(text.contains("zoe_replication_role{storage=\"2\"} 1\n"));
        assert_eq!(text.matches("{storage=\"2\"} ").count(), 2, "{text}");
    }
}
