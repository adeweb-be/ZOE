//! Acceptance test: the feed under the deterministic simulator (F23, G2,
//! the harness line "Feed exactness", ADR 0062).
//!
//! Each seed runs writers that commit against the server while the server
//! loses power at the phases of a commit that the seed picks: staged,
//! locked, finishing and acknowledged. A consumer reads `GET /feed` of the
//! storage on the simulated network, from tid 0. When its stream ends, as
//! at a crash, it connects again with the tid of the last message that it
//! got. After the writers end, the run lets the consumer catch up with the
//! last tid of the store, then stops the server.
//!
//! At the end, the tids that the consumer got equal the tids of the
//! transaction rows of the store: none missing, none twice, in order.
//!
//! - `Simulation::feed(true)` adds the consumer.
//! - `Report::feed_tids` gives the tid of each message that the consumer
//!   got, in the order of arrival, over all its streams.
//! - `Report::store_tids` gives the tid of each transaction row of the
//!   store after the run, in tid order.
//! - `Report::feed_streams` counts the streams that the consumer opened:
//!   each one got the head of a reply 200.
//!
//! `ZOE_SIM_SEEDS` sets the number of seeds (50 by default). `ZOE_SIM_SEED`
//! runs one seed. A failing seed prints `ZOE_SIM_SEED=<seed>` and
//! reproduces.

// The simulator has no consumer of the feed: this attribute keeps the file
// out of the build until it has one.
#![cfg(any())]

use zoe_server::sim::{Faults, Report, Simulation};

fn seeds() -> Vec<u64> {
    if let Ok(seed) = std::env::var("ZOE_SIM_SEED") {
        return vec![seed.parse().unwrap()];
    }
    let n: u64 = std::env::var("ZOE_SIM_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50);
    (0..n).collect()
}

/// A run with writers, power losses and a consumer of the feed.
fn run(seed: u64) -> Report {
    Simulation::new(seed)
        .clients(3)
        .commits(120)
        .crashes(4)
        .feed(true)
        .faults(Faults {
            power_loss: true,
            ..Faults::default()
        })
        .run()
}

/// Describe the first place where the tids of the consumer and those of
/// the store differ.
fn difference(feed: &[u64], store: &[u64]) -> String {
    let at = feed
        .iter()
        .zip(store)
        .position(|(a, b)| a != b)
        .unwrap_or(feed.len().min(store.len()));
    format!(
        "{} tids from the feed, {} rows in the store; at {at}: feed {:x?}, store {:x?}",
        feed.len(),
        store.len(),
        feed.get(at),
        store.get(at)
    )
}

#[test]
fn the_consumer_gets_each_transaction_row_once_in_order_through_power_losses() {
    let (mut crashes, mut reconnects) = (0, 0);
    let mut phases = std::collections::BTreeSet::new();
    for seed in seeds() {
        let report = run(seed);
        assert_eq!(report.lost, 0, "ZOE_SIM_SEED={seed}");
        assert!(
            report.verify.is_empty(),
            "ZOE_SIM_SEED={seed}: {:?}",
            report.verify
        );
        assert!(!report.store_tids.is_empty(), "ZOE_SIM_SEED={seed}");
        assert!(
            report.feed_tids == report.store_tids,
            "ZOE_SIM_SEED={seed}: {}",
            difference(&report.feed_tids, &report.store_tids)
        );
        assert!(report.feed_streams >= 1, "ZOE_SIM_SEED={seed}");
        crashes += report.crashes;
        reconnects += report.feed_streams - 1;
        phases.extend(report.crash_phases);
    }
    assert!(crashes > 0, "no seed crashed the server");
    assert!(reconnects > 0, "the consumer never connected again");
    // Over the seeds, the power losses hit each phase of a commit while the
    // consumer reads.
    for phase in ["staged", "locked", "finishing", "acknowledged"] {
        assert!(phases.contains(phase), "no crash in the phase {phase}");
    }
}

#[test]
fn a_seed_gives_the_same_run_twice_with_a_consumer() {
    for seed in seeds().into_iter().take(5) {
        let (first, second) = (run(seed), run(seed));
        assert_eq!(first.trace, second.trace, "ZOE_SIM_SEED={seed}");
        assert_eq!(first.feed_tids, second.feed_tids, "ZOE_SIM_SEED={seed}");
    }
}
