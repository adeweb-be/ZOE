//! The counters of a provider (ADR 0072, section 9): the time of each call
//! by role, for `zoe_embed_latency_seconds`, and the bytes of the bodies of
//! the requests that it sent, for `zoe_vectors_remote_bytes_total`. The
//! skins add the labels `storage`, `provider`, `model` and `remote`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::provider::Role;

/// The upper bounds of the buckets of `zoe_embed_latency_seconds`, in
/// seconds. A call of the follower takes hundreds of milliseconds, a
/// query a few, and a request at most `embed-timeout`.
pub const LATENCY_BUCKETS: [f64; 14] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// A histogram of times with the buckets `LATENCY_BUCKETS`.
#[derive(Debug, Default)]
struct Histogram {
    /// The calls of each bucket, not cumulative, and one more for `+Inf`.
    counts: [AtomicU64; LATENCY_BUCKETS.len() + 1],
    /// The sum of the times, in microseconds.
    micros: AtomicU64,
}

impl Histogram {
    fn observe(&self, took: Duration) {
        let seconds = took.as_secs_f64();
        let bucket = LATENCY_BUCKETS
            .iter()
            .position(|&bound| seconds <= bound)
            .unwrap_or(LATENCY_BUCKETS.len());
        self.counts[bucket].fetch_add(1, Ordering::Relaxed);
        let micros = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        self.micros.fetch_add(micros, Ordering::Relaxed);
    }

    fn snapshot(&self) -> Latency {
        let mut cumulative = 0;
        let mut buckets = Vec::with_capacity(LATENCY_BUCKETS.len());
        for (bound, count) in LATENCY_BUCKETS.iter().zip(&self.counts) {
            cumulative += count.load(Ordering::Relaxed);
            buckets.push((*bound, cumulative));
        }
        let count = cumulative + self.counts[LATENCY_BUCKETS.len()].load(Ordering::Relaxed);
        Latency {
            buckets,
            count,
            sum: self.micros.load(Ordering::Relaxed) as f64 / 1e6,
        }
    }
}

/// The counters of one provider. They only grow.
#[derive(Debug, Default)]
pub struct Counters {
    /// The calls of each role, in the order of `Role::ALL`.
    latency: [Histogram; 2],
    /// The bytes of the bodies of the requests, retries and probes
    /// included.
    sent: AtomicU64,
}

impl Counters {
    /// Count a call of `role` that took `took`.
    pub fn observe(&self, role: Role, took: Duration) {
        self.latency[role as usize].observe(took);
    }

    /// Count `bytes` of the body of one request.
    pub fn sent(&self, bytes: usize) {
        self.sent.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// The bytes of the bodies of the requests so far.
    pub fn sent_bytes(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }

    /// The times of the calls of `role` so far.
    pub fn latency(&self, role: Role) -> Latency {
        self.latency[role as usize].snapshot()
    }
}

/// The times of the calls of one role.
#[derive(Clone, Debug, PartialEq)]
pub struct Latency {
    /// The upper bound of each bucket with its cumulative count of calls.
    /// The bucket `+Inf` is `count`.
    pub buckets: Vec<(f64, u64)>,
    /// The calls.
    pub count: u64,
    /// The sum of their times, in seconds.
    pub sum: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_buckets_are_cumulative() {
        let counters = Counters::default();
        counters.observe(Role::Query, Duration::from_millis(2));
        counters.observe(Role::Query, Duration::from_secs(60));
        counters.observe(Role::Passage, Duration::from_millis(200));
        let query = counters.latency(Role::Query);
        assert_eq!(query.count, 2);
        assert_eq!(query.buckets[1], (0.0025, 1));
        assert_eq!(query.buckets.last().unwrap().1, 1);
        assert!((query.sum - 60.002).abs() < 1e-6);
        assert_eq!(counters.latency(Role::Passage).count, 1);
        counters.sent(10);
        counters.sent(5);
        assert_eq!(counters.sent_bytes(), 15);
    }
}
