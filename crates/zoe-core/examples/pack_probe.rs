//! Probe of the pack-safety spike: the latency of reads and commits on a
//! large store before, during and after a pack.
//!
//! `pack_probe DIR MODE LIMIT_SECS [STEP PAUSE_MS]`, MODE one of `info`,
//! `dry`, `full`, `window`, `paced`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use zoe_core::{Oid, Options, Store, Tid};

const BUCKETS: usize = 1000 + 990 + 10_000;

/// A histogram of durations: 100 ns buckets to 100 us, 10 us buckets to
/// 10 ms, 1 ms buckets to 10 s.
#[derive(Clone)]
struct Hist(Vec<u64>);

impl Hist {
    fn new() -> Self {
        Hist(vec![0; BUCKETS])
    }
    fn add(&mut self, d: Duration) {
        let ns = d.as_nanos() as u64;
        let i = if ns < 100_000 {
            (ns / 100) as usize
        } else if ns < 10_000_000 {
            1000 + ((ns - 100_000) / 10_000) as usize
        } else {
            (1990 + ((ns - 10_000_000) / 1_000_000) as usize).min(BUCKETS - 1)
        };
        self.0[i] += 1;
    }
    fn merge(&mut self, other: &Hist) {
        for (a, b) in self.0.iter_mut().zip(&other.0) {
            *a += b;
        }
    }
    fn upper_us(i: usize) -> f64 {
        if i < 1000 {
            (i + 1) as f64 * 0.1
        } else if i < 1990 {
            100.0 + (i - 1000 + 1) as f64 * 10.0
        } else {
            10_000.0 + (i - 1990 + 1) as f64 * 1000.0
        }
    }
    fn count(&self) -> u64 {
        self.0.iter().sum()
    }
    fn pct(&self, p: f64) -> f64 {
        let n = self.count();
        if n == 0 {
            return 0.0;
        }
        let target = ((n as f64) * p).ceil() as u64;
        let mut seen = 0;
        for (i, c) in self.0.iter().enumerate() {
            seen += c;
            if seen >= target {
                return Self::upper_us(i);
            }
        }
        Self::upper_us(BUCKETS - 1)
    }
    fn max(&self) -> f64 {
        self.0
            .iter()
            .rposition(|&c| c > 0)
            .map_or(0.0, Self::upper_us)
    }
    fn line(&self, what: &str, secs: f64) -> String {
        format!(
            "{what}: n={} rate={:.0}/s p50={:.1}us p99={:.1}us p999={:.1}us max={:.0}us",
            self.count(),
            self.count() as f64 / secs.max(0.001),
            self.pct(0.5),
            self.pct(0.99),
            self.pct(0.999),
            self.max()
        )
    }
}

fn hwm_mb() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find(|l| l.starts_with("VmHWM:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
        / 1024
}

fn sample(store: &Store, n: usize) -> Vec<Oid> {
    // Find the highest oid with a binary search on record_keys.
    let (mut lo, mut hi) = (0u64, 1u64 << 40);
    while lo + 1 < hi {
        let mid = lo + (hi - lo) / 2;
        if store.record_keys(Oid(mid), 1).unwrap().is_empty() {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    let stride = (lo / n as u64).max(1);
    let mut out = Vec::with_capacity(n);
    for k in 0..n as u64 {
        if let Some(&(oid, _)) = store.record_keys(Oid(k * stride), 1).unwrap().first() {
            out.push(oid);
        }
    }
    out.sort();
    out.dedup();
    eprintln!("sampled {} oids up to {lo}", out.len());
    out
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = &args[1];
    let mode = args[2].as_str();
    let limit = Duration::from_secs(args.get(3).map_or(600, |s| s.parse().unwrap()));
    let step: usize = args.get(4).map_or(100, |s| s.parse().unwrap());
    let pause_ms: u64 = args.get(5).map_or(2, |s| s.parse().unwrap());
    if mode == "migrate" {
        let t = Instant::now();
        let migrated = Store::migrate(dir);
        eprintln!("migrate {:.1}s: {migrated:?}", t.elapsed().as_secs_f64());
        return;
    }
    let retention = (mode == "window").then_some(Duration::from_secs(86_400));
    let options = Options {
        pack_retention: retention,
        ..Options::default()
    };
    let opened = Instant::now();
    let store = Arc::new(if mode == "info" || mode == "dry" {
        Store::open_read_only_with(dir, options).unwrap()
    } else {
        Store::open_with(dir, options).unwrap()
    });
    let last = store.last_transaction();
    eprintln!(
        "opened in {:.1}s: last={last:?} objects={:?} watermark={:?} hwm={}MB",
        opened.elapsed().as_secs_f64(),
        store.object_count(),
        store.pack_watermark().unwrap(),
        hwm_mb()
    );
    if mode == "info" {
        return;
    }
    if mode == "churn" {
        // Rewrite `limit` objects with their own data, 1,000 for each
        // commit, so that a pack has old revisions to remove.
        let n = limit.as_secs() as usize;
        let oids = sample(&store, n);
        let t = Instant::now();
        for chunk in oids.chunks(1000) {
            let mut txn = store.tpc_begin(b"churn", b"", b"").unwrap();
            for &oid in chunk {
                if let Ok((data, serial)) = store.load(oid) {
                    txn.store(oid, serial, &data).unwrap();
                }
            }
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
        eprintln!(
            "churn {} objects in {:.1}s, objects={:?}",
            oids.len(),
            t.elapsed().as_secs_f64(),
            store.object_count()
        );
        return;
    }
    if mode == "dry" {
        let t = Instant::now();
        let report = store.pack_dry_run(last).unwrap();
        eprintln!(
            "dry run {:.1}s mark {:.1}s reachable={} records={} bytes={} objects={} hwm={}MB",
            t.elapsed().as_secs_f64(),
            zoe_core::SPIKE_MARK_MICROS.load(Ordering::Relaxed) as f64 / 1e6,
            zoe_core::SPIKE_REACHABLE.load(Ordering::Relaxed),
            report.records,
            report.bytes,
            report.objects,
            hwm_mb()
        );
        return;
    }

    let oids = Arc::new(sample(&store, 200_000));
    let phase = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for r in 0..4u64 {
        let (store, oids, phase, done) = (store.clone(), oids.clone(), phase.clone(), done.clone());
        readers.push(thread::spawn(move || {
            let mut hists = vec![Hist::new(); 4];
            let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ r;
            while !done.load(Ordering::Relaxed) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let oid = oids[(x % oids.len() as u64) as usize];
                let t = Instant::now();
                let _ = store.load_before(oid, Tid(u64::MAX));
                hists[phase.load(Ordering::Relaxed)].add(t.elapsed());
            }
            hists
        }));
    }
    let writer = {
        let (store, oids, phase, done) = (store.clone(), oids.clone(), phase.clone(), done.clone());
        thread::spawn(move || {
            let mut hists = vec![Hist::new(); 4];
            let mut x = 0x2545_F491_4F6C_DD1Du64;
            while !done.load(Ordering::Relaxed) {
                let t = Instant::now();
                let mut txn = store.tpc_begin(b"probe", b"", b"").unwrap();
                let mut seen = Vec::new();
                for _ in 0..10 {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let oid = oids[(x % oids.len() as u64) as usize];
                    if seen.contains(&oid) {
                        continue;
                    }
                    seen.push(oid);
                    if let Ok((data, serial)) = store.load(oid) {
                        txn.store(oid, serial, &data).unwrap();
                    }
                }
                txn.vote().unwrap();
                txn.finish().unwrap();
                hists[phase.load(Ordering::Relaxed)].add(t.elapsed());
                thread::sleep(Duration::from_millis(20));
            }
            hists
        })
    };

    let baseline = Duration::from_secs(60);
    thread::sleep(baseline);
    phase.store(1, Ordering::Relaxed);
    zoe_core::SPIKE_MARK_MICROS.store(0, Ordering::Relaxed);
    // Phase 1 is the mark, phase 3 the batches: the pack sets the time of
    // its mark when the mark ends.
    let marked = || {
        if zoe_core::SPIKE_MARK_MICROS.load(Ordering::Relaxed) != 0 {
            phase.store(3, Ordering::Relaxed);
        }
    };
    let at = store.last_transaction();
    let started = Instant::now();
    let mut batches = 0u64;
    let mut first = None;
    let result = match mode {
        "paced" => store.pack_paced(at, step, || {
            marked();
            batches += 1;
            first.get_or_insert(started.elapsed());
            thread::sleep(Duration::from_millis(pause_ms));
            started.elapsed() > limit
        }),
        _ => store.pack_until(at, || {
            marked();
            batches += 1;
            first.get_or_insert(started.elapsed());
            started.elapsed() > limit
        }),
    };
    let pack_secs = started.elapsed().as_secs_f64();
    phase.store(2, Ordering::Relaxed);
    let report = match &result {
        Ok(report) => format!("done {report:?}"),
        Err(e) => format!("stopped: {e}"),
    }
    .chars()
    .take(400)
    .collect::<String>();
    eprintln!(
        "pack {mode} {pack_secs:.1}s mark {:.1}s reachable={} first-callback {:.1}s callbacks={batches} hwm={}MB: {report}",
        zoe_core::SPIKE_MARK_MICROS.load(Ordering::Relaxed) as f64 / 1e6,
        zoe_core::SPIKE_REACHABLE.load(Ordering::Relaxed),
        first.map_or(0.0, |d| d.as_secs_f64()),
        hwm_mb()
    );
    let after = Duration::from_secs(30);
    thread::sleep(after);
    done.store(true, Ordering::Relaxed);
    let mut reads = vec![Hist::new(); 4];
    for reader in readers {
        for (i, h) in reader.join().unwrap().iter().enumerate() {
            reads[i].merge(h);
        }
    }
    let commits = writer.join().unwrap();
    let mark_secs = zoe_core::SPIKE_MARK_MICROS.load(Ordering::Relaxed) as f64 / 1e6;
    let secs = [
        baseline.as_secs_f64(),
        mark_secs,
        after.as_secs_f64(),
        pack_secs - mark_secs,
    ];
    for (i, name) in ["baseline", "mark", "after", "batches"].iter().enumerate() {
        eprintln!("{}", reads[i].line(&format!("{name} loadBefore"), secs[i]));
        eprintln!("{}", commits[i].line(&format!("{name} commit"), secs[i]));
    }
    if mode == "window" {
        let windows = store.pack_windows().unwrap();
        eprintln!("windows: {windows:?}");
        let t = Instant::now();
        let revert = store.pack_revert();
        eprintln!("revert {:.1}s: {revert:?}", t.elapsed().as_secs_f64());
        let started = Instant::now();
        let short = Duration::from_secs(120);
        let r = store.pack_until(store.last_transaction(), || started.elapsed() > short);
        eprintln!(
            "second pack {:.1}s: {}",
            started.elapsed().as_secs_f64(),
            format!("{r:?}").chars().take(300).collect::<String>()
        );
        let t = Instant::now();
        let windows = store.pack_windows().unwrap();
        let closed = store.pack_close_all();
        eprintln!(
            "close {:.1}s of {windows:?}: {closed:?}",
            t.elapsed().as_secs_f64()
        );
    }
}
