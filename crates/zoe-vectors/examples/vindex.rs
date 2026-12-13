//! The measures of the vector index: the build, the latency of the exact
//! search and of the graph, with and without a prefilter, the same through
//! Qdrant, and the agreement of the top k.
//!
//! ```text
//! vindex VECTORS --size N [--queries Q] [--threads T] [--qdrant URL] [--ef E] [--efs E,E...]
//!        [--skip-builtin] [--rid-list-max R] [--k K]
//! ```
//!
//! VECTORS holds `passages.f32` and `queries.f32` of `standin embed`: the
//! vectors of the model of the runs. The N passages of a measure are
//! synthetic: each is a real passage, plus a share of a second one, plus
//! noise, then unit length, so the matrix has the shape of real vectors
//! without real texts. A rid holds 1 to 4 passages. The queries are the
//! real queries. The prefilters keep 30 % and 1 % of the rids, by a hash of
//! the rid. The output is one JSON object for each measure.

#[path = "support/qdrant.rs"]
mod qdrant;
#[path = "support/set.rs"]
mod set;

use std::collections::HashSet;
use std::env;
use std::time::Instant;

use roaring::RoaringBitmap;
use zoe_vectors::builtin::{Builtin, Settings, Way};
use zoe_vectors::index::{Hit, Prefilter, Text, VectorIndex, Want, key};

const DIM: usize = 384;

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn unit(&mut self) -> f32 {
        (self.next() >> 40) as f32 / (1u64 << 24) as f32
    }
    fn normal(&mut self) -> f32 {
        let u = self.unit().max(1e-7);
        let v = self.unit();
        (-2.0 * u.ln()).sqrt() * (std::f32::consts::TAU * v).cos()
    }
}

fn hash(rid: i32) -> u64 {
    let mut x = (rid as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^= x >> 31;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^ (x >> 29)
}

/// The synthetic texts: `size` passages in groups of 1 to 4.
fn synthetic(real: &[f32], size: usize, seed: u64) -> Vec<Text> {
    let n_real = real.len() / DIM;
    let mut rng = Rng(seed);
    let mut texts = Vec::new();
    let mut made = 0;
    let mut rid = 0;
    while made < size {
        let len = (1 + rng.next() % 4) as usize;
        let len = len.min(size - made);
        let vectors = (0..len)
            .map(|_| {
                let a = (rng.next() % n_real as u64) as usize;
                let b = (rng.next() % n_real as u64) as usize;
                let w = 0.5 * rng.unit();
                let mut v: Vec<f32> = (0..DIM)
                    .map(|i| real[a * DIM + i] + w * real[b * DIM + i] + 0.03 * rng.normal())
                    .collect();
                let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
                v.iter_mut().for_each(|x| *x /= norm);
                v
            })
            .collect();
        texts.push(Text {
            rid,
            tid: 1,
            vectors,
        });
        made += len;
        rid += 1;
    }
    texts
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i]
}

/// The worst recall of one query, and the recall that 5 % of the queries
/// fall under.
fn floor(per: &mut [f64]) -> String {
    per.sort_by(f64::total_cmp);
    format!(
        "\"recall_min\": {:.2}, \"recall_p05\": {:.2}",
        per.first().copied().unwrap_or(1.0),
        pct(per, 0.05)
    )
}

fn overlap(a: &[Hit], b: &[Hit]) -> usize {
    let sa: HashSet<i32> = a.iter().map(|h| h.rid).collect();
    b.iter().filter(|h| sa.contains(&h.rid)).count()
}

struct Lat {
    ms: Vec<f64>,
}
impl Lat {
    fn json(&mut self) -> String {
        self.ms.sort_by(f64::total_cmp);
        let mean = self.ms.iter().sum::<f64>() / self.ms.len().max(1) as f64;
        format!(
            "\"p50_ms\": {:.3}, \"p99_ms\": {:.3}, \"mean_ms\": {:.3}",
            pct(&self.ms, 0.5),
            pct(&self.ms, 0.99),
            mean
        )
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let dir = &args[1];
    let size: usize = arg(&args, "--size").map_or(100_000, |v| v.parse().unwrap());
    let nq: usize = arg(&args, "--queries").map_or(200, |v| v.parse().unwrap());
    let threads: usize = arg(&args, "--threads").map_or(8, |v| v.parse().unwrap());
    let ef: usize = arg(&args, "--ef").map_or(64, |v| v.parse().unwrap());
    let real = set::vectors(&format!("{dir}/passages.f32"), DIM);
    let queries = set::vectors(&format!("{dir}/queries.f32"), DIM);
    let queries: Vec<&[f32]> = queries
        .as_chunks::<DIM>()
        .0
        .iter()
        .take(nq)
        .map(|q| &q[..])
        .collect();
    let started = Instant::now();
    let texts = synthetic(&real, size, 0x2545_f491_4f6c_dd1d);
    let rids = texts.len();
    eprintln!(
        "{size} passages, {rids} rids, made in {:.1} s",
        started.elapsed().as_secs_f64()
    );
    let filters: Vec<(&str, Option<RoaringBitmap>)> = vec![
        ("none", None),
        (
            "30%",
            Some(
                texts
                    .iter()
                    .filter(|t| hash(t.rid) % 1000 < 300)
                    .map(|t| key(t.rid))
                    .collect(),
            ),
        ),
        (
            "1%",
            Some(
                texts
                    .iter()
                    .filter(|t| hash(t.rid) % 1000 < 10)
                    .map(|t| key(t.rid))
                    .collect(),
            ),
        ),
    ];
    let k: usize = arg(&args, "--k").map_or(10, |v| v.parse().unwrap());
    let want = Want { k, passages: 3 };
    let mut settings = Settings::new(DIM);
    settings.threads = threads;
    settings.ef = ef;
    settings.exact_below = 0;
    let mut builtin = Builtin::new(settings);
    let started = Instant::now();
    builtin
        .rebuild(&mut texts.clone().into_iter(), 1)
        .expect("a build");
    let build = started.elapsed().as_secs_f64();
    let (rows, graphed, matrix, graph) = builtin.sizes();
    println!(
        "{{\"what\": \"build\", \"backend\": \"builtin\", \"passages\": {rows}, \"graphed\": {graphed}, \"rids\": {rids}, \"seconds\": {build:.1}, \"threads\": {threads}, \"matrix_bytes\": {matrix}, \"graph_bytes\": {graph}}}"
    );
    // The truth: the exact search inside each prefilter.
    let mut truth: Vec<Vec<Vec<Hit>>> = Vec::new();
    for (_, f) in &filters {
        let pf = f.as_ref().map_or(Prefilter::All, Prefilter::Rids);
        let way = if f.is_some() {
            Way::ExactFilter
        } else {
            Way::Exact
        };
        truth.push(
            queries
                .iter()
                .map(|q| {
                    let mut v = 0;
                    builtin
                        .search_with(q, want, pf, Some(way), &mut v)
                        .unwrap()
                        .0
                })
                .collect(),
        );
    }
    // The hits of `builtin` by the way that it picks, for the overlap with Qdrant.
    let picked: Vec<Vec<Vec<Hit>>> = filters
        .iter()
        .map(|(_, f)| {
            let pf = f.as_ref().map_or(Prefilter::All, Prefilter::Rids);
            queries
                .iter()
                .map(|q| builtin.search(q, want, pf).unwrap())
                .collect()
        })
        .collect();
    // The candidates of each measure of the graph.
    let efs: Vec<usize> = arg(&args, "--efs").map_or(vec![ef], |v| {
        v.split(',').map(|e| e.parse().unwrap()).collect()
    });
    if arg(&args, "--skip-builtin").is_none() {
        for (fi, (name, f)) in filters.iter().enumerate() {
            let pf = f.as_ref().map_or(Prefilter::All, Prefilter::Rids);
            let ways: &[Way] = if f.is_some() {
                &[Way::Exact, Way::ExactFilter, Way::Graph]
            } else {
                &[Way::Exact, Way::Graph]
            };
            let runs: Vec<(Way, usize)> = ways
                .iter()
                .flat_map(|w| {
                    let efs = if *w == Way::Graph {
                        efs.clone()
                    } else {
                        vec![ef]
                    };
                    efs.into_iter().map(move |e| (*w, e))
                })
                .collect();
            for (way, ef) in runs {
                builtin.set_ef(ef);
                for round in 0..2 {
                    let mut lat = Lat { ms: Vec::new() };
                    let mut visits = 0;
                    let mut agree = 0;
                    let mut total = 0;
                    let mut per = Vec::new();
                    for (qi, q) in queries.iter().enumerate() {
                        let t = Instant::now();
                        let (hits, _) = builtin
                            .search_with(q, want, pf, Some(way), &mut visits)
                            .unwrap();
                        lat.ms.push(t.elapsed().as_secs_f64() * 1e3);
                        let o = overlap(&truth[fi][qi], &hits);
                        per.push(o as f64 / truth[fi][qi].len().max(1) as f64);
                        agree += o;
                        total += truth[fi][qi].len();
                    }
                    println!(
                        "{{\"what\": \"search\", \"backend\": \"builtin\", \"passages\": {size}, \"filter\": \"{name}\", \"way\": \"{way:?}\", \"round\": {round}, {}, \"k\": {k}, \"recall\": {:.4}, {}, \"visits\": {}, \"ef\": {ef}, \"picked\": \"{:?}\"}}",
                        lat.json(),
                        agree as f64 / total.max(1) as f64,
                        floor(&mut per),
                        visits / queries.len(),
                        builtin.way(pf)
                    );
                }
            }
        }
    }
    if let Some(url) = arg(&args, "--qdrant") {
        let name = format!("zoe-spike-{size}");
        let q = qdrant::QdrantIndex::create(&url, &name, DIM).expect("a collection");
        if let Some(r) = arg(&args, "--rid-list-max") {
            let mut q2 = q;
            q2.rid_list_max = r.parse().unwrap();
            run_qdrant(&q2, &texts, &filters, &queries, &truth, &picked, want, size);
        } else {
            run_qdrant(&q, &texts, &filters, &queries, &truth, &picked, want, size);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_qdrant(
    q: &qdrant::QdrantIndex,
    texts: &[Text],
    filters: &[(&str, Option<RoaringBitmap>)],
    queries: &[&[f32]],
    truth: &[Vec<Vec<Hit>>],
    picked: &[Vec<Vec<Hit>>],
    want: Want,
    size: usize,
) {
    {
        let mut tokens = q.tokens.lock().unwrap();
        for t in texts {
            let h = hash(t.rid) % 1000;
            let mut ts = vec!["Anonymous".to_owned()];
            if h < 300 {
                ts.push("share30".into());
            }
            if h < 10 {
                ts.push("share1".into());
            }
            tokens.insert(t.rid, ts);
        }
    }
    let started = Instant::now();
    for chunk in texts.chunks(4_000) {
        q.put(chunk).expect("an upload");
    }
    let upload = started.elapsed().as_secs_f64();
    let index = q.wait_indexed();
    q.advance(1).expect("a tid");
    println!(
        "{{\"what\": \"build\", \"backend\": \"qdrant\", \"passages\": {size}, \"upload_seconds\": {upload:.1}, \"index_seconds\": {index:.1}}}"
    );
    for (fi, (name, f)) in filters.iter().enumerate() {
        let pf = f.as_ref().map_or(Prefilter::All, Prefilter::Rids);
        let ways: Vec<(qdrant::QWay, Option<&str>)> = match *name {
            "none" => vec![(qdrant::QWay::None, None)],
            "30%" => vec![
                (qdrant::QWay::Rids, None),
                (qdrant::QWay::Tokens, Some("share30")),
                (qdrant::QWay::Check, None),
            ],
            _ => vec![
                (qdrant::QWay::Rids, None),
                (qdrant::QWay::Tokens, Some("share1")),
                (qdrant::QWay::Tokens, Some("share30")),
                (qdrant::QWay::Check, None),
            ],
        };
        for (way, token) in ways {
            *q.query_tokens.lock().unwrap() = token.map(|t| vec![t.to_owned()]);
            for round in 0..2 {
                *q.stats.lock().unwrap() = qdrant::Stats::default();
                let mut lat = Lat { ms: Vec::new() };
                let mut agree = 0;
                let mut total = 0;
                let mut cross = 0;
                let mut per = Vec::new();
                for (qi, v) in queries.iter().enumerate() {
                    let t = Instant::now();
                    let (hits, _) = q.search_way(v, want, pf, Some(way)).expect("a search");
                    lat.ms.push(t.elapsed().as_secs_f64() * 1e3);
                    for h in &hits {
                        assert!(pf.allows(h.rid), "a refused rid came back");
                    }
                    let o = overlap(&truth[fi][qi], &hits);
                    per.push(o as f64 / truth[fi][qi].len().max(1) as f64);
                    agree += o;
                    cross += overlap(&picked[fi][qi], &hits);
                    total += truth[fi][qi].len();
                }
                let stats = q.stats.lock().unwrap().clone();
                println!(
                    "{{\"what\": \"search\", \"backend\": \"qdrant\", \"passages\": {size}, \"filter\": \"{name}\", \"way\": \"{way:?}\", \"token\": \"{}\", \"round\": {round}, {}, \"k\": {}, \"recall\": {:.4}, {}, \"overlap\": {:.4}, \"requests\": {}, \"rounds_over_one\": {}, \"parts\": {}}}",
                    token.unwrap_or("-"),
                    lat.json(),
                    want.k,
                    agree as f64 / total.max(1) as f64,
                    floor(&mut per),
                    cross as f64 / total.max(1) as f64,
                    stats.requests,
                    stats.rounds_over_one,
                    stats.parts
                );
            }
        }
    }
}
