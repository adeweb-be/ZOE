//! Acceptance test of G2, "builtin and qdrant agree on top-k" (ADR 0073,
//! section 9).
//!
//! The corpus: 20,000 passages of 384 components from a seeded generator of
//! clustered unit vectors, one passage for each rid, and 200 queries. The
//! truth of a query is the exact search inside the prefilter. At k = 10 and
//! for the prefilters of none, 30 % and 1 % of the rids:
//!
//! - `builtin` at `vector-graph-rows 0`, whose graph answers at each
//!   prefilter, has a mean recall at 10 of 0.95 or more, and 95 % of the
//!   queries at a recall of 0.8 or more;
//! - `builtin` at the default `vector-graph-rows` takes its exact ways, and
//!   gives the truth rid for rid: rids whose scores differ by less than
//!   10^-6 can come in either order;
//! - `qdrant`, with a graph in each segment of its collection, has the same
//!   bound: the prefilter of 1 % goes to Qdrant as a filter on the rid, and
//!   the prefilter of 30 % through the tokens of the rows and the check.
//!   Qdrant is at the gRPC address of `ZOE_TEST_QDRANT_URL`, and the test
//!   fails when it is not set. The test writes its figures to the standard
//!   error, which CI shows for a test that passes.

use std::collections::HashSet;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use qdrant_client::qdrant::{
    CollectionStatus, OptimizersConfigDiffBuilder, UpdateCollectionBuilder,
};
use roaring::RoaringBitmap;
use zoe_server::qdrant::{Client, Qdrant};
use zoe_vectors::builtin::simd::dot;
use zoe_vectors::builtin::{Builtin, Settings, Way};
use zoe_vectors::index::{
    External, Hints, Hit, IndexId, Labels, LabelsOf, Prefilter, Text, VectorIndex, Want, key,
    normalize,
};

const PASSAGES: i32 = 20_000;
const DIM: usize = 384;
const QUERIES: usize = 200;
const K: usize = 10;

/// A generator with a fixed seed: splitmix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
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

/// Clustered unit vectors, as the passages of a few topics give: a point
/// near the centre of a cluster in a space of few dimensions, mapped into
/// 384 components by a fixed matrix, with a little noise in each.
struct Space {
    latent: usize,
    centres: Vec<Vec<f32>>,
    map: Vec<Vec<f32>>,
}

impl Space {
    fn new(rng: &mut Rng, clusters: usize, latent: usize) -> Space {
        let centres = (0..clusters)
            .map(|_| (0..latent).map(|_| rng.normal()).collect())
            .collect();
        let map = (0..DIM)
            .map(|_| (0..latent).map(|_| rng.normal()).collect())
            .collect();
        Space {
            latent,
            centres,
            map,
        }
    }

    fn vector(&self, rng: &mut Rng) -> Vec<f32> {
        let centre = &self.centres[rng.below(self.centres.len() as u64) as usize];
        let point: Vec<f32> = (0..self.latent)
            .map(|i| centre[i] + 0.6 * rng.normal())
            .collect();
        let mut vector: Vec<f32> = (0..DIM)
            .map(|i| {
                let mapped: f32 = self.map[i].iter().zip(&point).map(|(m, p)| m * p).sum();
                mapped + 0.3 * rng.normal()
            })
            .collect();
        assert!(normalize(&mut vector));
        vector
    }
}

/// The truth: each passage inside the prefilter, scored exactly, by score
/// then by rid descending, the first `K`.
fn truth(texts: &[Text], query: &[f32], filter: Option<&RoaringBitmap>) -> Vec<(i32, f32)> {
    let mut scored: Vec<(i32, f32)> = texts
        .iter()
        .filter(|t| filter.is_none_or(|f| f.contains(key(t.rid))))
        .map(|t| (t.rid, dot(query, &t.vectors[0])))
        .collect();
    scored.sort_by(|a, b| b.1.total_cmp(&a.1).then(b.0.cmp(&a.0)));
    scored.truncate(K);
    scored
}

/// The share of the rids of `want` that `got` gives.
fn recall(got: &[Hit], want: &[(i32, f32)]) -> f64 {
    let truth: HashSet<i32> = want.iter().map(|w| w.0).collect();
    got.iter().filter(|h| truth.contains(&h.rid)).count() as f64 / want.len() as f64
}

#[test]
fn builtin_agrees_with_the_exact_search_on_the_top_k() {
    let mut rng = Rng(0x5eed_0062);
    let space = Space::new(&mut rng, 64, 16);
    let texts: Vec<Text> = (0..PASSAGES)
        .map(|rid| Text {
            rid,
            tid: 1,
            spans: vec![(0, 100)],
            vectors: vec![space.vector(&mut rng)],
        })
        .collect();
    let queries: Vec<Vec<f32>> = (0..QUERIES).map(|_| space.vector(&mut rng)).collect();
    let mut share = |part: u64| -> RoaringBitmap {
        (0..PASSAGES)
            .filter(|_| rng.below(1_000) < part)
            .map(key)
            .collect()
    };
    let filters = [
        ("no prefilter", None),
        ("30 %", Some(share(300))),
        ("1 %", Some(share(10))),
    ];

    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let graph = Builtin::new(Settings {
        graph_rows: 0,
        threads,
    });
    let exact = Builtin::new(Settings::default());
    for index in [&graph, &exact] {
        index.upsert(&texts).unwrap();
        index.advance(1, 0).unwrap();
    }
    graph.build_graph();
    assert!(graph.has_graph(), "the graph builds at vector-graph-rows 0");
    assert!(!exact.has_graph(), "no graph at 20,000 rows by default");

    let want = Want { k: K, passages: 1 };
    for (what, filter) in &filters {
        let prefilter = filter.as_ref().map_or(Prefilter::All, Prefilter::Rids);
        let mut recalls = Vec::with_capacity(QUERIES);
        for (q, query) in queries.iter().enumerate() {
            let truth = truth(&texts, query, filter.as_ref());
            assert_eq!(truth.len(), K, "{what}: the prefilter holds k rids");

            let (hits, way) = graph.search_way(query, want, prefilter).unwrap();
            assert_eq!(way, Way::Graph, "{what}: the graph answers");
            assert_eq!(hits.len(), K, "{what}, query {q}");
            assert!(
                hits.iter()
                    .all(|h| filter.as_ref().is_none_or(|f| f.contains(key(h.rid)))),
                "{what}, query {q}: a rid outside the prefilter"
            );
            recalls.push(recall(&hits, &truth));

            let (hits, way) = exact.search_way(query, want, prefilter).unwrap();
            let expected = if filter.is_some() {
                Way::Filter
            } else {
                Way::Exact
            };
            assert_eq!(way, expected, "{what}: the exact way");
            assert_eq!(hits.len(), K, "{what}, query {q}: the exact way");
            for (place, (hit, (rid, score))) in hits.iter().zip(&truth).enumerate() {
                let tied = truth
                    .iter()
                    .any(|(r, s)| *r == hit.rid && (s - score).abs() < 1e-6);
                assert!(
                    (hit.score - score).abs() < 1e-6 && (hit.rid == *rid || tied),
                    "{what}, query {q}, place {place}: rid {} at {}, not rid {rid} at {score}",
                    hit.rid,
                    hit.score
                );
            }
        }
        let mean = recalls.iter().sum::<f64>() / recalls.len() as f64;
        recalls.sort_by(f64::total_cmp);
        let low = recalls[recalls.len() / 20];
        let worst = recalls[0];
        let good = recalls.iter().filter(|r| **r >= 0.8).count() as f64 / recalls.len() as f64;
        eprintln!(
            "{what}: mean recall at 10 {mean:.3}, 5 % under {low:.3}, worst {worst:.3}, \
             {good:.3} of the queries at 0.8 or more"
        );
        assert!(mean >= 0.95, "{what}: a mean recall at 10 of {mean:.3}");
        assert!(
            good >= 0.95,
            "{what}: {good:.3} of the queries at a recall of 0.8 or more"
        );
    }
}

/// The corpus of the test, the queries and the prefilters, in the order of
/// the draws of `builtin_agrees_with_the_exact_search_on_the_top_k`.
type Filters = [(&'static str, Option<RoaringBitmap>); 3];

fn corpus() -> (Vec<Text>, Vec<Vec<f32>>, Filters) {
    let mut rng = Rng(0x5eed_0062);
    let space = Space::new(&mut rng, 64, 16);
    let texts: Vec<Text> = (0..PASSAGES)
        .map(|rid| Text {
            rid,
            tid: 1,
            spans: vec![(0, 100)],
            vectors: vec![space.vector(&mut rng)],
        })
        .collect();
    let queries: Vec<Vec<f32>> = (0..QUERIES).map(|_| space.vector(&mut rng)).collect();
    let mut share = |part: u64| -> RoaringBitmap {
        (0..PASSAGES)
            .filter(|_| rng.below(1_000) < part)
            .map(key)
            .collect()
    };
    let filters = [
        ("no prefilter", None),
        ("30 %", Some(share(300))),
        ("1 %", Some(share(10))),
    ];
    (texts, queries, filters)
}

const VARIABLE: &str = "ZOE_TEST_QDRANT_URL";

/// The token of the rows of the prefilter of 30 %.
const SHARE: &str = "share-30";

#[test]
fn qdrant_agrees_with_the_exact_search_on_the_top_k() {
    let url = std::env::var(VARIABLE).unwrap_or_else(|_| {
        panic!(
            "{VARIABLE} is not set: start Qdrant with `just qdrant`, then run the tests with \
             {VARIABLE}=http://127.0.0.1:6334"
        )
    });
    let (texts, queries, filters) = corpus();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let prefix = format!("test-agree-{}-{:x}", std::process::id(), nanos as u64);
    let client = Client::new(&url, None, &prefix, runtime.handle().clone()).unwrap();
    let id = IndexId {
        catalog: 0x100,
        index: "SearchableText".to_owned(),
        model: "model-a".to_owned(),
    };
    // The rows of the prefilter of 30 % carry its token, the others
    // another one.
    let share = filters[1].1.clone().expect("the prefilter of 30 %");
    let labels: LabelsOf = Arc::new(move |_, rid, _| Labels {
        portal_type: None,
        tokens: Some(vec![
            if share.contains(key(rid)) {
                SHARE
            } else {
                "other"
            }
            .to_owned(),
        ]),
    });
    let index = Qdrant::new(client.clone(), &id, labels);
    let collection = client.collection(&id);
    let raw = qdrant_client::Qdrant::from_url(&url)
        .skip_compatibility_check()
        .build()
        .unwrap();

    // The first upsert makes the collection. A collection of 20,000 rows
    // fits under the threshold of the graph of Qdrant, which then searches
    // it exactly: the test lowers the threshold, so each segment gets its
    // graph, as the segments of a large collection do.
    index.upsert(&texts[..1]).unwrap();
    {
        let (raw, collection) = (raw.clone(), collection.clone());
        runtime
            .block_on(async move {
                raw.update_collection(UpdateCollectionBuilder::new(collection).optimizers_config(
                    OptimizersConfigDiffBuilder::default().indexing_threshold(1),
                ))
                .await
            })
            .unwrap();
    }
    for part in texts[1..].chunks(4_096) {
        index.upsert(part).unwrap();
    }
    index.advance(1, 0).unwrap();
    let deadline = Instant::now() + Duration::from_secs(600);
    let indexed = loop {
        let (raw, collection) = (raw.clone(), collection.clone());
        let info = runtime
            .block_on(async move { raw.collection_info(collection).await })
            .unwrap()
            .result
            .expect("the collection has its info");
        let indexed = info.indexed_vectors_count.unwrap_or(0);
        // A small segment that takes the last upserts can stay outside the
        // graph, and Qdrant searches it exactly.
        if info.status == CollectionStatus::Green as i32 && indexed >= PASSAGES as u64 * 9 / 10 {
            break indexed;
        }
        assert!(
            Instant::now() < deadline,
            "the graph of the collection: {indexed} vectors, status {}",
            info.status
        );
        std::thread::sleep(Duration::from_millis(500));
    };

    let tokens = vec![SHARE.to_owned()];
    let want = Want { k: K, passages: 1 };
    let mut report = std::io::stderr().lock();
    for (what, filter) in &filters {
        let prefilter = filter.as_ref().map_or(Prefilter::All, Prefilter::Rids);
        let (hints, expected) = match filter {
            None => (Hints::default(), Way::Tokens),
            Some(f) if f.len() > 4_096 => (
                Hints {
                    tokens: Some(&tokens),
                    types: None,
                },
                Way::Tokens,
            ),
            Some(_) => (Hints::default(), Way::Rids),
        };
        let mut recalls = Vec::with_capacity(QUERIES);
        for (q, query) in queries.iter().enumerate() {
            let truth = truth(&texts, query, filter.as_ref());
            assert_eq!(truth.len(), K, "{what}: the prefilter holds k rids");
            let (hits, way) = index.search_way(query, want, prefilter, &hints).unwrap();
            assert_eq!(way, expected, "{what}: the way of qdrant");
            assert_eq!(hits.len(), K, "{what}, query {q}");
            assert!(
                hits.iter()
                    .all(|h| filter.as_ref().is_none_or(|f| f.contains(key(h.rid)))),
                "{what}, query {q}: a rid outside the prefilter"
            );
            recalls.push(recall(&hits, &truth));
        }
        let mean = recalls.iter().sum::<f64>() / recalls.len() as f64;
        recalls.sort_by(f64::total_cmp);
        let low = recalls[recalls.len() / 20];
        let worst = recalls[0];
        let good = recalls.iter().filter(|r| **r >= 0.8).count() as f64 / recalls.len() as f64;
        // The figures go to the standard error itself, past the capture of
        // the test harness.
        let _ = writeln!(
            report,
            "G2 qdrant, {what}: mean recall at 10 {mean:.3}, 5 % under {low:.3}, \
             worst {worst:.3}, {good:.3} of the queries at 0.8 or more \
             ({indexed} vectors in the graph)"
        );
        assert!(mean >= 0.95, "{what}: a mean recall at 10 of {mean:.3}");
        assert!(
            good >= 0.95,
            "{what}: {good:.3} of the queries at a recall of 0.8 or more"
        );
    }
    drop(report);
    runtime
        .block_on(async move { raw.delete_collection(collection).await })
        .unwrap();
}
