//! Acceptance test of the backend `builtin` and of the index holder (ADR
//! 0073, sections 1 to 4).
//!
//! - The exact search gives the order of a sorted scan.
//! - The recall at k = 10 of the graph against the exact search is at least
//!   the bound of ADR 0073 on a fixed corpus: a mean of 0.95, and 95 % of
//!   the queries at 0.8 or more.
//! - A row outside the prefilter never appears and never takes the place of
//!   an allowed row, so a search gives k allowed results whenever k exist.
//! - A search as of an older tid gives the vectors that were live then,
//!   with the index behind the tid and ahead of it.
//! - A missing, damaged or stale graph is rebuilt, and the queries
//!   meanwhile give the exact answer.
//! - A read-only open writes nothing beside the store.
//! - An encrypted store opens no graph.
//! - A change of the provider of a model, with the same policy, drops the
//!   index. Until the rebuild after the pass of the follower ends, a search
//!   gives the answers of the exact search of the vectors of the store.
//!   After it, each vector that a search reads is a vector of the new
//!   provider.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime};

use roaring::RoaringBitmap;
use zoe_core::crypt::WrappingKey;
use zoe_core::testing::fresh_dir;
use zoe_core::{Flavour, Oid, Options, Passage, Store, Tid, VectorEncoding, ZoeError};
use zoe_vectors::builtin::simd::dot;
use zoe_vectors::builtin::{Builtin, GRAPH_ROWS, Settings, Way, file};
use zoe_vectors::follower::{Config, Engine, Model, Name};
use zoe_vectors::index::{
    Answer, Hints, Hit, Holder, HolderConfig, HolderHooks, Hook, IndexId, Opener, Prefilter, Put,
    Query, SearchError, StoreRef, Text, VectorIndex, Want, key, normalize,
};
use zoe_vectors::policy::{self, NAMESPACE, Policy};
use zoe_vectors::{EmbedError, Outcome, Provider, Role, Stop};

mod watch;

use watch::watchdog;

const CATALOG: u64 = 0x100;
const INDEX: &str = "SearchableText";
const MODEL: &str = "model-a";
const POLICY: &str = r#"{"models": ["model-a"]}"#;
const WAIT: Duration = Duration::from_secs(120);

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

/// `v` with unit length.
fn unit(mut v: Vec<f32>) -> Vec<f32> {
    assert!(normalize(&mut v));
    v
}

/// Clustered unit vectors, as the passages of a few topics give: a point
/// near the centre of a cluster in a space of few dimensions, mapped into
/// `dim` components by a fixed matrix, with a little noise in each.
struct Space {
    dim: usize,
    latent: usize,
    centres: Vec<Vec<f32>>,
    map: Vec<Vec<f32>>,
}

impl Space {
    fn new(rng: &mut Rng, dim: usize, clusters: usize) -> Space {
        let latent = dim.min(12);
        let centres = (0..clusters)
            .map(|_| (0..latent).map(|_| rng.normal()).collect())
            .collect();
        let map = (0..dim)
            .map(|_| (0..latent).map(|_| rng.normal()).collect())
            .collect();
        Space {
            dim,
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
        let vector = (0..self.dim)
            .map(|i| {
                let mapped: f32 = self.map[i].iter().zip(&point).map(|(m, p)| m * p).sum();
                mapped + 0.3 * rng.normal()
            })
            .collect();
        unit(vector)
    }

    /// The vectors of the 1 to 3 passages of a text.
    fn passages(&self, rng: &mut Rng) -> Vec<Vec<f32>> {
        (0..1 + rng.below(3)).map(|_| self.vector(rng)).collect()
    }

    fn text(&self, rng: &mut Rng, rid: i32, tid: u64) -> Text {
        let vectors = self.passages(rng);
        let spans = (0..vectors.len() as u32)
            .map(|n| (n * 100, n * 100 + 100))
            .collect();
        Text {
            rid,
            tid,
            spans,
            vectors,
        }
    }
}

/// The score of the best passage of `vectors`.
fn best(vectors: &[Vec<f32>], query: &[f32]) -> f32 {
    vectors
        .iter()
        .map(|v| dot(query, v))
        .fold(f32::NEG_INFINITY, f32::max)
}

/// The truth: every text that `allow` allows, scored exactly, by score
/// then by rid descending, the first `k`.
fn truth(texts: &[Text], query: &[f32], k: usize, allow: impl Fn(i32) -> bool) -> Vec<(i32, f32)> {
    let mut scored: Vec<(i32, f32)> = texts
        .iter()
        .filter(|t| allow(t.rid))
        .map(|t| (t.rid, best(&t.vectors, query)))
        .collect();
    scored.sort_by(|a, b| b.1.total_cmp(&a.1).then(b.0.cmp(&a.0)));
    scored.truncate(k);
    scored
}

/// Check that `got` gives the rids of `want` in its order. Rids whose
/// scores differ by less than 10^-6 can come in either order.
fn assert_order(got: &[Hit], want: &[(i32, f32)], what: &str) {
    assert_eq!(got.len(), want.len(), "{what}: the count of the hits");
    for (place, (hit, (rid, score))) in got.iter().zip(want).enumerate() {
        assert!(
            (hit.score - score).abs() < 1e-6,
            "{what}: place {place}: the score {} of rid {}, not {score} of rid {rid}",
            hit.score,
            hit.rid
        );
        let tied = want
            .iter()
            .any(|(r, s)| *r == hit.rid && (s - score).abs() < 1e-6);
        assert!(
            hit.rid == *rid || tied,
            "{what}: place {place}: rid {} for rid {rid}",
            hit.rid
        );
    }
}

/// The share of the rids of `want` that `got` gives.
fn recall(got: &[Hit], want: &[(i32, f32)]) -> f64 {
    if want.is_empty() {
        return 1.0;
    }
    let truth: HashSet<i32> = want.iter().map(|w| w.0).collect();
    got.iter().filter(|h| truth.contains(&h.rid)).count() as f64 / want.len() as f64
}

/// Check the bound of ADR 0073 on the recalls of the queries: a mean of
/// 0.95 or more, and 95 % of the queries at 0.8 or more.
fn assert_bound(recalls: &mut [f64], what: &str) {
    let mean = recalls.iter().sum::<f64>() / recalls.len() as f64;
    recalls.sort_by(f64::total_cmp);
    let low = recalls[recalls.len() / 20];
    let worst = recalls[0];
    let good = recalls.iter().filter(|r| **r >= 0.8).count() as f64 / recalls.len() as f64;
    assert!(
        mean >= 0.95,
        "{what}: a mean recall of {mean:.3} (5 % under {low:.3}, worst {worst:.3})"
    );
    assert!(
        good >= 0.95,
        "{what}: {good:.3} of the queries at 0.8 or more (5 % under {low:.3}, worst {worst:.3})"
    );
}

/// The keys of `rids`.
fn bitmap(rids: impl IntoIterator<Item = i32>) -> RoaringBitmap {
    rids.into_iter().map(key).collect()
}

/// A share `share` of `rids`, drawn by `rng`.
fn sample(rng: &mut Rng, rids: &[i32], share: f64) -> RoaringBitmap {
    let bound = (share * 1_000_000.0) as u64;
    bitmap(
        rids.iter()
            .copied()
            .filter(|_| rng.below(1_000_000) < bound),
    )
}

#[test]
fn the_exact_search_gives_the_order_of_a_sorted_scan() {
    let mut rng = Rng(1);
    let space = Space::new(&mut rng, 32, 20);
    let mut texts: Vec<Text> = (0..3_000).map(|rid| space.text(&mut rng, rid, 1)).collect();
    let index = Builtin::new(Settings {
        graph_rows: GRAPH_ROWS,
        threads: 2,
    });
    index.upsert(&texts).unwrap();
    // A delete and an upsert of a rid that the index holds leave dead rows
    // in the matrix.
    let gone: Vec<i32> = (0..3_000).filter(|rid| rid % 7 == 0).collect();
    index.delete(&gone).unwrap();
    texts.retain(|t| t.rid % 7 != 0);
    let mut changed = Vec::new();
    for text in texts.iter_mut().filter(|t| t.rid % 5 == 0) {
        *text = space.text(&mut rng, text.rid, 2);
        changed.push(text.clone());
    }
    index.upsert(&changed).unwrap();
    index.advance(2, 0).unwrap();
    assert_eq!(index.len(), texts.len());
    assert!(!index.has_graph(), "no graph under vector-graph-rows");

    let rids: Vec<i32> = (0..3_000).collect();
    let filter = sample(&mut rng, &rids, 0.3);
    let by_rid: BTreeMap<i32, &Text> = texts.iter().map(|t| (t.rid, t)).collect();
    for q in 0..50 {
        let query = space.vector(&mut rng);
        for k in [1, 10, 100] {
            let want = Want { k, passages: 2 };
            let (hits, way) = index.search_way(&query, want, Prefilter::All).unwrap();
            assert_eq!(way, Way::Exact);
            assert_order(&hits, &truth(&texts, &query, k, |_| true), "no prefilter");
            let trait_hits = index
                .search(&query, want, Prefilter::All, &Hints::default())
                .unwrap();
            assert_eq!(trait_hits, hits, "the trait gives the same hits");
            for hit in &hits {
                let text = by_rid[&hit.rid];
                assert_eq!(hit.tid, text.tid, "query {q}: the tid of rid {}", hit.rid);
                assert_eq!(hit.passages.len(), text.vectors.len().min(2));
                assert_eq!(hit.score, hit.passages[0].score);
                for pair in hit.passages.windows(2) {
                    assert!(pair[0].score >= pair[1].score, "the passages by score");
                }
                for passage in &hit.passages {
                    let n = passage.n as usize;
                    assert_eq!((passage.start, passage.end), text.spans[n]);
                    assert_eq!(passage.score, dot(&query, &text.vectors[n]));
                }
            }
            let (hits, way) = index
                .search_way(&query, want, Prefilter::Rids(&filter))
                .unwrap();
            assert_eq!(way, Way::Filter);
            let allowed = |rid| filter.contains(key(rid));
            assert_order(&hits, &truth(&texts, &query, k, allowed), "30 %");
        }
    }
}

#[test]
fn the_recall_at_10_of_the_graph_is_at_least_the_bound_of_adr_0073() {
    let mut rng = Rng(2);
    let space = Space::new(&mut rng, 48, 40);
    let texts: Vec<Text> = (0..10_000)
        .map(|rid| space.text(&mut rng, rid, 1))
        .collect();
    let rids: Vec<i32> = texts.iter().map(|t| t.rid).collect();
    let graph = Builtin::new(Settings {
        graph_rows: 0,
        threads: 4,
    });
    graph.upsert(&texts).unwrap();
    graph.build_graph();
    assert!(graph.has_graph());
    let queries: Vec<Vec<f32>> = (0..200).map(|_| space.vector(&mut rng)).collect();
    for (what, share) in [
        ("no prefilter", None),
        ("30 %", Some(0.3)),
        ("1 %", Some(0.01)),
    ] {
        let filter = share.map(|s| sample(&mut rng, &rids, s));
        let mut recalls = Vec::new();
        for query in &queries {
            let prefilter = filter.as_ref().map_or(Prefilter::All, Prefilter::Rids);
            let want = Want { k: 10, passages: 1 };
            let (hits, way) = graph.search_way(query, want, prefilter).unwrap();
            assert_eq!(way, Way::Graph, "{what}");
            let allowed = |rid| filter.as_ref().is_none_or(|f| f.contains(key(rid)));
            recalls.push(recall(&hits, &truth(&texts, query, 10, allowed)));
        }
        assert_bound(&mut recalls, what);
    }
}

#[test]
fn a_row_outside_the_prefilter_never_appears_and_never_takes_the_place_of_an_allowed_row() {
    let mut rng = Rng(3);
    let space = Space::new(&mut rng, 32, 20);
    let mut texts: Vec<Text> = (0..4_000).map(|rid| space.text(&mut rng, rid, 1)).collect();
    let graph = Builtin::new(Settings {
        graph_rows: 0,
        threads: 2,
    });
    let exact = Builtin::new(Settings::default());
    for index in [&graph, &exact] {
        index.upsert(&texts).unwrap();
    }
    graph.build_graph();
    assert!(graph.has_graph());
    // Dead nodes in the graph, and a tail of rows outside it.
    let gone: Vec<i32> = (0..4_000).filter(|rid| rid % 11 == 0).collect();
    texts.retain(|t| t.rid % 11 != 0);
    let mut changed = Vec::new();
    for text in texts.iter_mut().filter(|t| t.rid % 13 == 0) {
        *text = space.text(&mut rng, text.rid, 2);
        changed.push(text.clone());
    }
    for index in [&graph, &exact] {
        index.delete(&gone).unwrap();
        index.upsert(&changed).unwrap();
    }
    let live: Vec<i32> = texts.iter().map(|t| t.rid).collect();
    let held: HashSet<i32> = live.iter().copied().collect();

    for q in 0..30 {
        let query = space.vector(&mut rng);
        // The rids farthest from the query: the worst prefilter for a walk.
        let mut far: Vec<(i32, f32)> = texts
            .iter()
            .map(|t| (t.rid, best(&t.vectors, &query)))
            .collect();
        far.sort_by(|a, b| a.1.total_cmp(&b.1));
        let mut filters: Vec<(&str, RoaringBitmap)> = vec![
            ("empty", RoaringBitmap::new()),
            ("one rid", bitmap([live[q * 7]])),
            ("7 rids", bitmap(live[q..q + 7].iter().copied())),
            ("10 rids", bitmap(live[q + 100..q + 110].iter().copied())),
            (
                "10 live, 20 deleted and 5 absent rids",
                bitmap(
                    live[q + 200..q + 210]
                        .iter()
                        .copied()
                        .chain(gone[q..q + 20].iter().copied())
                        .chain(10_000..10_005),
                ),
            ),
            ("the farthest 40", bitmap(far[..40].iter().map(|f| f.0))),
            ("1 %", sample(&mut rng, &live, 0.01)),
            ("30 %", sample(&mut rng, &live, 0.3)),
        ];
        filters.push(("every rid", bitmap(live.iter().copied())));
        for (what, filter) in &filters {
            let allowed = filter
                .iter()
                .filter(|k| held.contains(&zoe_vectors::index::rid(*k)));
            let allowed = allowed.count();
            for k in [10, 50] {
                let want = Want { k, passages: 1 };
                for (name, index) in [("graph", &graph), ("exact", &exact)] {
                    let (hits, way) = index
                        .search_way(&query, want, Prefilter::Rids(filter))
                        .unwrap();
                    let label = format!("{name}, {what}, k = {k}, query {q}");
                    let rids: HashSet<i32> = hits.iter().map(|h| h.rid).collect();
                    assert_eq!(rids.len(), hits.len(), "{label}: a rid comes back twice");
                    for hit in &hits {
                        assert!(
                            filter.contains(key(hit.rid)),
                            "{label}: rid {} is outside",
                            hit.rid
                        );
                        assert!(
                            held.contains(&hit.rid),
                            "{label}: rid {} is deleted",
                            hit.rid
                        );
                    }
                    assert_eq!(hits.len(), k.min(allowed), "{label}: the allowed hits");
                    if way != Way::Graph {
                        let allow = |rid| filter.contains(key(rid));
                        assert_order(&hits, &truth(&texts, &query, k, allow), &label);
                    }
                }
            }
        }
        let want = Want { k: 10, passages: 1 };
        let (hits, way) = graph.search_way(&query, want, Prefilter::All).unwrap();
        assert_eq!(way, Way::Graph);
        assert_eq!(hits.len(), 10);
        assert!(hits.iter().all(|h| held.contains(&h.rid)));
    }
}

/// One write of a transaction.
enum Write {
    /// A text of a rid.
    Text(i32, String),
    /// An unindex of a rid.
    Unindex(i32),
    /// The policy of the vectors of the catalog.
    Policy(&'static str),
    /// The registration of the catalog in `zoe.catalog`, which the
    /// follower of the vectors needs.
    Catalog,
}

/// Commit `writes` in one transaction. Return the tid.
fn commit(store: &Store, writes: &[Write]) -> u64 {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for write in writes {
        match write {
            Write::Catalog => txn
                .kv_set(
                    Flavour::Durable,
                    "zoe.catalog",
                    &CATALOG.to_be_bytes(),
                    b"",
                    None,
                )
                .unwrap(),
            Write::Text(rid, text) => txn
                .text_set(Oid(CATALOG), INDEX, *rid, "en", text, before)
                .unwrap(),
            Write::Unindex(rid) => txn.text_unindex(Oid(CATALOG), INDEX, *rid, before).unwrap(),
            Write::Policy(json) => txn
                .kv_set(
                    Flavour::Durable,
                    NAMESPACE,
                    &CATALOG.to_be_bytes(),
                    json.as_bytes(),
                    None,
                )
                .unwrap(),
        }
    }
    txn.vote().unwrap();
    txn.finish().unwrap().0
}

/// The text of `rid` in its version `version`.
fn words(rid: i32, version: u32) -> String {
    format!("the text of rid {rid} in its version {version}")
}

/// Put the vectors of the delta of `rid` at `tid`: one passage of two
/// bytes for each vector.
fn put(store: &Store, rid: i32, tid: u64, vectors: &[Vec<f32>]) {
    let passages: Vec<Passage<'_>> = (0u32..)
        .zip(vectors)
        .map(|(n, vector)| Passage {
            start: n * 2,
            end: n * 2 + 2,
            vector,
        })
        .collect();
    store
        .vector_put(
            Oid(CATALOG),
            INDEX,
            rid,
            Tid(tid),
            MODEL,
            &passages,
            VectorEncoding::Float32,
        )
        .unwrap();
}

/// The live texts of a snapshot: the tid of the delta of each rid and its
/// vectors.
type Live = BTreeMap<i32, (u64, Vec<Vec<f32>>)>;

/// The truth of a snapshot: the live texts that `allow` allows, by score.
fn truth_at(live: &Live, query: &[f32], k: usize, allow: impl Fn(i32) -> bool) -> Vec<Hit> {
    let mut hits: Vec<Hit> = live
        .iter()
        .filter(|(rid, _)| allow(**rid))
        .map(|(rid, (tid, vectors))| Hit {
            rid: *rid,
            tid: *tid,
            score: best(vectors, query),
            passages: Vec::new(),
        })
        .collect();
    zoe_vectors::index::order(&mut hits);
    hits.truncate(k);
    hits
}

/// Check that an answer gives the truth of its snapshot: the same rids, in
/// the same order up to ties, each with the tid of its live delta.
fn assert_live(answer: &Answer, want: &[Hit], what: &str) {
    assert_eq!(
        answer.hits.len(),
        want.len(),
        "{what}: the count of the hits"
    );
    for (place, (hit, truth)) in answer.hits.iter().zip(want).enumerate() {
        assert!(
            (hit.score - truth.score).abs() < 1e-5,
            "{what}: place {place}: the score {} of rid {}, not {} of rid {}",
            hit.score,
            hit.rid,
            truth.score,
            truth.rid
        );
        let same = want
            .iter()
            .find(|w| w.rid == hit.rid)
            .unwrap_or_else(|| panic!("{what}: rid {} is not in the truth", hit.rid));
        assert_eq!(hit.tid, same.tid, "{what}: the tid of rid {}", hit.rid);
        assert!(
            (hit.score - same.score).abs() < 1e-5,
            "{what}: rid {}",
            hit.rid
        );
    }
}

/// Start a holder on `store`.
fn start(
    store: &Arc<Store>,
    dir: &Path,
    read_only: bool,
    graph_rows: usize,
    hooks: HolderHooks,
) -> Holder {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn StoreRef>));
    let config = HolderConfig {
        dir: Some(dir.to_owned()),
        read_only,
        settings: Settings {
            graph_rows,
            threads: 2,
        },
        wait: WAIT,
        hooks,
        ..HolderConfig::default()
    };
    Holder::start(open, store.last_transaction().0, config)
}

/// Wait until the index of the holder is ready at `tid` or later.
fn ready(holder: &Holder, tid: u64) -> bool {
    holder.wait_for(WAIT, |counts| {
        counts.iter().any(|c| c.state == "ready" && c.tid >= tid)
    })
}

/// Search the first model of the policy of the catalog before `before`.
fn search(
    holder: &Holder,
    vector: &[f32],
    k: usize,
    prefilter: Prefilter<'_>,
    before: u64,
) -> Result<Answer, SearchError> {
    holder.search(&Query {
        catalog: CATALOG,
        index: None,
        model: None,
        vector,
        want: Want { k, passages: 1 },
        prefilter,
        hints: Hints::default(),
        before,
    })
}

/// Give the follower of the vectors its consumer for the fingerprint of
/// `json`, as at the end of its pass: the index takes that fingerprint.
fn follower_done(store: &Store, json: &str) {
    let fingerprint = Policy::parse(json.as_bytes()).unwrap().fingerprint;
    let consumer = policy::consumer(CATALOG, MODEL, fingerprint);
    store.feed_subscribe(&consumer, None).unwrap();
}

#[test]
fn a_search_as_of_an_older_tid_gives_the_vectors_that_were_live_then() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-as-of");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let mut rng = Rng(4);
    let space = Space::new(&mut rng, 16, 4);
    commit(&store, &[Write::Policy(POLICY)]);
    follower_done(&store, POLICY);
    let mut live = Live::new();
    let texts: Vec<Write> = (1..=40)
        .map(|rid| Write::Text(rid, words(rid, 1)))
        .collect();
    let t1 = commit(&store, &texts);
    for rid in 1..=40 {
        let vectors = space.passages(&mut rng);
        put(&store, rid, t1, &vectors);
        live.insert(rid, (t1, vectors));
    }
    let at_t1 = live.clone();
    let holder = start(
        &store,
        dir.path(),
        false,
        GRAPH_ROWS,
        HolderHooks::default(),
    );
    assert!(ready(&holder, t1), "the index loads");

    // New texts of rids 1 to 10, an unindex of rids 11 to 15, new rids 41
    // to 45, and the rid 46, whose vectors the follower has not put yet.
    let mut writes: Vec<Write> = (1..=10)
        .map(|rid| Write::Text(rid, words(rid, 2)))
        .collect();
    writes.extend((11..=15).map(Write::Unindex));
    writes.extend((41..=46).map(|rid| Write::Text(rid, words(rid, 1))));
    let t2 = commit(&store, &writes);
    for rid in (1..=10).chain(41..=45) {
        let vectors = space.passages(&mut rng);
        put(&store, rid, t2, &vectors);
        live.insert(rid, (t2, vectors));
    }
    for rid in 11..=15 {
        live.remove(&rid);
    }
    let at_t2 = live.clone();

    let mut queries: Vec<Vec<f32>> = vec![
        at_t2[&3].1[0].clone(),
        at_t1[&3].1[0].clone(),
        at_t1[&12].1[0].clone(),
        at_t2[&42].1[0].clone(),
    ];
    queries.extend((0..10).map(|_| space.vector(&mut rng)));
    let some = bitmap(1..=20);
    let check = |holder: &Holder, when: &str| {
        for (q, query) in queries.iter().enumerate() {
            for (snapshot, live, pending) in [(t1, &at_t1, 0), (t2, &at_t2, 1)] {
                let what = format!("{when}, query {q}, snapshot {snapshot:#x}");
                let answer = search(holder, query, 10, Prefilter::All, snapshot + 1).unwrap();
                assert_live(&answer, &truth_at(live, query, 10, |_| true), &what);
                assert_eq!(answer.pending, pending, "{what}: the pending texts");
                let answer =
                    search(holder, query, 10, Prefilter::Rids(&some), snapshot + 1).unwrap();
                let allow = |rid| some.contains(key(rid));
                assert_live(&answer, &truth_at(live, query, 10, allow), &what);
            }
        }
    };
    // The holder has not seen the commit at t2: the index is behind it.
    assert!(holder.counts().iter().all(|c| c.tid == t1));
    check(&holder, "the index behind");
    holder.committed(t2);
    assert!(ready(&holder, t2), "the index steps");
    check(&holder, "the index ahead");
    holder.stop();
}

/// A gate that holds each build of a graph until the test opens it.
#[derive(Default)]
struct Gate {
    open: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn hooks(self: &Arc<Gate>) -> HolderHooks {
        let gate = Arc::clone(self);
        let hook: Hook = Arc::new(move |_: &IndexId| {
            let open = gate.open.lock().unwrap();
            let _ = gate.changed.wait_timeout_while(open, WAIT, |open| !*open);
        });
        HolderHooks {
            before_graph: Some(hook),
            ..HolderHooks::default()
        }
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

#[test]
fn a_missing_damaged_or_stale_graph_is_rebuilt_and_the_queries_meanwhile_give_the_exact_answer() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-graph-rebuilt");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let mut rng = Rng(5);
    let space = Space::new(&mut rng, 16, 8);
    commit(&store, &[Write::Policy(POLICY)]);
    follower_done(&store, POLICY);
    let texts: Vec<Write> = (0..600)
        .map(|rid| Write::Text(rid, words(rid, 1)))
        .collect();
    let t1 = commit(&store, &texts);
    let mut live = Live::new();
    for rid in 0..600 {
        let vectors = vec![space.vector(&mut rng)];
        put(&store, rid, t1, &vectors);
        live.insert(rid, (t1, vectors));
    }
    let queries: Vec<Vec<f32>> = (0..20).map(|_| space.vector(&mut rng)).collect();
    let path = file::path(dir.path(), CATALOG, INDEX, MODEL);

    let rebuilt = |what: &str| {
        let gate = Arc::new(Gate::default());
        let holder = start(&store, dir.path(), false, 100, gate.hooks());
        assert!(ready(&holder, t1), "{what}: the index loads");
        assert!(
            holder.counts().iter().all(|c| c.graph_rows == 0),
            "{what}: no graph yet"
        );
        let now = store.last_transaction().0 + 1;
        for query in &queries {
            let answer = search(&holder, query, 10, Prefilter::All, now).unwrap();
            assert_eq!(answer.way, Way::Exact, "{what}");
            assert_live(&answer, &truth_at(&live, query, 10, |_| true), what);
        }
        gate.open();
        assert!(
            holder.wait_for(WAIT, |c| c.iter().any(|c| c.graph_rows > 0)),
            "{what}: the graph is rebuilt"
        );
        for query in &queries {
            let answer = search(&holder, query, 10, Prefilter::All, now).unwrap();
            assert_eq!(answer.way, Way::Graph, "{what}");
            assert_eq!(answer.hits.len(), 10, "{what}");
        }
        holder.stop();
        assert!(path.exists(), "{what}: the clean close writes the file");
    };
    let flip = |at: usize| {
        let mut bytes = std::fs::read(&path).unwrap();
        let at = at.min(bytes.len() - 1);
        bytes[at] ^= 0x10;
        std::fs::write(&path, bytes).unwrap();
    };

    assert!(!path.exists());
    rebuilt("a missing file");

    // A file that serves gives its graph at once.
    {
        let holder = start(&store, dir.path(), false, 100, HolderHooks::default());
        assert!(ready(&holder, t1));
        assert!(
            holder.counts().iter().all(|c| c.graph_rows > 0),
            "the graph loads"
        );
        holder.stop();
    }

    let len = std::fs::metadata(&path).unwrap().len() as usize;
    flip(len - 20);
    rebuilt("a damaged graph");
    flip(100);
    rebuilt("a damaged file");

    // Another policy: the file is of another fingerprint.
    commit(
        &store,
        &[Write::Policy(r#"{"models": ["model-a"], "size": 500}"#)],
    );
    rebuilt("a stale file");
}

/// The name, the size and the time of change of each entry of `dir`.
fn listing(dir: &Path) -> BTreeMap<String, (u64, SystemTime)> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return BTreeMap::new();
    };
    entries
        .map(|e| {
            let e = e.unwrap();
            let m = e.metadata().unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                (m.len(), m.modified().unwrap()),
            )
        })
        .collect()
}

#[test]
fn a_read_only_open_writes_nothing_beside_the_store() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-read-only");
    let mut rng = Rng(6);
    let space = Space::new(&mut rng, 16, 8);
    let mut live = Live::new();
    let t1 = {
        let store = Arc::new(Store::open(dir.path()).unwrap());
        commit(&store, &[Write::Policy(POLICY)]);
        follower_done(&store, POLICY);
        let texts: Vec<Write> = (0..300)
            .map(|rid| Write::Text(rid, words(rid, 1)))
            .collect();
        let t1 = commit(&store, &texts);
        for rid in 0..300 {
            let vectors = space.passages(&mut rng);
            put(&store, rid, t1, &vectors);
            live.insert(rid, (t1, vectors));
        }
        let holder = start(&store, dir.path(), false, 100, HolderHooks::default());
        assert!(holder.wait_for(WAIT, |c| c.iter().any(|c| c.graph_rows > 0)));
        holder.stop();
        t1
    };
    let vectors = dir.path().join(file::DIRECTORY);
    let folder = file::folder(dir.path(), CATALOG);
    let path = file::path(dir.path(), CATALOG, INDEX, MODEL);
    assert!(path.exists(), "the writer writes the file");
    let queries: Vec<Vec<f32>> = (0..10).map(|_| space.vector(&mut rng)).collect();
    let read = |what: &str| {
        let store = Arc::new(Store::open_read_only(dir.path()).unwrap());
        let holder = start(&store, dir.path(), true, 100, HolderHooks::default());
        assert!(ready(&holder, t1), "{what}: the index loads");
        for query in &queries {
            let answer = search(&holder, query, 10, Prefilter::All, t1 + 1).unwrap();
            if answer.way != Way::Graph {
                assert_live(&answer, &truth_at(&live, query, 10, |_| true), what);
            }
            assert_eq!(answer.hits.len(), 10, "{what}");
        }
        // A graph in memory may build: the holder writes it nowhere.
        let _ = holder.wait_for(Duration::from_secs(5), |c| {
            c.iter().any(|c| c.graph_rows > 0)
        });
        holder.stop();
        drop(holder);
        drop(store);
    };

    // With the file of the writer: the read-only open reads it.
    let before = (listing(&vectors), listing(&folder));
    std::thread::sleep(Duration::from_millis(20));
    read("with the file");
    assert_eq!((listing(&vectors), listing(&folder)), before);

    // Without it: the read-only open loads the index in memory.
    std::fs::remove_dir_all(&vectors).unwrap();
    read("without the file");
    assert!(!vectors.exists(), "the read-only open makes no vectors/");
}

#[test]
fn an_encrypted_store_opens_no_graph() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-encrypted");
    let key = WrappingKey::parse("ab".repeat(32).as_bytes()).unwrap();
    let options = Options {
        encryption_key: Some(key),
        ..Options::default()
    };
    let store = Arc::new(Store::open_with(dir.path(), options).unwrap());
    assert!(store.is_encrypted());
    commit(&store, &[Write::Policy(POLICY)]);
    let texts: Vec<Write> = (0..50).map(|rid| Write::Text(rid, words(rid, 1))).collect();
    let t1 = commit(&store, &texts);
    let passages = [Passage {
        start: 0,
        end: 2,
        vector: &[1.0, 0.0],
    }];
    let refused = store.vector_put(
        Oid(CATALOG),
        INDEX,
        1,
        Tid(t1),
        MODEL,
        &passages,
        VectorEncoding::Float32,
    );
    assert!(
        matches!(refused, Err(ZoeError::Unsupported(_))),
        "{refused:?}"
    );

    let holder = start(&store, dir.path(), false, 0, HolderHooks::default());
    let answer = search(&holder, &[1.0, 0.0], 10, Prefilter::All, t1 + 1);
    assert!(
        matches!(answer, Err(SearchError::Unsupported(_))),
        "{answer:?}"
    );
    assert_eq!(answer.unwrap_err().reason(), "unsupported");
    holder.committed(t1);
    std::thread::sleep(Duration::from_millis(600));
    assert!(holder.counts().is_empty(), "no index");
    holder.stop();
    assert!(
        !dir.path().join(file::DIRECTORY).exists(),
        "an encrypted store has no vectors/"
    );
}

/// The model of the providers of the test of a change of the provider.
const STUB: &str = "stub-16";

/// The policy of that test.
const STUB_POLICY: &str = r#"{"models": ["stub-16"]}"#;

/// The texts of that test: rids 1 to `RIDS`.
const RIDS: i32 = 40;

/// The topics and the words of the texts and of the queries.
const TOPICS: [&str; 5] = ["harbour", "orchard", "glacier", "market", "library"];
const NOUNS: [&str; 7] = [
    "lamp", "river", "ledger", "violin", "bridge", "tower", "garden",
];

/// The stub provider with a seed of its own: the vector of a text is the
/// sum of a vector for each word, from the seed and the word, made unit
/// length. So texts that share words give near vectors, and another seed
/// gives other vectors under the same model id. A call after the first
/// `budget` calls fails.
struct Seeded {
    seed: u64,
    calls: AtomicUsize,
    budget: AtomicUsize,
}

impl Seeded {
    fn new(seed: u64) -> Arc<Seeded> {
        Arc::new(Seeded {
            seed,
            calls: AtomicUsize::new(0),
            budget: AtomicUsize::new(usize::MAX),
        })
    }

    fn vector(&self, text: &str) -> Vec<f32> {
        let mut vector = vec![0f32; 16];
        for word in text.split(|c: char| !c.is_alphanumeric()) {
            if word.is_empty() {
                continue;
            }
            let mut hash = self.seed;
            for byte in word.to_lowercase().bytes() {
                hash = (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
            }
            let mut rng = Rng(hash);
            for x in &mut vector {
                *x += rng.normal();
            }
        }
        unit(vector)
    }

    /// Let `calls` more calls succeed, then fail each call.
    fn fail_after(&self, calls: usize) {
        let made = self.calls.load(Ordering::SeqCst);
        self.budget.store(made + calls, Ordering::SeqCst);
    }

    /// The provider as the follower takes it, with an identity of its
    /// seed.
    fn follower_model(self: &Arc<Seeded>) -> Model {
        Model {
            provider: Arc::clone(self) as Arc<dyn Provider>,
            identity: format!(r#"{{"seed":{}}}"#, self.seed),
            read_identity: None,
        }
    }
}

impl Provider for Seeded {
    fn model(&self) -> &str {
        STUB
    }

    fn dimension(&self) -> Option<usize> {
        Some(16)
    }

    fn max_batch(&self) -> usize {
        4
    }

    fn embed(&self, _: Role, texts: &[&str], _: &Stop) -> Result<Vec<Outcome>, EmbedError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call >= self.budget.load(Ordering::SeqCst) {
            return Err(EmbedError::Unavailable(
                "the test fails the call".to_owned(),
            ));
        }
        Ok(texts.iter().map(|text| Ok(self.vector(text))).collect())
    }
}

/// The text of `rid` in its version `version`, of a topic and with a word.
fn topic_text(rid: i32, version: u32) -> String {
    let at = rid as usize;
    format!(
        "the text of rid {rid} in its version {version} on the {} and the {}",
        TOPICS[at % TOPICS.len()],
        NOUNS[at % NOUNS.len()]
    )
}

/// A follower of `provider` that hands each put to `holder`, run round by
/// round.
fn follower(provider: &Arc<Seeded>, holder: &Arc<Holder>) -> Engine {
    let holder = Arc::downgrade(holder);
    let config = Config {
        models: vec![provider.follower_model()],
        handed: Some(Arc::new(move |put: &Put| {
            if let Some(holder) = holder.upgrade() {
                holder.handed(put.clone());
            }
        })),
        retry: Duration::from_millis(1),
        retry_most: Duration::from_millis(4),
        ..Config::default()
    };
    Engine::new(config, Arc::new(AtomicBool::new(false)))
}

/// The providers of the consumers of the follower, by fingerprint.
fn providers(store: &Store) -> Vec<u32> {
    store
        .outbox_consumers()
        .unwrap()
        .into_iter()
        .filter_map(|c| Name::parse(&c.name))
        .map(|n| n.provider)
        .collect()
}

/// Run rounds of `engine` until the consumers of the follower are of the
/// provider `provider` alone.
fn pass(engine: &mut Engine, store: &Store, provider: u32) {
    let deadline = Instant::now() + WAIT;
    while providers(store) != [provider] {
        assert!(Instant::now() < deadline, "the pass of the follower ends");
        engine.round(store, store.last_transaction());
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The live texts of the store before `before`, with their vectors of the
/// model `STUB` made unit length, and the text of each passage.
fn stored(store: &Store, before: u64) -> (Live, BTreeMap<i32, Vec<String>>) {
    let mut live = Live::new();
    let mut texts = BTreeMap::new();
    store
        .vectors_as_of(Oid(CATALOG), INDEX, STUB, Tid(before), |found| {
            let mut vectors = Vec::new();
            let mut spans = Vec::new();
            for row in &found.vectors {
                vectors.push(unit(row.components.to_f32()));
                spans.push(found.text[row.start as usize..row.end as usize].to_owned());
            }
            live.insert(found.rid, (found.tid.0, vectors));
            texts.insert(found.rid, spans);
        })
        .unwrap();
    (live, texts)
}

/// Tell if the vector `stored` is the vector of `provider` for `text`, up
/// to the rounding of the encoding of the store.
fn of(provider: &Seeded, text: &str, stored: &[f32]) -> bool {
    let want = provider.vector(text);
    want.iter().zip(stored).all(|(a, b)| (a - b).abs() < 1e-2)
}

#[test]
fn a_change_of_the_provider_drops_the_index_until_the_rebuild_after_the_pass() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-provider");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let old = Seeded::new(1);
    let new = Seeded::new(2);
    let (old_fp, new_fp) = (
        old.follower_model().fingerprint(),
        new.follower_model().fingerprint(),
    );
    assert_ne!(old_fp, new_fp);
    commit(&store, &[Write::Catalog, Write::Policy(STUB_POLICY)]);
    let texts: Vec<Write> = (1..=RIDS)
        .map(|rid| Write::Text(rid, topic_text(rid, 1)))
        .collect();
    commit(&store, &texts);
    let path = file::path(dir.path(), CATALOG, INDEX, STUB);
    let mut queries: Vec<Vec<f32>> = Vec::new();
    for (q, topic) in TOPICS.iter().enumerate() {
        let text = format!("the {topic} and the {}", NOUNS[q % NOUNS.len()]);
        queries.push(old.vector(&text));
        queries.push(new.vector(&text));
    }
    let some = bitmap((1..=RIDS).filter(|rid| rid % 3 == 0));
    let all = RIDS as usize;
    let check = |holder: &Holder, live: &Live, what: &str| {
        let now = store.last_transaction().0 + 1;
        for (q, query) in queries.iter().enumerate() {
            let what = format!("{what}, query {q}");
            let answer = search(holder, query, all, Prefilter::All, now).unwrap();
            assert_eq!(answer.hits.len(), all, "{what}: each text");
            assert_live(&answer, &truth_at(live, query, all, |_| true), &what);
            assert_eq!(answer.pending, 0, "{what}: the pending texts");
            let answer = search(holder, query, 10, Prefilter::Rids(&some), now).unwrap();
            let allow = |rid| some.contains(key(rid));
            assert_live(&answer, &truth_at(live, query, 10, allow), &what);
        }
    };

    // The first provider: its pass puts each text, and the drain upserts
    // each put. Then an edit steps the index, which takes the fingerprint
    // of the policy, and a clean close writes the file.
    let holder = Arc::new(start(
        &store,
        dir.path(),
        false,
        GRAPH_ROWS,
        HolderHooks::default(),
    ));
    let mut first = follower(&old, &holder);
    pass(&mut first, &store, old_fp);
    let t2 = commit(&store, &[Write::Text(1, topic_text(1, 2))]);
    first.round(&store, store.last_transaction());
    holder.committed(t2);
    assert!(
        holder.wait_for(WAIT, |c| c
            .iter()
            .any(|c| c.state == "ready" && c.tid >= t2 && c.rids == all)),
        "the index holds each text: {:?}",
        holder.counts()
    );
    let (live, passages) = stored(&store, t2 + 1);
    assert!(
        passages
            .iter()
            .all(|(rid, spans)| of(&old, &spans[0], &live[rid].1[0])),
        "the store holds the vectors of the first provider"
    );
    check(&holder, &live, "the first provider");
    holder.stop();
    drop(holder);
    assert!(path.exists(), "the clean close writes the file");

    // The second provider, with the same model id and the same policy. Its
    // pass puts a few texts, then a call fails: the store holds the vectors
    // of both providers, and the index drops its own.
    let holder = Arc::new(start(
        &store,
        dir.path(),
        false,
        GRAPH_ROWS,
        HolderHooks::default(),
    ));
    assert!(ready(&holder, t2), "the index loads its file");
    let mut second = follower(&new, &holder);
    new.fail_after(1);
    second.round(&store, store.last_transaction());
    assert_eq!(providers(&store), [old_fp], "the pass did not end");
    assert!(
        holder.wait_for(WAIT, |c| c
            .iter()
            .any(|c| c.state == "dropped" && c.rids == 0)),
        "a put of the second provider drops the index: {:?}",
        holder.counts()
    );
    // The drop removes the file before it empties the index.
    assert!(!path.exists(), "the drop removes the file");
    let (mixed, passages) = stored(&store, t2 + 1);
    let renewed = passages
        .iter()
        .filter(|(rid, spans)| of(&new, &spans[0], &mixed[rid].1[0]))
        .count();
    assert!(
        renewed > 0 && renewed < all,
        "the store holds the vectors of both providers: {renewed} of the second"
    );
    // Until the rebuild, a search gives the exact answer of the vectors of
    // the store.
    check(&holder, &mixed, "the index dropped");
    let answer = search(&holder, &queries[0], 10, Prefilter::All, t2 + 1).unwrap();
    assert_eq!(answer.way, Way::Exact);

    // The pass ends: its subscribe unsubscribes the consumer of the first
    // provider, and the index loads again from the store.
    new.fail_after(usize::MAX / 2);
    pass(&mut second, &store, new_fp);
    assert!(
        holder.wait_for(WAIT, |c| c
            .iter()
            .any(|c| c.state == "ready" && c.tid >= t2 && c.rids == all)),
        "the index loads again after the pass: {:?}",
        holder.counts()
    );
    let (live, passages) = stored(&store, t2 + 1);
    assert!(
        passages
            .iter()
            .all(|(rid, spans)| of(&new, &spans[0], &live[rid].1[0])),
        "the store holds the vectors of the second provider alone"
    );
    // Each search reads each text, and its score is that of the vectors of
    // the second provider.
    check(&holder, &live, "after the rebuild");
    holder.stop();
}
