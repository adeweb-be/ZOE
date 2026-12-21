//! Acceptance test of the backend `qdrant` of the vector indexes of `zoe
//! serve` (ADR 0073, section 5), against a Qdrant server.
//!
//! The tests find Qdrant at the gRPC address of `ZOE_TEST_QDRANT_URL`, and
//! fail when it is not set: `just qdrant` starts a Qdrant, and the Dagger
//! function `test` gives one as a service. Each test keeps its collections
//! under a prefix of its own, and deletes them at its end. A collection of
//! a few thousand small vectors stays under the threshold of the graph of
//! Qdrant, so Qdrant searches it exactly, and the tests can ask for the
//! exact order.
//!
//! - An upsert, a delete and a search give the top k of the exact search,
//!   with the tid and the passages of each rid; a second open reads the
//!   head and the rids back from the collection.
//! - The over-fetch and the check: a prefilter of at most 4,096 rids goes
//!   to Qdrant as a filter on the rid, a larger one through the hints and
//!   the check, and one that the over-fetch does not fill goes in parts. A
//!   rid outside the prefilter never comes back, and each way gives the top
//!   k inside the prefilter.
//! - A row whose tokens changed after its upsert is still filtered by the
//!   bitmap at the tid of the query; a relabel gives Qdrant the new tokens.
//! - In the mirrors of a store, a point carries the tokens of its rid. A
//!   commit that changes the local roles of a container reaches the
//!   payload of each row below it at the next step. A principal who lost
//!   the role never gets the row, before and after the refresh; a
//!   principal who gained it finds the row after it.
//! - A search as of an older tid gives only the vectors live then, with the
//!   index behind the tid and ahead of it.
//! - Qdrant stopped gives `unavailable`; when it is back, the index steps
//!   from the tid of its collection.
//! - A rebuild from the store gives the same answers as the index that
//!   stepped, and an open of the collection serves them with no rebuild.
//! - A put of another provider of the model deletes the collection, and
//!   the searches read the vectors of the store. After the pass of the
//!   follower, the collection builds again from the store and holds no
//!   point of the old provider.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{ErrorKind, copy};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use qdrant_client::qdrant::{PointId, ScrollPointsBuilder, Value};
use roaring::RoaringBitmap;
use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::{CatalogSettings, IndexSettings};
use zoe_catalog::value::Val;
use zoe_catalog::{Config, Hooks, Mirrors, Reads, Wire};
use zoe_core::testing::fresh_dir;
use zoe_core::{Flavour, Oid, Passage, Store, Tid, VectorEncoding};
use zoe_server::qdrant::{Client, Qdrant};
use zoe_vectors::builtin::Way;
use zoe_vectors::builtin::simd::dot;
use zoe_vectors::index::{
    Answer, External, Head, Hints, Hit, Holder, HolderConfig, IndexId, Labels, LabelsOf,
    Observation, Observe, Opener, Prefilter, Put, Query, SearchError, StoreRef, Text, VectorIndex,
    Want, key, normalize, order,
};
use zoe_vectors::policy::{self, NAMESPACE, Policy};

// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use watch::watchdog;

const VARIABLE: &str = "ZOE_TEST_QDRANT_URL";
const CATALOG: u64 = 0x100;
const INDEX: &str = "SearchableText";
const MODEL: &str = "model-a";
const POLICY: &str = r#"{"models": ["model-a"]}"#;
const WAIT: Duration = Duration::from_secs(120);

/// The gRPC address of the Qdrant of the tests.
fn url() -> String {
    std::env::var(VARIABLE).unwrap_or_else(|_| {
        panic!(
            "{VARIABLE} is not set: start Qdrant with `just qdrant`, then run the tests with \
             {VARIABLE}=http://127.0.0.1:6334"
        )
    })
}

/// The socket address of the Qdrant of the tests.
fn address() -> SocketAddr {
    let url = url();
    let host = url
        .strip_prefix("http://")
        .unwrap_or_else(|| panic!("{VARIABLE}: {url} is not an http:// address"))
        .trim_end_matches('/');
    host.to_socket_addrs()
        .unwrap_or_else(|e| panic!("{VARIABLE}: {url}: {e}"))
        .next()
        .unwrap_or_else(|| panic!("{VARIABLE}: {url} gives no address"))
}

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

/// Clustered unit vectors of `dim` components.
struct Space {
    dim: usize,
    centres: Vec<Vec<f32>>,
}

impl Space {
    fn new(rng: &mut Rng, dim: usize, clusters: usize) -> Space {
        let centres = (0..clusters)
            .map(|_| (0..dim).map(|_| rng.normal()).collect())
            .collect();
        Space { dim, centres }
    }

    fn vector(&self, rng: &mut Rng) -> Vec<f32> {
        let centre = &self.centres[rng.below(self.centres.len() as u64) as usize];
        let mut vector: Vec<f32> = (0..self.dim)
            .map(|i| centre[i] + 0.5 * rng.normal())
            .collect();
        assert!(normalize(&mut vector));
        vector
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

/// A runtime for the calls of the backend, a client of the Qdrant of the
/// test, and a prefix of its own. The drop deletes the collections of the
/// prefix.
struct Fixture {
    runtime: tokio::runtime::Runtime,
    prefix: String,
}

impl Fixture {
    fn new(name: &str) -> Fixture {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let prefix = format!("test-{name}-{}-{:x}", std::process::id(), nanos as u64);
        Fixture { runtime, prefix }
    }

    /// A client of the Qdrant at `url`.
    fn client_at(&self, url: &str) -> Client {
        Client::new(url, None, &self.prefix, self.runtime.handle().clone()).unwrap()
    }

    fn client(&self) -> Client {
        self.client_at(&url())
    }

    /// The index of the catalog, the text index and the model of the
    /// tests, with the labels of `labels`.
    fn index(&self, labels: LabelsOf) -> Qdrant {
        Qdrant::new(self.client(), &id(), labels)
    }

    /// Run `call` with a client of the Qdrant of the test.
    fn raw<T: Send + 'static, F>(&self, call: impl FnOnce(qdrant_client::Qdrant) -> F) -> T
    where
        F: Future<Output = Result<T, qdrant_client::QdrantError>> + Send + 'static,
    {
        let raw = qdrant_client::Qdrant::from_url(&url())
            .skip_compatibility_check()
            .build()
            .unwrap();
        self.runtime.block_on(call(raw)).unwrap()
    }

    /// The names of the collections of the prefix.
    fn collections(&self) -> Vec<String> {
        let mine = format!("{}-", self.prefix);
        let all = self.raw(|c| async move { c.list_collections().await });
        all.collections
            .into_iter()
            .map(|c| c.name)
            .filter(|name| name.starts_with(&mine))
            .collect()
    }

    /// Delete the collections of the prefix.
    fn drop_collections(&self) {
        for name in self.collections() {
            self.raw(|c| async move { c.delete_collection(name).await.map(|_| ()) });
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if !thread::panicking() {
            self.drop_collections();
        }
    }
}

fn id() -> IndexId {
    IndexId {
        catalog: CATALOG,
        index: INDEX.to_owned(),
        model: MODEL.to_owned(),
    }
}

/// Labels that give nothing.
fn no_labels() -> LabelsOf {
    Arc::new(|_, _, _| Labels::default())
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

/// The score of the best passage of `vectors`.
fn best(vectors: &[Vec<f32>], query: &[f32]) -> f32 {
    vectors
        .iter()
        .map(|v| dot(query, v))
        .fold(f32::NEG_INFINITY, f32::max)
}

/// The truth: each text that `allow` allows, scored exactly, in the order
/// of the hits, the first `k`.
fn truth(texts: &[Text], query: &[f32], k: usize, allow: impl Fn(i32) -> bool) -> Vec<Hit> {
    let mut hits: Vec<Hit> = texts
        .iter()
        .filter(|t| allow(t.rid))
        .map(|t| Hit {
            rid: t.rid,
            tid: t.tid,
            score: best(&t.vectors, query),
            passages: Vec::new(),
        })
        .collect();
    order(&mut hits);
    hits.truncate(k);
    hits
}

/// The scores of Qdrant and of this test can differ in the last bits.
const CLOSE: f32 = 1e-4;

/// Check that `got` gives the rids of `want` in its order, each with the
/// tid of its text. Rids whose scores are close can come in either order.
fn assert_order(got: &[Hit], want: &[Hit], what: &str) {
    assert_eq!(got.len(), want.len(), "{what}: the count of the hits");
    for (place, (hit, truth)) in got.iter().zip(want).enumerate() {
        assert!(
            (hit.score - truth.score).abs() < CLOSE,
            "{what}: place {place}: the score {} of rid {}, not {} of rid {}",
            hit.score,
            hit.rid,
            truth.score,
            truth.rid
        );
        let same = want
            .iter()
            .find(|w| w.rid == hit.rid && (w.score - truth.score).abs() < CLOSE)
            .unwrap_or_else(|| {
                panic!(
                    "{what}: place {place}: rid {} for rid {}",
                    hit.rid, truth.rid
                )
            });
        assert_eq!(hit.tid, same.tid, "{what}: the tid of rid {}", hit.rid);
    }
}

#[test]
fn an_upsert_a_delete_and_a_search_give_the_top_k_of_the_exact_search() {
    let fixture = Fixture::new("crud");
    let mut rng = Rng(1);
    let space = Space::new(&mut rng, 16, 8);
    let index = fixture.index(no_labels());
    assert_eq!(index.backend(), "qdrant");
    assert_eq!(index.open().unwrap(), None, "no collection yet");
    assert!(fixture.collections().is_empty());

    let mut texts: Vec<Text> = (0..800).map(|rid| space.text(&mut rng, rid, 1)).collect();
    index.upsert(&texts).unwrap();
    index.advance(1, 7).unwrap();
    assert_eq!(
        fixture.collections(),
        vec![fixture.client().collection(&id())]
    );
    // A delete, and new texts with other counts of passages.
    let gone: Vec<i32> = (0..800).filter(|rid| rid % 7 == 0).collect();
    index.delete(&gone).unwrap();
    texts.retain(|t| t.rid % 7 != 0);
    let mut changed = Vec::new();
    for text in texts.iter_mut().filter(|t| t.rid % 5 == 0) {
        *text = space.text(&mut rng, text.rid, 2);
        changed.push(text.clone());
    }
    index.upsert(&changed).unwrap();
    index.advance(2, 7).unwrap();
    assert_eq!(index.len(), texts.len());
    assert_eq!(index.state(), Some((2, 7)));
    let by_rid: BTreeMap<i32, &Text> = texts.iter().map(|t| (t.rid, t)).collect();
    assert_eq!(index.rids(), by_rid.keys().copied().collect::<Vec<_>>());

    let rids: Vec<i32> = (0..800).collect();
    for q in 0..30 {
        let query = space.vector(&mut rng);
        let some = sample(&mut rng, &rids, 0.1);
        for k in [1, 10, 50] {
            let want = Want { k, passages: 3 };
            let what = format!("query {q}, k = {k}");
            let (hits, way) = index
                .search_way(&query, want, Prefilter::All, &Hints::default())
                .unwrap();
            assert_eq!(way, Way::Tokens, "{what}");
            assert_order(&hits, &truth(&texts, &query, k, |_| true), &what);
            let trait_hits = index
                .search(&query, want, Prefilter::All, &Hints::default())
                .unwrap();
            assert_eq!(
                trait_hits.iter().map(|h| h.rid).collect::<Vec<_>>(),
                hits.iter().map(|h| h.rid).collect::<Vec<_>>(),
                "{what}: the trait gives the same hits"
            );
            for hit in &hits {
                let text = by_rid[&hit.rid];
                assert!(!hit.passages.is_empty(), "{what}: rid {}", hit.rid);
                assert!(hit.passages.len() <= text.vectors.len());
                assert_eq!(hit.score, hit.passages[0].score);
                for pair in hit.passages.windows(2) {
                    assert!(pair[0].score >= pair[1].score, "the passages by score");
                }
                for passage in &hit.passages {
                    let n = passage.n as usize;
                    assert!(
                        n < text.vectors.len(),
                        "{what}: a stale passage of rid {}",
                        hit.rid
                    );
                    assert_eq!((passage.start, passage.end), text.spans[n]);
                    assert!((passage.score - dot(&query, &text.vectors[n])).abs() < CLOSE);
                }
            }
            let (hits, way) = index
                .search_way(&query, want, Prefilter::Rids(&some), &Hints::default())
                .unwrap();
            assert_eq!(way, Way::Rids, "{what}");
            let allow = |rid| some.contains(key(rid));
            assert_order(&hits, &truth(&texts, &query, k, allow), &what);
        }
    }
    let (hits, _) = index
        .search_way(
            &space.vector(&mut rng),
            Want { k: 10, passages: 1 },
            Prefilter::Rids(&bitmap(gone.clone())),
            &Hints::default(),
        )
        .unwrap();
    assert!(hits.is_empty(), "a deleted rid never comes back");

    // A second open reads the head and the rids from the collection.
    let again = fixture.index(no_labels());
    let head = again.open().unwrap().expect("the collection has a head");
    assert_eq!(
        head,
        Head {
            tid: 2,
            target: 2,
            fingerprint: 7,
            model: MODEL.to_owned(),
            dimension: 16,
        }
    );
    assert_eq!(again.state(), Some((2, 7)));
    assert_eq!(again.rids(), index.rids());
    for text in &texts {
        assert_eq!(again.tid_of(text.rid), Some(text.tid), "rid {}", text.rid);
    }
    assert_eq!(again.tid_of(0), None, "rid 0 is deleted");
    // A step that stops after `stepping` leaves its target in the head.
    again.stepping(3).unwrap();
    let head = fixture.index(no_labels()).open().unwrap().unwrap();
    assert_eq!((head.tid, head.target), (2, 3));
    // A vector of another dimension is refused.
    let wrong = Text {
        rid: 5_000,
        tid: 3,
        spans: vec![(0, 1)],
        vectors: vec![vec![1.0; 8]],
    };
    assert!(again.upsert(&[wrong]).is_err());
    // A rebuild drops the collection and writes the texts that it gets.
    let mut few = texts[..10].iter().cloned();
    again.rebuild(&mut few, 4, 7).unwrap();
    assert_eq!(again.len(), 10);
    let head = fixture.index(no_labels()).open().unwrap().unwrap();
    assert_eq!((head.tid, head.target), (4, 4));
}

#[test]
fn the_over_fetch_and_the_check_give_the_top_k_inside_the_prefilter() {
    let fixture = Fixture::new("check");
    let mut rng = Rng(2);
    let space = Space::new(&mut rng, 8, 16);
    let texts: Vec<Text> = (0..10_000)
        .map(|rid| Text {
            rid,
            tid: 1,
            spans: vec![(0, 10)],
            vectors: vec![space.vector(&mut rng)],
        })
        .collect();
    let everyone: LabelsOf = Arc::new(|_, _, _| Labels {
        portal_type: Some("Document".to_owned()),
        tokens: Some(vec!["Anonymous".to_owned()]),
    });
    let index = fixture.index(everyone);
    index.upsert(&texts).unwrap();
    index.advance(1, 0).unwrap();
    let rids: Vec<i32> = texts.iter().map(|t| t.rid).collect();
    let tokens = vec!["Anonymous".to_owned()];
    let types = vec!["Document".to_owned()];
    let hints = Hints {
        tokens: Some(&tokens),
        types: Some(&types),
    };

    for q in 0..20 {
        let query = space.vector(&mut rng);
        // The rids farthest from the query: the worst prefilter for an
        // over-fetch.
        let mut far: Vec<(i32, f32)> = texts
            .iter()
            .map(|t| (t.rid, dot(&query, &t.vectors[0])))
            .collect();
        far.sort_by(|a, b| a.1.total_cmp(&b.1));
        let mut shuffled = rids.clone();
        for i in (1..shuffled.len()).rev() {
            shuffled.swap(i, rng.below(i as u64 + 1) as usize);
        }
        let filters: Vec<(&str, RoaringBitmap, Way)> = vec![
            ("1 %", sample(&mut rng, &rids, 0.01), Way::Rids),
            (
                "4,096 rids",
                bitmap(shuffled[..4_096].iter().copied()),
                Way::Rids,
            ),
            ("60 %", sample(&mut rng, &rids, 0.6), Way::Tokens),
            (
                "the farthest 4,200",
                bitmap(far[..4_200].iter().map(|f| f.0)),
                Way::Parts,
            ),
        ];
        for (what, filter, expected) in &filters {
            for k in [10, 50] {
                let label = format!("{what}, k = {k}, query {q}");
                let want = Want { k, passages: 1 };
                let (hits, way) = index
                    .search_way(&query, want, Prefilter::Rids(filter), &hints)
                    .unwrap();
                assert_eq!(way, *expected, "{label}");
                for hit in &hits {
                    assert!(
                        filter.contains(key(hit.rid)),
                        "{label}: rid {} is outside",
                        hit.rid
                    );
                }
                let rids: HashSet<i32> = hits.iter().map(|h| h.rid).collect();
                assert_eq!(rids.len(), hits.len(), "{label}: a rid comes back twice");
                let allow = |rid| filter.contains(key(rid));
                assert_order(&hits, &truth(&texts, &query, k, allow), &label);
            }
        }
        let empty = RoaringBitmap::new();
        let want = Want { k: 10, passages: 1 };
        let (hits, _) = index
            .search_way(&query, want, Prefilter::Rids(&empty), &hints)
            .unwrap();
        assert!(hits.is_empty(), "an empty prefilter gives no hit");
    }
}

#[test]
fn a_row_whose_tokens_changed_after_its_upsert_is_still_filtered_by_the_bitmap_at_the_tid() {
    let fixture = Fixture::new("tokens");
    let mut rng = Rng(3);
    let space = Space::new(&mut rng, 8, 8);
    // The tokens of each rid as the mirror resolves them. The test changes
    // them after the upsert.
    let mirror: Arc<Mutex<HashMap<i32, Vec<String>>>> = Arc::default();
    let labels: LabelsOf = {
        let mirror = Arc::clone(&mirror);
        Arc::new(move |catalog, rid, _| {
            assert_eq!(catalog, CATALOG);
            Labels {
                portal_type: None,
                tokens: mirror.lock().unwrap().get(&rid).cloned(),
            }
        })
    };
    let texts: Vec<Text> = (0..5_000)
        .map(|rid| Text {
            rid,
            tid: 1,
            spans: vec![(0, 10)],
            vectors: vec![space.vector(&mut rng)],
        })
        .collect();
    {
        let mut mirror = mirror.lock().unwrap();
        for rid in 0..5_000 {
            // The rids from 4,900 have no tokens: they pass the filter of
            // the hints, and the check decides.
            if rid < 4_900 {
                let token = if rid % 10 == 0 { "role-b" } else { "role-a" };
                mirror.insert(rid, vec![token.to_owned()]);
            }
        }
    }
    let index = fixture.index(labels);
    index.upsert(&texts).unwrap();
    index.advance(1, 0).unwrap();
    let role_a = vec!["role-a".to_owned()];
    let hints = Hints {
        tokens: Some(&role_a),
        types: None,
    };
    let allowed_at = |mirror: &HashMap<i32, Vec<String>>| -> RoaringBitmap {
        bitmap((0..5_000).filter(|rid| {
            mirror
                .get(rid)
                .is_none_or(|tokens| tokens.iter().any(|t| t == "role-a"))
        }))
    };

    // The rid of each query, the rid nearest to it, loses `role-a` in the
    // mirror. The payload in Qdrant still holds it.
    let lost: Vec<i32> = (1..4_900)
        .step_by(97)
        .filter(|rid| rid % 10 != 0)
        .take(10)
        .collect();
    let queries: Vec<Vec<f32>> = lost
        .iter()
        .map(|rid| texts[*rid as usize].vectors[0].clone())
        .collect();
    {
        let mut mirror = mirror.lock().unwrap();
        for rid in &lost {
            mirror.insert(*rid, vec!["role-c".to_owned()]);
        }
    }
    let allowed = allowed_at(&mirror.lock().unwrap());
    assert!(allowed.len() > 4_096, "the way of the hints and the check");
    let want = Want { k: 10, passages: 1 };
    let check = |what: &str, allowed: &RoaringBitmap| {
        for (q, query) in queries.iter().enumerate() {
            let label = format!("{what}, query {q}");
            let (hits, way) = index
                .search_way(query, want, Prefilter::Rids(allowed), &hints)
                .unwrap();
            assert_eq!(way, Way::Tokens, "{label}");
            for hit in &hits {
                assert!(
                    !lost.contains(&hit.rid),
                    "{label}: rid {} lost role-a",
                    hit.rid
                );
                assert!(allowed.contains(key(hit.rid)), "{label}: rid {}", hit.rid);
            }
            let allow = |rid| allowed.contains(key(rid));
            assert_order(&hits, &truth(&texts, query, 10, allow), &label);
        }
    };
    check("the payload of the upsert", &allowed);

    // A relabel gives Qdrant the tokens of the mirror: the filter of the
    // hints keeps the lost rids out too, with no prefilter.
    index.relabel(&lost).unwrap();
    for (q, query) in queries.iter().enumerate() {
        let (hits, _) = index
            .search_way(query, want, Prefilter::All, &hints)
            .unwrap();
        assert!(
            hits.iter().all(|h| !lost.contains(&h.rid)),
            "query {q}: the filter of the hints after the relabel"
        );
    }
    check("the payload of the relabel", &allowed);

    // A rid that gains `role-a` in the mirror comes back after its relabel.
    let gained = 10;
    mirror
        .lock()
        .unwrap()
        .insert(gained, vec!["role-a".to_owned()]);
    index.relabel(&[gained]).unwrap();
    let allowed = allowed_at(&mirror.lock().unwrap());
    let query = &texts[gained as usize].vectors[0];
    let (hits, _) = index
        .search_way(query, want, Prefilter::Rids(&allowed), &hints)
        .unwrap();
    assert_eq!(
        hits.first().map(|h| h.rid),
        Some(gained),
        "the relabelled rid"
    );
}

/// One write of a transaction.
enum Write {
    /// A text of a rid.
    Text(i32, String),
    /// An unindex of a rid.
    Unindex(i32),
    /// The policy of the vectors of the catalog.
    Policy(&'static str),
}

/// Commit `writes` in one transaction. Return the tid.
fn commit(store: &Store, writes: &[Write]) -> u64 {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for write in writes {
        match write {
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
    order(&mut hits);
    hits.truncate(k);
    hits
}

/// Give the follower of the vectors its consumer for the fingerprint of
/// `json`, as at the end of its pass: the index takes that fingerprint.
fn follower_done(store: &Store, json: &str) {
    let fingerprint = Policy::parse(json.as_bytes()).unwrap().fingerprint;
    let consumer = policy::consumer(CATALOG, MODEL, fingerprint);
    store.feed_subscribe(&consumer, None).unwrap();
}

/// Start a holder on `store` whose indexes are in the Qdrant of `client`.
fn start(store: &Arc<Store>, dir: &Path, client: &Client) -> Holder {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn StoreRef>));
    let config = HolderConfig {
        dir: Some(dir.to_owned()),
        wait: WAIT,
        external: Some(client.externals()),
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

/// Check that an answer gives the truth of its snapshot.
fn assert_live(answer: &Answer, want: &[Hit], what: &str) {
    assert_order(&answer.hits, want, what);
}

/// A store with the policy of the catalog and 40 texts with their vectors
/// at the first tid, and the second tid: new texts of rids 1 to 10, an
/// unindex of rids 11 to 15, new rids 41 to 45, and the rid 46, whose
/// vectors the follower has not put yet. The commit of the second tid
/// comes when the test calls `second`.
struct Corpus {
    store: Arc<Store>,
    space: Space,
    rng: Rng,
    t1: u64,
    at_t1: Live,
}

impl Corpus {
    fn new(dir: &Path, seed: u64) -> Corpus {
        let store = Arc::new(Store::open(dir).unwrap());
        let mut rng = Rng(seed);
        let space = Space::new(&mut rng, 16, 4);
        commit(&store, &[Write::Policy(POLICY)]);
        follower_done(&store, POLICY);
        let texts: Vec<Write> = (1..=40)
            .map(|rid| Write::Text(rid, words(rid, 1)))
            .collect();
        let t1 = commit(&store, &texts);
        let mut at_t1 = Live::new();
        for rid in 1..=40 {
            let vectors = space.passages(&mut rng);
            put(&store, rid, t1, &vectors);
            at_t1.insert(rid, (t1, vectors));
        }
        Corpus {
            store,
            space,
            rng,
            t1,
            at_t1,
        }
    }

    /// Commit the second tid and put its vectors. Return the tid and the
    /// live texts there.
    fn second(&mut self) -> (u64, Live) {
        let mut writes: Vec<Write> = (1..=10)
            .map(|rid| Write::Text(rid, words(rid, 2)))
            .collect();
        writes.extend((11..=15).map(Write::Unindex));
        writes.extend((41..=46).map(|rid| Write::Text(rid, words(rid, 1))));
        let t2 = commit(&self.store, &writes);
        let mut live = self.at_t1.clone();
        for rid in (1..=10).chain(41..=45) {
            let vectors = self.space.passages(&mut self.rng);
            put(&self.store, rid, t2, &vectors);
            live.insert(rid, (t2, vectors));
        }
        for rid in 11..=15 {
            live.remove(&rid);
        }
        (t2, live)
    }

    fn queries(&mut self, live: &Live) -> Vec<Vec<f32>> {
        let mut queries: Vec<Vec<f32>> = vec![
            live[&3].1[0].clone(),
            self.at_t1[&3].1[0].clone(),
            self.at_t1[&12].1[0].clone(),
            live[&42].1[0].clone(),
        ];
        queries.extend((0..10).map(|_| self.space.vector(&mut self.rng)));
        queries
    }
}

/// Check the answers of `holder` at each snapshot of `snapshots`: the
/// truth of the snapshot with no prefilter and with the rids 1 to 20, and
/// the pending texts.
fn check(holder: &Holder, queries: &[Vec<f32>], snapshots: &[(u64, &Live, u64)], when: &str) {
    let some = bitmap(1..=20);
    for (q, query) in queries.iter().enumerate() {
        for (snapshot, live, pending) in snapshots {
            let what = format!("{when}, query {q}, snapshot {snapshot:#x}");
            let answer = search(holder, query, 10, Prefilter::All, snapshot + 1).unwrap();
            assert_live(&answer, &truth_at(live, query, 10, |_| true), &what);
            assert_eq!(answer.pending, *pending, "{what}: the pending texts");
            let answer = search(holder, query, 10, Prefilter::Rids(&some), snapshot + 1).unwrap();
            let allow = |rid| some.contains(key(rid));
            assert_live(&answer, &truth_at(live, query, 10, allow), &what);
        }
    }
}

#[test]
fn a_search_as_of_an_older_tid_gives_only_the_vectors_live_then() {
    let _watch = watchdog();
    let fixture = Fixture::new("asof");
    let dir = fresh_dir("qdrant-as-of");
    let mut corpus = Corpus::new(dir.path(), 4);
    let t1 = corpus.t1;
    let holder = start(&corpus.store, dir.path(), &fixture.client());
    assert!(ready(&holder, t1), "the index loads");
    let (t2, at_t2) = corpus.second();
    let at_t1 = corpus.at_t1.clone();
    let queries = corpus.queries(&at_t2);
    let snapshots = [(t1, &at_t1, 0), (t2, &at_t2, 1)];
    // The holder has not seen the commit at t2: the index is behind it.
    assert!(holder.counts().iter().all(|c| c.tid == t1));
    check(&holder, &queries, &snapshots, "the index behind");
    holder.committed(t2);
    assert!(ready(&holder, t2), "the index steps");
    check(&holder, &queries, &snapshots, "the index ahead");
    holder.stop();
    assert_eq!(fixture.collections().len(), 1, "one collection");
}

/// A TCP relay between a client and Qdrant, which the test stops and
/// starts again on the same port.
struct Relay {
    addr: SocketAddr,
    target: SocketAddr,
    running: Option<Running>,
}

struct Running {
    stop: Arc<AtomicBool>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
    accept: JoinHandle<()>,
}

impl Relay {
    fn new(target: SocketAddr) -> Relay {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut relay = Relay {
            addr: listener.local_addr().unwrap(),
            target,
            running: None,
        };
        relay.serve(listener);
        relay
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn serve(&mut self, listener: TcpListener) {
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let streams: Arc<Mutex<Vec<TcpStream>>> = Arc::default();
        let accept = {
            let (stop, streams, target) = (Arc::clone(&stop), Arc::clone(&streams), self.target);
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((client, _)) => {
                            client.set_nonblocking(false).unwrap();
                            let Ok(server) = TcpStream::connect(target) else {
                                continue;
                            };
                            let mut held = streams.lock().unwrap();
                            held.push(client.try_clone().unwrap());
                            held.push(server.try_clone().unwrap());
                            drop(held);
                            pipe(client.try_clone().unwrap(), server.try_clone().unwrap());
                            pipe(server, client);
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            })
        };
        self.running = Some(Running {
            stop,
            streams,
            accept,
        });
    }

    /// Close the port and each connection.
    fn stop(&mut self) {
        if let Some(running) = self.running.take() {
            running.stop.store(true, Ordering::Relaxed);
            running.accept.join().unwrap();
            for stream in running.streams.lock().unwrap().drain(..) {
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
    }

    /// Open the port again.
    fn start(&mut self) {
        let listener = TcpListener::bind(self.addr).unwrap();
        self.serve(listener);
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Copy the bytes of `from` to `to` on a thread of its own.
fn pipe(mut from: TcpStream, mut to: TcpStream) {
    thread::spawn(move || {
        let _ = copy(&mut from, &mut to);
        let _ = to.shutdown(Shutdown::Write);
    });
}

#[test]
fn qdrant_stopped_gives_unavailable_and_the_index_steps_when_it_is_back() {
    let _watch = watchdog();
    let fixture = Fixture::new("down");
    let dir = fresh_dir("qdrant-down");
    let mut corpus = Corpus::new(dir.path(), 5);
    let t1 = corpus.t1;
    let mut relay = Relay::new(address());
    let holder = start(&corpus.store, dir.path(), &fixture.client_at(&relay.url()));
    assert!(ready(&holder, t1), "the index loads");
    let at_t1 = corpus.at_t1.clone();
    let mut queries: Vec<Vec<f32>> = vec![at_t1[&3].1[0].clone(), at_t1[&12].1[0].clone()];
    queries.extend((0..10).map(|_| corpus.space.vector(&mut corpus.rng)));
    check(&holder, &queries, &[(t1, &at_t1, 0)], "Qdrant up");

    relay.stop();
    for (q, query) in queries.iter().enumerate() {
        let failed = search(&holder, query, 10, Prefilter::All, t1 + 1)
            .expect_err("a search with Qdrant stopped");
        assert_eq!(
            failed.reason(),
            "unavailable",
            "query {q}: {}",
            failed.why()
        );
    }
    // A step with Qdrant stopped fails, and the index waits for Qdrant.
    let (t2, at_t2) = corpus.second();
    holder.committed(t2);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && holder.counts().iter().all(|c| c.state == "ready") {
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        holder.counts().iter().all(|c| c.tid == t1),
        "the index stays at its tid: {:?}",
        holder.counts()
    );
    let failed = search(&holder, &queries[0], 10, Prefilter::All, t2 + 1)
        .expect_err("a search with Qdrant stopped");
    assert_eq!(failed.reason(), "unavailable", "{}", failed.why());

    // Qdrant is back: the index steps from the tid of its collection.
    relay.start();
    assert!(ready(&holder, t2), "the index steps: {:?}", holder.counts());
    let snapshots = [(t1, &at_t1, 0), (t2, &at_t2, 1)];
    check(&holder, &queries, &snapshots, "Qdrant back");
    holder.stop();
}

#[test]
fn a_rebuild_from_the_store_gives_the_same_answers() {
    let _watch = watchdog();
    let fixture = Fixture::new("rebuild");
    let dir = fresh_dir("qdrant-rebuild");
    let mut corpus = Corpus::new(dir.path(), 6);
    let t1 = corpus.t1;
    let holder = start(&corpus.store, dir.path(), &fixture.client());
    assert!(ready(&holder, t1), "the index loads");
    let (t2, at_t2) = corpus.second();
    holder.committed(t2);
    assert!(ready(&holder, t2), "the index steps");
    let at_t1 = corpus.at_t1.clone();
    let queries = corpus.queries(&at_t2);
    let snapshots = [(t1, &at_t1, 0), (t2, &at_t2, 1)];
    check(&holder, &queries, &snapshots, "the index that stepped");
    let stepped: Vec<Vec<i32>> = queries
        .iter()
        .map(|query| {
            let answer = search(&holder, query, 10, Prefilter::All, t2 + 1).unwrap();
            answer.hits.iter().map(|h| h.rid).collect()
        })
        .collect();
    holder.stop();

    // An open of the collection serves with no rebuild.
    let holder = start(&corpus.store, dir.path(), &fixture.client());
    assert!(ready(&holder, t2), "the index opens");
    check(&holder, &queries, &snapshots, "the index that opened");
    holder.stop();

    // With no collection, the index builds again from the vectors of the
    // store.
    fixture.drop_collections();
    let holder = start(&corpus.store, dir.path(), &fixture.client());
    assert!(ready(&holder, t2), "the index builds again");
    check(&holder, &queries, &snapshots, "the index that built again");
    for (q, query) in queries.iter().enumerate() {
        let answer = search(&holder, query, 10, Prefilter::All, t2 + 1).unwrap();
        let rids: Vec<i32> = answer.hits.iter().map(|h| h.rid).collect();
        assert_eq!(rids, stepped[q], "query {q}: the same answer");
    }
    holder.stop();
    assert_eq!(fixture.collections().len(), 1, "the collection is back");
}

/// The fingerprints of two providers of the model of the tests.
const OLD: u32 = 0x0a0a_0a0a;
const NEW: u32 = 0x0b0b_0b0b;

/// The consumer of the follower for the policy of the tests and the
/// provider `provider`.
fn consumer_of(provider: u32) -> String {
    let fingerprint = Policy::parse(POLICY.as_bytes()).unwrap().fingerprint;
    policy::consumer_of(CATALOG, MODEL, fingerprint, provider)
}

/// The put of the vectors of `rid` at `tid` by the provider `provider`.
fn put_of(rid: i32, tid: u64, provider: u32) -> Put {
    Put {
        catalog: CATALOG,
        index: INDEX.to_owned(),
        rid,
        tid,
        model: MODEL.to_owned(),
        provider,
    }
}

/// Check that each search of `queries` gives each text of `live`, in the
/// order of the truth, and that each passage that it gives scores as the
/// vector of `live` with its number. A point of another vector fails it.
fn check_each_vector(holder: &Holder, queries: &[Vec<f32>], live: &Live, when: &str) {
    let all = live.len();
    let now = live.values().map(|(tid, _)| *tid).max().unwrap_or(0) + 1;
    for (q, query) in queries.iter().enumerate() {
        let what = format!("{when}, query {q}");
        let answer = holder
            .search(&Query {
                catalog: CATALOG,
                index: None,
                model: None,
                vector: query,
                want: Want {
                    k: all,
                    passages: 3,
                },
                prefilter: Prefilter::All,
                hints: Hints::default(),
                before: now,
            })
            .unwrap();
        assert_order(&answer.hits, &truth_at(live, query, all, |_| true), &what);
        for hit in &answer.hits {
            let vectors = &live[&hit.rid].1;
            assert!(!hit.passages.is_empty(), "{what}: rid {}", hit.rid);
            assert!(
                hit.passages.len() <= vectors.len(),
                "{what}: rid {}",
                hit.rid
            );
            for passage in &hit.passages {
                let want = dot(query, &vectors[passage.n as usize]);
                assert!(
                    (passage.score - want).abs() < CLOSE,
                    "{what}: rid {} passage {}: the score {}, not {want}",
                    hit.rid,
                    passage.n,
                    passage.score
                );
            }
        }
    }
}

#[test]
fn a_change_of_the_provider_drops_the_collection_and_its_rebuild_keeps_no_old_point() {
    let _watch = watchdog();
    let fixture = Fixture::new("provider");
    let dir = fresh_dir("qdrant-provider");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let mut rng = Rng(9);
    let space = Space::new(&mut rng, 16, 4);
    commit(&store, &[Write::Policy(POLICY)]);
    let texts: Vec<Write> = (1..=40)
        .map(|rid| Write::Text(rid, words(rid, 1)))
        .collect();
    let t1 = commit(&store, &texts);
    let mut old = Live::new();
    for rid in 1..=40 {
        let vectors = space.passages(&mut rng);
        put(&store, rid, t1, &vectors);
        old.insert(rid, (t1, vectors));
    }
    store.feed_subscribe(&consumer_of(OLD), None).unwrap();
    // The new provider gives other vectors to the same passages.
    let new: Live = old
        .iter()
        .map(|(rid, (tid, vectors))| {
            let vectors = vectors.iter().map(|_| space.vector(&mut rng)).collect();
            (*rid, (*tid, vectors))
        })
        .collect();
    let queries: Vec<Vec<f32>> = (0..10).map(|_| space.vector(&mut rng)).collect();
    let holder = start(&store, dir.path(), &fixture.client());
    assert!(ready(&holder, t1), "the index loads");
    check_each_vector(&holder, &queries, &old, "the old provider");
    assert_eq!(fixture.collections().len(), 1, "one collection");

    // The pass of the new provider puts the rids 1 to 20 again: the first
    // put drops the index, and its collection goes.
    let mut mixed = old.clone();
    for rid in 1..=20 {
        put(&store, rid, t1, &new[&rid].1);
        mixed.insert(rid, new[&rid].clone());
        holder.handed(put_of(rid, t1, NEW));
    }
    assert!(
        holder.wait_for(WAIT, |c| c
            .iter()
            .any(|c| c.state == "dropped" && c.rids == 0)),
        "a put of the new provider drops the index: {:?}",
        holder.counts()
    );
    // The index holds no rid once the collection is deleted.
    assert!(
        fixture.collections().is_empty(),
        "the drop deletes the collection"
    );
    // Until the rebuild, a search reads the vectors of the store.
    check_each_vector(&holder, &queries, &mixed, "the index dropped");

    // The pass ends: the consumer of the new provider has its row, and that
    // of the old one goes. The collection builds again from the store.
    for rid in 21..=40 {
        put(&store, rid, t1, &new[&rid].1);
        holder.handed(put_of(rid, t1, NEW));
    }
    store.feed_subscribe(&consumer_of(NEW), None).unwrap();
    store.feed_unsubscribe(&consumer_of(OLD)).unwrap();
    assert!(
        holder.wait_for(WAIT, |c| c
            .iter()
            .any(|c| c.state == "ready" && c.tid >= t1 && c.rids == 40)),
        "the index builds again after the pass: {:?}",
        holder.counts()
    );
    check_each_vector(&holder, &queries, &new, "after the rebuild");
    holder.stop();

    // An open of the collection serves the vectors of the new provider.
    let holder = start(&store, dir.path(), &fixture.client());
    assert!(ready(&holder, t1), "the index opens");
    check_each_vector(&holder, &queries, &new, "the index that opened");
    holder.stop();
    assert_eq!(fixture.collections().len(), 1, "the collection is back");
}

/// The index of the tokens of a row: a `ZoeSecurityIndex`.
const SECURITY: &str = "allowedRolesAndUsers";
/// The public rows of the catalog: rids 1 to 5,000. With the rows of the
/// folder, the rows of a plan pass 4,096, so a search takes the way of the
/// hints and the check.
const PUBLIC: i32 = 5_000;
/// The public rows with a text, the twin among them.
const PUBLIC_TEXTS: std::ops::RangeInclusive<i32> = 1..=TWIN;
/// The folder whose local roles change. It has no text.
const FOLDER: i32 = 9_000;
/// The documents in the folder, each with a text.
const PRIVATE: std::ops::RangeInclusive<i32> = 9_001..=9_020;
/// The first document in the folder.
const DOC: i32 = 9_001;
/// A public row with the vectors of `DOC`: the seed of the queries.
const TWIN: i32 = 21;

fn val(text: &str) -> Val {
    Val::Str(text.into())
}

fn tuple(items: Vec<Val>) -> Val {
    Val::Tuple(items.into())
}

/// The inputs of one object, as `zoe.plone.security` writes them: the
/// kind of its permission setting ("" acquires, "t" a tuple), its roles,
/// its local roles and no block.
fn node(kind: &str, roles: &[&str], local: &[(&str, &str)]) -> Vec<Val> {
    vec![
        val(kind),
        tuple(roles.iter().map(|r| val(r)).collect()),
        tuple(
            local
                .iter()
                .map(|(principal, role)| tuple(vec![val(principal), tuple(vec![val(role)])]))
                .collect(),
        ),
        Val::Bool(false),
    ]
}

/// The inputs of an entry: its own, then the chain of its containers
/// outside the catalog.
fn inputs(own: Vec<Val>, chain: Vec<(&str, Vec<Val>)>) -> Val {
    let mut items = own;
    items.push(tuple(
        chain
            .into_iter()
            .map(|(path, node)| {
                let mut item = vec![val(path)];
                item.extend(node);
                tuple(item)
            })
            .collect(),
    ));
    tuple(items)
}

/// The containers of an entry in `/site`: the site, which acquires, and
/// the root, where Anonymous may view.
fn site_chain() -> Vec<(&'static str, Vec<Val>)> {
    vec![
        ("/site", node("", &[], &[])),
        ("", node("t", &["Anonymous", "Manager"], &[])),
    ]
}

/// The inputs of the folder, where `principal` has the local role Reader.
fn folder(principal: &str) -> Val {
    inputs(
        node(
            "t",
            &["Editor", "Manager", "Reader"],
            &[(principal, "Reader")],
        ),
        site_chain(),
    )
}

/// The tokens of a public row.
fn public() -> Vec<String> {
    vec!["Anonymous".to_owned()]
}

/// The tokens of a row in the folder, where `principal` is a Reader.
fn private(principal: &str) -> Vec<String> {
    let mut tokens: Vec<String> = ["Editor", "Manager", "Reader"]
        .iter()
        .map(|t| (*t).to_owned())
        .collect();
    tokens.push(format!("user:{principal}"));
    tokens.sort();
    tokens
}

/// A gate in the hook before the refresh of the labels. Once armed, the
/// thread of the holder waits in it until the test opens it, or `WAIT`
/// passes.
#[derive(Default)]
struct Gate {
    /// Armed, and reached since the arm.
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}

impl Gate {
    fn pass(&self) {
        let deadline = Instant::now() + WAIT;
        let mut state = self.state.lock().unwrap();
        if !state.0 {
            return;
        }
        state.1 = true;
        self.changed.notify_all();
        while state.0 && Instant::now() < deadline {
            state = self.changed.wait_timeout(state, WAIT).unwrap().0;
        }
    }

    fn arm(&self) {
        *self.state.lock().unwrap() = (true, false);
    }

    /// Wait until the thread of the holder is in the gate.
    fn reached(&self) -> bool {
        let deadline = Instant::now() + WAIT;
        let mut state = self.state.lock().unwrap();
        while !state.1 && Instant::now() < deadline {
            state = self.changed.wait_timeout(state, WAIT).unwrap().0;
        }
        state.1
    }

    fn open(&self) {
        self.state.lock().unwrap().0 = false;
        self.changed.notify_all();
    }
}

/// Opens the gate at its drop, so a failed test does not keep the thread
/// of the holder in it.
struct Opens(Arc<Gate>);

impl Drop for Opens {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// Start the mirrors of `store`, with the index holder, whose indexes are
/// in the Qdrant of `client`. The holder passes `gate` before each refresh
/// of the labels, and records the way of each search in `ways`.
fn start_mirrors(
    store: &Arc<Store>,
    dir: &Path,
    client: &Client,
    gate: &Arc<Gate>,
    ways: &Arc<Mutex<Vec<Way>>>,
) -> Mirrors {
    let weak = Arc::downgrade(store);
    let open: zoe_catalog::Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>));
    let observe: Observe = {
        let ways = Arc::clone(ways);
        Arc::new(move |observed| {
            if let Observation::Answered(way, _) = observed {
                ways.lock().unwrap().push(way);
            }
        })
    };
    let gate = Arc::clone(gate);
    let config = Config {
        wait: WAIT,
        hooks: Hooks {
            before_relabel: Some(Arc::new(move |_| gate.pass())),
            ..Hooks::default()
        },
        vectors: Some(HolderConfig {
            dir: Some(dir.to_owned()),
            external: Some(client.externals()),
            observe: Some(observe),
            ..HolderConfig::default()
        }),
        ..Config::default()
    };
    Mirrors::start(open, store.last_transaction().0, config)
}

/// The tokens of each point of the collection of the index, with its rid.
fn payload_tokens(fixture: &Fixture) -> Vec<(i32, Vec<String>)> {
    let collection = fixture.client().collection(&id());
    let mut out = Vec::new();
    let mut offset: Option<PointId> = None;
    loop {
        let mut request = ScrollPointsBuilder::new(collection.clone())
            .limit(1_000)
            .with_payload(true)
            .with_vectors(false);
        if let Some(offset) = offset.take() {
            request = request.offset(offset);
        }
        let page = fixture.raw(move |c| async move { c.scroll(request).await });
        for point in &page.result {
            let Some(rid) = point.payload.get("rid").and_then(Value::as_integer) else {
                continue;
            };
            let tokens = point
                .payload
                .get("tokens")
                .and_then(Value::as_list)
                .map(|list| list.iter().filter_map(Value::as_str).cloned().collect())
                .unwrap_or_default();
            out.push((rid as i32, tokens));
        }
        match page.next_page_offset {
            Some(next) => offset = Some(next),
            None => break,
        }
    }
    out
}

/// Wait until the collection holds `rids` rids, and each point carries the
/// tokens that `want` gives to its rid.
fn wait_payload(fixture: &Fixture, rids: usize, want: impl Fn(i32) -> Vec<String>, what: &str) {
    let deadline = Instant::now() + WAIT;
    loop {
        let points = payload_tokens(fixture);
        let held: HashSet<i32> = points.iter().map(|(rid, _)| *rid).collect();
        let wrong = points.iter().find(|(rid, tokens)| *tokens != want(*rid));
        if held.len() == rids && wrong.is_none() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: {} rids of {rids}, the point {wrong:?}",
            held.len()
        );
        thread::sleep(Duration::from_millis(100));
    }
}

/// The plan of a page of `principal`: the security clause with the tokens
/// of the principal, and the vector clause with the seed `TWIN`.
fn principal_plan(principal: &str) -> Wire {
    let s = |v: &str| Wire::Str(v.into());
    let map =
        |items: Vec<(&str, Wire)>| Wire::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect());
    let security = map(vec![
        ("k", s("v")),
        ("i", s(SECURITY)),
        (
            "q",
            Wire::Array(vec![s("Anonymous"), s(&format!("user:{principal}"))]),
        ),
        ("and", Wire::Bool(false)),
        ("r", Wire::Nil),
        ("not", Wire::Array(vec![])),
    ]);
    let vector = map(vec![
        ("k", s("e")),
        ("i", s(INDEX)),
        ("q", Wire::Nil),
        ("seed", Wire::Int(i64::from(TWIN))),
        ("m", s("vector")),
        ("n", Wire::Int(10)),
        ("ps", Wire::Int(0)),
        ("c", Wire::Nil),
        ("st", Wire::Nil),
    ]);
    map(vec![
        ("c", Wire::Array(vec![security, vector])),
        ("s", Wire::Array(vec![])),
        ("l", Wire::Nil),
        ("bs", Wire::Int(0)),
        ("bz", Wire::Nil),
        ("cols", Wire::Nil),
        ("rn", Wire::Int(10)),
    ])
}

/// The rids of the page of `principal` at `tid`. The search takes the way
/// of the hints and the check.
fn page_of(mirrors: &Mirrors, ways: &Mutex<Vec<Way>>, tid: u64, principal: &str) -> Vec<i32> {
    ways.lock().unwrap().clear();
    let reply = mirrors
        .query_wire(CATALOG, tid + 1, &principal_plan(principal))
        .expect("a plan of the right form")
        .expect("an answer, not a fallback");
    assert_eq!(reply.error, None, "{principal}: no error");
    assert_eq!(
        *ways.lock().unwrap(),
        vec![Way::Tokens],
        "{principal}: the way of the hints and the check"
    );
    reply.rids
}

#[test]
fn a_point_carries_the_tokens_of_its_row_and_a_change_of_security_reaches_it_at_the_next_step() {
    let _watch = watchdog();
    let fixture = Fixture::new("security");
    let dir = fresh_dir("qdrant-security");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let mut rng = Rng(7);
    let space = Space::new(&mut rng, 16, 4);

    // The catalog: the public rows in the site, and the folder, where
    // alice is a Reader, with its documents.
    let mut model = CatalogModel::new(CATALOG, &[(SECURITY, IndexKind::Security)], &[]);
    for rid in 1..=PUBLIC {
        let entry = inputs(node("", &[], &[]), site_chain());
        model.catalog(rid, &format!("/site/item-{rid}"), &[(SECURITY, entry)]);
    }
    model.catalog(FOLDER, "/site/folder", &[(SECURITY, folder("alice"))]);
    for rid in PRIVATE {
        let entry = inputs(node("", &[], &[]), Vec::new());
        model.catalog(
            rid,
            &format!("/site/folder/doc-{rid}"),
            &[(SECURITY, entry)],
        );
    }
    testing::commit(&store, &model.records(), &[model.key()], &[]).unwrap();
    commit(&store, &[Write::Policy(POLICY)]);
    follower_done(&store, POLICY);
    let rids: Vec<i32> = PRIVATE.chain(PUBLIC_TEXTS).collect();
    let texts: Vec<String> = rids.iter().map(|rid| words(*rid, 1)).collect();
    let ops: Vec<TextOp<'_>> = rids
        .iter()
        .zip(&texts)
        .map(|(rid, text)| TextOp::Set {
            index: INDEX,
            rid: *rid,
            language: "en",
            text,
        })
        .collect();
    let mut settings = CatalogSettings::default();
    settings
        .indexes
        .insert(INDEX.into(), IndexSettings::enhanced(&["en"]));
    let t1 = testing::commit_text(&store, CATALOG, &ops, Some(&settings), false).unwrap();
    let doc = vec![space.vector(&mut rng)];
    for rid in &rids {
        let vectors = match *rid {
            DOC | TWIN => doc.clone(),
            _ => space.passages(&mut rng),
        };
        put(&store, *rid, t1, &vectors);
    }

    let gate = Arc::new(Gate::default());
    let ways: Arc<Mutex<Vec<Way>>> = Arc::default();
    let mirrors = start_mirrors(&store, dir.path(), &fixture.client(), &gate, &ways);
    let opens = Opens(Arc::clone(&gate));
    let applied = |tid: u64| {
        mirrors.wait_for(CATALOG, WAIT, |s| {
            s.is_some_and(|s| s.state == "ready" && s.applied.is_some_and(|a| a >= tid))
        })
    };
    assert!(applied(t1), "the mirror holds {t1:#x}");
    let holder = mirrors.vectors().expect("the index holder");
    assert!(
        holder.wait_for(WAIT, |counts| counts
            .iter()
            .any(|c| c.state == "ready" && c.tid >= t1 && c.rids == rids.len())),
        "the index loads: {:?}",
        holder.counts()
    );

    // A point carries the tokens of its rid.
    let at_t1 = |rid: i32| {
        if PRIVATE.contains(&rid) {
            private("alice")
        } else {
            public()
        }
    };
    wait_payload(&fixture, rids.len(), at_t1, "the tokens of the load");
    let page = page_of(&mirrors, &ways, t1, "alice");
    assert_eq!(page.first(), Some(&DOC), "alice may view the document");
    let page = page_of(&mirrors, &ways, t1, "bob");
    assert!(
        page.iter().all(|rid| !PRIVATE.contains(rid)),
        "bob may not view the folder: {page:?}"
    );

    // A commit gives the local role of alice in the folder to bob. Only
    // the record of the folder changes: the documents in it take their
    // tokens from it.
    gate.arm();
    model.catalog(FOLDER, "/site/folder", &[(SECURITY, folder("bob"))]);
    let t2 = testing::commit(&store, &model.records(), &[], &[]).unwrap();
    mirrors.committed(t2);
    assert!(
        gate.reached(),
        "the holder refreshes the labels after its step"
    );
    assert!(applied(t2), "the mirror holds {t2:#x}");

    // Before the refresh, the payload still gives the documents to alice.
    // The check against the rows of the plan keeps them out of her page.
    for (rid, tokens) in payload_tokens(&fixture) {
        assert_eq!(tokens, at_t1(rid), "rid {rid} before the refresh");
    }
    let page = page_of(&mirrors, &ways, t2, "alice");
    assert!(
        page.iter().all(|rid| !PRIVATE.contains(rid)),
        "alice lost the role, before the refresh: {page:?}"
    );

    // The refresh writes the new tokens of each document in the folder.
    gate.open();
    let at_t2 = |rid: i32| {
        if PRIVATE.contains(&rid) {
            private("bob")
        } else {
            public()
        }
    };
    wait_payload(&fixture, rids.len(), at_t2, "the tokens of the refresh");
    let page = page_of(&mirrors, &ways, t2, "alice");
    assert!(
        page.iter().all(|rid| !PRIVATE.contains(rid)),
        "alice lost the role, after the refresh: {page:?}"
    );
    let page = page_of(&mirrors, &ways, t2, "bob");
    assert_eq!(page.first(), Some(&DOC), "bob gained the role");
    assert!(
        holder
            .counts()
            .iter()
            .all(|c| c.state == "ready" && c.tid == t2),
        "the index stays at {t2:#x}: {:?}",
        holder.counts()
    );
    drop(opens);
    mirrors.stop();
}
