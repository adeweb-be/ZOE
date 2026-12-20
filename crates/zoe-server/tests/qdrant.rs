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
//! - A search as of an older tid gives only the vectors live then, with the
//!   index behind the tid and ahead of it.
//! - Qdrant stopped gives `unavailable`; when it is back, the index steps
//!   from the tid of its collection.
//! - A rebuild from the store gives the same answers as the index that
//!   stepped, and an open of the collection serves them with no rebuild.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{ErrorKind, copy};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use roaring::RoaringBitmap;
use zoe_core::testing::fresh_dir;
use zoe_core::{Flavour, Oid, Passage, Store, Tid, VectorEncoding};
use zoe_server::qdrant::{Client, Qdrant};
use zoe_vectors::builtin::Way;
use zoe_vectors::builtin::simd::dot;
use zoe_vectors::index::{
    Answer, External, Head, Hints, Hit, Holder, HolderConfig, IndexId, Labels, LabelsOf, Opener,
    Prefilter, Query, SearchError, StoreRef, Text, VectorIndex, Want, key, normalize, order,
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
