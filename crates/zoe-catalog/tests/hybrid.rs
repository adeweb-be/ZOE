//! The acceptance tests of the vector clause of `catalog_query` in the
//! process (ADR 0073, sections 6 and 7).
//!
//! A store holds a catalog of `zoe_catalog::testing` with a security index,
//! `effectiveRange` and `portal_type`, a text of each rid in
//! `SearchableText`, its settings in `zoe.text` and its policy in
//! `zoe.vectors`. The mirrors of the store start the text index, the
//! follower of the vectors with the stub provider, and the index holder.
//! The tests hand each commit to the mirrors and wait until the follower
//! put the vectors of each live text.
//!
//! - The fusion of known lists gives the order of the record, ties
//!   included.
//! - In each mode, a row that the security clause or `effectiveRange`
//!   takes out never comes in the reply and takes no rank.
//! - A passage is a slice of the live text of its rid at the tid of the
//!   query; a text that changed after that tid gives its old passages.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::{CatalogSettings, IndexSettings, TextConfig};
use zoe_catalog::value::Val;
use zoe_catalog::vector::{Passage, fuse};
use zoe_catalog::{Config, Mirrors, Opener, Reads, Reply, Wire};
use zoe_core::testing::{TempDir, fresh_dir};
use zoe_core::{Flavour, Store};
use zoe_vectors::chunk::passages;
use zoe_vectors::follower::{self, Model};
use zoe_vectors::index::HolderConfig;
use zoe_vectors::stub::Stub;

// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use watch::watchdog;

const WAIT: Duration = Duration::from_secs(60);

const INDEX: &str = "SearchableText";
const SECURITY: &str = "allowedRolesAndUsers";
const RANGE: &str = "effectiveRange";
const DIMENSION: usize = 16;
const SIZE: usize = 60;
const OVERLAP: usize = 10;
/// The time of the queries of `effectiveRange`, in minutes.
const NOW: i64 = 1_000;
/// The rids of the catalog.
const RIDS: std::ops::RangeInclusive<i32> = 100..=111;
/// The text of the queries.
const QUERY: &str = "kalo mite ruso";

/// Tell if the security clause keeps `rid`: Anonymous may view it.
fn viewable(rid: i32) -> bool {
    rid % 3 != 0
}

/// Tell if `effectiveRange` keeps `rid` at `NOW`: it did not expire.
fn effective(rid: i32) -> bool {
    rid % 4 != 1
}

fn allowed(rid: i32) -> bool {
    viewable(rid) && effective(rid)
}

/// The text of `rid` in its version `version`. A refused rid holds the
/// words of the query most often, so it would rank first in each list.
fn text(rid: i32, version: u32) -> String {
    let words = if !allowed(rid) {
        "kalo mite ruso kalo mite ruso"
    } else {
        match rid % 5 {
            0 => "kalo mite",
            1 => "kalo",
            2 => "ruso pelo",
            3 => "mite tavo kalo",
            _ => "tavo pelo",
        }
    };
    format!(
        "Item {rid} of version {version} opens with plain words. Then it holds {words} \
         in its middle line. The last line of item {rid} closes the text."
    )
}

fn s(v: &str) -> Wire {
    Wire::Str(v.into())
}

fn map(items: Vec<(&str, Wire)>) -> Wire {
    Wire::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect())
}

fn atom(word: &str) -> Wire {
    map(vec![("n", s("atom")), ("w", Wire::Array(vec![s(word)]))])
}

/// The query of the text clause: any word of `QUERY`.
fn any_word() -> Wire {
    map(vec![
        ("n", s("or")),
        ("items", Wire::Array(QUERY.split(' ').map(atom).collect())),
    ])
}

fn security() -> Wire {
    map(vec![
        ("k", s("v")),
        ("i", s(SECURITY)),
        ("q", Wire::Array(vec![s("Anonymous")])),
        ("and", Wire::Bool(false)),
        ("r", Wire::Nil),
        ("not", Wire::Array(vec![])),
    ])
}

fn range() -> Wire {
    map(vec![("k", s("d")), ("i", s(RANGE)), ("t", Wire::Int(NOW))])
}

fn text_clause() -> Wire {
    map(vec![
        ("k", s("t")),
        ("i", s(INDEX)),
        ("q", any_word()),
        ("lg", Wire::Nil),
        ("cl", Wire::Array(vec![])),
        ("st", Wire::Array(vec![])),
        ("set", Wire::Nil),
    ])
}

/// A vector clause of the mode `mode`, with the query `QUERY` in the modes
/// `vector` and `hybrid`, and `ps` passages.
fn vector_clause(mode: &str, ps: i64) -> Wire {
    let q = if mode == "bm25" { Wire::Nil } else { s(QUERY) };
    map(vec![
        ("k", s("e")),
        ("i", Wire::Nil),
        ("q", q),
        ("seed", Wire::Nil),
        ("m", s(mode)),
        ("n", Wire::Nil),
        ("ps", Wire::Int(ps)),
        ("c", Wire::Nil),
        ("st", Wire::Nil),
    ])
}

/// A plan with `clauses`, no sort, and the rows of the first 100 rids.
fn plan(clauses: Vec<Wire>) -> Wire {
    map(vec![
        ("c", Wire::Array(clauses)),
        ("s", Wire::Array(vec![])),
        ("l", Wire::Nil),
        ("bs", Wire::Int(0)),
        ("bz", Wire::Nil),
        ("cols", Wire::Nil),
        ("rn", Wire::Int(100)),
    ])
}

/// The clauses of a plan in the mode `mode`: the security clause,
/// `effectiveRange`, the text clause in the modes `hybrid` and `bm25`, and
/// the vector clause.
fn clauses(mode: &str, ps: i64) -> Vec<Wire> {
    let mut out = vec![security(), range()];
    if mode != "vector" {
        out.push(text_clause());
    }
    out.push(vector_clause(mode, ps));
    out
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

/// The store, its mirrors and its catalog. The fields drop in their order:
/// the mirrors, the store, the directory.
struct Site {
    mirrors: Mirrors,
    store: Arc<Store>,
    catalog: u64,
    /// The live text of each rid, after the last commit.
    texts: BTreeMap<i32, String>,
    _dir: TempDir,
}

impl Drop for Site {
    fn drop(&mut self) {
        self.mirrors.stop();
    }
}

impl Site {
    /// A store with the catalog, the texts of version 0 and the policy,
    /// whose vectors are all put.
    fn new(name: &str) -> Site {
        let dir = fresh_dir(name);
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let mut model = CatalogModel::new(
            0x3000,
            &[
                (SECURITY, IndexKind::Keyword),
                (RANGE, IndexKind::DateRange("effective", "expires")),
                ("portal_type", IndexKind::Field),
            ],
            &["getId"],
        );
        for rid in RIDS {
            let until = if effective(rid) {
                Val::None
            } else {
                Val::Int(NOW / 2)
            };
            let role = if viewable(rid) { "Anonymous" } else { "Reader" };
            model.catalog(
                rid,
                &format!("/site/item-{rid}"),
                &[
                    (SECURITY, Val::List(vec![Val::Str(role.into())].into())),
                    (RANGE, Val::Tuple(vec![Val::None, until].into())),
                    ("portal_type", Val::Str("Document".into())),
                    ("getId", Val::Str(format!("item-{rid}").into())),
                ],
            );
        }
        testing::commit(&store, &model.records(), &[model.key()], &[]).unwrap();
        let catalog = model.oid();
        let texts: BTreeMap<i32, String> = RIDS.map(|rid| (rid, text(rid, 0))).collect();
        let ops: Vec<TextOp<'_>> = texts
            .iter()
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
        testing::commit_text(&store, catalog, &ops, Some(&settings), false).unwrap();
        let policy = format!(
            r#"{{"models": ["stub-{DIMENSION}"], "size": {SIZE}, "overlap": {OVERLAP}, "encoding": "f32"}}"#
        );
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.kv_set(
            Flavour::Durable,
            zoe_vectors::policy::NAMESPACE,
            &catalog.to_be_bytes(),
            policy.as_bytes(),
            None,
        )
        .unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap().0;
        let mirrors = start(&store, dir.path());
        let site = Site {
            mirrors,
            store,
            catalog,
            texts,
            _dir: dir,
        };
        site.ready_at(tid);
        site
    }

    /// Commit the text `text` of `rid`, hand the commit to the mirrors and
    /// wait for its vectors. Return the tid of the commit.
    fn change(&mut self, rid: i32, text: String) -> u64 {
        let op = TextOp::Set {
            index: INDEX,
            rid,
            language: "en",
            text: &text,
        };
        let tid = testing::commit_text(&self.store, self.catalog, &[op], None, false).unwrap();
        self.mirrors.committed(tid);
        self.texts.insert(rid, text);
        self.ready_at(tid);
        tid
    }

    /// Wait until the mirror, the text index, the follower and the vector
    /// index hold each commit up to `tid`, and each live text has its
    /// vectors.
    fn ready_at(&self, tid: u64) {
        let catalog = self.catalog;
        assert!(
            self.mirrors.wait_for(catalog, WAIT, |s| {
                s.is_some_and(|s| s.state == "ready" && s.applied.is_some_and(|a| a >= tid))
            }),
            "the mirror holds {tid:#x}"
        );
        let texts = self.mirrors.texts().expect("the text indexes");
        assert!(
            texts.wait_for(catalog, WAIT, |c| c
                .is_some_and(|c| c.ready && c.tid >= tid)),
            "the text index holds {tid:#x}"
        );
        let holder = self.mirrors.vectors().expect("the index holder");
        assert!(
            holder.wait_for(WAIT, |counts| counts.iter().any(|c| {
                c.id.catalog == catalog
                    && c.id.index == INDEX
                    && c.state == "ready"
                    && c.tid >= tid
                    && c.pending == 0
                    && c.rids == RIDS.count()
            })),
            "the vector index holds the vectors of {tid:#x}: {:?}",
            holder.counts()
        );
    }

    /// The reply of `plan` at the exclusive tid `tid`.
    fn query(&self, tid: u64, plan: &Wire) -> Reply {
        let reply = self
            .mirrors
            .query_wire(self.catalog, tid, plan)
            .expect("a plan of the right form")
            .expect("an answer, not a fallback");
        assert_eq!(reply.error, None, "no error");
        reply
    }

    fn now(&self) -> u64 {
        self.store.last_transaction().0 + 1
    }
}

/// Start the mirrors of `store`, with the text index, the index holder and
/// the follower with the stub provider.
fn start(store: &Arc<Store>, dir: &Path) -> Mirrors {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>));
    let model = Model {
        provider: Arc::new(Stub::new(DIMENSION)),
        identity: format!("stub-{DIMENSION}"),
        read_identity: None,
    };
    let config = Config {
        wait: Duration::from_secs(10),
        text: TextConfig {
            dir: Some(dir.to_owned()),
            read_only: false,
        },
        vectors: Some(HolderConfig {
            dir: Some(dir.to_owned()),
            ..HolderConfig::default()
        }),
        follower: Some(follower::Config {
            models: vec![model],
            ..follower::Config::default()
        }),
        ..Config::default()
    };
    Mirrors::start(open, store.last_transaction().0, config)
}

/// The cosine of each passage of `text` with `query`, by number.
fn cosines(text: &str, query: &[f32]) -> Vec<f32> {
    let stub = Stub::new(DIMENSION);
    passages(text, SIZE as u64, OVERLAP as u64)
        .into_iter()
        .map(|r| stub.vector(&text[r]).map_or(f32::NAN, |v| dot(&v, query)))
        .collect()
}

/// The query vector of `QUERY`.
fn query_vector() -> Vec<f32> {
    Stub::new(DIMENSION).vector(QUERY).unwrap()
}

/// The cosine times 10^6.
fn micro(score: f32) -> i64 {
    (f64::from(score) * 1e6).round() as i64
}

/// Check that each passage of `found` is a slice of `text` at a span of
/// its cut, with the score of its vector when it has one.
fn check_passages(rid: i32, text: &str, found: &[Passage]) {
    let spans = passages(text, SIZE as u64, OVERLAP as u64);
    let scores = cosines(text, &query_vector());
    for p in found {
        assert_eq!(p.index, INDEX, "{rid}: {p:?}");
        let span = &spans[p.number as usize];
        assert_eq!(
            (p.start as usize, p.end as usize),
            (span.start, span.end),
            "{rid}: the span of the passage {}",
            p.number
        );
        assert_eq!(
            p.text,
            &text[span.clone()],
            "{rid}: the text of the passage"
        );
        if let Some(score) = p.score {
            let want = micro(scores[p.number as usize]);
            assert!(
                (i64::from(score) - want).abs() <= 2,
                "{rid}: the score {score} of the passage {} is not {want}",
                p.number
            );
        }
    }
}

#[test]
fn the_fusion_of_known_lists_gives_the_order_of_the_record() {
    // 7 and 5 tie at 1/61 + 1/62: the higher rid comes first. 9 has 1/63
    // + 1/64, 4 has 1/63 and 3 has 1/64.
    let fused = fuse(&[7, 5, 9, 3], &[5, 7, 4, 9], 100, 60);
    let rids: Vec<i32> = fused.iter().map(|f| f.0).collect();
    assert_eq!(rids, vec![7, 5, 9, 4, 3]);
    assert_eq!(fused[0].1, 1.0 / 61.0 + 1.0 / 62.0);
    assert_eq!(fused[0].1, fused[1].1);
    assert_eq!(fused[2].1, 1.0 / 63.0 + 1.0 / 64.0);
    assert_eq!(fused[3].1, 1.0 / 63.0);
    assert_eq!(fused[4].1, 1.0 / 64.0);
    // The depth cuts each list at its first n hits.
    let cut = fuse(&[7, 5, 9, 3], &[5, 7, 4, 9], 2, 60);
    assert_eq!(cut.iter().map(|f| f.0).collect::<Vec<_>>(), vec![7, 5]);
    // The constant: 2 has 1/3 + 1/2, 1 has 1/2, 3 has 1/3.
    let small = fuse(&[1, 2], &[2, 3], 100, 1);
    assert_eq!(small, vec![(2, 1.0 / 3.0 + 0.5), (1, 0.5), (3, 1.0 / 3.0)]);
    // Two rids of one rank in each list tie: the higher rid first.
    assert_eq!(
        fuse(&[10], &[20], 100, 60),
        vec![(20, 1.0 / 61.0), (10, 1.0 / 61.0)]
    );
    // A list with no hit leaves the order of the other.
    let alone = fuse(&[4, 8, 6], &[], 100, 60);
    assert_eq!(alone.iter().map(|f| f.0).collect::<Vec<_>>(), vec![4, 8, 6]);
}

#[test]
fn a_refused_row_never_comes_in_the_reply_and_takes_no_rank() {
    let _watch = watchdog();
    let site = Site::new("hybrid-security");
    let now = site.now();
    let refused: BTreeSet<i32> = RIDS.filter(|r| !allowed(*r)).collect();
    assert!(!refused.is_empty());

    // The mode `vector`: the hits are the allowed rids, by the cosine of
    // their best passage.
    let vector = site.query(now, &plan(clauses("vector", 3)));
    let query = query_vector();
    let mut want: Vec<(i64, i32)> = RIDS
        .filter(|r| allowed(*r))
        .map(|rid| {
            let best = cosines(&site.texts[&rid], &query)
                .into_iter()
                .fold(f32::MIN, f32::max);
            (micro(best), rid)
        })
        .collect();
    want.sort_by(|a, b| b.cmp(a));
    let scores = vector
        .scores
        .clone()
        .expect("the scores of the mode vector");
    assert_eq!(
        vector.rids.iter().copied().collect::<BTreeSet<_>>(),
        want.iter().map(|w| w.1).collect::<BTreeSet<_>>(),
        "the mode vector gives each allowed rid and no other"
    );
    for (rid, score) in vector.rids.iter().zip(&scores) {
        let w = want.iter().find(|w| w.1 == *rid).unwrap().0;
        assert!((i64::from(*score) - w).abs() <= 2, "{rid}: {score} for {w}");
    }
    for pair in vector
        .rids
        .iter()
        .zip(&scores)
        .collect::<Vec<_>>()
        .windows(2)
    {
        let ((a, sa), (b, sb)) = (pair[0], pair[1]);
        assert!(sa > sb || (sa == sb && a > b), "the order of {a} and {b}");
    }
    assert_eq!(vector.actual, want.len() as i64);
    assert_eq!(vector.pending, Some(0));
    assert_eq!(vector.vx, None);
    let found = vector.passages.as_ref().expect("the passages");
    assert_eq!(found.len(), vector.rids.len());
    for (rid, list) in vector.rids.iter().zip(found) {
        assert!(!list.is_empty() && list.len() <= 3, "{rid}: {list:?}");
        assert!(list.iter().all(|p| p.score.is_some()));
        check_passages(*rid, &site.texts[rid], list);
    }

    // The text clause alone, inside the same rows.
    let text = site.query(now, &plan(vec![security(), range(), text_clause()]));
    assert!(!text.rids.is_empty());
    assert!(text.rids.iter().all(|r| allowed(*r)), "{:?}", text.rids);

    // The mode `hybrid`: the fusion of the two lists inside the rows, so a
    // refused rid takes no rank in either list.
    let hybrid = site.query(now, &plan(clauses("hybrid", 2)));
    let fused = fuse(&text.rids, &vector.rids, 100, 60);
    assert_eq!(
        hybrid.rids,
        fused.iter().map(|f| f.0).collect::<Vec<_>>(),
        "the order of the fusion"
    );
    assert_eq!(
        hybrid
            .scores
            .clone()
            .expect("the scores of the mode hybrid"),
        fused
            .iter()
            .map(|f| (f.1 * 1e9).round() as i32)
            .collect::<Vec<_>>(),
        "the fused scores times 10^9"
    );
    assert_eq!(hybrid.actual, fused.len() as i64);
    assert_eq!(hybrid.pending, Some(0));
    assert_eq!(hybrid.vx, None);
    for (rid, list) in hybrid.rids.iter().zip(hybrid.passages.as_ref().unwrap()) {
        check_passages(*rid, &site.texts[rid], list);
    }

    // The mode `bm25`: the reply of the text clause, with the passages of
    // the cut of the policy, and no score on a passage.
    let bm25 = site.query(now, &plan(clauses("bm25", 16)));
    assert_eq!(bm25.rids, text.rids);
    assert_eq!(bm25.scores, text.scores);
    assert_eq!(bm25.pending, None);
    for (rid, list) in bm25.rids.iter().zip(bm25.passages.as_ref().unwrap()) {
        assert!(!list.is_empty());
        assert!(list.iter().all(|p| p.score.is_none()));
        check_passages(*rid, &site.texts[rid], list);
    }

    for (mode, reply) in [("vector", &vector), ("hybrid", &hybrid), ("bm25", &bm25)] {
        for rid in &reply.rids {
            assert!(!refused.contains(rid), "{mode}: the refused rid {rid}");
        }
    }
}

#[test]
fn a_passage_is_a_slice_of_the_live_text_at_the_tid_of_the_query() {
    let _watch = watchdog();
    let mut site = Site::new("hybrid-as-of");
    let before = site.now();
    let old = site.texts.clone();
    // Two allowed rids get a new text after the tid `before`.
    let changed = [103, 110];
    assert!(changed.iter().all(|r| allowed(*r)));
    for rid in changed {
        site.change(rid, text(rid, 1));
    }
    let after = site.now();
    for (tid, texts) in [(before, &old), (after, &site.texts)] {
        for mode in ["vector", "hybrid", "bm25"] {
            let reply = site.query(tid, &plan(clauses(mode, 16)));
            let found = reply.passages.as_ref().expect("the passages");
            assert_eq!(found.len(), reply.rids.len(), "{mode}");
            for rid in changed {
                if let Some(at) = reply.rids.iter().position(|r| *r == rid) {
                    assert!(!found[at].is_empty(), "{mode}: the passages of {rid}");
                }
            }
            for (rid, list) in reply.rids.iter().zip(found) {
                check_passages(*rid, &texts[rid], list);
            }
        }
    }
    // The changed rids hold the query words in each version, so each mode
    // gives them at both tids.
    for tid in [before, after] {
        let reply = site.query(tid, &plan(clauses("hybrid", 1)));
        for rid in changed {
            assert!(reply.rids.contains(&rid), "{rid} at {tid:#x}");
        }
    }
}
