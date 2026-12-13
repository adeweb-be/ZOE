//! The vector clause of a plan (feature `vectors`), with a stub engine: the
//! other clauses are its prefilter, a hit outside them never comes back,
//! the mode `hybrid` fuses the text side and the vector side by reciprocal
//! rank, and a failure of the vector side gives an error in the mode
//! `vector` and the text side alone in the mode `hybrid`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use roaring::RoaringBitmap;
use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::{CatalogSettings, IndexSettings, TextConfig};
use zoe_catalog::value::Val;
use zoe_catalog::vector::{
    Answer, Engine, Failure, Found, Passage, VectorClause, fuse, fused_score, vector_score,
};
use zoe_catalog::{Config, Hooks, Mirrors, Opener, Reads, Wire};
use zoe_core::Store;
use zoe_core::testing::{TempDir, fresh_dir};

const WAIT: Duration = Duration::from_secs(30);

fn s(v: &str) -> Wire {
    Wire::Str(v.into())
}

fn map(items: Vec<(&str, Wire)>) -> Wire {
    Wire::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect())
}

fn key(rid: i32) -> u32 {
    (rid as u32) ^ 0x8000_0000
}

/// The score of a rid for the stub engine.
fn stub_score(rid: i32) -> f32 {
    ((rid as u32).wrapping_mul(2_654_435_761) % 1_000) as f32 / 1_000.0
}

/// A stub engine: it ranks the rids of its filter by `stub_score`, gives
/// one passage to each, and keeps each filter that it gets. With `leak`, it
/// also gives the rid `leak` first, in or out of its filter.
#[derive(Default)]
struct Stub {
    filters: Mutex<Vec<RoaringBitmap>>,
    leak: Option<i32>,
    fail: bool,
}

impl Engine for Stub {
    fn search(
        &self,
        _catalog: u64,
        _tid: u64,
        clause: &VectorClause,
        filter: &RoaringBitmap,
    ) -> Result<Answer, Failure> {
        self.filters.lock().unwrap().push(filter.clone());
        if self.fail {
            return Err(Failure::Unavailable("the stub fails".into()));
        }
        let mut found: Vec<Found> = filter
            .iter()
            .map(|k| {
                let rid = (k ^ 0x8000_0000) as i32;
                found_of(rid, stub_score(rid))
            })
            .collect();
        found.sort_by(|a, b| b.score.total_cmp(&a.score).then(b.rid.cmp(&a.rid)));
        found.truncate(clause.n);
        if let Some(rid) = self.leak {
            found.insert(0, found_of(rid, 2.0));
        }
        Ok(Answer { found, pending: 3 })
    }
}

fn found_of(rid: i32, score: f32) -> Found {
    Found {
        rid,
        score,
        passages: vec![Passage {
            index: "SearchableText".into(),
            n: 0,
            start: 0,
            end: 4,
            score: vector_score(score),
            text: format!("p{rid}"),
        }],
    }
}

struct Site {
    mirrors: Mirrors,
    store: Arc<Store>,
    catalog: u64,
    /// The rids of each kind.
    kinds: BTreeMap<&'static str, Vec<i32>>,
    _dir: TempDir,
}

impl Drop for Site {
    fn drop(&mut self) {
        self.mirrors.stop();
    }
}

fn settings() -> CatalogSettings {
    let mut out = CatalogSettings::default();
    out.indexes
        .insert("Title".into(), IndexSettings::enhanced(&["en"]));
    out
}

/// A catalog of `n` entries with a FieldIndex `kind`, a text index `Title`,
/// and the engine `engine`.
fn site(name: &str, n: i32, engine: Option<Arc<dyn Engine>>) -> Site {
    let dir = fresh_dir(name);
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let mut model = CatalogModel::new(0x1000, &[("kind", IndexKind::Field)], &["getId"]);
    let mut kinds: BTreeMap<&'static str, Vec<i32>> = BTreeMap::new();
    let mut texts = Vec::new();
    for i in 0..n {
        let rid = 1000 + 3 * i;
        let kind = if i % 2 == 0 { "even" } else { "odd" };
        kinds.entry(kind).or_default().push(rid);
        model.catalog(
            rid,
            &format!("/site/item-{i}"),
            &[
                ("kind", Val::Str(kind.into())),
                ("getId", Val::Str(format!("item-{i}").into())),
            ],
        );
        let mut text = String::from("kalo");
        if i % 3 == 0 {
            text.push_str(" mite");
        }
        for _ in 0..(i % 5) {
            text.push_str(" mite");
        }
        texts.push((rid, text));
    }
    let catalog = model.oid();
    testing::commit(&store, &model.records(), &[model.key()], &[]).unwrap();
    let ops: Vec<TextOp<'_>> = texts
        .iter()
        .map(|(rid, text)| TextOp::Set {
            index: "Title",
            rid: *rid,
            language: "en",
            text,
        })
        .collect();
    let tid = testing::commit_text(&store, catalog, &ops, Some(&settings()), false).unwrap();
    let mirrors = start(&store, dir.path(), engine);
    assert!(mirrors.wait_for(catalog, WAIT, |s| {
        s.is_some_and(|s| s.state == "ready" && s.applied.is_some_and(|a| a >= tid))
    }));
    let texts = mirrors.texts().expect("the text indexes");
    assert!(texts.wait_for(catalog, WAIT, |c| {
        c.is_some_and(|c| c.ready && c.tid >= tid)
    }));
    Site {
        mirrors,
        store,
        catalog,
        kinds,
        _dir: dir,
    }
}

fn start(store: &Arc<Store>, dir: &Path, engine: Option<Arc<dyn Engine>>) -> Mirrors {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>));
    let config = Config {
        wait: Duration::from_secs(5),
        hooks: Hooks::default(),
        text: TextConfig {
            dir: Some(dir.to_owned()),
            read_only: false,
        },
        vectors: engine,
        ..Config::default()
    };
    Mirrors::start(open, store.last_transaction().0, config)
}

fn kind_clause(kind: &str) -> Wire {
    map(vec![
        ("k", s("v")),
        ("i", s("kind")),
        ("q", Wire::Array(vec![s(kind)])),
        ("and", Wire::Bool(false)),
        ("r", Wire::Nil),
        ("not", Wire::Array(vec![])),
    ])
}

fn text_clause(word: &str) -> Wire {
    map(vec![
        ("k", s("t")),
        ("i", s("Title")),
        (
            "q",
            map(vec![("n", s("atom")), ("w", Wire::Array(vec![s(word)]))]),
        ),
        ("lg", Wire::Nil),
        ("cl", Wire::Array(vec![])),
        ("st", Wire::Array(vec![])),
        ("set", Wire::Nil),
    ])
}

fn vector_clause(mode: &str, n: i64, ps: i64) -> Wire {
    map(vec![
        ("k", s("e")),
        ("q", s("a question")),
        ("m", s(mode)),
        ("n", Wire::Int(n)),
        ("ps", Wire::Int(ps)),
        ("c", Wire::Nil),
    ])
}

fn plan(clauses: Vec<Wire>, b_size: Option<i64>) -> Wire {
    map(vec![
        ("c", Wire::Array(clauses)),
        ("s", Wire::Array(vec![])),
        ("l", Wire::Nil),
        ("bs", Wire::Int(0)),
        ("bz", b_size.map_or(Wire::Nil, Wire::Int)),
        ("cols", Wire::Nil),
        ("rn", Wire::Int(0)),
    ])
}

fn bin_ints(wire: &Wire) -> Vec<i32> {
    match wire {
        Wire::Bin(b) => b
            .chunks(4)
            .map(|c| i32::from_be_bytes(c.try_into().unwrap()))
            .collect(),
        other => panic!("{other:?}"),
    }
}

fn get<'w>(wire: &'w Wire, key: &str) -> Option<&'w Wire> {
    match wire {
        Wire::Map(items) => items
            .iter()
            .find(|(k, _)| *k == Wire::Str(key.into()))
            .map(|(_, v)| v),
        _ => None,
    }
}

impl Site {
    fn now(&self) -> u64 {
        self.store.last_transaction().0 + 1
    }

    fn ask(&self, plan: &Wire) -> Wire {
        let now = self.now();
        let reply = self
            .mirrors
            .query_wire(self.catalog, now, plan)
            .unwrap()
            .unwrap();
        zoe_catalog::encode_reply(now, &Ok(reply))
    }

    /// The text hits of `word` among the rows of `kind`, by score then
    /// rid descending.
    fn text_hits(&self, kind: &str, word: &str) -> Vec<(i64, i32)> {
        let reply = self.ask(&plan(vec![kind_clause(kind), text_clause(word)], None));
        let rids = bin_ints(get(&reply, "r").unwrap());
        let scores = bin_ints(get(&reply, "sc").unwrap());
        scores.into_iter().map(i64::from).zip(rids).collect()
    }
}

/// The rids of `rids` ranked by the stub, the best `n`.
fn stub_ranked(rids: &[i32], n: usize) -> Vec<i32> {
    let mut out = rids.to_vec();
    out.sort_by(|a, b| stub_score(*b).total_cmp(&stub_score(*a)).then(b.cmp(a)));
    out.truncate(n);
    out
}

#[test]
fn the_vector_side_ranks_inside_the_rows_of_the_other_clauses() {
    let stub = Arc::new(Stub::default());
    let site = site("vector-prefilter", 400, Some(stub.clone()));
    let reply = site.ask(&plan(
        vec![kind_clause("odd"), vector_clause("vector", 10, 1)],
        None,
    ));
    let odd = &site.kinds["odd"];
    // The prefilter is the keys of the rids of the other clauses.
    let filters = stub.filters.lock().unwrap().clone();
    let expected: RoaringBitmap = odd.iter().map(|r| key(*r)).collect();
    assert_eq!(filters, vec![expected]);
    let ranked = stub_ranked(odd, 10);
    assert_eq!(bin_ints(get(&reply, "r").unwrap()), ranked);
    assert_eq!(
        bin_ints(get(&reply, "sc").unwrap()),
        ranked
            .iter()
            .map(|r| vector_score(stub_score(*r)))
            .collect::<Vec<_>>()
    );
    assert_eq!(get(&reply, "pd"), Some(&Wire::Int(3)));
    // One passage for each rid of the page, with its text.
    let Some(Wire::Array(ps)) = get(&reply, "ps") else {
        panic!("{reply:?}");
    };
    assert_eq!(ps.len(), 10);
    for (p, rid) in ps.iter().zip(&ranked) {
        let Wire::Array(one) = p else { panic!() };
        let Wire::Array(fields) = &one[0] else {
            panic!()
        };
        assert_eq!(fields[5], s(&format!("p{rid}")));
    }
}

#[test]
fn a_hit_outside_the_prefilter_never_comes_back() {
    // The first entry is of the kind `even`.
    let refused = 1000;
    let stub = Arc::new(Stub {
        leak: Some(refused),
        ..Stub::default()
    });
    let site = site("vector-leak", 40, Some(stub.clone()));
    for mode in ["vector", "hybrid"] {
        let mut clauses = vec![kind_clause("odd"), vector_clause(mode, 10, 1)];
        if mode == "hybrid" {
            clauses.push(text_clause("kalo"));
        }
        let reply = site.ask(&plan(clauses, None));
        let rids = bin_ints(get(&reply, "r").unwrap());
        assert!(!rids.contains(&refused), "{mode}: {rids:?}");
        assert!(rids.iter().all(|r| site.kinds["odd"].contains(r)), "{mode}");
    }
}

#[test]
fn the_mode_hybrid_fuses_the_two_sides_by_reciprocal_rank() {
    let site = site("vector-hybrid", 400, Some(Arc::new(Stub::default())));
    let n = 20;
    let text = site.text_hits("odd", "mite");
    let found: Vec<Found> = stub_ranked(&site.kinds["odd"], n)
        .into_iter()
        .map(|r| found_of(r, stub_score(r)))
        .collect();
    let fused = fuse(&text, &found, n, 60.0);
    // The page and the scores of the reply.
    let reply = site.ask(&plan(
        vec![
            kind_clause("odd"),
            text_clause("mite"),
            vector_clause("hybrid", n as i64, 0),
        ],
        Some(15),
    ));
    assert_eq!(
        bin_ints(get(&reply, "r").unwrap()),
        fused.iter().take(15).map(|f| f.0).collect::<Vec<_>>()
    );
    assert_eq!(
        bin_ints(get(&reply, "sc").unwrap()),
        fused
            .iter()
            .take(15)
            .map(|f| fused_score(f.1))
            .collect::<Vec<_>>()
    );
    assert_eq!(get(&reply, "a"), Some(&Wire::Int(fused.len() as i64)));
    assert!(get(&reply, "ps").is_none());
    // A rid of both lists leads a rid of one list at the same rank.
    let both: Vec<i32> = fused
        .iter()
        .map(|f| f.0)
        .filter(|r| text.iter().take(n).any(|t| t.1 == *r) && found.iter().any(|f| f.rid == *r))
        .collect();
    if let Some(first) = both.first() {
        let place = fused.iter().position(|f| f.0 == *first).unwrap();
        assert!(place < n, "{place}");
    }
}

#[test]
fn a_failure_of_the_vector_side_gives_an_error_or_the_text_side_alone() {
    for (name, engine) in [
        ("vector-none", None),
        (
            "vector-failure",
            Some(Arc::new(Stub {
                fail: true,
                ..Stub::default()
            }) as Arc<dyn Engine>),
        ),
    ] {
        let site = site(name, 200, engine);
        let reply = site.ask(&plan(
            vec![kind_clause("odd"), vector_clause("vector", 10, 0)],
            None,
        ));
        assert_eq!(get(&reply, "e"), Some(&s("unavailable")), "{reply:?}");
        assert!(get(&reply, "r").is_none());
        let reply = site.ask(&plan(
            vec![
                kind_clause("odd"),
                text_clause("mite"),
                vector_clause("hybrid", 10, 0),
            ],
            None,
        ));
        assert_eq!(get(&reply, "vx"), Some(&s("unavailable")), "{reply:?}");
        let text: Vec<i32> = site
            .text_hits("odd", "mite")
            .into_iter()
            .take(10)
            .map(|h| h.1)
            .collect();
        assert_eq!(bin_ints(get(&reply, "r").unwrap()), text);
    }
}

#[test]
fn a_plan_of_another_form_is_refused() {
    let site = site("vector-plans", 40, Some(Arc::new(Stub::default())));
    let now = site.now();
    // Two vector clauses.
    let two = plan(
        vec![
            vector_clause("vector", 10, 0),
            vector_clause("vector", 10, 0),
        ],
        None,
    );
    assert!(site.mirrors.query_wire(site.catalog, now, &two).is_err());
    // A mode that does not exist, a depth past the bound.
    for bad in [
        vector_clause("other", 10, 0),
        vector_clause("vector", 5_000, 0),
    ] {
        let p = plan(vec![bad], None);
        assert!(site.mirrors.query_wire(site.catalog, now, &p).is_err());
    }
    // The mode `hybrid` without a text clause, the mode `vector` with one.
    for clauses in [
        vec![vector_clause("hybrid", 10, 0)],
        vec![text_clause("mite"), vector_clause("vector", 10, 0)],
    ] {
        let answer = site
            .mirrors
            .query_wire(site.catalog, now, &plan(clauses, None))
            .unwrap();
        let fallback = answer.unwrap_err();
        assert_eq!(fallback.reason.name(), "plan");
    }
}

#[test]
fn the_clause_reads_its_defaults() {
    let wire = map(vec![("k", s("e")), ("q", s("x")), ("m", s("vector"))]);
    let c = zoe_catalog::vector::decode(&wire).unwrap();
    assert_eq!((c.n, c.ps, c.c), (100, 0, 60.0));
}
