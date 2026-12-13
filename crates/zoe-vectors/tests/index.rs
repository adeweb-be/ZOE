//! The invariants of the prototype of the vector index:
//!
//! - a rid outside the prefilter never comes back, and never takes the
//!   place of an allowed rid;
//! - a result never names a rid whose text is not live at the tid of the
//!   query, with the index behind or ahead.

use roaring::RoaringBitmap;
use zoe_vectors::asof::{self, Live, Memory, Source};
use zoe_vectors::builtin::{Builtin, Settings, Way, keys};
use zoe_vectors::index::{Hit, Prefilter, Text, VectorIndex, Want, key};
use zoe_vectors::simd::dot;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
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

fn unit(mut v: Vec<f32>) -> Vec<f32> {
    let n = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    v.iter_mut().for_each(|x| *x /= n);
    v
}

const DIM: usize = 32;

/// Vectors near one of 20 centres, as texts of a few topics give.
struct Space {
    centres: Vec<Vec<f32>>,
}

impl Space {
    fn new(rng: &mut Rng) -> Self {
        Self {
            centres: (0..20)
                .map(|_| unit((0..DIM).map(|_| rng.normal()).collect()))
                .collect(),
        }
    }
    fn vector(&self, rng: &mut Rng) -> Vec<f32> {
        let c = &self.centres[rng.below(20) as usize];
        unit(c.iter().map(|x| x + 0.35 * rng.normal()).collect())
    }
    fn text(&self, rng: &mut Rng) -> Vec<Vec<f32>> {
        (0..1 + rng.below(4)).map(|_| self.vector(rng)).collect()
    }
}

/// The truth: every live text inside the prefilter, scored exactly.
fn truth(texts: &[Text], query: &[f32], k: usize, filter: Option<&RoaringBitmap>) -> Vec<Hit> {
    let mut hits: Vec<Hit> = texts
        .iter()
        .filter(|t| filter.is_none_or(|f| f.contains(key(t.rid))))
        .filter_map(|t| asof::score(t.rid, t.tid, &t.vectors, query, 3))
        .collect();
    zoe_vectors::index::order(&mut hits);
    hits.truncate(k);
    hits
}

fn settings(graph_from: usize) -> Settings {
    let mut s = Settings::new(DIM);
    s.exact_below = graph_from;
    s.threads = 4;
    s.params.ef_construction = 64;
    s
}

fn texts(rng: &mut Rng, space: &Space, n: i32) -> Vec<Text> {
    (0..n)
        .map(|i| Text {
            rid: i * 7 - 1_000,
            tid: 1,
            vectors: space.text(rng),
        })
        .collect()
}

#[test]
fn a_rid_outside_the_prefilter_never_comes_back() {
    let mut rng = Rng(0x1234_5678);
    let space = Space::new(&mut rng);
    let all = texts(&mut rng, &space, 3_000);
    let index = Builtin::new(settings(1_000));
    index
        .rebuild(&mut all.clone().into_iter(), 1)
        .expect("a rebuild");
    assert!(index.sizes().1 > 0, "the graph covers the rows");
    for round in 0..200 {
        let share = [0.001, 0.01, 0.1, 0.3, 0.9][round % 5];
        let filter = keys(all.iter().filter(|_| rng.unit() < share).map(|t| t.rid));
        let query = space.vector(&mut rng);
        for way in [Way::Exact, Way::ExactFilter, Way::Graph] {
            let mut visits = 0;
            let (hits, _) = index
                .search_with(
                    &query,
                    Want { k: 10, passages: 3 },
                    Prefilter::Rids(&filter),
                    Some(way),
                    &mut visits,
                )
                .expect("a search");
            for h in &hits {
                assert!(
                    filter.contains(key(h.rid)),
                    "{way:?}: rid {} is outside",
                    h.rid
                );
            }
            let want = truth(&all, &query, 10, Some(&filter));
            if way != Way::Graph {
                assert_eq!(hits, want, "{way:?} gives the truth");
            } else {
                // The graph may miss a rid, never put a refused one in its
                // place: each hit scores as the truth scores it.
                for h in &hits {
                    let t = all.iter().find(|t| t.rid == h.rid).unwrap();
                    let best = t
                        .vectors
                        .iter()
                        .map(|v| dot(&query, v))
                        .fold(f32::MIN, f32::max);
                    assert_eq!(h.score, best);
                }
                assert_eq!(hits.len(), want.len(), "the graph gives k rids");
            }
        }
    }
}

#[test]
fn the_graph_finds_most_of_the_truth() {
    let mut rng = Rng(0x9abc_def0);
    let space = Space::new(&mut rng);
    let all = texts(&mut rng, &space, 5_000);
    let index = Builtin::new(settings(1_000));
    index
        .rebuild(&mut all.clone().into_iter(), 1)
        .expect("a rebuild");
    let mut found = 0;
    let mut total = 0;
    for _ in 0..100 {
        let query = space.vector(&mut rng);
        let mut visits = 0;
        let (hits, _) = index
            .search_with(
                &query,
                Want { k: 10, passages: 1 },
                Prefilter::All,
                Some(Way::Graph),
                &mut visits,
            )
            .unwrap();
        let want = truth(&all, &query, 10, None);
        total += want.len();
        found += hits
            .iter()
            .filter(|h| want.iter().any(|w| w.rid == h.rid))
            .count();
    }
    let recall = found as f64 / total as f64;
    assert!(recall > 0.9, "recall at 10: {recall}");
}

/// A history of writes: each commit sets, unindexes or stages a pending
/// text for a few rids.
fn history(rng: &mut Rng, space: &Space, rids: i32, commits: u64) -> Memory {
    let mut m = Memory::default();
    for tid in 1..=commits {
        let changes = if tid == 1 {
            rids as u64
        } else {
            1 + rng.below(8)
        };
        for _ in 0..changes {
            let rid = if tid == 1 {
                m.history.len() as i32
            } else {
                rng.below(rids as u64) as i32
            };
            let roll = rng.below(10);
            let value = match roll {
                0 => None,
                1 => Some(None),
                _ => Some(Some(space.text(rng))),
            };
            if m.history
                .get(&rid)
                .is_some_and(|h| h.last().is_some_and(|l| l.0 == tid))
            {
                continue;
            }
            m.put(rid, tid, value);
        }
    }
    m
}

#[test]
fn a_query_sees_the_live_texts_at_its_tid_with_the_index_behind_or_ahead() {
    let mut rng = Rng(0x0dd_ba11);
    let space = Space::new(&mut rng);
    let commits = 120;
    let store = history(&mut rng, &space, 1_500, commits);
    for graph_from in [usize::MAX, 500] {
        for index_at in [1, 30, 60, 90, commits] {
            let index = Builtin::new(settings(graph_from));
            index.rebuild(&mut store.live_at(1).into_iter(), 1).unwrap();
            asof::step(&index, &store, 1, index_at).unwrap();
            for _ in 0..60 {
                let before = 2 + rng.below(commits);
                let live = store.live_at(before - 1);
                let share = [0.02, 0.3, 1.0][rng.below(3) as usize];
                let filter = keys((0..1_500).filter(|_| rng.unit() < share));
                let query = space.vector(&mut rng);
                let want = Want { k: 10, passages: 3 };
                let answer = asof::search(
                    &index,
                    &store,
                    &query,
                    want,
                    Prefilter::Rids(&filter),
                    before,
                )
                .expect("an answer");
                for h in &answer.hits {
                    assert!(filter.contains(key(h.rid)));
                    match store.live(h.rid, before) {
                        Live::Vectors { tid, .. } => assert_eq!(tid, h.tid, "the live delta"),
                        other => panic!("rid {} is not live with vectors: {other:?}", h.rid),
                    }
                }
                if graph_from == usize::MAX {
                    assert_eq!(
                        answer.hits,
                        truth(&live, &query, 10, Some(&filter)),
                        "index at {index_at}, query before {before}"
                    );
                }
                let pending = store
                    .changed(index_at.min(before - 1), index_at.max(before - 1))
                    .into_iter()
                    .filter(|r| filter.contains(key(*r)))
                    .filter(|r| matches!(store.live(*r, before), Live::Pending { .. }))
                    .count() as u64;
                assert_eq!(answer.pending, pending);
            }
        }
    }
}

#[test]
fn an_index_without_a_tid_is_not_ready() {
    let index = Builtin::new(settings(usize::MAX));
    let store = Memory::default();
    let got = asof::search(
        &index,
        &store,
        &[0.0; DIM],
        Want { k: 1, passages: 1 },
        Prefilter::All,
        5,
    );
    assert_eq!(got, Err(asof::AsOfError::NotReady));
}
