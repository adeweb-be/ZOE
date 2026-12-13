//! The backend `builtin`: the vectors of the live texts in a matrix, an
//! HNSW graph over its first rows, and the exact search.
//!
//! The rows of the passages of one text are in a row: a group. An upsert
//! marks the old group of its rid dead and puts the new group after the
//! last row. The graph covers the rows up to `graphed`; the rows after it,
//! the tail, are searched exactly. A rebuild lays the live groups again
//! and builds the graph over all of them.
//!
//! A search picks its way by the size of the prefilter, as the text clause
//! does (ADR 0060, section 12):
//!
//! - the exact search, over every row, when the index has fewer rows than
//!   `exact_below`;
//! - the exact search over the groups of the prefilter, when the
//!   prefilter holds fewer rids than `filter_below`, or a share of the
//!   rids under `filter_share`;
//! - else the graph, which skips the rows that the prefilter refuses, and
//!   the exact search of the tail.

use std::collections::{BinaryHeap, HashMap};
use std::sync::RwLock;

use crate::hnsw::{Graph, Params, Rows};
use crate::index::{
    Hit, IndexError, PassageHit, Prefilter, Text, VectorIndex, Want, key, order, rid,
};
use crate::simd::dot;

/// The settings of the backend.
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    /// The dimension of the vectors.
    pub dim: usize,
    /// The graph.
    pub params: Params,
    /// The threads of a build of the graph.
    pub threads: usize,
    /// Below this count of rows, no graph: every search is exact.
    pub exact_below: usize,
    /// A prefilter with fewer rids takes the exact search over its groups.
    pub filter_below: u64,
    /// A prefilter whose share of the rids is under this takes the exact
    /// search over its groups.
    pub filter_share: f64,
    /// The candidates of a search of the graph, at least.
    pub ef: usize,
}

impl Settings {
    /// The defaults for vectors of `dim` components.
    pub fn new(dim: usize) -> Self {
        Self {
            dim,
            params: Params::default(),
            threads: 4,
            exact_below: 20_000,
            filter_below: 2_000,
            filter_share: 0.02,
            ef: 64,
        }
    }
}

/// The way that a search took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Way {
    /// The exact search over every row.
    Exact,
    /// The exact search over the groups of the prefilter.
    ExactFilter,
    /// The graph and the exact search of the tail.
    Graph,
}

#[derive(Clone, Copy, Debug)]
struct Group {
    rid: i32,
    tid: u64,
    start: u32,
    len: u32,
    live: bool,
}

#[derive(Default)]
struct State {
    data: Vec<f32>,
    groups: Vec<Group>,
    /// The group of each row.
    group_of: Vec<u32>,
    /// The live group of each rid.
    by_rid: HashMap<i32, u32>,
    graph: Option<Graph>,
    /// The rows that the graph covers.
    graphed: usize,
    tid: Option<u64>,
    dead_rows: usize,
}

/// The backend `builtin`.
pub struct Builtin {
    settings: Settings,
    state: RwLock<State>,
}

/// A pick of the best groups, by the score of their best passage.
struct Best {
    k: usize,
    heap: BinaryHeap<std::cmp::Reverse<(Ord32, i32, u32)>>,
}

#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
struct Ord32(f32);
impl Eq for Ord32 {}
#[allow(clippy::derive_ord_xor_partial_ord)]
impl Ord for Ord32 {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl Best {
    fn new(k: usize) -> Self {
        Self {
            k,
            heap: BinaryHeap::with_capacity(k + 1),
        }
    }

    fn offer(&mut self, score: f32, rid: i32, group: u32) {
        if self.k == 0 {
            return;
        }
        let item = std::cmp::Reverse((Ord32(score), rid, group));
        if self.heap.len() < self.k {
            self.heap.push(item);
        } else if item < *self.heap.peek().unwrap() {
            self.heap.pop();
            self.heap.push(item);
        }
    }

    fn groups(self) -> Vec<u32> {
        self.heap.into_iter().map(|r| r.0.2).collect()
    }
}

impl State {
    fn rows(&self, dim: usize) -> Rows<'_> {
        Rows {
            data: &self.data,
            dim,
        }
    }

    fn row(&self, dim: usize, i: usize) -> &[f32] {
        &self.data[i * dim..(i + 1) * dim]
    }

    fn group_score(&self, dim: usize, g: &Group, query: &[f32]) -> f32 {
        (g.start..g.start + g.len)
            .map(|r| dot(query, self.row(dim, r as usize)))
            .fold(f32::NEG_INFINITY, f32::max)
    }

    fn hit(&self, dim: usize, group: u32, query: &[f32], passages: usize) -> Hit {
        let g = self.groups[group as usize];
        let mut ps: Vec<PassageHit> = (0..g.len)
            .map(|n| PassageHit {
                n,
                score: dot(query, self.row(dim, (g.start + n) as usize)),
            })
            .collect();
        ps.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.n.cmp(&b.n)));
        let score = ps[0].score;
        ps.truncate(passages.max(1));
        Hit {
            rid: g.rid,
            tid: g.tid,
            score,
            passages: ps,
        }
    }

    fn push(&mut self, dim: usize, text: &Text) {
        if let Some(old) = self.by_rid.remove(&text.rid) {
            let g = &mut self.groups[old as usize];
            g.live = false;
            self.dead_rows += g.len as usize;
        }
        if text.vectors.is_empty() {
            return;
        }
        let start = self.data.len() / dim;
        let group = self.groups.len() as u32;
        for v in &text.vectors {
            self.data.extend_from_slice(v);
            self.group_of.push(group);
        }
        self.groups.push(Group {
            rid: text.rid,
            tid: text.tid,
            start: start as u32,
            len: text.vectors.len() as u32,
            live: true,
        });
        self.by_rid.insert(text.rid, group);
    }
}

impl Builtin {
    /// An empty index.
    pub fn new(settings: Settings) -> Self {
        Self {
            settings,
            state: RwLock::new(State::default()),
        }
    }

    /// The rows of the matrix, the rows of the graph, and the bytes of the
    /// matrix and of the graph.
    pub fn sizes(&self) -> (usize, usize, usize, usize) {
        let s = self.state.read().unwrap();
        (
            s.data.len() / self.settings.dim,
            s.graphed,
            s.data.len() * 4,
            s.graph.as_ref().map_or(0, Graph::bytes),
        )
    }

    /// Build the graph over every row now. A rebuild lays out the live
    /// groups first.
    pub fn build_graph(&self) {
        let mut s = self.state.write().unwrap();
        let n = s.data.len() / self.settings.dim;
        if n < self.settings.exact_below {
            s.graph = None;
            s.graphed = 0;
            return;
        }
        let graph = Graph::build(
            s.rows(self.settings.dim),
            self.settings.params,
            self.settings.threads,
        );
        s.graph = Some(graph);
        s.graphed = n;
    }

    /// Set the least candidates of a search of the graph.
    pub fn set_ef(&mut self, ef: usize) {
        self.settings.ef = ef;
    }

    /// The way that a search inside `prefilter` takes.
    pub fn way(&self, prefilter: Prefilter<'_>) -> Way {
        let s = self.state.read().unwrap();
        self.way_of(&s, prefilter)
    }

    fn way_of(&self, s: &State, prefilter: Prefilter<'_>) -> Way {
        if s.graph.is_none() {
            return match prefilter {
                Prefilter::All => Way::Exact,
                Prefilter::Rids(_) => Way::ExactFilter,
            };
        }
        match prefilter.len() {
            None => Way::Graph,
            Some(n) => {
                let share = n as f64 / s.by_rid.len().max(1) as f64;
                if n < self.settings.filter_below || share < self.settings.filter_share {
                    Way::ExactFilter
                } else {
                    Way::Graph
                }
            }
        }
    }

    /// Search with the way `way`, and count the computed similarities.
    pub fn search_with(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        way: Option<Way>,
        visits: &mut usize,
    ) -> Result<(Vec<Hit>, Way), IndexError> {
        let dim = self.settings.dim;
        if vector.len() != dim {
            return Err(IndexError::Invalid(format!(
                "a query of {} components, not {dim}",
                vector.len()
            )));
        }
        let s = self.state.read().unwrap();
        let way = way.unwrap_or_else(|| self.way_of(&s, prefilter));
        let mut best = Best::new(want.k);
        match way {
            Way::Exact => {
                for (gi, g) in s.groups.iter().enumerate() {
                    if g.live && prefilter.allows(g.rid) {
                        *visits += g.len as usize;
                        best.offer(s.group_score(dim, g, vector), g.rid, gi as u32);
                    }
                }
            }
            Way::ExactFilter => {
                let mut each = |r: i32| {
                    if let Some(&gi) = s.by_rid.get(&r) {
                        let g = &s.groups[gi as usize];
                        *visits += g.len as usize;
                        best.offer(s.group_score(dim, g, vector), g.rid, gi);
                    }
                };
                match prefilter {
                    Prefilter::All => s.by_rid.keys().for_each(|&r| each(r)),
                    Prefilter::Rids(rids) => rids.iter().for_each(|k| each(rid(k))),
                }
            }
            Way::Graph => {
                let graph = s.graph.as_ref().expect("a graph");
                let rows = s.rows(dim);
                let allow = |node: u32| {
                    let g = &s.groups[s.group_of[node as usize] as usize];
                    g.live && prefilter.allows(g.rid)
                };
                // The candidates are passages: ask for enough to give k
                // distinct rids, and ask again with more when they do not.
                let mut ef = self.settings.ef.max(want.k * 2);
                loop {
                    let found = graph.search(rows, vector, ef, &allow, visits);
                    let mut seen = HashMap::new();
                    for (node, _) in &found {
                        let gi = s.group_of[*node as usize];
                        seen.entry(gi).or_insert(());
                    }
                    if seen.len() >= want.k || found.len() < ef || ef >= 4096 {
                        for gi in seen.into_keys() {
                            let g = &s.groups[gi as usize];
                            best.offer(s.group_score(dim, g, vector), g.rid, gi);
                        }
                        break;
                    }
                    ef *= 2;
                }
                // The tail: the rows after the graph.
                let first_tail = s.graphed;
                for (gi, g) in s.groups.iter().enumerate() {
                    if g.start as usize >= first_tail && g.live && prefilter.allows(g.rid) {
                        *visits += g.len as usize;
                        best.offer(s.group_score(dim, g, vector), g.rid, gi as u32);
                    }
                }
            }
        }
        let mut hits: Vec<Hit> = best
            .groups()
            .into_iter()
            .map(|gi| s.hit(dim, gi, vector, want.passages))
            .collect();
        order(&mut hits);
        Ok((hits, way))
    }
}

impl VectorIndex for Builtin {
    fn backend(&self) -> &'static str {
        "builtin"
    }

    fn tid(&self) -> Option<u64> {
        self.state.read().unwrap().tid
    }

    fn upsert(&self, texts: &[Text]) -> Result<(), IndexError> {
        let dim = self.settings.dim;
        for t in texts {
            if let Some(v) = t.vectors.iter().find(|v| v.len() != dim) {
                return Err(IndexError::Invalid(format!(
                    "a vector of {} components, not {dim}",
                    v.len()
                )));
            }
        }
        let mut s = self.state.write().unwrap();
        for t in texts {
            s.push(dim, t);
        }
        Ok(())
    }

    fn delete(&self, rids: &[i32]) -> Result<(), IndexError> {
        let mut s = self.state.write().unwrap();
        for r in rids {
            if let Some(old) = s.by_rid.remove(r) {
                let g = &mut s.groups[old as usize];
                g.live = false;
                let len = g.len as usize;
                s.dead_rows += len;
            }
        }
        Ok(())
    }

    fn advance(&self, tid: u64) -> Result<(), IndexError> {
        self.state.write().unwrap().tid = Some(tid);
        Ok(())
    }

    fn search(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
    ) -> Result<Vec<Hit>, IndexError> {
        let mut visits = 0;
        self.search_with(vector, want, prefilter, None, &mut visits)
            .map(|(hits, _)| hits)
    }

    fn rebuild(&self, texts: &mut dyn Iterator<Item = Text>, tid: u64) -> Result<(), IndexError> {
        let dim = self.settings.dim;
        let mut fresh = State::default();
        for t in texts {
            if let Some(v) = t.vectors.iter().find(|v| v.len() != dim) {
                return Err(IndexError::Invalid(format!(
                    "a vector of {} components, not {dim}",
                    v.len()
                )));
            }
            fresh.push(dim, &t);
        }
        fresh.tid = Some(tid);
        *self.state.write().unwrap() = fresh;
        self.build_graph();
        Ok(())
    }

    fn len(&self) -> usize {
        self.state.read().unwrap().by_rid.len()
    }
}

/// The keys of the rids of `rids`, as a prefilter takes them.
pub fn keys(rids: impl IntoIterator<Item = i32>) -> roaring::RoaringBitmap {
    rids.into_iter().map(key).collect()
}
