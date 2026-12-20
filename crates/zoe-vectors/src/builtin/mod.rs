//! The backend `builtin` (ADR 0073, section 4): the vectors of the live
//! texts in a matrix of float32 rows, an HNSW graph over its first rows,
//! and the exact search.
//!
//! The rows of the passages of one text follow each other: a group. An
//! upsert marks the old group of its rid dead and appends the new group to
//! the tail, the rows after the graph, which a search scans exactly. A
//! delete marks the group dead. The graph never changes after its build. A
//! new graph builds in the background over the rows of the matrix (`plan`,
//! `Job::run`) and swaps in at one step (`swap`). When the dead rows pass
//! a quarter of the matrix, the build also copies the live rows into a new
//! matrix.
//!
//! A search takes one of three ways:
//!
//! - with no graph, the exact search over every row, or over the rows of
//!   the rids of the prefilter (`exact`, `filter`);
//! - with a graph, a prefilter whose rows to score (its rids times the mean
//!   rows of a rid) are under `vector-graph-rows` takes the exact search
//!   over its rows (`filter`);
//! - else the walk of the graph, which keeps only the nodes of the
//!   prefilter, and the exact search of the tail (`graph`). It walks with
//!   at least 128 candidates, or 2k when that is more, and doubles them
//!   while it finds fewer than k rids, up to 4,096. When it still finds
//!   fewer than k rids, it ends with the exact search over the prefilter.
//!
//! Then it scores the passages of each rid exactly.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use roaring::RoaringBitmap;

use crate::index::{
    Hints, Hit, IndexError, PassageHit, Prefilter, Text, VectorIndex, Want, order, rid,
};

pub mod file;
pub mod graph;
pub mod matrix;
pub mod simd;

use graph::Graph;
use matrix::{Held, Matrix};
use simd::dot;

/// The default of `vector-graph-rows`: below it, an index has no graph.
pub const GRAPH_ROWS: usize = 20_000;

/// The least candidates of a walk of the graph.
const CANDIDATES: usize = 128;

/// The most candidates of a walk of the graph.
const MAX_CANDIDATES: usize = 4_096;

/// The settings of the backend.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// `vector-graph-rows`: below it, an index has no graph, and a
    /// prefilter with fewer rows to score takes the exact search.
    pub graph_rows: usize,
    /// The threads of a build of a graph.
    pub threads: usize,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            graph_rows: GRAPH_ROWS,
            threads: std::thread::available_parallelism().map_or(4, |n| n.get()),
        }
    }
}

/// The way that a search took, the label `way` of its latency. `Exact`,
/// `Filter` and `Graph` are the ways of `builtin`; `Rids`, `Tokens` and
/// `Parts` are the ways of `qdrant` (ADR 0073, section 5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Way {
    /// The exact search over every row.
    Exact,
    /// The exact search over the rows of the rids of the prefilter.
    Filter,
    /// The walk of the graph and the exact search of the tail.
    Graph,
    /// A filter on the rids of the prefilter in the backend.
    Rids,
    /// A filter on the hints in the backend, the over-fetch and the check.
    Tokens,
    /// The rids of the prefilter in parts, after the rounds of the
    /// over-fetch.
    Parts,
}

impl Way {
    /// The value of the label `way`.
    pub fn name(self) -> &'static str {
        match self {
            Way::Exact => "exact",
            Way::Filter => "filter",
            Way::Graph => "graph",
            Way::Rids => "rids",
            Way::Tokens => "tokens",
            Way::Parts => "parts",
        }
    }

    /// The backend of the way, the label `backend` of its latency.
    pub fn backend(self) -> &'static str {
        match self {
            Way::Exact | Way::Filter | Way::Graph => "builtin",
            Way::Rids | Way::Tokens | Way::Parts => "qdrant",
        }
    }
}

/// The offsets of one row and the place of its group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RowInfo {
    pub(crate) group: u32,
    pub(crate) start: u32,
    pub(crate) end: u32,
}

/// The rows of the passages of one text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Group {
    pub(crate) rid: i32,
    pub(crate) tid: u64,
    pub(crate) first: u32,
    pub(crate) count: u32,
    pub(crate) live: bool,
}

/// What an index holds.
#[derive(Clone, Debug, Default)]
pub(crate) struct State {
    pub(crate) matrix: Matrix,
    pub(crate) rows: Vec<RowInfo>,
    pub(crate) groups: Vec<Group>,
    /// The live group of each rid.
    pub(crate) by_rid: HashMap<i32, u32>,
    /// The graph over the first rows of the matrix.
    pub(crate) graph: Option<Arc<Graph>>,
    /// The rows of the dead groups.
    pub(crate) dead: usize,
    /// The tid and the fingerprint.
    pub(crate) state: Option<(u64, u64)>,
    /// The layout of the rows: a rebuild and a copy of the live rows change
    /// it, so a graph of an older layout does not swap in.
    pub(crate) layout: u64,
}

impl State {
    fn graphed(&self) -> usize {
        self.graph.as_ref().map_or(0, |g| g.len())
    }

    fn live_rows(&self) -> usize {
        self.rows.len() - self.dead
    }

    fn group_score(&self, group: &Group, query: &[f32]) -> f32 {
        (group.first..group.first + group.count)
            .map(|row| dot(query, self.matrix.row(row as usize)))
            .fold(f32::NEG_INFINITY, f32::max)
    }

    fn hit(&self, place: u32, query: &[f32], passages: usize) -> Hit {
        let group = self.groups[place as usize];
        let mut scored: Vec<PassageHit> = (0..group.count)
            .map(|n| {
                let row = (group.first + n) as usize;
                let info = self.rows[row];
                PassageHit {
                    n,
                    start: info.start,
                    end: info.end,
                    score: dot(query, self.matrix.row(row)),
                }
            })
            .collect();
        scored.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.n.cmp(&b.n)));
        let score = scored.first().map_or(f32::NEG_INFINITY, |p| p.score);
        scored.truncate(passages);
        Hit {
            rid: group.rid,
            tid: group.tid,
            score,
            passages: scored,
        }
    }

    fn kill(&mut self, rid: i32) {
        if let Some(place) = self.by_rid.remove(&rid) {
            let group = &mut self.groups[place as usize];
            group.live = false;
            self.dead += group.count as usize;
        }
    }

    fn push(&mut self, text: &Text) {
        self.kill(text.rid);
        if text.vectors.is_empty() {
            return;
        }
        let place = self.groups.len() as u32;
        let first = self.rows.len() as u32;
        for (vector, &(start, end)) in text.vectors.iter().zip(&text.spans) {
            self.matrix.push(vector);
            self.rows.push(RowInfo {
                group: place,
                start,
                end,
            });
        }
        self.groups.push(Group {
            rid: text.rid,
            tid: text.tid,
            first,
            count: text.vectors.len() as u32,
            live: true,
        });
        self.by_rid.insert(text.rid, place);
    }

    /// Lay `group` of `old` in, with its rows at `first` of the new matrix.
    fn lay(&mut self, old: &State, group: Group, first: u32) {
        let place = self.groups.len() as u32;
        for row in group.first..group.first + group.count {
            let info = old.rows[row as usize];
            self.rows.push(RowInfo {
                group: place,
                ..info
            });
        }
        self.groups.push(Group { first, ..group });
        if group.live {
            self.by_rid.insert(group.rid, place);
        } else {
            self.dead += group.count as usize;
        }
    }

    /// Check the dimension of the vectors of `texts`. An empty index takes
    /// the dimension of the first vector.
    fn check(&mut self, texts: &[Text]) -> Result<(), IndexError> {
        for text in texts {
            if text.spans.len() != text.vectors.len() {
                return Err(IndexError::Invalid(format!(
                    "{} spans for {} vectors",
                    text.spans.len(),
                    text.vectors.len()
                )));
            }
            for vector in &text.vectors {
                if self.matrix.dim() == 0 && self.rows.is_empty() && !vector.is_empty() {
                    self.matrix = Matrix::new(vector.len());
                }
                if vector.len() != self.matrix.dim() {
                    return Err(IndexError::Invalid(format!(
                        "a vector of {} components, not {}",
                        vector.len(),
                        self.matrix.dim()
                    )));
                }
            }
        }
        Ok(())
    }

    /// The bytes that the index takes: its matrix, its rows, its groups and
    /// its graph.
    pub(crate) fn bytes(&self) -> usize {
        self.matrix.bytes()
            + self.rows.capacity() * std::mem::size_of::<RowInfo>()
            + self.groups.capacity() * std::mem::size_of::<Group>()
            + self.by_rid.capacity() * 16
            + self.graph.as_ref().map_or(0, |g| g.bytes())
    }
}

/// The best `k` groups by the score of their best passage, then by rid
/// descending.
struct Best {
    k: usize,
    heap: BinaryHeap<Reverse<(Score, i32, u32)>>,
}

/// A score with a total order.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Score(f32);

impl Eq for Score {}

impl PartialOrd for Score {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Score {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl Best {
    fn new(k: usize) -> Best {
        Best {
            k,
            heap: BinaryHeap::with_capacity(k + 1),
        }
    }

    fn offer(&mut self, score: f32, rid: i32, place: u32) {
        if self.k == 0 {
            return;
        }
        let item = Reverse((Score(score), rid, place));
        if self.heap.len() < self.k {
            self.heap.push(item);
        } else if self.heap.peek().is_some_and(|worst| item < *worst) {
            self.heap.pop();
            self.heap.push(item);
        }
    }

    fn places(self) -> Vec<u32> {
        self.heap.into_iter().map(|Reverse((_, _, p))| p).collect()
    }
}

/// The backend `builtin` of one index.
pub struct Builtin {
    settings: Settings,
    state: RwLock<State>,
}

/// A build of a graph that the holder runs in the background: the rows
/// that it reads, and how it lays them.
pub struct Job {
    held: Held,
    /// The rows of the matrix when the build started.
    rows: usize,
    /// The groups when the build started.
    groups: usize,
    /// The layout of the rows when the build started.
    layout: u64,
    /// The place and the group of each live group when the build started,
    /// when the build copies the live rows into a new matrix.
    copy: Option<Vec<(u32, Group)>>,
    threads: usize,
}

/// A graph that a job built, ready to swap in.
pub struct Built {
    graph: Graph,
    rows: usize,
    groups: usize,
    layout: u64,
    /// The new matrix, and the place of each group that it holds with its
    /// first row there, when the job copied the live rows.
    copied: Option<(Matrix, Vec<(u32, u32)>)>,
}

impl Job {
    /// The bytes that the job takes until its swap: its graph, and its new
    /// matrix when it copies the live rows.
    pub fn bytes(&self) -> usize {
        match &self.copy {
            Some(groups) => {
                let rows: usize = groups.iter().map(|(_, g)| g.count as usize).sum();
                graph::bytes_of(rows) + Matrix::bytes_of(rows, self.held.dim())
            }
            None => graph::bytes_of(self.rows),
        }
    }

    /// Tell if the job copies the live rows into a new matrix.
    pub fn copies(&self) -> bool {
        self.copy.is_some()
    }

    /// Build the graph. `None` when `cancel` turns true.
    pub fn run(self, cancel: &AtomicBool) -> Option<Built> {
        match self.copy {
            None => {
                let graph = Graph::build(self.held.rows().first(self.rows), self.threads, cancel)?;
                Some(Built {
                    graph,
                    rows: self.rows,
                    groups: self.groups,
                    layout: self.layout,
                    copied: None,
                })
            }
            Some(groups) => {
                let source = self.held.rows();
                let mut matrix = Matrix::new(self.held.dim());
                let mut firsts = Vec::with_capacity(groups.len());
                for (place, group) in &groups {
                    firsts.push((*place, matrix.len() as u32));
                    for row in group.first..group.first + group.count {
                        matrix.push(source.row(row));
                    }
                }
                let graph = Graph::build(matrix.rows(), self.threads, cancel)?;
                Some(Built {
                    graph,
                    rows: self.rows,
                    groups: self.groups,
                    layout: self.layout,
                    copied: Some((matrix, firsts)),
                })
            }
        }
    }
}

impl Builtin {
    /// An empty index.
    pub fn new(settings: Settings) -> Builtin {
        Builtin {
            settings,
            state: RwLock::new(State::default()),
        }
    }

    /// The index of `state`.
    pub(crate) fn of(settings: Settings, state: State) -> Builtin {
        Builtin {
            settings,
            state: RwLock::new(state),
        }
    }

    /// The settings.
    pub fn settings(&self) -> Settings {
        self.settings
    }

    fn read(&self) -> RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, State> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// A copy of what the index holds, for its file.
    pub(crate) fn image(&self) -> State {
        self.read().clone()
    }

    /// What the index holds, to replace it whole.
    pub(crate) fn write_state(&self) -> RwLockWriteGuard<'_, State> {
        self.write()
    }

    /// The rids that the index holds.
    pub fn rids(&self) -> Vec<i32> {
        self.read().by_rid.keys().copied().collect()
    }

    /// The bytes that the index takes.
    pub fn bytes(&self) -> usize {
        self.read().bytes()
    }

    /// The dimension of the vectors, 0 before the first vector.
    pub fn dim(&self) -> usize {
        self.read().matrix.dim()
    }

    /// The rows of the matrix, the rows of the graph, and the dead rows.
    pub fn rows(&self) -> (usize, usize, usize) {
        let state = self.read();
        (state.rows.len(), state.graphed(), state.dead)
    }

    /// Tell if the index has a graph.
    pub fn has_graph(&self) -> bool {
        self.read().graph.is_some()
    }

    /// The tid of the delta of the vectors of `rid`, when the index holds
    /// them.
    pub fn tid_of(&self, rid: i32) -> Option<u64> {
        let state = self.read();
        state
            .by_rid
            .get(&rid)
            .map(|place| state.groups[*place as usize].tid)
    }

    /// One rid that the index holds, with the tid of its delta.
    pub fn any(&self) -> Option<(i32, u64)> {
        let state = self.read();
        state
            .by_rid
            .values()
            .next()
            .map(|place| state.groups[*place as usize])
            .map(|g| (g.rid, g.tid))
    }

    /// The build of a graph that is due, or `None`: the tail passed
    /// `vector-graph-rows` rows and a tenth of the rows of the graph. A
    /// build copies the live rows when the dead rows pass a quarter of the
    /// matrix and `copy` allows it.
    pub fn plan(&self, copy: bool) -> Option<Job> {
        let state = self.read();
        let rows = state.rows.len();
        let graphed = state.graphed();
        let tail = rows - graphed.min(rows);
        if rows == 0 || rows < self.settings.graph_rows {
            return None;
        }
        if tail <= self.settings.graph_rows || tail <= graphed / 10 {
            return None;
        }
        let copying = copy && state.dead > 0 && state.dead * 4 > rows;
        let copy = copying.then(|| {
            (0u32..)
                .zip(state.groups.iter())
                .filter(|(_, g)| g.live)
                .map(|(place, g)| (place, *g))
                .collect()
        });
        Some(Job {
            held: Held::of(&state.matrix, rows),
            rows,
            groups: state.groups.len(),
            layout: state.layout,
            copy,
            threads: self.settings.threads,
        })
    }

    /// The build of a graph over every row now, whatever the tail.
    pub fn plan_now(&self) -> Option<Job> {
        let state = self.read();
        let rows = state.rows.len();
        if rows == 0 {
            return None;
        }
        Some(Job {
            held: Held::of(&state.matrix, rows),
            rows,
            groups: state.groups.len(),
            layout: state.layout,
            copy: None,
            threads: self.settings.threads,
        })
    }

    /// Build a graph over every row in this thread and swap it in.
    pub fn build_graph(&self) {
        if let Some(job) = self.plan_now()
            && let Some(built) = job.run(&AtomicBool::new(false))
        {
            self.swap(built);
        }
    }

    /// Lay the graph of `built` in, at one step. A build that copied the
    /// live rows lays the new matrix in too, with the groups that changed
    /// since the build started. Tell if it swapped in: a rebuild since the
    /// start of the build keeps the graph out.
    pub fn swap(&self, built: Built) -> bool {
        let mut state = self.write();
        if built.layout != state.layout || built.rows > state.rows.len() {
            return false;
        }
        match built.copied {
            None => {
                state.graph = Some(Arc::new(built.graph));
            }
            Some((mut matrix, firsts)) => {
                let old = std::mem::take(&mut *state);
                let mut fresh = State {
                    state: old.state,
                    layout: old.layout + 1,
                    ..State::default()
                };
                // The groups that were live at the start of the build, as
                // they are now: a group that died since stays dead.
                for (place, first) in firsts {
                    let group = old.groups[place as usize];
                    fresh.lay(&old, group, first);
                }
                for group in old.groups[built.groups..].iter().filter(|g| g.live) {
                    let first = matrix.len() as u32;
                    for row in group.first..group.first + group.count {
                        matrix.push(old.matrix.row(row as usize));
                    }
                    fresh.lay(&old, *group, first);
                }
                fresh.matrix = matrix;
                fresh.graph = Some(Arc::new(built.graph));
                *state = fresh;
            }
        }
        true
    }

    /// Search as `VectorIndex::search` does, and give the way that the
    /// search took.
    pub fn search_way(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
    ) -> Result<(Vec<Hit>, Way), IndexError> {
        let state = self.read();
        let dim = state.matrix.dim();
        if dim != 0 && vector.len() != dim {
            return Err(IndexError::Invalid(format!(
                "a query of {} components, not {dim}",
                vector.len()
            )));
        }
        let way = self.way_of(&state, prefilter);
        if want.k == 0 || state.by_rid.is_empty() || prefilter.is_empty() {
            return Ok((Vec::new(), way));
        }
        let mut best = Best::new(want.k);
        match way {
            Way::Filter => filtered(&state, vector, prefilter, &mut best),
            Way::Graph => walk(&state, vector, want.k, prefilter, &mut best),
            // `way_of` gives only the ways of `builtin`.
            _ => exact(&state, vector, prefilter, &mut best),
        }
        let mut hits: Vec<Hit> = best
            .places()
            .into_iter()
            .map(|place| state.hit(place, vector, want.passages))
            .collect();
        order(&mut hits);
        Ok((hits, way))
    }

    fn way_of(&self, state: &State, prefilter: Prefilter<'_>) -> Way {
        match (&state.graph, prefilter) {
            (None, Prefilter::All) => Way::Exact,
            (None, Prefilter::Rids(_)) => Way::Filter,
            (Some(_), Prefilter::All) => Way::Graph,
            (Some(_), Prefilter::Rids(keys)) => {
                let rids = state.by_rid.len().max(1);
                let scored = keys.len() as f64 * state.live_rows() as f64 / rids as f64;
                if scored < self.settings.graph_rows as f64 {
                    Way::Filter
                } else {
                    Way::Graph
                }
            }
        }
    }
}

/// The exact search over every live row in the prefilter.
fn exact(state: &State, query: &[f32], prefilter: Prefilter<'_>, best: &mut Best) {
    for (place, group) in state.groups.iter().enumerate() {
        if group.live && prefilter.allows(group.rid) {
            best.offer(state.group_score(group, query), group.rid, place as u32);
        }
    }
}

/// The exact search over the rows of the rids of the prefilter.
fn filtered(state: &State, query: &[f32], prefilter: Prefilter<'_>, best: &mut Best) {
    match prefilter {
        Prefilter::All => exact(state, query, prefilter, best),
        Prefilter::Rids(keys) => {
            for key in keys.iter() {
                let r = rid(key);
                if let Some(&place) = state.by_rid.get(&r) {
                    let group = &state.groups[place as usize];
                    best.offer(state.group_score(group, query), r, place);
                }
            }
        }
    }
}

/// The walk of the graph, the exact search of the tail, and the exact
/// search over the prefilter when the walk finds fewer than `k` rids.
fn walk(state: &State, query: &[f32], k: usize, prefilter: Prefilter<'_>, best: &mut Best) {
    let Some(graph) = &state.graph else {
        return filtered(state, query, prefilter, best);
    };
    let graphed = graph.len();
    let allow = |node: u32| {
        let group = &state.groups[state.rows[node as usize].group as usize];
        group.live && prefilter.allows(group.rid)
    };
    let tail: Vec<u32> = state
        .groups
        .iter()
        .enumerate()
        .filter(|(_, g)| g.first as usize >= graphed && g.live && prefilter.allows(g.rid))
        .map(|(place, _)| place as u32)
        .collect();
    let mut ef = CANDIDATES.max(2 * k).min(MAX_CANDIDATES);
    let mut found: HashSet<u32>;
    loop {
        let nodes = graph.search(state.matrix.rows(), query, ef, &allow);
        let full = nodes.len() >= ef;
        found = nodes
            .iter()
            .map(|(node, _)| state.rows[*node as usize].group)
            .collect();
        found.extend(tail.iter().copied());
        if found.len() >= k || !full || ef >= MAX_CANDIDATES {
            break;
        }
        ef = (ef * 2).min(MAX_CANDIDATES);
    }
    if found.len() < k {
        return filtered(state, query, prefilter, best);
    }
    for place in found {
        let group = &state.groups[place as usize];
        best.offer(state.group_score(group, query), group.rid, place);
    }
}

impl VectorIndex for Builtin {
    fn backend(&self) -> &'static str {
        "builtin"
    }

    fn state(&self) -> Option<(u64, u64)> {
        self.read().state
    }

    fn upsert(&self, texts: &[Text]) -> Result<(), IndexError> {
        let mut state = self.write();
        state.check(texts)?;
        for text in texts {
            state.push(text);
        }
        Ok(())
    }

    fn delete(&self, rids: &[i32]) -> Result<(), IndexError> {
        let mut state = self.write();
        for r in rids {
            state.kill(*r);
        }
        Ok(())
    }

    fn advance(&self, tid: u64, fingerprint: u64) -> Result<(), IndexError> {
        self.write().state = Some((tid, fingerprint));
        Ok(())
    }

    fn search(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        _hints: &Hints<'_>,
    ) -> Result<Vec<Hit>, IndexError> {
        self.search_way(vector, want, prefilter)
            .map(|(hits, _)| hits)
    }

    fn rebuild(
        &self,
        texts: &mut dyn Iterator<Item = Text>,
        tid: u64,
        fingerprint: u64,
    ) -> Result<(), IndexError> {
        let mut fresh = State::default();
        for text in texts {
            let one = std::slice::from_ref(&text);
            fresh.check(one)?;
            fresh.push(&text);
        }
        fresh.state = Some((tid, fingerprint));
        let mut state = self.write();
        fresh.layout = state.layout + 1;
        *state = fresh;
        Ok(())
    }

    fn len(&self) -> usize {
        self.read().by_rid.len()
    }
}

/// The keys of the rids of `rids`, as a prefilter takes them.
pub fn keys(rids: impl IntoIterator<Item = i32>) -> RoaringBitmap {
    rids.into_iter().map(crate::index::key).collect()
}
