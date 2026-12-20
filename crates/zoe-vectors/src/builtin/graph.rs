//! The HNSW graph of the backend `builtin` (ADR 0073, section 4).
//!
//! The graph has 16 links in the upper levels, 32 in level 0, and 100
//! candidates at the build. The level of a node comes from a hash of its
//! row, so a build with the same rows on one thread gives the same graph.
//! The build inserts the rows on several threads, with one lock for each
//! node. Then it freezes level 0 into one flat array, so a search reads no
//! lock. The graph never changes after its build.
//!
//! A search walks the graph through every node. It keeps only the nodes
//! that its filter allows: a refused node is a step of the walk, never a
//! hit.

use std::cell::RefCell;
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as Atomic};
use std::sync::{Mutex, PoisonError};

use super::matrix::Rows;
use super::simd::dot;

/// The fixed values of a graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Params {
    /// The most links of a node above level 0.
    pub m: usize,
    /// The most links of a node at level 0.
    pub m0: usize,
    /// The candidates of an insertion.
    pub ef_construction: usize,
    /// The seed of the levels.
    pub seed: u64,
}

/// The fixed values of ADR 0073.
pub const PARAMS: Params = Params {
    m: 16,
    m0: 32,
    ef_construction: 100,
    seed: 0x5eed,
};

/// The highest level of a node.
const TOP_LEVEL: u8 = 15;

/// A similarity and a node. The greater similarity is the better; at the
/// same similarity, the lower node.
#[derive(Clone, Copy, Debug)]
struct Scored {
    sim: f32,
    node: u32,
}

impl PartialEq for Scored {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Scored {}

impl PartialOrd for Scored {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Scored {
    fn cmp(&self, other: &Self) -> Ordering {
        self.sim
            .total_cmp(&other.sim)
            .then(other.node.cmp(&self.node))
    }
}

/// The marks of the visited nodes of one search, kept between the searches
/// of a thread.
struct Visited {
    marks: Vec<u32>,
    stamp: u32,
}

impl Visited {
    fn start(&mut self, n: usize) {
        if self.marks.len() < n {
            self.marks.resize(n, 0);
        }
        self.stamp = self.stamp.wrapping_add(1);
        if self.stamp == 0 {
            self.marks.iter_mut().for_each(|m| *m = 0);
            self.stamp = 1;
        }
    }

    /// Mark `node`. Tell if it was not marked.
    #[inline]
    fn visit(&mut self, node: u32) -> bool {
        let mark = &mut self.marks[node as usize];
        if *mark == self.stamp {
            false
        } else {
            *mark = self.stamp;
            true
        }
    }
}

thread_local! {
    static VISITED: RefCell<Visited> = const {
        RefCell::new(Visited { marks: Vec::new(), stamp: 0 })
    };
}

/// A frozen graph over the first rows of a matrix.
#[derive(Debug, PartialEq, Eq)]
pub struct Graph {
    params: Params,
    nodes: usize,
    /// The links of level 0: for each node, the count, then `m0` slots.
    level0: Vec<u32>,
    /// The level of each node.
    levels: Vec<u8>,
    /// The links above level 0 of each node whose level is 1 or more, by
    /// level from 1.
    upper: Vec<Vec<Vec<u32>>>,
    /// The place of each node in `upper`, or `u32::MAX`.
    upper_at: Vec<u32>,
    entry: u32,
    top: u8,
}

/// The graph during its build.
struct Building {
    links: Vec<Vec<Mutex<Vec<u32>>>>,
    levels: Vec<u8>,
    entry: Mutex<(u32, u8)>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The level of the node `node`: a hash of the node as a uniform value in
/// (0, 1], on the scale of `m`.
fn level_of(seed: u64, node: usize, m: usize) -> u8 {
    let mut x = seed ^ (node as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^= x >> 33;
    let u = ((x >> 11) as f64 + 1.0) / (1u64 << 53) as f64;
    let scale = 1.0 / (m as f64).ln();
    ((-u.ln() * scale).floor() as u64).min(u64::from(TOP_LEVEL)) as u8
}

/// The bytes of the graph of `rows` nodes, before its build: about 141
/// bytes for each row with the fixed values.
pub fn bytes_of(rows: usize) -> usize {
    rows * ((PARAMS.m0 + 1) * 4 + 1 + 4 + 4)
}

impl Graph {
    /// Build a graph over every row of `rows` on `threads` threads. Return
    /// `None` when `cancel` turns true during the build.
    pub fn build(rows: Rows<'_>, threads: usize, cancel: &AtomicBool) -> Option<Graph> {
        let params = PARAMS;
        let n = rows.len();
        let levels: Vec<u8> = (0..n).map(|i| level_of(params.seed, i, params.m)).collect();
        let links: Vec<Vec<Mutex<Vec<u32>>>> = levels
            .iter()
            .map(|&level| {
                (0..=usize::from(level))
                    .map(|at| {
                        let room = if at == 0 { params.m0 } else { params.m };
                        Mutex::new(Vec::with_capacity(room))
                    })
                    .collect()
            })
            .collect();
        let building = Building {
            links,
            levels,
            entry: Mutex::new((0, 0)),
        };
        if n > 0 {
            *lock(&building.entry) = (0, building.levels[0]);
            let next = AtomicUsize::new(1);
            std::thread::scope(|scope| {
                for _ in 0..threads.max(1) {
                    scope.spawn(|| {
                        loop {
                            if cancel.load(Atomic::Relaxed) {
                                break;
                            }
                            let i = next.fetch_add(1, Atomic::Relaxed);
                            if i >= n {
                                break;
                            }
                            insert(&building, rows, params, i as u32);
                        }
                    });
                }
            });
        }
        if cancel.load(Atomic::Relaxed) {
            return None;
        }
        Some(Graph::freeze(building, params, n))
    }

    fn freeze(building: Building, params: Params, n: usize) -> Graph {
        let (entry, top) = *lock(&building.entry);
        let mut level0 = vec![0u32; n * (params.m0 + 1)];
        let mut upper = Vec::new();
        let mut upper_at = vec![u32::MAX; n];
        for (i, node) in building.links.into_iter().enumerate() {
            let mut levels = node.into_iter();
            let zero = levels
                .next()
                .map(|m| m.into_inner().unwrap_or_else(PoisonError::into_inner))
                .unwrap_or_default();
            let at = i * (params.m0 + 1);
            level0[at] = zero.len() as u32;
            level0[at + 1..at + 1 + zero.len()].copy_from_slice(&zero);
            let rest: Vec<Vec<u32>> = levels
                .map(|m| m.into_inner().unwrap_or_else(PoisonError::into_inner))
                .collect();
            if !rest.is_empty() {
                upper_at[i] = upper.len() as u32;
                upper.push(rest);
            }
        }
        Graph {
            params,
            nodes: n,
            level0,
            levels: building.levels,
            upper,
            upper_at,
            entry,
            top,
        }
    }

    /// The number of the nodes: the first rows of the matrix that the
    /// graph covers.
    pub fn len(&self) -> usize {
        self.nodes
    }

    /// Tell if the graph has no node.
    pub fn is_empty(&self) -> bool {
        self.nodes == 0
    }

    /// The bytes of the links.
    pub fn bytes(&self) -> usize {
        self.level0.len() * 4
            + self.levels.len()
            + self.upper_at.len() * 4
            + self
                .upper
                .iter()
                .flatten()
                .map(|links| links.len() * 4 + 24)
                .sum::<usize>()
    }

    #[inline]
    fn neighbours(&self, node: u32, level: u8) -> &[u32] {
        if level == 0 {
            let at = node as usize * (self.params.m0 + 1);
            let count = self.level0[at] as usize;
            &self.level0[at + 1..at + 1 + count]
        } else {
            let place = self.upper_at[node as usize] as usize;
            &self.upper[place][usize::from(level) - 1]
        }
    }

    /// The best nodes for `query` at level 0, at most `ef`, best first,
    /// among the nodes that `allow` keeps. The walk goes through every
    /// node: the nodes that `allow` refuses only lead it.
    pub fn search(
        &self,
        rows: Rows<'_>,
        query: &[f32],
        ef: usize,
        allow: &dyn Fn(u32) -> bool,
    ) -> Vec<(u32, f32)> {
        if self.nodes == 0 || ef == 0 {
            return Vec::new();
        }
        let mut current = Scored {
            sim: dot(query, rows.row(self.entry)),
            node: self.entry,
        };
        for level in (1..=self.top).rev() {
            loop {
                let mut moved = false;
                for &next in self.neighbours(current.node, level) {
                    let sim = dot(query, rows.row(next));
                    if sim > current.sim {
                        current = Scored { sim, node: next };
                        moved = true;
                    }
                }
                if !moved {
                    break;
                }
            }
        }
        VISITED.with(|visited| {
            let mut visited = visited.borrow_mut();
            visited.start(self.nodes);
            let mut candidates = BinaryHeap::new();
            let mut results: BinaryHeap<Reverse<Scored>> = BinaryHeap::new();
            visited.visit(current.node);
            candidates.push(current);
            if allow(current.node) {
                results.push(Reverse(current));
            }
            // The walk stops when the best candidate is worse than the
            // worst of `ef` allowed nodes. So a narrow filter walks further
            // through the refused nodes.
            while let Some(candidate) = candidates.pop() {
                if results.len() >= ef
                    && let Some(Reverse(worst)) = results.peek()
                    && candidate.sim < worst.sim
                {
                    break;
                }
                for &next in self.neighbours(candidate.node, 0) {
                    if !visited.visit(next) {
                        continue;
                    }
                    let sim = dot(query, rows.row(next));
                    let scored = Scored { sim, node: next };
                    let full = results.len() >= ef;
                    if !full || results.peek().is_some_and(|Reverse(w)| sim > w.sim) {
                        candidates.push(scored);
                        if allow(next) {
                            results.push(Reverse(scored));
                            if results.len() > ef {
                                results.pop();
                            }
                        }
                    }
                }
            }
            let mut out: Vec<(u32, f32)> = results
                .into_iter()
                .map(|Reverse(s)| (s.node, s.sim))
                .collect();
            out.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            out
        })
    }

    /// The bytes of the graph in the file of an index.
    pub fn encode(&self, out: &mut Vec<u8>) {
        let put32 = |out: &mut Vec<u8>, v: u32| out.extend_from_slice(&v.to_le_bytes());
        put32(out, self.nodes as u32);
        put32(out, self.entry);
        out.push(self.top);
        out.extend_from_slice(&self.levels);
        for v in &self.level0 {
            put32(out, *v);
        }
        for (node, &level) in self.levels.iter().enumerate() {
            if level == 0 {
                continue;
            }
            let place = self.upper_at[node] as usize;
            for links in &self.upper[place] {
                put32(out, links.len() as u32);
                for v in links {
                    put32(out, *v);
                }
            }
        }
    }

    /// The graph of the bytes `bytes`, which `encode` wrote, over `rows`
    /// rows. `None` when they do not decode to a graph of the fixed values
    /// over `rows` rows.
    pub fn decode(bytes: &[u8], rows: usize) -> Option<Graph> {
        let params = PARAMS;
        let mut reader = Reader { bytes, at: 0 };
        let nodes = reader.u32()? as usize;
        if nodes != rows {
            return None;
        }
        let entry = reader.u32()?;
        let top = reader.u8()?;
        let levels = reader.take(nodes)?.to_vec();
        if nodes > 0 && (entry as usize >= nodes || levels[entry as usize] != top) {
            return None;
        }
        let mut level0 = Vec::with_capacity(nodes * (params.m0 + 1));
        for _ in 0..nodes * (params.m0 + 1) {
            level0.push(reader.u32()?);
        }
        for node in 0..nodes {
            let at = node * (params.m0 + 1);
            let count = level0[at] as usize;
            if count > params.m0
                || level0[at + 1..at + 1 + count]
                    .iter()
                    .any(|v| *v as usize >= nodes)
            {
                return None;
            }
        }
        let mut upper = Vec::new();
        let mut upper_at = vec![u32::MAX; nodes];
        for (node, &level) in levels.iter().enumerate() {
            if level > top || level > TOP_LEVEL {
                return None;
            }
            if level == 0 {
                continue;
            }
            let mut all = Vec::with_capacity(usize::from(level));
            // A link of a level goes to a node of that level or above.
            for at in 1..=level {
                let count = reader.u32()? as usize;
                if count > params.m {
                    return None;
                }
                let mut links = Vec::with_capacity(count);
                for _ in 0..count {
                    let v = reader.u32()?;
                    if v as usize >= nodes || levels[v as usize] < at {
                        return None;
                    }
                    links.push(v);
                }
                all.push(links);
            }
            upper_at[node] = upper.len() as u32;
            upper.push(all);
        }
        if reader.at != bytes.len() {
            return None;
        }
        Some(Graph {
            params,
            nodes,
            level0,
            levels,
            upper,
            upper_at,
            entry,
            top,
        })
    }
}

/// A reader of the bytes of a graph.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let part = self.bytes.get(self.at..self.at.checked_add(len)?)?;
        self.at += len;
        Some(part)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }
}

/// The best nodes for `query` at `level` from `entry`, at most `ef`, while
/// the graph builds.
fn search_building(
    building: &Building,
    rows: Rows<'_>,
    query: &[f32],
    entry: Scored,
    ef: usize,
    level: u8,
) -> Vec<Scored> {
    VISITED.with(|visited| {
        let mut visited = visited.borrow_mut();
        visited.start(building.levels.len());
        let mut candidates = BinaryHeap::new();
        let mut results: BinaryHeap<Reverse<Scored>> = BinaryHeap::new();
        visited.visit(entry.node);
        candidates.push(entry);
        results.push(Reverse(entry));
        let mut links = Vec::new();
        while let Some(candidate) = candidates.pop() {
            if results.len() >= ef
                && let Some(Reverse(worst)) = results.peek()
                && candidate.sim < worst.sim
            {
                break;
            }
            links.clear();
            links.extend_from_slice(&lock(
                &building.links[candidate.node as usize][usize::from(level)],
            ));
            for &next in &links {
                if !visited.visit(next) {
                    continue;
                }
                let sim = dot(query, rows.row(next));
                let scored = Scored { sim, node: next };
                if results.len() < ef || results.peek().is_some_and(|Reverse(w)| sim > w.sim) {
                    candidates.push(scored);
                    results.push(Reverse(scored));
                    if results.len() > ef {
                        results.pop();
                    }
                }
            }
        }
        let mut out: Vec<Scored> = results.into_iter().map(|Reverse(s)| s).collect();
        out.sort_by(|a, b| b.cmp(a));
        out
    })
}

/// The heuristic of the HNSW paper: keep a candidate when it is nearer to
/// the node than to each kept candidate. `candidates` are best first.
fn select(rows: Rows<'_>, candidates: &[Scored], m: usize) -> Vec<u32> {
    let mut kept: Vec<Scored> = Vec::with_capacity(m);
    for candidate in candidates {
        if kept.len() >= m {
            break;
        }
        let row = rows.row(candidate.node);
        if kept
            .iter()
            .all(|k| dot(row, rows.row(k.node)) < candidate.sim)
        {
            kept.push(*candidate);
        }
    }
    kept.into_iter().map(|s| s.node).collect()
}

fn insert(building: &Building, rows: Rows<'_>, params: Params, node: u32) {
    let query = rows.row(node);
    let level = building.levels[node as usize];
    let (entry, top) = *lock(&building.entry);
    let mut current = Scored {
        sim: dot(query, rows.row(entry)),
        node: entry,
    };
    for at in (usize::from(level) + 1..=usize::from(top)).rev() {
        loop {
            let mut moved = false;
            let links = lock(&building.links[current.node as usize][at]).clone();
            for next in links {
                let sim = dot(query, rows.row(next));
                if sim > current.sim {
                    current = Scored { sim, node: next };
                    moved = true;
                }
            }
            if !moved {
                break;
            }
        }
    }
    for at in (0..=level.min(top)).rev() {
        let found = search_building(building, rows, query, current, params.ef_construction, at);
        let most = if at == 0 { params.m0 } else { params.m };
        let chosen = select(rows, &found, params.m);
        *lock(&building.links[node as usize][usize::from(at)]) = chosen.clone();
        for next in chosen {
            let mut links = lock(&building.links[next as usize][usize::from(at)]);
            if links.contains(&node) {
                continue;
            }
            if links.len() < most {
                links.push(node);
            } else {
                let base = rows.row(next);
                let mut all: Vec<Scored> = links
                    .iter()
                    .chain(std::iter::once(&node))
                    .map(|&x| Scored {
                        sim: dot(base, rows.row(x)),
                        node: x,
                    })
                    .collect();
                all.sort_by(|a, b| b.cmp(a));
                *links = select(rows, &all, most);
            }
        }
        if let Some(best) = found.first() {
            current = *best;
        }
    }
    if level > top {
        let mut entry = lock(&building.entry);
        if level > entry.1 {
            *entry = (node, level);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtin::matrix::{Held, Matrix};

    #[test]
    fn a_graph_decodes_to_the_graph_that_it_encodes() {
        let (rows, dim) = (3_000, 8);
        let mut seed = 7u64;
        let mut matrix = Matrix::new(dim);
        for _ in 0..rows {
            let row: Vec<f32> = (0..dim)
                .map(|_| {
                    seed = seed
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    (seed >> 40) as f32 / (1u64 << 24) as f32 - 0.5
                })
                .collect();
            matrix.push(&row);
        }
        let held = Held::of(&matrix, rows);
        let graph = Graph::build(held.rows(), 2, &AtomicBool::new(false)).unwrap();
        assert!(graph.top >= 2, "the graph has links above level 1");
        let mut bytes = Vec::new();
        graph.encode(&mut bytes);
        let decoded = Graph::decode(&bytes, rows).expect("the graph decodes");
        let mut again = Vec::new();
        decoded.encode(&mut again);
        assert_eq!(again, bytes);
        assert!(Graph::decode(&bytes, rows + 1).is_none());
        assert!(Graph::decode(&bytes[..bytes.len() - 1], rows).is_none());
    }
}
