//! An HNSW graph over the rows of a matrix of unit vectors.
//!
//! The build inserts the rows on several threads. Each node keeps its
//! links behind a mutex during the build. `freeze` then lays the links of
//! level 0 into one array, so a search reads no lock. The graph never
//! changes after the build: the builtin backend searches the rows after
//! the graph exactly, and rebuilds the graph when they are many.
//!
//! A filtered search walks the graph through every node and keeps only the
//! nodes that the filter allows in its result.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use crate::simd::dot;

/// The settings of a graph.
#[derive(Clone, Copy, Debug)]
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

impl Default for Params {
    fn default() -> Self {
        Self {
            m: 16,
            m0: 32,
            ef_construction: 100,
            seed: 0x5eed,
        }
    }
}

/// A similarity and a node. The greater similarity is the better.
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

/// The reverse order, for a heap whose top is the worst.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Worst(std::cmp::Reverse<Scored>);

/// The marks of the visited nodes of one search, reused between the
/// searches of a thread.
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
        let m = &mut self.marks[node as usize];
        if *m == self.stamp {
            false
        } else {
            *m = self.stamp;
            true
        }
    }
}

thread_local! {
    static VISITED: RefCell<Visited> = const { RefCell::new(Visited { marks: Vec::new(), stamp: 0 }) };
}

/// The matrix that a graph indexes: `rows` rows of `dim` values.
#[derive(Clone, Copy)]
pub struct Rows<'a> {
    /// The values, row after row.
    pub data: &'a [f32],
    /// The dimension.
    pub dim: usize,
}

impl Rows<'_> {
    #[inline]
    fn row(&self, i: u32) -> &[f32] {
        let s = i as usize * self.dim;
        &self.data[s..s + self.dim]
    }

    /// The number of the rows.
    pub fn len(&self) -> usize {
        self.data.len() / self.dim.max(1)
    }

    /// Tell if the matrix has no row.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A frozen graph.
pub struct Graph {
    params: Params,
    nodes: usize,
    /// The links of level 0: for each node, the count, then `m0` slots.
    level0: Vec<u32>,
    /// The level of each node.
    levels: Vec<u8>,
    /// The links above level 0 of each node with a level of 1 or more, by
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
    entry: Mutex<(u32, u8, bool)>,
}

fn level_of(seed: u64, node: usize, m: usize) -> u8 {
    // A hash of the node, as a uniform value in (0, 1].
    let mut x = seed ^ (node as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^= x >> 33;
    let u = ((x >> 11) as f64 + 1.0) / (1u64 << 53) as f64;
    let ml = 1.0 / (m as f64).ln();
    ((-u.ln() * ml).floor() as u64).min(15) as u8
}

impl Graph {
    /// Build a graph over every row of `rows` on `threads` threads.
    pub fn build(rows: Rows<'_>, params: Params, threads: usize) -> Graph {
        let n = rows.len();
        let levels: Vec<u8> = (0..n).map(|i| level_of(params.seed, i, params.m)).collect();
        let links: Vec<Vec<Mutex<Vec<u32>>>> = levels
            .iter()
            .map(|&l| {
                (0..=l as usize)
                    .map(|lv| {
                        Mutex::new(Vec::with_capacity(if lv == 0 {
                            params.m0
                        } else {
                            params.m
                        }))
                    })
                    .collect()
            })
            .collect();
        let b = Building {
            links,
            levels,
            entry: Mutex::new((0, 0, false)),
        };
        if n > 0 {
            *b.entry.lock().unwrap() = (0, b.levels[0], true);
            let next = AtomicUsize::new(1);
            std::thread::scope(|s| {
                for _ in 0..threads.max(1) {
                    s.spawn(|| {
                        loop {
                            let i = next.fetch_add(1, AtomicOrdering::Relaxed);
                            if i >= n {
                                break;
                            }
                            insert(&b, rows, params, i as u32);
                        }
                    });
                }
            });
        }
        Graph::freeze(b, params, n)
    }

    fn freeze(b: Building, params: Params, n: usize) -> Graph {
        let (entry, top, _) = *b.entry.lock().unwrap();
        let mut level0 = vec![0u32; n * (params.m0 + 1)];
        let mut upper = Vec::new();
        let mut upper_at = vec![u32::MAX; n];
        for (i, node) in b.links.into_iter().enumerate() {
            let mut it = node.into_iter();
            let l0 = it
                .next()
                .map(|m| m.into_inner().unwrap())
                .unwrap_or_default();
            let at = i * (params.m0 + 1);
            level0[at] = l0.len() as u32;
            level0[at + 1..at + 1 + l0.len()].copy_from_slice(&l0);
            let rest: Vec<Vec<u32>> = it.map(|m| m.into_inner().unwrap()).collect();
            if !rest.is_empty() {
                upper_at[i] = upper.len() as u32;
                upper.push(rest);
            }
        }
        Graph {
            params,
            nodes: n,
            level0,
            levels: b.levels,
            upper,
            upper_at,
            entry,
            top,
        }
    }

    /// The number of the nodes.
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
                .map(|l| l.len() * 4 + 24)
                .sum::<usize>()
    }

    #[inline]
    fn neighbours(&self, node: u32, level: u8) -> &[u32] {
        if level == 0 {
            let at = node as usize * (self.params.m0 + 1);
            let count = self.level0[at] as usize;
            &self.level0[at + 1..at + 1 + count]
        } else {
            let u = self.upper_at[node as usize] as usize;
            &self.upper[u][level as usize - 1]
        }
    }

    /// The best nodes for `query` at level 0, at most `ef`, best first,
    /// among the nodes that `allow` keeps. The walk goes through every
    /// node; the nodes that `allow` refuses only lead it. `visits` counts
    /// the computed similarities.
    pub fn search(
        &self,
        rows: Rows<'_>,
        query: &[f32],
        ef: usize,
        allow: &dyn Fn(u32) -> bool,
        visits: &mut usize,
    ) -> Vec<(u32, f32)> {
        if self.nodes == 0 {
            return Vec::new();
        }
        let mut cur = Scored {
            sim: dot(query, rows.row(self.entry)),
            node: self.entry,
        };
        *visits += 1;
        for level in (1..=self.top).rev() {
            loop {
                let mut moved = false;
                for &nb in self.neighbours(cur.node, level) {
                    let sim = dot(query, rows.row(nb));
                    *visits += 1;
                    if sim > cur.sim {
                        cur = Scored { sim, node: nb };
                        moved = true;
                    }
                }
                if !moved {
                    break;
                }
            }
        }
        VISITED.with(|v| {
            let mut v = v.borrow_mut();
            v.start(self.nodes);
            let mut candidates = BinaryHeap::new();
            let mut results: BinaryHeap<Worst> = BinaryHeap::new();
            v.visit(cur.node);
            candidates.push(cur);
            if allow(cur.node) {
                results.push(Worst(std::cmp::Reverse(cur)));
            }
            while let Some(c) = candidates.pop() {
                if results.len() >= ef {
                    let worst = results.peek().unwrap().0.0;
                    if c.sim < worst.sim {
                        break;
                    }
                }
                for &nb in self.neighbours(c.node, 0) {
                    if !v.visit(nb) {
                        continue;
                    }
                    let sim = dot(query, rows.row(nb));
                    *visits += 1;
                    let s = Scored { sim, node: nb };
                    let full = results.len() >= ef;
                    if !full || sim > results.peek().unwrap().0.0.sim {
                        candidates.push(s);
                        if allow(nb) {
                            results.push(Worst(std::cmp::Reverse(s)));
                            if results.len() > ef {
                                results.pop();
                            }
                        }
                    }
                }
            }
            let mut out: Vec<(u32, f32)> = results
                .into_iter()
                .map(|w| (w.0.0.node, w.0.0.sim))
                .collect();
            out.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            out
        })
    }
}

/// The best nodes for `query` at `level` from `entry`, at most `ef`, while
/// the graph builds.
fn search_building(
    b: &Building,
    rows: Rows<'_>,
    query: &[f32],
    entry: Scored,
    ef: usize,
    level: u8,
) -> Vec<Scored> {
    VISITED.with(|v| {
        let mut v = v.borrow_mut();
        v.start(b.levels.len());
        let mut candidates = BinaryHeap::new();
        let mut results: BinaryHeap<Worst> = BinaryHeap::new();
        v.visit(entry.node);
        candidates.push(entry);
        results.push(Worst(std::cmp::Reverse(entry)));
        let mut buf = Vec::new();
        while let Some(c) = candidates.pop() {
            let worst = results.peek().unwrap().0.0;
            if c.sim < worst.sim && results.len() >= ef {
                break;
            }
            buf.clear();
            buf.extend_from_slice(&b.links[c.node as usize][level as usize].lock().unwrap());
            for &nb in &buf {
                if !v.visit(nb) {
                    continue;
                }
                let sim = dot(query, rows.row(nb));
                let s = Scored { sim, node: nb };
                if results.len() < ef || sim > results.peek().unwrap().0.0.sim {
                    candidates.push(s);
                    results.push(Worst(std::cmp::Reverse(s)));
                    if results.len() > ef {
                        results.pop();
                    }
                }
            }
        }
        let mut out: Vec<Scored> = results.into_iter().map(|w| w.0.0).collect();
        out.sort_by(|a, b| b.cmp(a));
        out
    })
}

/// The heuristic of the HNSW paper: keep a candidate when it is nearer to
/// the node than to each kept candidate. `candidates` are best first.
fn select(rows: Rows<'_>, candidates: &[Scored], m: usize) -> Vec<u32> {
    let mut kept: Vec<Scored> = Vec::with_capacity(m);
    for c in candidates {
        if kept.len() >= m {
            break;
        }
        let row = rows.row(c.node);
        if kept.iter().all(|k| dot(row, rows.row(k.node)) < c.sim) {
            kept.push(*c);
        }
    }
    kept.into_iter().map(|s| s.node).collect()
}

fn insert(b: &Building, rows: Rows<'_>, params: Params, node: u32) {
    let query = rows.row(node);
    let level = b.levels[node as usize];
    let (entry, top, _) = *b.entry.lock().unwrap();
    let mut cur = Scored {
        sim: dot(query, rows.row(entry)),
        node: entry,
    };
    for lv in (level as usize + 1..=top as usize).rev() {
        loop {
            let mut moved = false;
            let links = b.links[cur.node as usize][lv].lock().unwrap().clone();
            for nb in links {
                let sim = dot(query, rows.row(nb));
                if sim > cur.sim {
                    cur = Scored { sim, node: nb };
                    moved = true;
                }
            }
            if !moved {
                break;
            }
        }
    }
    for lv in (0..=level.min(top)).rev() {
        let found = search_building(b, rows, query, cur, params.ef_construction, lv);
        let max = if lv == 0 { params.m0 } else { params.m };
        let chosen = select(rows, &found, params.m);
        *b.links[node as usize][lv as usize].lock().unwrap() = chosen.clone();
        for nb in chosen {
            let mut links = b.links[nb as usize][lv as usize].lock().unwrap();
            if links.contains(&node) {
                continue;
            }
            if links.len() < max {
                links.push(node);
            } else {
                let base = rows.row(nb);
                let mut all: Vec<Scored> = links
                    .iter()
                    .chain(std::iter::once(&node))
                    .map(|&x| Scored {
                        sim: dot(base, rows.row(x)),
                        node: x,
                    })
                    .collect();
                all.sort_by(|a, b| b.cmp(a));
                *links = select(rows, &all, max);
            }
        }
        if let Some(best) = found.first() {
            cur = *best;
        }
    }
    if level > top {
        let mut e = b.entry.lock().unwrap();
        if level > e.1 {
            *e = (node, level, true);
        }
    }
}
