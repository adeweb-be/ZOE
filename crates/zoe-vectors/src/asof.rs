//! A search as of a tid, over an index that lags or leads.
//!
//! The index holds the live vectors at its tid I. A query at the exclusive
//! tid T reads the version of the last commit before T, V = T - 1. The rids
//! whose text changed between I and V, in either order, are the replaced
//! rids: the search of the index leaves them out of its prefilter, and the
//! vector overlay scores their live vectors at T, read from the store, as
//! the text overlay of ADR 0060, section 13, scores their texts. So each
//! hit is a passage of a text that is live at T, also with the index
//! behind or ahead. A replaced rid whose live text has no vector yet is a
//! pending text: it gives no hit, and the answer counts it.
//!
//! The step of an index applies the rids that changed up to a tid, then
//! takes that tid.

use roaring::RoaringBitmap;

use crate::index::{Hit, IndexError, PassageHit, Prefilter, Text, VectorIndex, Want, key, order};
use crate::simd::dot;

/// The live text of a rid at a tid, as the store gives it.
#[derive(Clone, Debug, PartialEq)]
pub enum Live {
    /// No live text: never indexed, unindexed, or cleared.
    None,
    /// A live text with no vector of the model yet: a pending text.
    Pending {
        /// The tid of its delta.
        tid: u64,
    },
    /// A live text and the vectors of its passages.
    Vectors {
        /// The tid of its delta.
        tid: u64,
        /// The vector of each passage, by number.
        vectors: Vec<Vec<f32>>,
    },
}

/// What the store gives a search as of a tid: the reads of ADR 0071,
/// section 5, and the scan of `text_txn`.
pub trait Source {
    /// The rids whose text changed in a commit after `after` and at or
    /// before `upto`, each once.
    fn changed(&self, after: u64, upto: u64) -> Vec<i32>;

    /// The live text of `rid` before the exclusive tid `before`.
    fn live(&self, rid: i32, before: u64) -> Live;
}

/// The most replaced rids that a query scores. Past it, the vector clause
/// fails with `lag`.
pub const MAX_REPLACED: usize = 10_000;

/// What a search as of a tid gives.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Answer {
    /// The hits, best first.
    pub hits: Vec<Hit>,
    /// The replaced rids in the prefilter whose live text has no vector.
    pub pending: u64,
    /// The replaced rids in the prefilter.
    pub replaced: u64,
}

/// Why a search as of a tid gives no answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AsOfError {
    /// The index holds no tid yet: it builds.
    NotReady,
    /// More replaced rids than `MAX_REPLACED`.
    Lag(usize),
    /// The index failed.
    Index(IndexError),
}

/// Search `index` for `vector` as of the exclusive tid `before`, inside
/// `prefilter`.
pub fn search(
    index: &dyn VectorIndex,
    source: &dyn Source,
    vector: &[f32],
    want: Want,
    prefilter: Prefilter<'_>,
    before: u64,
) -> Result<Answer, AsOfError> {
    let at = index.tid().ok_or(AsOfError::NotReady)?;
    let version = before.saturating_sub(1);
    let replaced = if at == version {
        Vec::new()
    } else {
        source.changed(at.min(version), at.max(version))
    };
    if replaced.len() > MAX_REPLACED {
        return Err(AsOfError::Lag(replaced.len()));
    }
    let gone: RoaringBitmap = replaced.iter().map(|r| key(*r)).collect();
    let narrowed;
    let inner = if gone.is_empty() {
        prefilter
    } else {
        narrowed = match prefilter {
            Prefilter::All => None,
            Prefilter::Rids(rids) => Some(rids - &gone),
        };
        match &narrowed {
            Some(rids) => Prefilter::Rids(rids),
            None => Prefilter::All,
        }
    };
    let mut hits = if matches!(inner, Prefilter::All) && !gone.is_empty() {
        // The index cannot take a complement: ask for more, then drop the
        // replaced rids.
        let more = Want {
            k: want.k + gone.len() as usize,
            passages: want.passages,
        };
        let mut hits = index
            .search(vector, more, Prefilter::All)
            .map_err(AsOfError::Index)?;
        hits.retain(|h| !gone.contains(key(h.rid)));
        hits
    } else {
        index
            .search(vector, want, inner)
            .map_err(AsOfError::Index)?
    };
    let mut answer = Answer::default();
    for rid in replaced {
        if !prefilter.allows(rid) {
            continue;
        }
        answer.replaced += 1;
        match source.live(rid, before) {
            Live::None => {}
            Live::Pending { .. } => answer.pending += 1,
            Live::Vectors { tid, vectors } => {
                if let Some(hit) = score(rid, tid, &vectors, vector, want.passages) {
                    hits.push(hit);
                }
            }
        }
    }
    order(&mut hits);
    hits.truncate(want.k);
    answer.hits = hits;
    Ok(answer)
}

/// The hit of one text: each passage scored exactly.
pub fn score(rid: i32, tid: u64, vectors: &[Vec<f32>], query: &[f32], keep: usize) -> Option<Hit> {
    let mut ps: Vec<PassageHit> = vectors
        .iter()
        .enumerate()
        .map(|(n, v)| PassageHit {
            n: n as u32,
            score: dot(query, v),
        })
        .collect();
    ps.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.n.cmp(&b.n)));
    let score = ps.first()?.score;
    ps.truncate(keep.max(1));
    Some(Hit {
        rid,
        tid,
        score,
        passages: ps,
    })
}

/// Apply to `index` the rids that changed after its tid and at or before
/// `upto`, as the store gives them at `upto`, then take the tid `upto`.
/// Return the rids that are pending at `upto`.
pub fn step(
    index: &dyn VectorIndex,
    source: &dyn Source,
    from: u64,
    upto: u64,
) -> Result<Vec<i32>, IndexError> {
    let mut texts = Vec::new();
    let mut gone = Vec::new();
    let mut pending = Vec::new();
    for rid in source.changed(from, upto) {
        match source.live(rid, upto + 1) {
            Live::Vectors { tid, vectors } => texts.push(Text { rid, tid, vectors }),
            Live::Pending { .. } => {
                pending.push(rid);
                gone.push(rid);
            }
            Live::None => gone.push(rid),
        }
    }
    index.delete(&gone)?;
    index.upsert(&texts)?;
    index.advance(upto)?;
    Ok(pending)
}

/// A delta of a rid in `Memory`: its vectors, `None` for an unindex,
/// `Some(None)` for a pending text.
pub type Delta = Option<Option<Vec<Vec<f32>>>>;

/// A store of texts and vectors in memory, for the tests and the measures:
/// the history of each rid, by tid.
#[derive(Clone, Debug, Default)]
pub struct Memory {
    /// For each rid, its deltas in tid order, with their tids.
    pub history: std::collections::BTreeMap<i32, Vec<(u64, Delta)>>,
}

impl Memory {
    /// Record a delta of `rid` at `tid`.
    pub fn put(&mut self, rid: i32, tid: u64, value: Delta) {
        self.history.entry(rid).or_default().push((tid, value));
    }

    /// The live vectors of every rid at the inclusive tid `at`.
    pub fn live_at(&self, at: u64) -> Vec<Text> {
        self.history
            .keys()
            .filter_map(|rid| match self.live(*rid, at + 1) {
                Live::Vectors { tid, vectors } => Some(Text {
                    rid: *rid,
                    tid,
                    vectors,
                }),
                _ => None,
            })
            .collect()
    }
}

impl Source for Memory {
    fn changed(&self, after: u64, upto: u64) -> Vec<i32> {
        self.history
            .iter()
            .filter(|(_, h)| h.iter().any(|(t, _)| *t > after && *t <= upto))
            .map(|(r, _)| *r)
            .collect()
    }

    fn live(&self, rid: i32, before: u64) -> Live {
        let Some(h) = self.history.get(&rid) else {
            return Live::None;
        };
        match h.iter().rev().find(|(t, _)| *t < before) {
            None | Some((_, None)) => Live::None,
            Some((tid, Some(None))) => Live::Pending { tid: *tid },
            Some((tid, Some(Some(v)))) => Live::Vectors {
                tid: *tid,
                vectors: v.clone(),
            },
        }
    }
}
