//! The trait `VectorIndex`, and what a search takes and gives.
//!
//! An index holds, for each rid, the vectors of the passages of its live
//! text at the tid of the index, of one model. A search gives the best
//! rids inside a prefilter, each with its best passages. The index knows
//! nothing of the security of a row: the caller gives the rows that the
//! other clauses of the plan allow, at the tid of the query, as the
//! prefilter. A rid outside the prefilter never comes back.

use std::fmt;

use roaring::RoaringBitmap;

/// The key of a rid in a bitmap: the rid with its sign bit flipped, so the
/// keys keep the order of the rids.
pub fn key(rid: i32) -> u32 {
    (rid as u32) ^ 0x8000_0000
}

/// The rid of the key `key`.
pub fn rid(key: u32) -> i32 {
    (key ^ 0x8000_0000) as i32
}

/// The rows that a search may give: every rid of the index, or the rids
/// of a bitmap of keys (`key`).
#[derive(Clone, Copy, Debug)]
pub enum Prefilter<'a> {
    /// Every rid.
    All,
    /// The rids whose key the bitmap holds.
    Rids(&'a RoaringBitmap),
}

impl Prefilter<'_> {
    /// Tell if `rid` passes.
    #[inline]
    pub fn allows(&self, rid: i32) -> bool {
        match self {
            Prefilter::All => true,
            Prefilter::Rids(rids) => rids.contains(key(rid)),
        }
    }

    /// The number of the rids, `None` for every rid.
    pub fn len(&self) -> Option<u64> {
        match self {
            Prefilter::All => None,
            Prefilter::Rids(rids) => Some(rids.len()),
        }
    }

    /// Tell if no rid passes.
    pub fn is_empty(&self) -> bool {
        matches!(self, Prefilter::Rids(rids) if rids.is_empty())
    }
}

/// One passage of a rid that a search found.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PassageHit {
    /// The number of the passage in its text delta.
    pub n: u32,
    /// The cosine of the passage and the query.
    pub score: f32,
}

/// One rid that a search found: its best passages, best first.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    /// The rid.
    pub rid: i32,
    /// The tid of the text delta of the passages.
    pub tid: u64,
    /// The score of the rid: the score of its best passage.
    pub score: f32,
    /// The passages, best first, at least one.
    pub passages: Vec<PassageHit>,
}

/// Order hits by score descending, then by rid descending, as the text
/// clause orders its hits (ADR 0060, section 11).
pub fn order(hits: &mut [Hit]) {
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then(b.rid.cmp(&a.rid)));
}

/// What a search wants.
#[derive(Clone, Copy, Debug)]
pub struct Want {
    /// The most rids.
    pub k: usize,
    /// The most passages of each rid.
    pub passages: usize,
}

/// The vectors of the passages of one text, for an upsert.
#[derive(Clone, Debug)]
pub struct Text {
    /// The rid.
    pub rid: i32,
    /// The tid of its text delta.
    pub tid: u64,
    /// The vector of each passage, by the number of the passage.
    pub vectors: Vec<Vec<f32>>,
}

/// A failure of an index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexError {
    /// The index cannot answer now: a backend that does not answer, an
    /// index that builds.
    Unavailable(String),
    /// A vector of another dimension, or a value that is not finite.
    Invalid(String),
}

impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(why) => write!(f, "vector index unavailable: {why}"),
            Self::Invalid(why) => write!(f, "vector not valid: {why}"),
        }
    }
}

impl std::error::Error for IndexError {}

/// A vector index of one catalog and one model.
///
/// The index holds the vectors of the live texts at its tid. A step
/// replaces the passages of each rid that changed, then takes the new tid.
/// A query at another tid gives the rids that changed between the two
/// tids to the overlay (`asof`), and leaves them out of the prefilter.
pub trait VectorIndex: Send + Sync {
    /// The name of the backend: `builtin` or `qdrant`.
    fn backend(&self) -> &'static str;

    /// The tid up to which the index holds the live vectors, or `None`
    /// while it holds none.
    fn tid(&self) -> Option<u64>;

    /// Replace the passages of each rid of `texts` with its vectors.
    fn upsert(&self, texts: &[Text]) -> Result<(), IndexError>;

    /// Remove every passage of each rid of `rids`.
    fn delete(&self, rids: &[i32]) -> Result<(), IndexError>;

    /// Record that the index holds the live vectors at `tid`.
    fn advance(&self, tid: u64) -> Result<(), IndexError>;

    /// The best rids for `vector` inside `prefilter`: at most `want.k`,
    /// ordered by `order`.
    fn search(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
    ) -> Result<Vec<Hit>, IndexError>;

    /// Drop every passage, then take `texts` as the live vectors at `tid`.
    fn rebuild(&self, texts: &mut dyn Iterator<Item = Text>, tid: u64) -> Result<(), IndexError>;

    /// The rids that the index holds.
    fn len(&self) -> usize;

    /// Tell if the index holds no rid.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
