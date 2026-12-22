//! The trait `VectorIndex`, what a search takes and gives, and the index
//! holder of a store (ADR 0073, sections 1 to 3).
//!
//! An index serves one catalog, one text index of its policy and one model.
//! It holds, for each rid, the vectors of the passages of its live text at
//! the tid of the index. A search gives the best rids inside a prefilter,
//! each with its best passages. The index knows nothing of the security of
//! a row: the caller gives the rows that the other clauses of the plan
//! allow, as the prefilter. A rid outside the prefilter never comes back.
//!
//! The backend `builtin` lives in this crate. A backend outside the
//! process, as `qdrant` in `zoe serve`, implements `External`, and its host
//! gives the holder the way to make it (`HolderConfig::external`). The
//! trait is small enough for another service, such as pgvector or Milvus.
//!
//! The score of a passage is the dot product of the query vector and the
//! vector of the passage. The holder makes each vector unit length before
//! an upsert, and the query vector before a search, so the score is the
//! cosine. The score of a rid is the score of its best passage. A search
//! gives its hits by score, then by rid descending.

use std::cmp::Ordering;
use std::fmt;

use roaring::RoaringBitmap;

pub mod external;
pub mod holder;
pub mod keys;
pub mod live;

pub use external::{External, Externals, Head, Labels, LabelsOf, Relabelled, TokensOf};
pub use holder::{
    Answer, Fails, Holder, HolderConfig, HolderHooks, Hook, IndexCounts, IndexId, IndexState,
    Observation, Observe, Opener, Put, Query, SearchError, StoreRef, TypeOf,
};
pub use keys::{Backend, Face, IndexKeys};

/// The key of a rid: the rid with its sign bit flipped, so keys sort as
/// rids sort, as in the keys of `text_deltas` and `vectors`.
pub fn key(rid: i32) -> u32 {
    (rid as u32) ^ 0x8000_0000
}

/// The rid of the key `key`.
pub fn rid(key: u32) -> i32 {
    (key ^ 0x8000_0000) as i32
}

/// The rows that a search can give: every row, or the keys of a bitmap.
#[derive(Clone, Copy, Debug)]
pub enum Prefilter<'a> {
    /// Every rid of the index.
    All,
    /// The rids whose key (`key`) the bitmap holds.
    Rids(&'a RoaringBitmap),
}

impl Prefilter<'_> {
    /// Tell if `rid` passes.
    #[inline]
    pub fn allows(&self, rid: i32) -> bool {
        match self {
            Prefilter::All => true,
            Prefilter::Rids(keys) => keys.contains(key(rid)),
        }
    }

    /// The number of the rids, `None` for every rid.
    pub fn len(&self) -> Option<u64> {
        match self {
            Prefilter::All => None,
            Prefilter::Rids(keys) => Some(keys.len()),
        }
    }

    /// Tell if no rid passes.
    pub fn is_empty(&self) -> bool {
        matches!(self, Prefilter::Rids(keys) if keys.is_empty())
    }
}

/// What a backend can filter on before its check: the tokens of the
/// security clause and the values of a `portal_type` clause of the plan.
/// `builtin` reads neither: its prefilter is exact.
#[derive(Clone, Copy, Debug, Default)]
pub struct Hints<'a> {
    /// The tokens of the security clause.
    pub tokens: Option<&'a [String]>,
    /// The values of the `portal_type` clause.
    pub types: Option<&'a [String]>,
}

/// What a search wants.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Want {
    /// The most rids.
    pub k: usize,
    /// The most passages of each rid.
    pub passages: usize,
}

/// A passage of a hit: its number, its byte offsets and its score.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PassageHit {
    /// The number of the passage in its text delta.
    pub n: u32,
    /// The byte offset of its start in the text of the delta.
    pub start: u32,
    /// The byte offset of its end.
    pub end: u32,
    /// The cosine of the passage and the query.
    pub score: f32,
}

/// A rid, the tid of the delta of its vectors, its score and its best
/// passages.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    /// The rid.
    pub rid: i32,
    /// The tid of the text delta of the passages.
    pub tid: u64,
    /// The score of the rid: the score of its best passage.
    pub score: f32,
    /// The best passages, best first, at most `Want::passages`.
    pub passages: Vec<PassageHit>,
}

/// The order of the hits: by score descending, then by rid descending.
pub fn hit_order(a: &Hit, b: &Hit) -> Ordering {
    b.score.total_cmp(&a.score).then(b.rid.cmp(&a.rid))
}

/// Order `hits` by score, then by rid descending.
pub fn order(hits: &mut [Hit]) {
    hits.sort_by(hit_order);
}

/// The live text of one rid: the tid of its delta, and for each passage in
/// order its byte offsets and its vector.
#[derive(Clone, Debug, PartialEq)]
pub struct Text {
    /// The rid.
    pub rid: i32,
    /// The tid of its text delta.
    pub tid: u64,
    /// The byte offsets of each passage.
    pub spans: Vec<(u32, u32)>,
    /// The vector of each passage, in the order of `spans`.
    pub vectors: Vec<Vec<f32>>,
}

/// A failure of an index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexError {
    /// A backend that does not answer, or an index that loads.
    Unavailable(String),
    /// A vector of another dimension.
    Invalid(String),
}

impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(why) => write!(f, "the vector index is unavailable: {why}"),
            Self::Invalid(why) => write!(f, "the vector is not valid: {why}"),
        }
    }
}

impl std::error::Error for IndexError {}

/// A vector index of one catalog, one text index and one model.
pub trait VectorIndex: Send + Sync {
    /// The name of the backend: `builtin` or `qdrant`.
    fn backend(&self) -> &'static str;

    /// The tid up to which the index holds the live texts, and the
    /// fingerprint of the policy and of the provider of its vectors
    /// (`policy::index_fingerprint`), 0 before the pass of the follower
    /// ends. `None` before the first load.
    fn state(&self) -> Option<(u64, u64)>;

    /// Replace every vector of each rid.
    fn upsert(&self, texts: &[Text]) -> Result<(), IndexError>;

    /// Remove every vector of each rid.
    fn delete(&self, rids: &[i32]) -> Result<(), IndexError>;

    /// Record that the index holds every live text up to `tid`.
    fn advance(&self, tid: u64, fingerprint: u64) -> Result<(), IndexError>;

    /// The best `want.k` rids inside `prefilter`, each with its best
    /// `want.passages` passages.
    fn search(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        hints: &Hints<'_>,
    ) -> Result<Vec<Hit>, IndexError>;

    /// Replace the whole index with `texts`, the live texts at `tid`.
    fn rebuild(
        &self,
        texts: &mut dyn Iterator<Item = Text>,
        tid: u64,
        fingerprint: u64,
    ) -> Result<(), IndexError>;

    /// The rids that the index holds.
    fn len(&self) -> usize;

    /// Tell if the index holds no rid.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Make `vector` unit length in place. Return false for a vector whose
/// length is 0 or not finite.
pub fn normalize(vector: &mut [f32]) -> bool {
    let norm: f64 = vector.iter().map(|v| f64::from(*v) * f64::from(*v)).sum();
    let norm = norm.sqrt();
    if !norm.is_finite() || norm == 0.0 {
        return false;
    }
    for v in vector.iter_mut() {
        *v = (f64::from(*v) / norm) as f32;
    }
    true
}
