//! The vector clause of a plan (feature `vectors`): its wire form, the
//! engine that answers it, and the fusion with the text clause.
//!
//! ```text
//! clause  = ... | {"k": "e", "q": text, "m": "vector" | "hybrid", "n": count,
//!                  "ps": passages, "c": constant | nil}
//! reply   = {..., "ps": [[passage...]...] | nil, "pd": pending | nil, "vx": reason | nil}
//! passage = [index, number, start, end, score, text]
//! ```
//!
//! - `q` is the text of the query. The server embeds it with the provider
//!   of the first model of the policy of the catalog.
//! - `m` is the mode. `vector` ranks by the vectors alone. `hybrid` fuses
//!   the hits of the text clause of the same plan with the hits of the
//!   vectors, by reciprocal rank. A plan in the mode `hybrid` holds a text
//!   clause; a plan in the mode `vector` holds none.
//! - `n` is the depth of each list: the most rids of the vector side, and
//!   of the text side in the mode `hybrid`.
//! - `ps` is the most passages of each rid of the page in the reply, 0 for
//!   none.
//! - `c` is the constant of the fusion, 60 by default.
//!
//! The other clauses of the plan run first. Their rows, the security
//! clause and `effectiveRange` among them, are the prefilter of the vector
//! side and the filter of the text side, so no refused row is ranked.

use roaring::RoaringBitmap;

use crate::plan::{PlanError, Wire};

/// The mode of a vector clause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// The vectors alone.
    Vector,
    /// The fusion of the text clause and of the vectors.
    Hybrid,
}

/// A vector clause.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorClause {
    /// The text of the query.
    pub q: String,
    /// The mode.
    pub mode: Mode,
    /// The depth of each list.
    pub n: usize,
    /// The most passages of each rid in the reply.
    pub ps: usize,
    /// The constant of the fusion.
    pub c: f64,
}

/// The most rids of one list.
pub const MAX_DEPTH: usize = 1_000;

/// One passage of a reply: its text index, its number, its byte offsets in
/// the live text, its score, and its text, cut from the live text at the
/// tid of the query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Passage {
    /// The text index.
    pub index: String,
    /// The number of the passage in its text delta.
    pub n: u32,
    /// The byte offset of its start.
    pub start: u32,
    /// The byte offset of its end.
    pub end: u32,
    /// The cosine of the passage and the query, times 10^6.
    pub score: i32,
    /// The text.
    pub text: String,
}

/// One rid that the vector side found, with its passages.
#[derive(Clone, Debug, PartialEq)]
pub struct Found {
    /// The rid.
    pub rid: i32,
    /// The score of its best passage.
    pub score: f32,
    /// Its best passages, best first.
    pub passages: Vec<Passage>,
}

/// What the vector side gives.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Answer {
    /// The rids, best first.
    pub found: Vec<Found>,
    /// The rids of the prefilter whose live text has no vector yet.
    pub pending: u64,
}

/// Why the vector side gives no answer. The reply gives each as an error
/// (`e`), or in the mode `hybrid` as the reason `vx` of a reply of the text
/// side alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    /// No policy, no provider, a provider that does not answer in time, a
    /// backend that does not answer, an index that builds.
    Unavailable(String),
    /// The index is too far from the tid of the query.
    Lag(String),
    /// The snapshot is at or before the pack watermark.
    Packed(String),
    /// An encrypted store: no vector index.
    Unsupported(String),
}

impl Failure {
    /// The name of the failure on the wire.
    pub fn name(&self) -> &'static str {
        match self {
            Failure::Unavailable(_) => "unavailable",
            Failure::Lag(_) => "lag",
            Failure::Packed(_) => "packed",
            Failure::Unsupported(_) => "unsupported",
        }
    }

    /// The text of the failure.
    pub fn why(&self) -> &str {
        match self {
            Failure::Unavailable(w)
            | Failure::Lag(w)
            | Failure::Packed(w)
            | Failure::Unsupported(w) => w,
        }
    }
}

/// What answers the vector side of a plan: the store, its provider and its
/// vector index. `filter` holds the keys of the rids of the other clauses
/// (the rid with its sign bit flipped).
pub trait Engine: Send + Sync {
    /// Search `clause` as of the exclusive tid `tid` inside `filter`.
    fn search(
        &self,
        catalog: u64,
        tid: u64,
        clause: &VectorClause,
        filter: &RoaringBitmap,
    ) -> Result<Answer, Failure>;
}

fn malformed<T>(why: &str) -> Result<T, PlanError> {
    Err(PlanError::Malformed(why.to_owned()))
}

fn is_vector(c: &Wire) -> bool {
    matches!(c, Wire::Map(items) if items.iter().any(|(k, v)|
        matches!((k, v), (Wire::Str(k), Wire::Str(v)) if k == "k" && v == "e")))
}

/// Read a vector clause.
pub fn decode(wire: &Wire) -> Result<VectorClause, PlanError> {
    let Wire::Map(items) = wire else {
        return malformed("a vector clause is not a map");
    };
    let mut q = None;
    let mut mode = None;
    let mut n = 100;
    let mut ps = 0;
    let mut c = 60.0;
    for (k, v) in items {
        let Wire::Str(k) = k else {
            return malformed("a key of a vector clause is not a str");
        };
        match (k.as_str(), v) {
            ("k", _) => {}
            ("q", Wire::Str(t)) => q = Some(t.clone()),
            ("m", Wire::Str(m)) => {
                mode = Some(match m.as_str() {
                    "vector" => Mode::Vector,
                    "hybrid" => Mode::Hybrid,
                    _ => return malformed("the mode of a vector clause"),
                })
            }
            ("n", Wire::Int(v)) if *v >= 1 && *v as usize <= MAX_DEPTH => n = *v as usize,
            ("ps", Wire::Int(v)) if (0..=16).contains(v) => ps = *v as usize,
            ("c", Wire::Nil) => {}
            ("c", Wire::Float(v)) if v.is_finite() && *v >= 0.0 => c = *v,
            ("c", Wire::Int(v)) if *v >= 0 => c = *v as f64,
            _ => return malformed("a key or a value of a vector clause"),
        }
    }
    let (Some(q), Some(mode)) = (q, mode) else {
        return malformed("a vector clause without q or m");
    };
    Ok(VectorClause { q, mode, n, ps, c })
}

/// Take the vector clause out of the plan `wire`: the plan without it, and
/// the clause. A plan holds at most one vector clause.
pub fn split_vector(wire: &Wire) -> Result<(Wire, Option<VectorClause>), PlanError> {
    let Wire::Map(items) = wire else {
        return Ok((wire.clone(), None));
    };
    let mut vector = None;
    let mut out = Vec::with_capacity(items.len());
    for (k, v) in items {
        match (k, v) {
            (Wire::Str(name), Wire::Array(clauses)) if name == "c" => {
                let mut kept = Vec::with_capacity(clauses.len());
                for c in clauses {
                    if is_vector(c) {
                        if vector.is_some() {
                            return malformed("a plan with two vector clauses");
                        }
                        vector = Some(decode(c)?);
                    } else {
                        kept.push(c.clone());
                    }
                }
                out.push((k.clone(), Wire::Array(kept)));
            }
            _ => out.push((k.clone(), v.clone())),
        }
    }
    Ok((Wire::Map(out), vector))
}

/// Fuse the text hits `text` (score, rid; best first) and the vector hits
/// `found` by reciprocal rank, each list cut at `n`. The order is the fused
/// score descending, then the rid descending.
pub fn fuse(text: &[(i64, i32)], found: &[Found], n: usize, c: f64) -> Vec<(i32, f64)> {
    let mut scores: std::collections::HashMap<i32, f64> = std::collections::HashMap::new();
    for (i, (_, rid)) in text.iter().take(n).enumerate() {
        *scores.entry(*rid).or_default() += 1.0 / (c + (i + 1) as f64);
    }
    for (i, f) in found.iter().take(n).enumerate() {
        *scores.entry(f.rid).or_default() += 1.0 / (c + (i + 1) as f64);
    }
    let mut out: Vec<(i32, f64)> = scores.into_iter().collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then(b.0.cmp(&a.0)));
    out
}

/// The integer score of a vector hit in a reply: the cosine times 10^6.
pub fn vector_score(cosine: f32) -> i32 {
    (f64::from(cosine) * 1e6).round() as i32
}

/// The integer score of a fused hit in a reply: the fused score times
/// 10^9.
pub fn fused_score(score: f64) -> i32 {
    (score * 1e9)
        .round()
        .clamp(f64::from(i32::MIN), f64::from(i32::MAX)) as i32
}

/// The passages of a reply on the wire.
pub fn encode_passages(passages: &[Vec<Passage>]) -> Wire {
    Wire::Array(
        passages
            .iter()
            .map(|ps| {
                Wire::Array(
                    ps.iter()
                        .map(|p| {
                            Wire::Array(vec![
                                Wire::Str(p.index.clone()),
                                Wire::Int(i64::from(p.n)),
                                Wire::Int(i64::from(p.start)),
                                Wire::Int(i64::from(p.end)),
                                Wire::Int(i64::from(p.score)),
                                Wire::Str(p.text.clone()),
                            ])
                        })
                        .collect(),
                )
            })
            .collect(),
    )
}
