//! The vector clause of a plan and the passages of its reply (ADR 0073,
//! sections 6 and 7), behind the feature `vectors`.
//!
//! ```text
//! clause  = {"k": "e", "i": index | nil, "q": text | nil, "seed": rid | nil,
//!            "m": "vector" | "hybrid" | "bm25", "n": depth | nil,
//!            "ps": passages | nil, "c": constant | nil, "st": [staged...] | nil}
//! passage = [index, number, start, end, score | nil, text]
//! ```
//!
//! - The other clauses of the plan run first. Their rows are the prefilter
//!   of the vector side and the filter of the text side, so no row that
//!   they refuse takes a rank, in any mode.
//! - The mode `vector` ranks the rows by the cosine of their best passage
//!   and the query vector: the embedding of `q` by the provider of the
//!   first model of the policy, or the mean of the vectors of the live text
//!   of the seed at the snapshot. The index holder searches the vectors as
//!   of the tid of the query.
//! - The mode `hybrid` fuses the first `n` hits of the text clause and the
//!   first `n` hits of the vector side by reciprocal rank. A failure of the
//!   vector side that the text side can cover (`unavailable`, `lag`) gives
//!   the text side alone, with `vx`.
//! - The mode `bm25` searches no vector: it gives the reply of the text
//!   clause, with the passages of the cut of the policy of each rid.
//! - A passage is a slice of the live text of the delta of its rid at the
//!   snapshot. A text leaves the store only for a rid of the rows of the
//!   plan.

use std::collections::{BTreeSet, HashMap, HashSet};

use roaring::RoaringBitmap;
use zoe_core::{Flavour, Oid, Store, Tid};
use zoe_vectors::chunk;
use zoe_vectors::follower::Model;
use zoe_vectors::index::{self, Hints, Hit, Holder, Prefilter, SearchError, live};
use zoe_vectors::policy::{self, Policy};

use crate::plan::Wire;
use crate::query::{Plan, Query, Reply, Trace, View};
use crate::reason::{Fallback, Reason};
use crate::text::clause::{MAX_BYTES, decode_staged, rid_of};
use crate::text::settings::check_index;
use crate::text::{
    CatalogSettings, Failure, Filter, Node, Staged, TextClause, TextError, TextErrorKind,
    TextSearch, Want,
};

/// The most hits of each list.
pub const MAX_DEPTH: i64 = 1_000;
/// The depth of each list when the clause gives none.
pub const DEPTH: usize = 100;
/// The most passages of each rid.
pub const MAX_PASSAGES: i64 = 16;
/// The most constant of the fusion.
pub const MAX_CONSTANT: i64 = 1_000;
/// The constant of the fusion when the clause gives none.
pub const CONSTANT: u32 = 60;

/// The size and the overlap of the cut of a text with no policy (ADR 0074,
/// section 5).
const NO_POLICY: (u64, u64) = (policy::SIZE, policy::OVERLAP);

/// The index of the `portal_type` of a row: it picks the cut of a policy
/// with `types`.
const TYPE_INDEX: &str = "portal_type";

/// The index of the tokens of the security clause, a hint of a backend.
const SECURITY_INDEX: &str = "allowedRolesAndUsers";

/// The mode of a vector clause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// The vectors alone.
    Vector,
    /// The text clause and the vectors, fused by reciprocal rank.
    Hybrid,
    /// The text clause alone, with the passages of its hits.
    Bm25,
}

impl Mode {
    /// The name on the wire.
    pub fn name(self) -> &'static str {
        match self {
            Mode::Vector => "vector",
            Mode::Hybrid => "hybrid",
            Mode::Bm25 => "bm25",
        }
    }
}

/// A vector clause.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorClause {
    /// The text index of the passages; `None` for the first index of the
    /// policy.
    pub index: Option<String>,
    /// The text of the query.
    pub query: Option<String>,
    /// The rid whose vectors give the query vector.
    pub seed: Option<i32>,
    /// The mode.
    pub mode: Mode,
    /// The depth of each list: 1 to 1,000.
    pub depth: usize,
    /// The most passages of each rid: 0 to 16.
    pub passages: usize,
    /// The constant of the fusion: 1 to 1,000.
    pub constant: u32,
    /// The staged texts of a plan with no text clause.
    pub staged: Vec<Staged>,
}

/// A passage of a reply: its text index, its number, its byte offsets, its
/// score (the cosine times 10^6) or none, and its text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Passage {
    /// The text index.
    pub index: String,
    /// The number of the passage in the cut of its text.
    pub number: u32,
    /// The byte offset of its start in the text of its delta.
    pub start: u32,
    /// The byte offset of its end.
    pub end: u32,
    /// The cosine of the passage and the query times 10^6, for a passage
    /// that its vector scores.
    pub score: Option<i32>,
    /// The slice of the text.
    pub text: String,
}

fn bad<T>(why: impl Into<String>) -> Result<T, String> {
    Err(why.into())
}

/// An int of the clause in `low..=high`, or nil.
fn ranged(v: &Wire, name: &str, low: i64, high: i64) -> Result<Option<i64>, String> {
    match v {
        Wire::Nil => Ok(None),
        Wire::Int(n) if (low..=high).contains(n) => Ok(Some(*n)),
        Wire::Int(_) => bad(format!(
            "{name} of a vector clause is not in {low} to {high}"
        )),
        _ => bad(format!("{name} of a vector clause is not an int or nil")),
    }
}

/// Read the vector clause `wire` of a plan that holds a text clause when
/// `has_text` is true. A clause of another form gives its reason: the
/// reply is the fallback `plan`.
pub fn decode_clause(wire: &Wire, has_text: bool) -> Result<VectorClause, String> {
    let Wire::Map(items) = wire else {
        return bad("a vector clause is not a map");
    };
    let mut clause = VectorClause {
        index: None,
        query: None,
        seed: None,
        mode: Mode::Vector,
        depth: DEPTH,
        passages: 0,
        constant: CONSTANT,
        staged: Vec::new(),
    };
    let (mut kind, mut mode) = (false, None);
    let mut seen = HashSet::new();
    for (key, v) in items {
        let Wire::Str(key) = key else {
            return bad("a key of a vector clause is not a str");
        };
        if !seen.insert(key.as_str()) {
            return bad(format!("a vector clause with two keys {key:?}"));
        }
        match key.as_str() {
            "k" => kind = matches!(v, Wire::Str(k) if k == "e"),
            "i" => match v {
                Wire::Nil => {}
                Wire::Str(name) => {
                    check_index(name)?;
                    clause.index = Some(name.clone());
                }
                _ => return bad("i of a vector clause is not a str or nil"),
            },
            "q" => match v {
                Wire::Nil => {}
                Wire::Str(text) => clause.query = Some(text.clone()),
                _ => return bad("q of a vector clause is not a str or nil"),
            },
            "seed" => match v {
                Wire::Nil => {}
                other => clause.seed = Some(rid_of(other)?),
            },
            "m" => {
                mode = Some(match v {
                    Wire::Str(m) if m == "vector" => Mode::Vector,
                    Wire::Str(m) if m == "hybrid" => Mode::Hybrid,
                    Wire::Str(m) if m == "bm25" => Mode::Bm25,
                    _ => return bad("m of a vector clause is not vector, hybrid or bm25"),
                })
            }
            "n" => {
                if let Some(n) = ranged(v, "n", 1, MAX_DEPTH)? {
                    clause.depth = n as usize;
                }
            }
            "ps" => {
                if let Some(n) = ranged(v, "ps", 0, MAX_PASSAGES)? {
                    clause.passages = n as usize;
                }
            }
            "c" => {
                if let Some(n) = ranged(v, "c", 1, MAX_CONSTANT)? {
                    clause.constant = n as u32;
                }
            }
            "st" => match v {
                Wire::Nil => {}
                Wire::Array(list) => {
                    for item in list {
                        clause.staged.push(decode_staged(item)?);
                    }
                }
                _ => return bad("st of a vector clause is not a list or nil"),
            },
            other => return bad(format!("a key {other:?} of a vector clause")),
        }
    }
    if !kind {
        return bad("a vector clause without k e");
    }
    let Some(mode) = mode else {
        return bad("a vector clause without m");
    };
    clause.mode = mode;
    let (q, seed) = (clause.query.is_some(), clause.seed.is_some());
    match mode {
        Mode::Vector if has_text => bad("a vector clause of the mode vector with a text clause"),
        Mode::Vector if q == seed => {
            bad("a vector clause of the mode vector without exactly one of q and seed")
        }
        Mode::Hybrid | Mode::Bm25 if !has_text => bad(format!(
            "a vector clause of the mode {} without a text clause",
            mode.name()
        )),
        _ if seed && mode != Mode::Vector => {
            bad("a seed in a vector clause of another mode than vector")
        }
        Mode::Hybrid if !q => bad("a vector clause of the mode hybrid without q"),
        Mode::Bm25 if q => bad("a vector clause of the mode bm25 with q"),
        _ => Ok(clause),
    }
}

/// The fused list of the rids of `text` and `vector`, each in the order of
/// its rank and cut at its first `depth` rids: each rid with the sum over
/// the lists of 1 / (`constant` + its rank), the rank from 1. The rids come
/// by fused score, then by rid descending. A rid twice in a list keeps its
/// first rank.
pub fn fuse(text: &[i32], vector: &[i32], depth: usize, constant: u32) -> Vec<(i32, f64)> {
    let mut sums: HashMap<i32, f64> = HashMap::new();
    for list in [text, vector] {
        let mut seen = HashSet::new();
        let mut rank = 0u32;
        for rid in list {
            if rank as usize >= depth {
                break;
            }
            if !seen.insert(*rid) {
                continue;
            }
            rank += 1;
            *sums.entry(*rid).or_default() += 1.0 / (f64::from(constant) + f64::from(rank));
        }
    }
    let mut out: Vec<(i32, f64)> = sums.into_iter().collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then(b.0.cmp(&a.0)));
    out
}

/// The cosine times 10^6, as `sc` and a passage give it.
fn micro(score: f32) -> i32 {
    (f64::from(score) * 1e6).round() as i32
}

/// The fused score times 10^9, as `sc` gives it in the mode `hybrid`.
fn nano(score: f64) -> i32 {
    (score * 1e9).round() as i32
}

/// The passages of a reply on the wire.
pub fn encode_passages(passages: &[Vec<Passage>]) -> Wire {
    Wire::Array(
        passages
            .iter()
            .map(|list| {
                Wire::Array(
                    list.iter()
                        .map(|p| {
                            Wire::Array(vec![
                                Wire::Str(p.index.clone()),
                                Wire::Int(i64::from(p.number)),
                                Wire::Int(i64::from(p.start)),
                                Wire::Int(i64::from(p.end)),
                                p.score.map_or(Wire::Nil, |s| Wire::Int(i64::from(s))),
                                Wire::Str(p.text.clone()),
                            ])
                        })
                        .collect(),
                )
            })
            .collect(),
    )
}

/// The passages of a reply off the wire. `None` for another form.
pub fn decode_passages(value: &rmpv::Value) -> Option<Vec<Vec<Passage>>> {
    let int = |v: &rmpv::Value| u32::try_from(v.as_u64()?).ok();
    let passage = |p: &rmpv::Value| {
        let [index, number, start, end, score, text] = p.as_array()?.as_slice() else {
            return None;
        };
        Some(Passage {
            index: index.as_str()?.to_owned(),
            number: int(number)?,
            start: int(start)?,
            end: int(end)?,
            score: match score {
                rmpv::Value::Nil => None,
                v => Some(i32::try_from(v.as_i64()?).ok()?),
            },
            text: text.as_str()?.to_owned(),
        })
    };
    let list = |v: &rmpv::Value| v.as_array()?.iter().map(passage).collect();
    value.as_array()?.iter().map(list).collect()
}

/// What the vector side reads beside the query: the store, its index holder
/// and its providers.
pub(crate) struct Sides<'a> {
    /// The store.
    pub store: &'a Store,
    /// The index holder, when the store has vector indexes.
    pub holder: Option<&'a Holder>,
    /// The providers of the store, one for each model id.
    pub models: &'a [Model],
}

/// A failure of the vector side, with the query vector when the side had
/// one.
struct SideError {
    error: TextError,
    query: Option<Vec<f32>>,
}

impl SideError {
    fn new(kind: TextErrorKind, why: impl Into<String>) -> SideError {
        SideError {
            error: TextError::new(kind, why),
            query: None,
        }
    }
}

/// What the vector side gives.
struct Side {
    /// The hits, best first, all inside the prefilter.
    hits: Vec<Hit>,
    /// The pending count.
    pending: u64,
    /// The query vector, unit length.
    query: Vec<f32>,
}

/// The staged texts of a query for the text index `index`: the last one of
/// each rid, `None` for an unindex; and whether the transaction cleared
/// the index.
struct StagedTexts<'c> {
    texts: HashMap<i32, Option<&'c str>>,
    cleared: bool,
}

impl<'c> StagedTexts<'c> {
    fn of(index: &str, text: Option<&'c TextClause>, clause: &'c VectorClause) -> Self {
        let mut texts = HashMap::new();
        let staged = text
            .map(|t| t.staged.as_slice())
            .unwrap_or_default()
            .iter()
            .chain(&clause.staged);
        for st in staged.filter(|st| st.index == index) {
            texts.insert(st.rid, st.text.as_deref());
        }
        let cleared = text.is_some_and(|t| t.cleared.iter().any(|c| c == index));
        StagedTexts { texts, cleared }
    }

    /// Tell if the transaction gives the text of `rid`: its staged text,
    /// or no text when it cleared the index.
    fn holds(&self, rid: i32) -> bool {
        self.cleared || self.texts.contains_key(&rid)
    }
}

fn store_error(e: &zoe_core::ZoeError) -> Failure {
    Failure::of(e)
}

/// The policy of the vectors of `catalog`: `None` with no key, an error for
/// a key that does not parse.
fn read_policy(store: &Store, catalog: u64) -> Result<Option<Policy>, String> {
    let value = store
        .kv_get(Flavour::Durable, policy::NAMESPACE, &catalog.to_be_bytes())
        .map_err(|e| e.to_string())?;
    match value {
        None => Ok(None),
        Some(v) => Policy::parse(&v)
            .map(Some)
            .map_err(|why| format!("the policy of the vectors of the catalog is not valid: {why}")),
    }
}

/// Tell if the catalog has the text index `index` in `zoe.text`.
fn has_text_index(store: &Store, catalog: u64, index: &str) -> Result<bool, String> {
    let value = store
        .kv_get(
            Flavour::Durable,
            crate::text::settings::NAMESPACE,
            &catalog.to_be_bytes(),
        )
        .map_err(|e| e.to_string())?;
    Ok(value
        .and_then(|v| CatalogSettings::parse(&v).ok())
        .is_some_and(|s| s.indexes.contains_key(index)))
}

/// The str keys of the clause of `plan` on `index`.
fn keys_of(plan: &Plan, index: &str) -> Option<Vec<String>> {
    let clause = plan.clauses.iter().find(|c| c.index == index)?;
    Some(
        clause
            .keys
            .iter()
            .filter_map(|k| k.text().map(str::to_owned))
            .collect(),
    )
}

/// The cut of `text` for the row of `rid`: the cut of `policy` for the
/// `portal_type` of the row, or 1,000 and 200 with no policy. A type with
/// `null` gives no passage.
fn cut(view: &View<'_>, policy: Option<&Policy>, rid: i32, text: &str) -> Vec<(u32, u32)> {
    let spans = match policy {
        Some(p) => {
            let kind = p
                .has_types()
                .then(|| view.str_value(TYPE_INDEX, rid))
                .flatten();
            chunk::of_policy(p, kind.as_deref(), text)
        }
        None => chunk::passages(text, NO_POLICY.0, NO_POLICY.1),
    };
    spans
        .into_iter()
        .map(|r| (r.start as u32, r.end as u32))
        .collect()
}

/// The passage `number` of `text` at the offsets `start..end`, or `None`
/// for offsets that do not slice the text.
fn passage(
    index: &str,
    number: u32,
    (start, end): (u32, u32),
    score: Option<i32>,
    text: &str,
) -> Option<Passage> {
    let slice = text.get(start as usize..end as usize)?;
    Some(Passage {
        index: index.to_owned(),
        number,
        start,
        end,
        score,
        text: slice.to_owned(),
    })
}

/// The words of the query of a text clause, in lower case: the words of
/// its atoms and phrases, outside a `NOT`.
fn query_words(node: &Node, out: &mut BTreeSet<String>) {
    match node {
        Node::And { items, .. } | Node::Or { items } => {
            for item in items {
                query_words(item, out);
            }
        }
        Node::Atom { words } | Node::Phrase { words } => {
            out.extend(words.iter().map(|w| w.to_lowercase()));
        }
        Node::Glob { .. } => {}
    }
}

/// The count of the distinct words of `words` that `text` holds, compared
/// in lower case.
fn words_held(text: &str, words: &BTreeSet<String>) -> usize {
    let held: HashSet<String> = text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect();
    words.iter().filter(|w| held.contains(*w)).count()
}

/// The bytes that `passages` add to a reply.
fn passage_bytes(passages: &[Vec<Passage>]) -> usize {
    passages
        .iter()
        .flatten()
        .map(|p| p.text.len() + p.index.len() + 32)
        .sum()
}

/// The reply of an error.
fn error_reply(error: TextError) -> Reply {
    Reply {
        error: Some(error),
        ..Reply::default()
    }
}

/// The reply of a failure of the text side.
fn failed(f: Failure) -> Result<Reply, Fallback> {
    match f {
        Failure::Text(e) => Ok(error_reply(e)),
        Failure::Unsupported(why) => Err(Fallback::new(Reason::Unsupported, why)),
    }
}

/// Answer `query` with its vector clause `clause` on `view`. `search`
/// answers the text clause of the query inside a filter.
pub(crate) fn answer(
    view: &View<'_>,
    query: &Query,
    clause: &VectorClause,
    sides: &Sides<'_>,
    search: &mut TextSearch<'_>,
) -> Result<Reply, Fallback> {
    match (clause.mode, &query.text) {
        (Mode::Bm25, Some(text)) => bm25(view, query, text, clause, sides, search),
        (Mode::Hybrid, Some(_)) | (Mode::Vector, None) => {
            ranked(view, query, clause, sides, search)
        }
        _ => Err(Fallback::new(
            Reason::Plan,
            "a vector clause whose mode does not match the text clause of the plan",
        )),
    }
}

/// The mode `bm25`: the reply of the text clause, with the passages of the
/// cut of the policy of each of its first rids, ordered by the count of the
/// distinct words of the query that each holds, then by number.
fn bm25(
    view: &View<'_>,
    query: &Query,
    text: &TextClause,
    clause: &VectorClause,
    sides: &Sides<'_>,
    search: &mut TextSearch<'_>,
) -> Result<Reply, Fallback> {
    let columns = &query.columns;
    let reply = view.query_text(&query.plan, columns, search)?;
    if reply.error.is_some() || clause.passages == 0 {
        return Ok(reply);
    }
    let policy = read_policy(sides.store, query.catalog).ok().flatten();
    let index = clause
        .index
        .clone()
        .or_else(|| policy.as_ref().and_then(|p| p.indexes.first().cloned()))
        .unwrap_or_else(|| text.index.clone());
    let staged = StagedTexts::of(&index, Some(text), clause);
    let mut words = BTreeSet::new();
    query_words(&text.node, &mut words);
    let n = columns.rn.min(reply.rids.len());
    let mut out = Vec::with_capacity(n);
    for &rid in &reply.rids[..n] {
        if staged.holds(rid) {
            out.push(Vec::new());
            continue;
        }
        let live = match sides
            .store
            .text_before(Oid(query.catalog), &index, rid, Tid(query.tid))
        {
            Ok(live) => live,
            Err(e) => return failed(store_error(&e)),
        };
        let Some(live) = live else {
            out.push(Vec::new());
            continue;
        };
        let mut found: Vec<(usize, u32, (u32, u32))> = (0u32..)
            .zip(cut(view, policy.as_ref(), rid, &live.text))
            .map(|(number, span)| {
                let held = live
                    .text
                    .get(span.0 as usize..span.1 as usize)
                    .map_or(0, |t| words_held(t, &words));
                (held, number, span)
            })
            .collect();
        found.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        out.push(
            found
                .into_iter()
                .filter_map(|(_, number, span)| passage(&index, number, span, None, &live.text))
                .take(clause.passages)
                .collect(),
        );
    }
    give_passages(reply, out)
}

/// Give `reply` its passages, or the error `too_large` past the cap of a
/// reply.
fn give_passages(mut reply: Reply, passages: Vec<Vec<Passage>>) -> Result<Reply, Fallback> {
    let rows_bytes: usize = reply
        .rows
        .iter()
        .flatten()
        .map(|r| r.as_ref().map_or(1, Vec::len))
        .sum();
    let path_bytes: usize = reply
        .paths
        .iter()
        .flatten()
        .map(|p| p.as_ref().map_or(1, |p| p.len() + 5))
        .sum();
    let bytes = reply.rids.len() * 8 + rows_bytes + path_bytes + passage_bytes(&passages);
    if bytes > MAX_BYTES {
        return Ok(error_reply(TextError::new(
            TextErrorKind::TooLarge,
            format!("a reply of {bytes} bytes passes the cap of a reply"),
        )));
    }
    reply.passages = Some(passages);
    Ok(reply)
}

/// What the vector side and the passages of a query in the modes `vector`
/// and `hybrid` read.
#[derive(Clone, Copy)]
struct Ranked<'a> {
    view: &'a View<'a>,
    query: &'a Query,
    clause: &'a VectorClause,
    sides: &'a Sides<'a>,
    /// The policy of the vectors of the catalog, as `read_policy` gives it.
    policy: &'a Result<Option<Policy>, String>,
    /// The text index of the passages.
    index: &'a str,
    /// The staged texts of the query for `index`.
    staged: &'a StagedTexts<'a>,
}

impl<'a> Ranked<'a> {
    /// The policy, when the catalog has one that parses.
    fn valid_policy(&self) -> Option<&'a Policy> {
        self.policy.as_ref().ok().and_then(Option::as_ref)
    }
}

/// The modes `vector` and `hybrid`.
fn ranked(
    view: &View<'_>,
    query: &Query,
    clause: &VectorClause,
    sides: &Sides<'_>,
    search: &mut TextSearch<'_>,
) -> Result<Reply, Fallback> {
    let (plan, columns, text) = (&query.plan, &query.columns, query.text.as_ref());
    let hybrid = clause.mode == Mode::Hybrid;
    if !hybrid && sides.store.is_encrypted() {
        return Ok(error_reply(TextError::new(
            TextErrorKind::Unsupported,
            "an encrypted store has no vector index",
        )));
    }
    let mut trace = Trace::default();
    let rows = view.rows_of(plan, &mut trace)?;
    if rows.is_empty() {
        return Ok(Reply {
            trace,
            scores: plan.sort.is_empty().then(Vec::new),
            passages: (clause.passages > 0).then(Vec::new),
            pending: Some(0),
            ..Reply::default()
        });
    }
    // The text side runs first: its failure is the failure of the reply.
    let text_list: Vec<i32> = if hybrid {
        let more = view.later_rows(&rows);
        let filter = Filter::Rows {
            rows: &rows,
            rids: view.sorted_rids(),
            more: &more,
        };
        match search(filter, Want::Top(Some(clause.depth))) {
            Ok(found) => found.hits.iter().map(|h| h.1).collect(),
            Err(f) => return failed(f),
        }
    } else {
        Vec::new()
    };
    let mut keys = RoaringBitmap::new();
    for row in &rows {
        keys.insert(index::key(view.rid_of(row)));
    }
    let policy = read_policy(sides.store, query.catalog);
    let index = clause
        .index
        .clone()
        .or_else(|| {
            policy
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .and_then(|p| p.indexes.first().cloned())
        })
        .or_else(|| text.map(|t| t.index.clone()))
        .unwrap_or_default();
    let staged = StagedTexts::of(&index, text, clause);
    let on = Ranked {
        view,
        query,
        clause,
        sides,
        policy: &policy,
        index: &index,
        staged: &staged,
    };
    let (vector_hits, pending, vx, vector) = match vector_side(&on, &keys) {
        Ok(side) => (side.hits, Some(side.pending), None, Some(side.query)),
        Err(e)
            if hybrid
                && matches!(
                    e.error.kind,
                    TextErrorKind::Unavailable | TextErrorKind::Lag
                ) =>
        {
            (
                Vec::new(),
                None,
                Some(e.error.kind.name().to_owned()),
                e.query,
            )
        }
        Err(e) => return Ok(error_reply(e.error)),
    };
    // The hits in their order, with their scores.
    let hits: Vec<(i32, i32)> = if hybrid {
        let vector_list: Vec<i32> = vector_hits.iter().map(|h| h.rid).collect();
        fuse(&text_list, &vector_list, clause.depth, clause.constant)
            .into_iter()
            .map(|(rid, score)| (rid, nano(score)))
            .collect()
    } else {
        vector_hits
            .iter()
            .map(|h| (h.rid, micro(h.score)))
            .collect()
    };
    let mut reply = if plan.sort.is_empty() {
        let b_start = plan.b_start.max(0) as usize;
        let mut b_size = plan.b_size;
        if b_size.is_none() && plan.limit.is_some_and(|l| l != 0) {
            b_size = plan.limit;
        }
        let count = hits.len() as i64;
        let page: Vec<(i32, i32)> = match b_size {
            Some(size) => hits
                .into_iter()
                .skip(b_start)
                .take(size.max(0) as usize)
                .collect(),
            None => hits,
        };
        Reply {
            rids: page.iter().map(|h| h.0).collect(),
            scores: Some(page.iter().map(|h| h.1).collect()),
            len: if b_size.is_some() {
                page.len() as i64
            } else {
                count
            },
            actual: count,
            ..Reply::default()
        }
    } else if hits.is_empty() {
        Reply::default()
    } else {
        let set: RoaringBitmap = hits.iter().map(|h| view.row_of(h.0)).collect();
        view.sort(plan, set)?
    };
    reply.trace = trace;
    reply.pending = pending;
    reply.vx = vx;
    view.fill_rows(&mut reply, columns);
    if clause.passages == 0 {
        return give_passages(reply, Vec::new()).map(|mut r| {
            r.passages = None;
            r
        });
    }
    let found: HashMap<i32, &Hit> = vector_hits.iter().map(|h| (h.rid, h)).collect();
    let n = columns.rn.min(reply.rids.len());
    let mut out = Vec::with_capacity(n);
    for &rid in &reply.rids[..n] {
        match rid_passages(&on, rid, found.get(&rid).copied(), vector.as_deref()) {
            Ok(list) => out.push(list),
            Err(f) => return failed(f),
        }
    }
    give_passages(reply, out)
}

/// The passages of `rid` in the modes `vector` and `hybrid`: those of its
/// hit `hit`, sliced from its live text at the snapshot; else those that
/// its vectors score against `vector`; else, for a text with no vector or
/// with no query vector, the first passages of the cut of the policy, with
/// no score. A rid whose text the transaction gives has none.
fn rid_passages(
    on: &Ranked<'_>,
    rid: i32,
    hit: Option<&Hit>,
    vector: Option<&[f32]>,
) -> Result<Vec<Passage>, Failure> {
    if on.staged.holds(rid) {
        return Ok(Vec::new());
    }
    let (store, index, keep) = (on.sides.store, on.index, on.clause.passages);
    let (oid, tid) = (Oid(on.query.catalog), Tid(on.query.tid));
    if let Some(hit) = hit {
        let live = store
            .text_delta_before(oid, index, rid, tid)
            .map_err(|e| store_error(&e))?;
        if let Some((tid, live)) = live
            && tid.0 == hit.tid
        {
            return Ok(hit
                .passages
                .iter()
                .take(keep)
                .filter_map(|p| {
                    passage(
                        index,
                        p.n,
                        (p.start, p.end),
                        Some(micro(p.score)),
                        &live.text,
                    )
                })
                .collect());
        }
    }
    let Some(policy) = on.valid_policy() else {
        let live = store
            .text_before(oid, index, rid, tid)
            .map_err(|e| store_error(&e))?;
        return Ok(live.map_or_else(Vec::new, |l| cut_passages(on, rid, &l.text)));
    };
    let live = live::read(store, oid.0, index, &policy.models[0], rid, tid.0)
        .map_err(|e| store_error(&e))?;
    Ok(match live {
        live::Live::None => Vec::new(),
        live::Live::Text { text, .. } => cut_passages(on, rid, &text),
        live::Live::Vectors { tid, text, rows } => {
            match vector.and_then(|q| live::score(rid, tid, &rows, q, keep)) {
                Some(hit) => hit
                    .passages
                    .iter()
                    .filter_map(|p| {
                        passage(index, p.n, (p.start, p.end), Some(micro(p.score)), &text)
                    })
                    .collect(),
                None => cut_passages(on, rid, &text),
            }
        }
    })
}

/// The first passages of the cut of `text`, the text of `rid`, with no
/// score: as many as the clause asks for.
fn cut_passages(on: &Ranked<'_>, rid: i32, text: &str) -> Vec<Passage> {
    (0u32..)
        .zip(cut(on.view, on.valid_policy(), rid, text))
        .filter_map(|(number, span)| passage(on.index, number, span, None, text))
        .take(on.clause.passages)
        .collect()
}

/// The vector side: the query vector, then the search of the index holder
/// inside `keys`, the keys of the rows of the plan, less the rids whose
/// text the transaction gives and the seed. The pending count adds the
/// staged texts that are pending.
fn vector_side(on: &Ranked<'_>, keys: &RoaringBitmap) -> Result<Side, SideError> {
    match vector_query(on, keys) {
        Err(e) if e.query.is_none() => {
            // The holder counts the failures of its own searches.
            if let Some(holder) = on.sides.holder {
                holder.failed(e.error.kind.name());
            }
            Err(e)
        }
        other => other,
    }
}

/// The vector side, as `vector_side` gives it, with no count of a
/// failure before the search. The embedding of the query runs here, on the
/// thread of the query.
fn vector_query(on: &Ranked<'_>, keys: &RoaringBitmap) -> Result<Side, SideError> {
    use TextErrorKind::{NoVector, Unavailable};
    let Ranked {
        view,
        query,
        clause,
        sides,
        policy,
        index,
        staged,
    } = *on;
    let store = sides.store;
    let policy = match policy {
        Ok(Some(p)) => p,
        Ok(None) => {
            return Err(SideError::new(
                Unavailable,
                "the catalog has no policy of vectors",
            ));
        }
        Err(why) => return Err(SideError::new(Unavailable, why.clone())),
    };
    let model = policy.models[0].as_str();
    match has_text_index(store, query.catalog, index) {
        Ok(true) => {}
        Ok(false) => {
            return Err(SideError::new(
                Unavailable,
                format!("the catalog has no text index {index} in zoe.text"),
            ));
        }
        Err(why) => return Err(SideError::new(Unavailable, why)),
    }
    let Some(holder) = sides.holder else {
        return Err(SideError::new(Unavailable, "the store has no vector index"));
    };
    let vector = match (&clause.query, clause.seed) {
        (Some(text), _) => {
            let Some(found) = sides.models.iter().find(|m| m.provider.model() == model) else {
                return Err(SideError::new(
                    Unavailable,
                    format!("the store has no provider of the model {model}"),
                ));
            };
            zoe_vectors::embed_query(&*found.provider, text)
                .map_err(|why| SideError::new(Unavailable, why))?
        }
        (None, Some(seed)) => {
            let live = live::read(store, query.catalog, index, model, seed, query.tid)
                .map_err(|e| SideError::new(Unavailable, e.to_string()))?;
            let rows = match live {
                live::Live::Vectors { rows, .. } => rows,
                _ => {
                    return Err(SideError::new(
                        NoVector,
                        format!("the seed {seed} has no live text with vectors of {model}"),
                    ));
                }
            };
            live::mean(&rows).ok_or_else(|| {
                SideError::new(
                    NoVector,
                    format!("the vectors of the seed {seed} have no mean"),
                )
            })?
        }
        (None, None) => return Err(SideError::new(Unavailable, "a vector clause with no query")),
    };
    let mut vector = vector;
    if !index::normalize(&mut vector) {
        return Err(SideError::new(
            Unavailable,
            "a query vector of length 0 or not finite",
        ));
    }
    let with_query = |kind: TextErrorKind, why: String| SideError {
        error: TextError::new(kind, why),
        query: Some(vector.clone()),
    };
    // The rids whose text the transaction gives leave the vector side.
    let mut prefilter = if staged.cleared {
        RoaringBitmap::new()
    } else {
        keys.clone()
    };
    let mut pending = 0u64;
    for (rid, text) in &staged.texts {
        let k = index::key(*rid);
        prefilter.remove(k);
        if let Some(text) = text
            && keys.contains(k)
        {
            let kind = policy
                .has_types()
                .then(|| view.str_value(TYPE_INDEX, *rid))
                .flatten();
            if policy.cuts(kind.as_deref(), text) {
                pending += 1;
            }
        }
    }
    if let Some(seed) = clause.seed {
        prefilter.remove(index::key(seed));
    }
    let mut hits = Vec::new();
    if !prefilter.is_empty() {
        let tokens = keys_of(&query.plan, SECURITY_INDEX);
        let types = keys_of(&query.plan, TYPE_INDEX);
        let answer = holder
            .search(&index::Query {
                catalog: query.catalog,
                index: Some(index),
                model: Some(model),
                vector: &vector,
                want: index::Want {
                    k: clause.depth,
                    passages: clause.passages,
                },
                prefilter: Prefilter::Rids(&prefilter),
                hints: Hints {
                    tokens: tokens.as_deref(),
                    types: types.as_deref(),
                },
                before: query.tid,
            })
            .map_err(|e| {
                let kind = match &e {
                    SearchError::Unavailable(_) | SearchError::Invalid(_) => Unavailable,
                    SearchError::Packed(_) => TextErrorKind::Packed,
                    SearchError::Cleared(_) => TextErrorKind::Cleared,
                    SearchError::Lag(_) => TextErrorKind::Lag,
                    SearchError::Unsupported(_) => TextErrorKind::Unsupported,
                };
                with_query(kind, e.why().to_owned())
            })?;
        pending += answer.pending;
        // A backend that gives a rid outside the prefilter gives a short
        // page, never a refused row.
        hits = answer
            .hits
            .into_iter()
            .filter(|h| prefilter.contains(index::key(h.rid)))
            .collect();
    }
    Ok(Side {
        hits,
        pending,
        query: vector,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> Wire {
        Wire::Str(v.into())
    }

    fn clause(items: Vec<(&str, Wire)>) -> Wire {
        let mut all = vec![(s("k"), s("e"))];
        all.extend(items.into_iter().map(|(k, v)| (s(k), v)));
        Wire::Map(all)
    }

    #[test]
    fn a_clause_reads_with_its_defaults() {
        let c = decode_clause(&clause(vec![("m", s("vector")), ("q", s("words"))]), false).unwrap();
        assert_eq!(c.mode, Mode::Vector);
        assert_eq!((c.depth, c.passages, c.constant), (DEPTH, 0, CONSTANT));
        let c = decode_clause(
            &clause(vec![
                ("m", s("hybrid")),
                ("q", s("words")),
                ("n", Wire::Int(1000)),
                ("ps", Wire::Int(16)),
                ("c", Wire::Int(1)),
                ("i", s("SearchableText")),
                ("seed", Wire::Nil),
                ("st", Wire::Nil),
            ]),
            true,
        )
        .unwrap();
        assert_eq!((c.depth, c.passages, c.constant), (1000, 16, 1));
        assert!(
            decode_clause(
                &clause(vec![("m", s("vector")), ("seed", Wire::Int(-3))]),
                false
            )
            .is_ok()
        );
        assert!(decode_clause(&clause(vec![("m", s("bm25")), ("ps", Wire::Int(3))]), true).is_ok());
    }

    #[test]
    fn a_clause_of_a_bad_form_gives_its_reason() {
        let q = || ("q", s("words"));
        for (items, has_text) in [
            (vec![("m", s("vector"))], false),
            (vec![("m", s("vector")), q(), ("seed", Wire::Int(1))], false),
            (vec![("m", s("vector")), q()], true),
            (vec![("m", s("hybrid")), q()], false),
            (vec![("m", s("hybrid"))], true),
            (vec![("m", s("hybrid")), q(), ("seed", Wire::Int(1))], true),
            (vec![("m", s("bm25"))], false),
            (vec![("m", s("bm25")), q()], true),
            (vec![("m", s("bm25")), ("seed", Wire::Int(1))], true),
            (vec![("m", s("other")), q()], false),
            (vec![q()], false),
            (vec![("m", s("vector")), q(), ("n", Wire::Int(0))], false),
            (vec![("m", s("vector")), q(), ("n", Wire::Int(1001))], false),
            (vec![("m", s("vector")), q(), ("ps", Wire::Int(17))], false),
            (vec![("m", s("vector")), q(), ("c", Wire::Int(0))], false),
            (vec![("m", s("vector")), q(), ("x", Wire::Nil)], false),
            (
                vec![("m", s("vector")), ("seed", Wire::Int(1 << 40))],
                false,
            ),
            (vec![("m", s("vector")), q(), ("i", s(""))], false),
            (vec![("m", s("vector")), q(), ("st", s("x"))], false),
        ] {
            assert!(
                decode_clause(&clause(items.clone()), has_text).is_err(),
                "{items:?}"
            );
        }
    }

    #[test]
    fn the_fusion_sums_the_reciprocal_ranks() {
        // 7: 1/61 + 1/62; 5: 1/62 + 1/61; 9: 1/63; 4: 1/63.
        let fused = fuse(&[7, 5, 9], &[5, 7, 4], 100, 60);
        let rids: Vec<i32> = fused.iter().map(|f| f.0).collect();
        assert_eq!(rids, vec![7, 5, 9, 4]);
        assert_eq!(fused[0].1, fused[1].1);
        assert!((fused[2].1 - 1.0 / 63.0).abs() < 1e-15);
        // The depth cuts each list.
        let cut = fuse(&[1, 2, 3], &[3, 2, 1], 1, 60);
        assert_eq!(cut, vec![(3, 1.0 / 61.0), (1, 1.0 / 61.0)]);
    }
}
