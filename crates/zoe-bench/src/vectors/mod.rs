//! `zoe-bench vectors`: the retrieval benchmark of the vectors (ADR 0073,
//! G2, G4 and G5). Each scenario is a client of `zoe serve` and starts no
//! server. The harness of `bench/vectors` starts the servers.
//!
//! - `agree` sends the same vector queries to three servers on copies of
//!   one store: the truth (`builtin` with its exact search only), `builtin`
//!   as it answers, and `qdrant`. It gives the recall at k of each backend
//!   against the truth, and the overlap of the two backends, for each
//!   prefilter (G2).
//! - `lag` reads the gauges of the follower of the vectors on the admin
//!   port during a write load, and gives their spread and the rate of
//!   commits (G4).
//! - `asof` runs readers at old and new tids during a write load, and
//!   compares each passage with the live text of its rid at the tid of its
//!   query (G5).
//!
//! A scenario gives one JSON object: an entry of `scenarios` in a document
//! of the family `vectors` (`bench/schema/vectors.schema.json`). It holds
//! numbers only: no query, no text and no address. A scenario that cannot
//! get an answer from its servers fails, and gives no number.

pub mod agree;
pub mod asof;
pub mod lag;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rmpv::Value;
use serde_json::{Map, Value as Json};
use zoe_client::{Client, Options, Tokio};
use zoe_core::{Flavour, Oid, Tid};
use zoe_wire::extension::{CATALOG_QUERY, KV, TEXT};

/// The durable namespace of the policies of the vectors (ADR 0071,
/// section 2).
pub const POLICY_NAMESPACE: &str = "zoe.vectors";

/// The text index of a policy that names none.
pub const DEFAULT_INDEX: &str = "SearchableText";

/// The time between two attempts while a server is not ready.
pub const RETRY: Duration = Duration::from_millis(500);

/// An error of a scenario.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A call of a client failed.
    #[error(transparent)]
    Client(#[from] zoe_client::Error),
    /// The scenario cannot give its numbers.
    #[error("{0}")]
    Run(String),
}

/// The catalog whose vectors a scenario queries.
#[derive(Clone, Debug)]
pub struct Policy {
    /// The oid of the `Catalog` object.
    pub catalog: Oid,
    /// The text index of the passages: the first index of the policy.
    pub index: String,
}

/// Open a connection to the storage `storage` of `addr`, with the
/// extensions of the catalog queries.
pub async fn connect(addr: SocketAddr, storage: &str) -> Result<Client, Error> {
    let options = Options {
        extensions: vec![KV.into(), CATALOG_QUERY.into(), TEXT.into()],
        ..Options::default()
    };
    Ok(Client::open(Arc::new(Tokio), addr, storage, &options).await?)
}

/// The policy of the vectors of the store of `client`. The store must hold
/// exactly one.
pub async fn policy(client: &Client) -> Result<Policy, Error> {
    let pairs = client
        .kv_scan(Flavour::Durable, POLICY_NAMESPACE, None, None, 2)
        .await?;
    let [(key, value)] = pairs.as_slice() else {
        return Err(Error::Run(format!(
            "the store holds {} policies of the vectors in {POLICY_NAMESPACE}, not one",
            pairs.len()
        )));
    };
    let Ok(bytes) = <[u8; 8]>::try_from(key.as_slice()) else {
        return Err(Error::Run(format!(
            "a key of {POLICY_NAMESPACE} is not the 8 bytes of an oid"
        )));
    };
    let json: Json = serde_json::from_slice(value)
        .map_err(|e| Error::Run(format!("the policy of the vectors is not JSON: {e}")))?;
    let index = json
        .get("indexes")
        .and_then(Json::as_array)
        .and_then(|indexes| indexes.first())
        .and_then(Json::as_str)
        .unwrap_or(DEFAULT_INDEX)
        .to_owned();
    Ok(Policy {
        catalog: Oid(u64::from_be_bytes(bytes)),
        index,
    })
}

/// Read the queries of the file `path`: one query on each line. Empty
/// lines do not count.
pub fn read_queries(path: &Path) -> Result<Vec<String>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let queries: Vec<String> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect();
    if queries.is_empty() {
        return Err(format!("{}: no query", path.display()));
    }
    Ok(queries)
}

fn s(text: &str) -> Value {
    Value::from(text)
}

fn map(items: Vec<(&str, Value)>) -> Value {
    Value::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect())
}

/// The vector clause of the text `query` in the mode `mode`, with the depth
/// `depth` and at most `passages` passages for each rid.
pub fn vector_clause(query: &str, mode: &str, depth: usize, passages: usize) -> Value {
    map(vec![
        ("k", s("e")),
        ("i", Value::Nil),
        ("q", s(query)),
        ("seed", Value::Nil),
        ("m", s(mode)),
        ("n", Value::from(depth as u64)),
        ("ps", Value::from(passages as u64)),
        ("c", Value::Nil),
        ("st", Value::Nil),
    ])
}

/// The clause that keeps the rows whose field or keyword index `index`
/// holds one of `values`.
pub fn keyword_clause(index: &str, values: &[String]) -> Value {
    map(vec![
        ("k", s("v")),
        ("i", s(index)),
        ("q", Value::Array(values.iter().map(|v| s(v)).collect())),
        ("and", Value::Boolean(false)),
        ("r", Value::Nil),
        ("not", Value::Array(vec![])),
    ])
}

/// The text clause of the word `word` on the text index `index`.
pub fn text_clause(index: &str, word: &str) -> Value {
    map(vec![
        ("k", s("t")),
        ("i", s(index)),
        (
            "q",
            map(vec![("n", s("atom")), ("w", Value::Array(vec![s(word)]))]),
        ),
        ("lg", Value::Nil),
        ("cl", Value::Array(vec![])),
        ("st", Value::Array(vec![])),
        ("set", Value::Nil),
    ])
}

/// A plan of `clauses`, with no sort and no column, whose passages cover
/// the first `rows` rids.
pub fn plan(clauses: Vec<Value>, rows: usize) -> Value {
    map(vec![
        ("c", Value::Array(clauses)),
        ("s", Value::Array(vec![])),
        ("l", Value::Nil),
        ("bs", Value::from(0)),
        ("bz", Value::Nil),
        ("cols", Value::Nil),
        ("rn", Value::from(rows as u64)),
    ])
}

/// Run `plan` on the catalog of `policy` at the snapshot of `tid`.
pub async fn query(
    client: &Client,
    policy: &Policy,
    tid: Tid,
    plan: Value,
) -> Result<Value, Error> {
    Ok(client
        .catalog_query(policy.catalog, Tid(tid.0 + 1), plan, Value::Nil)
        .await?)
}

/// The value of the key `key` of the reply map `reply`.
pub fn get<'a>(reply: &'a Value, key: &str) -> Option<&'a Value> {
    reply
        .as_map()?
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}

/// The failure of a reply: `e` with its kind, or `f` with its reason, and
/// the text of `why`.
pub fn failure(reply: &Value) -> Option<(&'static str, String, String)> {
    let why = || {
        get(reply, "why")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned()
    };
    for (key, form) in [("e", "error"), ("f", "refusal")] {
        if let Some(value) = get(reply, key) {
            let kind = value.as_str().unwrap_or("?").to_owned();
            return Some((form, kind, why()));
        }
    }
    None
}

/// The big-endian 32-bit integers of the bin `key` of `reply`.
fn integers(reply: &Value, key: &str) -> Vec<i32> {
    match get(reply, key) {
        Some(Value::Binary(bytes)) => bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| i32::from_be_bytes(*c))
            .collect(),
        _ => Vec::new(),
    }
}

/// The rids of a reply, in its order.
pub fn rids(reply: &Value) -> Vec<i32> {
    integers(reply, "r")
}

/// The scores of a reply, one for each rid, or none.
pub fn scores(reply: &Value) -> Vec<i32> {
    integers(reply, "sc")
}

/// The pending count of a reply: 0 when the reply gives none.
pub fn pending(reply: &Value) -> u64 {
    get(reply, "pd").and_then(Value::as_u64).unwrap_or(0)
}

/// The value of rank `p` (0 to 1) of `sorted`, by the nearest rank.
pub fn rank(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = (p * sorted.len() as f64).ceil() as usize;
    Some(sorted[rank.clamp(1, sorted.len()) - 1])
}

/// The p50, the p99 and the maximum of `values`: null for an empty set.
pub fn spread(values: &[f64]) -> Json {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mut out = Map::new();
    out.insert("p50".into(), rank(&sorted, 0.50).into());
    out.insert("p99".into(), rank(&sorted, 0.99).into());
    out.insert("max".into(), sorted.last().copied().into());
    Json::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_spread_takes_the_nearest_rank() {
        let values: Vec<f64> = (1..=200).map(f64::from).collect();
        let out = spread(&values);
        assert_eq!(out["p50"], 100.0);
        assert_eq!(out["p99"], 198.0);
        assert_eq!(out["max"], 200.0);
        assert_eq!(spread(&[])["p99"], Json::Null);
    }

    #[test]
    fn a_reply_gives_its_rids_its_scores_and_its_failure() {
        let reply = map(vec![
            ("tid", Value::Binary(vec![0; 8])),
            (
                "r",
                Value::Binary([7i32, -2].iter().flat_map(|r| r.to_be_bytes()).collect()),
            ),
            (
                "sc",
                Value::Binary([900i32, 10].iter().flat_map(|r| r.to_be_bytes()).collect()),
            ),
            ("pd", Value::from(3)),
        ]);
        assert_eq!(rids(&reply), vec![7, -2]);
        assert_eq!(scores(&reply), vec![900, 10]);
        assert_eq!(pending(&reply), 3);
        assert!(failure(&reply).is_none());
        let refused = map(vec![("f", s("plan")), ("why", s("two vector clauses"))]);
        assert_eq!(
            failure(&refused),
            Some((
                "refusal",
                "plan".to_owned(),
                "two vector clauses".to_owned()
            ))
        );
    }
}
