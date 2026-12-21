//! The scenario `agree`: builtin and qdrant agree on the top k (ADR 0073,
//! section 9, G2).
//!
//! Three servers serve copies of one store: the truth, `builtin` with
//! `vector-graph-rows` above the rows of the store, so that it takes its
//! exact way at each prefilter; `builtin` as it answers; and `qdrant`.
//! Each query goes to each server in the mode `vector` with the depth k
//! and no passage, at the last tid of the server, inside each prefilter.
//! For each prefilter and each backend, the scenario gives the mean recall
//! at k against the truth, the recall under which 5 % of the queries
//! fall, and the recall of the worst query; for `builtin`, the queries
//! whose hits equal the truth, rid for rid; and the mean overlap of the
//! first k rids of the two backends. Two rids whose scores differ by at
//! most one unit (10^-6 of a cosine) can come in either order: so in a
//! recall and in an overlap, a hit that ties the last of the k hits of the
//! reference counts as a hit of the reference.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};
use zoe_client::Client;
use zoe_core::Tid;

use super::{
    Error, Policy, connect, failure, keyword_clause, pending, plan, policy, query, rids, scores,
    vector_clause,
};

/// A prefilter: no clause, or the rows whose field or keyword index holds
/// one of some values.
#[derive(Clone, Debug, PartialEq)]
pub struct Prefilter {
    /// The name of the prefilter in the result, such as `none` or `30%`.
    pub name: String,
    /// The index and its values, or `None` for every row.
    pub clause: Option<(String, Vec<String>)>,
}

impl Prefilter {
    /// Parse `NAME` (no clause) or `NAME=INDEX:VALUE[,VALUE...]`.
    pub fn parse(text: &str) -> Result<Prefilter, String> {
        let (name, clause) = match text.split_once('=') {
            None => (text, None),
            Some((name, rest)) => {
                let Some((index, values)) = rest.split_once(':') else {
                    return Err(format!("{text}: not NAME or NAME=INDEX:VALUE[,VALUE...]"));
                };
                let values: Vec<String> = values.split(',').map(str::to_owned).collect();
                if index.is_empty() || values.iter().any(String::is_empty) {
                    return Err(format!("{text}: an empty index or value"));
                }
                (name, Some((index.to_owned(), values)))
            }
        };
        if name.is_empty() {
            return Err(format!("{text}: an empty name"));
        }
        Ok(Prefilter {
            name: name.to_owned(),
            clause,
        })
    }
}

/// The settings of `agree`.
#[derive(Clone, Debug)]
pub struct AgreeSettings {
    /// The server of the truth.
    pub truth: SocketAddr,
    /// The server of `builtin` as it answers.
    pub builtin: SocketAddr,
    /// The server of `qdrant`.
    pub qdrant: SocketAddr,
    /// The storage name on each server.
    pub storage: String,
    /// The texts of the queries.
    pub queries: Vec<String>,
    /// The prefilters, in the order of the result.
    pub prefilters: Vec<Prefilter>,
    /// The k of the recall, and the depth of each query.
    pub k: usize,
    /// The longest wait for the index of each server.
    pub ready_timeout: Duration,
}

/// The hits of one query: the rids, best first, and their scores.
struct Hits {
    rids: Vec<i32>,
    scores: Vec<i32>,
}

/// One server and its name in the messages.
struct Backend {
    name: &'static str,
    client: Client,
    tid: Tid,
}

/// Run `agree` and return its entry of `scenarios`.
pub async fn agree(settings: AgreeSettings) -> Result<Json, Error> {
    let mut backends = Vec::new();
    for (name, addr) in [
        ("truth", settings.truth),
        ("builtin", settings.builtin),
        ("qdrant", settings.qdrant),
    ] {
        let client = connect(addr, &settings.storage).await?;
        let tid = client.last_transaction();
        backends.push(Backend { name, client, tid });
    }
    let policy = policy(&backends[0].client).await?;
    for backend in &backends {
        wait_ready(backend, &policy, &settings).await?;
    }
    let mut prefilters = Vec::new();
    for prefilter in &settings.prefilters {
        let rows = rows(&backends[0], &policy, prefilter).await?;
        let mut builtin = Vec::new();
        let mut qdrant = Vec::new();
        let mut overlaps = Vec::new();
        let mut equal = 0u64;
        for text in &settings.queries {
            let truth = hits(&backends[0], &policy, prefilter, text, settings.k).await?;
            let b = hits(&backends[1], &policy, prefilter, text, settings.k).await?;
            let q = hits(&backends[2], &policy, prefilter, text, settings.k).await?;
            builtin.push(recall(&b, &truth, settings.k));
            qdrant.push(recall(&q, &truth, settings.k));
            overlaps.push(overlap(&b, &q, settings.k));
            if same(&b, &truth) {
                equal += 1;
            }
        }
        let mut builtin_measures = measures(&builtin);
        builtin_measures["equal"] = equal.into();
        prefilters.push(json!({
            "name": prefilter.name,
            "rows": rows,
            "builtin": builtin_measures,
            "qdrant": measures(&qdrant),
            "overlap": mean(&overlaps),
        }));
    }
    Ok(json!({
        "name": "agree",
        "queries": settings.queries.len(),
        "k": settings.k,
        "prefilters": prefilters,
    }))
}

/// The plan of the query `text` inside `prefilter`, with the depth `k`.
fn plan_of(prefilter: &Prefilter, text: &str, k: usize) -> rmpv::Value {
    let mut clauses = Vec::new();
    if let Some((index, values)) = &prefilter.clause {
        clauses.push(keyword_clause(index, values));
    }
    clauses.push(vector_clause(text, "vector", k, 0));
    plan(clauses, 0)
}

/// Wait until the index of `backend` answers with no pending text. Fail
/// after the ready timeout: a server that cannot reach its provider or
/// Qdrant answers `unavailable` until then, and a mirror that builds
/// refuses with `not_ready`.
async fn wait_ready(
    backend: &Backend,
    policy: &Policy,
    settings: &AgreeSettings,
) -> Result<(), Error> {
    let started = Instant::now();
    let none = Prefilter {
        name: "none".into(),
        clause: None,
    };
    let probe = plan_of(&none, &settings.queries[0], settings.k);
    loop {
        let reply = query(&backend.client, policy, backend.tid, probe.clone()).await?;
        let why = match failure(&reply) {
            None if pending(&reply) == 0 => return Ok(()),
            None => format!("{} texts wait for their vectors", pending(&reply)),
            Some(("error", kind, why)) if kind == "unavailable" => format!("unavailable: {why}"),
            Some(("refusal", kind, why)) if kind == "not_ready" => format!("not_ready: {why}"),
            Some((form, kind, why)) => {
                return Err(Error::Run(format!(
                    "the {} server answers the {form} {kind}: {why}",
                    backend.name
                )));
            }
        };
        if started.elapsed() >= settings.ready_timeout {
            return Err(Error::Run(format!(
                "the index of the {} server is not ready after {:.0} s: {why}",
                backend.name,
                settings.ready_timeout.as_secs_f64()
            )));
        }
        tokio::time::sleep(super::RETRY).await;
    }
}

/// The rows of `prefilter`: the actual result count of its clause, or the
/// documents of the text index with no clause.
async fn rows(backend: &Backend, policy: &Policy, prefilter: &Prefilter) -> Result<u64, Error> {
    let reply = match &prefilter.clause {
        Some((index, values)) => {
            let plan = plan(vec![keyword_clause(index, values)], 0);
            query(&backend.client, policy, backend.tid, plan).await?
        }
        None => {
            backend
                .client
                .text_info(policy.catalog, &policy.index, Tid(backend.tid.0 + 1), None)
                .await?
        }
    };
    if let Some((form, kind, why)) = failure(&reply) {
        return Err(Error::Run(format!(
            "the rows of the prefilter {}: the {form} {kind}: {why}",
            prefilter.name
        )));
    }
    let key = if prefilter.clause.is_some() {
        "a"
    } else {
        "docs"
    };
    super::get(&reply, key)
        .and_then(rmpv::Value::as_u64)
        .ok_or_else(|| {
            Error::Run(format!(
                "the rows of the prefilter {}: no count",
                prefilter.name
            ))
        })
}

/// The hits of the query `text` on `backend`. A failure or a pending text
/// fails the scenario: a recall needs a full answer.
async fn hits(
    backend: &Backend,
    policy: &Policy,
    prefilter: &Prefilter,
    text: &str,
    k: usize,
) -> Result<Hits, Error> {
    let reply = query(
        &backend.client,
        policy,
        backend.tid,
        plan_of(prefilter, text, k),
    )
    .await?;
    if let Some((form, kind, why)) = failure(&reply) {
        return Err(Error::Run(format!(
            "the {} server answers the {form} {kind} in the prefilter {}: {why}",
            backend.name, prefilter.name
        )));
    }
    if pending(&reply) > 0 {
        return Err(Error::Run(format!(
            "the {} server has {} texts that wait for their vectors",
            backend.name,
            pending(&reply)
        )));
    }
    let mut rids = rids(&reply);
    let mut scores = scores(&reply);
    rids.truncate(k);
    scores.truncate(k);
    Ok(Hits { rids, scores })
}

/// The hits of `got` that `reference` holds, or that tie its last hit:
/// a score at most one unit under the last score of a full `reference`
/// (`k` hits). Rids with the same score can come in either order, so at
/// the last place either rid is a hit of the top k.
fn shared(got: &Hits, reference: &Hits, k: usize) -> usize {
    let last = (reference.rids.len() >= k && reference.scores.len() == reference.rids.len())
        .then(|| reference.scores.last().copied())
        .flatten();
    got.rids
        .iter()
        .enumerate()
        .filter(|(i, rid)| {
            reference.rids.contains(rid)
                || last
                    .zip(got.scores.get(*i))
                    .is_some_and(|(last, score)| i64::from(*score) >= i64::from(last) - 1)
        })
        .count()
}

/// The recall of `got` against `truth`, with the depth `k`: the share of
/// the hits of `truth` that `got` finds, where a hit that ties the last
/// hit of `truth` counts as found. 1 for an empty truth.
fn recall(got: &Hits, truth: &Hits, k: usize) -> f64 {
    if truth.rids.is_empty() {
        return 1.0;
    }
    let found = shared(got, truth, k).min(truth.rids.len());
    found as f64 / truth.rids.len() as f64
}

/// The share of the hits of `b` that `a` holds, with the depth `k`, where a
/// hit that ties the last hit of `a` counts as held. 1 for two empty
/// lists.
fn overlap(a: &Hits, b: &Hits, k: usize) -> f64 {
    let n = a.rids.len().max(b.rids.len());
    if n == 0 {
        return 1.0;
    }
    shared(b, a, k).min(n) as f64 / n as f64
}

/// True when `got` equals `truth` rid for rid, where a rid can differ at a
/// place whose two scores differ by at most one unit.
fn same(got: &Hits, truth: &Hits) -> bool {
    got.rids.len() == truth.rids.len()
        && got.scores.len() == truth.scores.len()
        && (0..got.rids.len()).all(|i| {
            got.rids[i] == truth.rids[i]
                || got
                    .scores
                    .get(i)
                    .zip(truth.scores.get(i))
                    .is_some_and(|(a, b)| (i64::from(*a) - i64::from(*b)).abs() <= 1)
        })
}

fn mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    Some(values.iter().sum::<f64>() / values.len() as f64)
}

/// The measures of the recalls of one backend at one prefilter.
fn measures(recalls: &[f64]) -> Json {
    let mut sorted = recalls.to_vec();
    sorted.sort_by(f64::total_cmp);
    json!({
        "mean_recall": mean(recalls),
        "p5_recall": sorted.get(sorted.len() / 20).copied(),
        "worst_recall": sorted.first().copied(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prefilter_has_a_name_and_an_optional_clause() {
        assert_eq!(
            Prefilter::parse("none"),
            Ok(Prefilter {
                name: "none".into(),
                clause: None
            })
        );
        assert_eq!(
            Prefilter::parse("30%=Creator:c30,c1"),
            Ok(Prefilter {
                name: "30%".into(),
                clause: Some(("Creator".into(), vec!["c30".into(), "c1".into()]))
            })
        );
        assert!(Prefilter::parse("30%=Creator:c30,").is_err());
        assert!(Prefilter::parse("30%=Subject").is_err());
        assert!(Prefilter::parse("=Subject:x").is_err());
    }

    fn hits(rids: &[i32], scores: &[i32]) -> Hits {
        Hits {
            rids: rids.to_vec(),
            scores: scores.to_vec(),
        }
    }

    #[test]
    fn the_recall_and_the_overlap_count_shared_rids() {
        let truth = hits(&[1, 2, 5, 6], &[900, 800, 700, 600]);
        let got = hits(&[1, 2, 3, 4], &[900, 800, 500, 400]);
        assert_eq!(recall(&got, &truth, 4), 0.5);
        assert_eq!(recall(&hits(&[], &[]), &hits(&[], &[]), 4), 1.0);
        let a = hits(&[1, 2, 3], &[900, 800, 700]);
        let b = hits(&[3, 2, 9], &[700, 800, 600]);
        assert_eq!(overlap(&a, &b, 3), 2.0 / 3.0);
        assert_eq!(overlap(&hits(&[], &[]), &hits(&[], &[]), 3), 1.0);
    }

    #[test]
    fn a_hit_that_ties_the_last_hit_of_the_truth_counts() {
        let truth = hits(&[1, 2, 3], &[900, 800, 800]);
        // Rid 4 has the score of rid 3, the last hit of the truth.
        let got = hits(&[1, 2, 4], &[900, 800, 800]);
        assert_eq!(recall(&got, &truth, 3), 1.0);
        assert_eq!(overlap(&truth, &got, 3), 1.0);
        // One unit under the last score is a tie; two units are not.
        let near = hits(&[1, 2, 4], &[900, 800, 799]);
        assert_eq!(recall(&near, &truth, 3), 1.0);
        let under = hits(&[1, 2, 4], &[900, 800, 798]);
        assert_eq!(recall(&under, &truth, 3), 2.0 / 3.0);
        // A truth with fewer than k hits holds every row: no tie.
        let short = hits(&[1, 2], &[900, 800]);
        let other = hits(&[1, 4], &[900, 800]);
        assert_eq!(recall(&other, &short, 3), 0.5);
    }

    #[test]
    fn two_rids_with_the_same_score_can_swap() {
        let truth = Hits {
            rids: vec![1, 2, 3],
            scores: vec![900, 800, 800],
        };
        let swapped = Hits {
            rids: vec![1, 3, 2],
            scores: vec![900, 801, 800],
        };
        assert!(same(&swapped, &truth));
        let other = Hits {
            rids: vec![1, 4, 3],
            scores: vec![900, 700, 800],
        };
        assert!(!same(&other, &truth));
    }

    #[test]
    fn the_measures_give_the_mean_the_low_end_and_the_worst() {
        let recalls: Vec<f64> = (0..100).map(|i| if i < 5 { 0.5 } else { 1.0 }).collect();
        let out = measures(&recalls);
        assert_eq!(out["mean_recall"], 0.975);
        // Five queries of a hundred fall under 1.
        assert_eq!(out["p5_recall"], 1.0);
        assert_eq!(out["worst_recall"], 0.5);
    }
}
