//! The scenario `asof`: the search as of a tid under a write load (ADR
//! 0073, sections 2 and 6, G5).
//!
//! Readers send vector queries for a fixed time, while another process
//! writes. A query alternates the modes `vector` and `hybrid`, and the
//! newest tid of its reader with an older tid that a reader saw before.
//! For each passage of a reply, the reader reads the live text of its rid
//! at the tid of the query with `text_info`. A passage is dead when the
//! rid has no live text at that tid, or when the passage is not the slice
//! of the live text between its offsets. G5 holds when no passage is dead.
//! A run that checks no passage fails.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rmpv::Value;
use serde_json::{Value as Json, json};
use zoe_client::Client;
use zoe_core::Tid;

use super::{
    Error, Policy, connect, failure, get, plan, policy, query, rids, text_clause, vector_clause,
};

/// The most tids that the readers keep for their queries at old tids.
const KEPT_TIDS: usize = 256;

/// The settings of `asof`.
#[derive(Clone, Debug)]
pub struct AsofSettings {
    /// The address of `zoe serve`.
    pub server: SocketAddr,
    /// The storage name.
    pub storage: String,
    /// The texts of the queries.
    pub queries: Vec<String>,
    /// The time of the readers, in seconds.
    pub seconds: f64,
    /// The readers, one connection each.
    pub readers: usize,
    /// The depth of each query, and the rids whose passages a reply gives.
    pub depth: usize,
    /// The most passages of each rid.
    pub passages: usize,
    /// The longest wait for the index before the readers start.
    pub ready_timeout: Duration,
}

/// What the readers counted.
#[derive(Debug, Default)]
struct Counts {
    queries: u64,
    answered: u64,
    passages: u64,
    dead: u64,
    tids: BTreeSet<u64>,
    refusals: BTreeMap<String, u64>,
    errors: BTreeMap<String, u64>,
}

impl Counts {
    fn add(&mut self, other: Counts) {
        self.queries += other.queries;
        self.answered += other.answered;
        self.passages += other.passages;
        self.dead += other.dead;
        self.tids.extend(other.tids);
        for (k, v) in other.refusals {
            *self.refusals.entry(k).or_default() += v;
        }
        for (k, v) in other.errors {
            *self.errors.entry(k).or_default() += v;
        }
    }
}

/// Run `asof` and return its entry of `scenarios`.
pub async fn asof(settings: AsofSettings) -> Result<Json, Error> {
    let first = connect(settings.server, &settings.storage).await?;
    let policy = policy(&first).await?;
    wait_ready(&first, &policy, &settings).await?;
    let seen = Arc::new(Mutex::new(vec![first.last_transaction().0]));
    let deadline = Instant::now() + Duration::from_secs_f64(settings.seconds);
    let mut handles = Vec::new();
    for reader in 0..settings.readers {
        let client = connect(settings.server, &settings.storage).await?;
        let (policy, settings, seen) = (policy.clone(), settings.clone(), seen.clone());
        handles.push(tokio::spawn(async move {
            read(client, policy, settings, seen, reader, deadline).await
        }));
    }
    let mut counts = Counts::default();
    for handle in handles {
        let done = handle
            .await
            .map_err(|e| Error::Run(format!("a reader failed: {e}")))??;
        counts.add(done);
    }
    if counts.passages == 0 {
        return Err(Error::Run(format!(
            "no reply of {} queries held a passage: nothing was checked",
            counts.queries
        )));
    }
    Ok(json!({
        "name": "asof",
        "seconds": settings.seconds,
        "readers": settings.readers,
        "queries": counts.queries,
        "answered": counts.answered,
        "tids": counts.tids.len(),
        "passages": counts.passages,
        "dead_passages": counts.dead,
        "refusals": counts.refusals,
        "errors": counts.errors,
    }))
}

/// Wait until a query of the vector mode gets an answer. Fail after the
/// ready timeout: a server that cannot reach its provider answers
/// `unavailable` until then, and a mirror that builds refuses with
/// `not_ready`.
async fn wait_ready(
    client: &Client,
    policy: &Policy,
    settings: &AsofSettings,
) -> Result<(), Error> {
    let started = Instant::now();
    let probe = plan(
        vec![vector_clause(
            &settings.queries[0],
            "vector",
            settings.depth,
            0,
        )],
        0,
    );
    loop {
        let reply = query(client, policy, client.last_transaction(), probe.clone()).await?;
        let why = match failure(&reply) {
            None => return Ok(()),
            Some(("error", kind, why)) if kind == "unavailable" => format!("unavailable: {why}"),
            Some(("refusal", kind, why)) if kind == "not_ready" => format!("not_ready: {why}"),
            Some((form, kind, why)) => {
                return Err(Error::Run(format!(
                    "the server answers the {form} {kind}: {why}"
                )));
            }
        };
        if started.elapsed() >= settings.ready_timeout {
            return Err(Error::Run(format!(
                "the vector index is not ready after {:.0} s: {why}",
                settings.ready_timeout.as_secs_f64()
            )));
        }
        tokio::time::sleep(super::RETRY).await;
    }
}

/// The first word of `text` in lower case, letters and digits only.
fn first_word(text: &str) -> Option<String> {
    text.split_whitespace()
        .map(|w| {
            w.chars()
                .filter(|c| c.is_alphanumeric())
                .flat_map(char::to_lowercase)
                .collect::<String>()
        })
        .find(|w| !w.is_empty())
}

/// One reader: its queries until `deadline`.
async fn read(
    client: Client,
    policy: Policy,
    settings: AsofSettings,
    seen: Arc<Mutex<Vec<u64>>>,
    reader: usize,
    deadline: Instant,
) -> Result<Counts, Error> {
    let mut counts = Counts::default();
    let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (reader as u64 + 1);
    let mut n = reader;
    while Instant::now() < deadline {
        let text = &settings.queries[n % settings.queries.len()];
        let word = first_word(text);
        let mode = if n % 2 == 1 && word.is_some() {
            "hybrid"
        } else {
            "vector"
        };
        // Half the queries go to the newest tid, half to a tid seen before.
        let tid = if (n / 2).is_multiple_of(2) {
            let tid = client.last_transaction().0;
            let mut seen = seen.lock().expect("the tids");
            if seen.last() != Some(&tid) {
                if seen.len() == KEPT_TIDS {
                    seen.remove(0);
                }
                seen.push(tid);
            }
            tid
        } else {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let seen = seen.lock().expect("the tids");
            seen[(state % seen.len() as u64) as usize]
        };
        n += 1;
        let mut clauses = Vec::new();
        if mode == "hybrid" {
            clauses.push(text_clause(&policy.index, word.as_deref().unwrap_or("")));
        }
        clauses.push(vector_clause(text, mode, settings.depth, settings.passages));
        let reply = query(&client, &policy, Tid(tid), plan(clauses, settings.depth)).await?;
        counts.queries += 1;
        counts.tids.insert(tid);
        match failure(&reply) {
            Some(("refusal", reason, _)) => *counts.refusals.entry(reason).or_default() += 1,
            Some((_, kind, _)) => *counts.errors.entry(kind).or_default() += 1,
            None => {
                counts.answered += 1;
                check(&client, &policy, tid, &reply, &mut counts).await?;
            }
        }
    }
    Ok(counts)
}

/// Compare each passage of `reply`, an answer at the snapshot of `tid`,
/// with the live text of its rid at that tid.
async fn check(
    client: &Client,
    policy: &Policy,
    tid: u64,
    reply: &Value,
    counts: &mut Counts,
) -> Result<(), Error> {
    let Some(Value::Array(lists)) = get(reply, "ps") else {
        return Ok(());
    };
    let mut live: HashMap<(String, i32), Option<String>> = HashMap::new();
    for (rid, list) in rids(reply).into_iter().zip(lists) {
        for passage in list.as_array().map(Vec::as_slice).unwrap_or(&[]) {
            let p = passage.as_array().map(Vec::as_slice).unwrap_or(&[]);
            let (Some(index), Some(start), Some(end), Some(text)) = (
                p.first().and_then(Value::as_str),
                p.get(2).and_then(Value::as_u64),
                p.get(3).and_then(Value::as_u64),
                p.get(5).and_then(Value::as_str),
            ) else {
                return Err(Error::Run("a passage of a reply has another form".into()));
            };
            let key = (index.to_owned(), rid);
            if !live.contains_key(&key) {
                let info = client
                    .text_info(policy.catalog, index, Tid(tid + 1), Some(rid))
                    .await?;
                if let Some((_, kind, _)) = failure(&info) {
                    *counts
                        .errors
                        .entry(format!("text_info {kind}"))
                        .or_default() += 1;
                    continue;
                }
                let text = get(&info, "text")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                live.insert(key.clone(), text);
            }
            counts.passages += 1;
            let slice = live[&key]
                .as_deref()
                .and_then(|live| live.get(start as usize..end as usize));
            if slice != Some(text) {
                counts.dead += 1;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_word_of_the_text_side_is_the_first_word_in_lower_case() {
        assert_eq!(first_word("  Bolt-on, Widget"), Some("bolton".into()));
        assert_eq!(first_word("... ?"), None);
    }
}
