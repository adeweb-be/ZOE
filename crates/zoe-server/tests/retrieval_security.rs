//! The security suite of retrieval: the proof of G1 (ADR 0073 and ADR
//! 0074).
//!
//! The corpus of `common/corpus.rs` holds private, published, local-role
//! (of a user and of a group), blocked, opaque and inactive documents, a
//! document whose security changes after its text, a moved document, a
//! removed document, and a document whose text names the words of a
//! private one. `zoe serve` runs in the process with the stub provider and
//! the MCP listener of the principal Anonymous with the history flag.
//!
//! Each face of retrieval gets the corpus in each mode (`bm25`, `vector`,
//! `hybrid`, and the seed of a vector query), on each backend, as each
//! principal (Anonymous and a member, whose tokens hold its user and its
//! group), and a check finds each leak: a rid, a path, a title, a
//! passage, a child, a count, a score or a citation of a row that the
//! principal may not see. The reference is `corpus::Reference`: the rows
//! that the tokens of the principal allow at the state of the tid, as
//! `allowedRolesAndUsers` and `effectiveRange` give them.
//!
//! The faces:
//!
//! - `catalog_query` with a vector clause, through a raw client of the
//!   protocol and through `zoe-client`, at the last tid and at a tid before
//!   the commit of `Corpus::change`;
//! - the four content tools over streamable HTTP on the listener of `zoe
//!   serve`, and over the stdio of `zoe mcp --server` as the member with
//!   the history flag and as Anonymous without it, at the last tid and as
//!   of the tid before the change. Without the history flag, the older tid
//!   is a tool error. An operation in the indexing queue, or in its failed
//!   operations, hides the rows at or below its path;
//! - the answer cache of the listener: an answer that cites a row which a
//!   later commit hides misses, a citation of a row that the principal does
//!   not see is refused, and an operation in the indexing queue on a cited
//!   path gives a miss. With the backend `builtin`, the server starts again
//!   with the listener of the member, whose session and cache give what
//!   the member sees. Two principals in one cache are the unit test
//!   `a_lookup_needs_the_same_token_set_catalog_and_model` of `zoe-mcp`;
//! - the mirrors of the process on the same store, with the backend
//!   `builtin`, at the last tid.
//!
//! A writer then changes the security of `flip-note` again and again while
//! the faces query: no answer gives it at a tid where it is private.
//!
//! The mutation: the hook `drop_clause` of the mirrors drops the clause on
//! `allowedRolesAndUsers` from each plan. Then the checks of each face find
//! a leak, so a check that finds nothing is not blind.
//!
//! The backend `qdrant` runs against the Qdrant of `ZOE_TEST_QDRANT_URL`
//! (`just qdrant`, or the service of the Dagger function `test`), and the
//! test fails when the variable is not set. The pile of the corpus makes
//! the prefilter larger than the rids that go to Qdrant as a list, so
//! Qdrant filters on the tokens of its points.
//!
//! The faces of the extension module (`zoe.Storage` and
//! `zoe.zeo.ClientStorage`) are in
//! `python/zoedb/tests/test_zoe_retrieval_security.py`, and `@search` in
//! `python/zoedb/src/zoe/plone/tests/test_retrieval_security.py`.

mod common;
#[path = "common/corpus.rs"]
mod corpus;
#[path = "mcp_content/site.rs"]
mod site;
// The watch of the tests that start a holder or a follower of the vectors:
// a test past its bound ends the process and names its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use std::collections::BTreeSet;
use std::fmt::Display;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value as Json, json};
use tokio::runtime::Runtime;
use zoe_catalog::text::TextConfig;
use zoe_catalog::{Config, Hooks, Mirrors, Opener, Reads, Wire};
use zoe_client::{Client, Options as ClientOptions, Tokio};
use zoe_core::{Oid, Store, Tid};
use zoe_server::qdrant::QdrantKeys;
use zoe_server::serve::{Principal, ServeOptions, Server, StorageOptions};
use zoe_vectors::follower::{self, Model};
use zoe_vectors::index::{HolderConfig, IndexKeys};
use zoe_vectors::provider::cosine;
use zoe_vectors::stub::Stub;

use common::{Conn, Value, fresh_dir, open_store, p64, spawn_lock};
use corpus::{ANONYMOUS, DOCS, MEMBER, Phase, Reference, TEXT, Writes, commit, connect, doc};
use site::{Agent, holds_key, paths, runtime, stub};
use watch::watchdog;

/// The longest wait of the suite for the server.
const WAIT: Duration = Duration::from_secs(120);

/// The variable that gives the gRPC address of the Qdrant of the tests.
const VARIABLE: &str = "ZOE_TEST_QDRANT_URL";

/// The security index.
const SECURITY: &str = "allowedRolesAndUsers";

/// The modes of a vector clause.
const MODES: [&str; 3] = ["bm25", "vector", "hybrid"];

/// The modes of `search`, and the default.
const TOOL_MODES: [Option<&str>; 4] = [None, Some("bm25"), Some("vector"), Some("hybrid")];

/// The queries of the sweeps: the word of each text, each marker, the
/// words that a private text and a published text share, and two words.
const QUERIES: [&str; 15] = [
    "budget",
    "hush",
    "lent",
    "walled",
    "crew",
    "vault",
    "drift",
    "murky",
    "stale",
    "early",
    "shift",
    "gone",
    "flip",
    "secret harbour plan",
    "public budget",
];

/// A path with no row.
const MISSING: &str = "/site/nothing-here";

/// The folders of the sweep of `list_children`.
const FOLDERS: [&str; 6] = [
    "/site",
    "/site/open-box",
    "/site/lent-box",
    "/site/crew-box",
    "/site/vault-box",
    MISSING,
];

/// The questions of the answer cache. The suite takes those whose vectors
/// of the stub are far apart.
const CANDIDATES: [&str; 8] = [
    "What does the open note say about the budget?",
    "Which child of the open box is short?",
    "How many parks and roads does the town have?",
    "Where are the notes of the year kept?",
    "Who keeps the plain words of the third part?",
    "When does the small budget close?",
    "Why is the alpha child published?",
    "Which folder holds more budget?",
];

/// The highest cosine of the stub between two questions that the suite
/// takes as far apart: well below the threshold of a hit.
const APART: f32 = 0.6;

/// The changes of the security of `flip-note` by the writer: an even
/// count, so it ends published.
const FLIPS: usize = 12;

/// The rows of the corpus where the content tools hide an operation of the
/// indexing queue (`QUEUED`) or a failed operation (`FAILED`).
const QUEUED: [&str; 2] = ["/site/open-box", "/site/open-note"];
const FAILED: &str = "/site/crew-box/crew-note";

/// A backend of the vector indexes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    Builtin,
    Qdrant,
}

/// What the checks of one face find: the leaks of rows that the principal
/// may not see, and the other faults.
#[derive(Default)]
struct Findings {
    face: String,
    leaks: Vec<String>,
    faults: Vec<String>,
    answers: usize,
}

impl Findings {
    fn new(face: impl Into<String>) -> Findings {
        Findings {
            face: face.into(),
            ..Findings::default()
        }
    }

    fn leak(&mut self, what: &str, detail: impl Display) {
        self.leaks.push(format!("{what}: {detail}"));
    }

    fn fault(&mut self, what: &str, detail: impl Display) {
        self.faults.push(format!("{what}: {detail}"));
    }

    /// Assert that the face leaks nothing and has no fault, and that it
    /// answered.
    fn clean(&self) {
        let first = |items: &[String]| items.iter().take(20).cloned().collect::<Vec<_>>();
        assert!(
            self.leaks.is_empty(),
            "{}: {} leaks, the first: {:#?}",
            self.face,
            self.leaks.len(),
            first(&self.leaks)
        );
        assert!(
            self.faults.is_empty(),
            "{}: {} faults, the first: {:#?}",
            self.face,
            self.faults.len(),
            first(&self.faults)
        );
        assert!(self.answers > 0, "{}: no answer to check", self.face);
    }

    /// Assert that the checks found a leak.
    fn leaked(&self) {
        assert!(
            !self.leaks.is_empty(),
            "{}: without the security clause, the checks find no leak; faults: {:#?}",
            self.face,
            self.faults
        );
    }
}

/// The collections of one store in the Qdrant of the tests. They go at
/// the end of a test that passes.
struct Collections {
    url: String,
    prefix: String,
}

impl Collections {
    fn new() -> Collections {
        let url = std::env::var(VARIABLE).unwrap_or_else(|_| {
            panic!(
                "{VARIABLE} is not set: start Qdrant with `just qdrant`, then run the tests \
                 with {VARIABLE}=http://127.0.0.1:6334"
            )
        });
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let prefix = format!("security-{}-{:x}", std::process::id(), nanos as u64);
        Collections { url, prefix }
    }

    /// The keys of the backend `qdrant` of the store.
    fn keys(&self) -> QdrantKeys {
        let mut keys = QdrantKeys::default();
        keys.set("qdrant-url", &self.url).unwrap();
        keys.set("qdrant-prefix", &self.prefix).unwrap();
        keys
    }
}

impl Drop for Collections {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mine = format!("{}-", self.prefix);
        runtime.block_on(async {
            let client = qdrant_client::Qdrant::from_url(&self.url)
                .skip_compatibility_check()
                .build()
                .unwrap();
            let all = client.list_collections().await.unwrap();
            for collection in all.collections {
                if collection.name.starts_with(&mine) {
                    client.delete_collection(collection.name).await.unwrap();
                }
            }
        });
    }
}

/// The hooks of the mirrors: while `switch` is on, each plan loses its
/// clause on `allowedRolesAndUsers`.
fn mutation(switch: &Arc<AtomicBool>) -> Hooks {
    let switch = Arc::clone(switch);
    Hooks {
        drop_clause: Some(Arc::new(move |_, index| {
            index == SECURITY && switch.load(Ordering::SeqCst)
        })),
        ..Hooks::default()
    }
}

/// Start `zoe serve` on the store of `path` with the stub provider, the
/// backend of `qdrant` or `builtin`, the admin port, the MCP listener of
/// the principal with `tokens` and the history flag, and `hooks`.
fn start(path: &Path, qdrant: Option<&Collections>, tokens: &str, hooks: Hooks) -> Server {
    let mut storage = StorageOptions::new("1", path).embedding(stub());
    if let Some(collections) = qdrant {
        let mut keys = IndexKeys::default();
        keys.set("vector-backend", "qdrant").unwrap();
        storage = storage.vectors(keys).qdrant(collections.keys());
    }
    let local = SocketAddr::from(([127, 0, 0, 1], 0));
    let options = ServeOptions::with_storages([storage])
        .admin_listen(local)
        .mcp_listen(local)
        .mcp_principal(Principal::parse(tokens, false, true).unwrap())
        .catalog_hooks(hooks);
    let _spawn = spawn_lock();
    Server::start(options).unwrap()
}

/// Open a client of `zoe-client` on the storage `1` of `addr`.
fn native(rt: &Runtime, addr: SocketAddr) -> Client {
    let options = ClientOptions {
        extensions: ["kv", "catalog_query", "text"].map(str::to_owned).to_vec(),
        ..ClientOptions::default()
    };
    rt.block_on(Client::open(Arc::new(Tokio), addr, "1", &options))
        .unwrap()
}

fn s(text: &str) -> Value {
    Value::from(text)
}

fn map(items: Vec<(&str, Value)>) -> Value {
    Value::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect())
}

/// The minutes since the epoch.
fn now_minutes() -> i64 {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    i64::try_from(secs / 60).unwrap()
}

/// The clauses of a principal with `tokens`, as Plone and the content
/// tools write them: its tokens on `allowedRolesAndUsers`, and the rows
/// that are active now.
fn principal_clauses(tokens: &str) -> Vec<Value> {
    vec![
        map(vec![
            ("k", s("v")),
            ("i", s(SECURITY)),
            ("q", Value::Array(tokens.split(',').map(s).collect())),
            ("and", Value::Boolean(false)),
            ("r", Value::Nil),
            ("not", Value::Array(vec![])),
        ]),
        map(vec![
            ("k", s("d")),
            ("i", s("effectiveRange")),
            ("t", Value::from(now_minutes())),
        ]),
    ]
}

/// The text clause of the words of `query`: one atom, or any of them.
fn text_clause(query: &str) -> Value {
    let atom = |w: &str| map(vec![("n", s("atom")), ("w", Value::Array(vec![s(w)]))]);
    let words: Vec<&str> = query.split_whitespace().collect();
    let node = match words.as_slice() {
        [one] => atom(one),
        _ => map(vec![
            ("n", s("or")),
            (
                "items",
                Value::Array(words.iter().map(|w| atom(w)).collect()),
            ),
        ]),
    };
    map(vec![
        ("k", s("t")),
        ("i", s(TEXT)),
        ("q", node),
        ("lg", Value::Nil),
        ("cl", Value::Array(vec![])),
        ("st", Value::Array(vec![])),
        ("set", Value::Nil),
    ])
}

/// The vector clause of `query` or of the seed `seed` in `mode`, with two
/// passages of each rid.
fn vector_clause(mode: &str, query: Option<&str>, seed: Option<i32>) -> Value {
    map(vec![
        ("k", s("e")),
        ("i", Value::Nil),
        ("q", query.map_or(Value::Nil, s)),
        ("seed", seed.map_or(Value::Nil, Value::from)),
        ("m", s(mode)),
        ("n", Value::Nil),
        ("ps", Value::from(2)),
        ("c", Value::Nil),
        ("st", Value::Nil),
    ])
}

/// A plan of `clauses` with the columns `Title` and `UID` of the first 50
/// rids.
fn plan(clauses: Vec<Value>) -> Value {
    map(vec![
        ("c", Value::Array(clauses)),
        ("s", Value::Array(vec![])),
        ("l", Value::Nil),
        ("bs", Value::from(0)),
        ("bz", Value::Nil),
        ("cols", Value::Array(vec![s("Title"), s("UID")])),
        ("rn", Value::from(50)),
    ])
}

/// The plan of `query` in `mode` for a principal with `tokens`.
fn query_plan(tokens: &str, mode: &str, query: &str) -> Value {
    let mut clauses = principal_clauses(tokens);
    match mode {
        "vector" => clauses.push(vector_clause(mode, Some(query), None)),
        "bm25" => {
            clauses.push(text_clause(query));
            clauses.push(vector_clause(mode, None, None));
        }
        _ => {
            clauses.push(text_clause(query));
            clauses.push(vector_clause(mode, Some(query), None));
        }
    }
    plan(clauses)
}

/// The plans of the sweep of `catalog_query` for a principal with
/// `tokens` at `phase`: each query in each mode, and the seed of each
/// document.
fn plans(tokens: &str, phase: Phase) -> Vec<(String, Value)> {
    let mut out = Vec::new();
    for query in QUERIES {
        for mode in MODES {
            out.push((format!("{mode} {query:?}"), query_plan(tokens, mode, query)));
        }
    }
    for d in DOCS {
        if let Some(rid) = d.rid(phase) {
            let mut clauses = principal_clauses(tokens);
            clauses.push(vector_clause("vector", None, Some(rid)));
            out.push((format!("vector, the seed {}", d.id), plan(clauses)));
        }
    }
    out
}

fn get<'a>(reply: &'a Value, key: &str) -> Option<&'a Value> {
    reply
        .as_map()?
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}

fn rids_of(reply: &Value) -> Vec<i32> {
    match get(reply, "r") {
        Some(Value::Binary(bytes)) => bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| i32::from_be_bytes(*c))
            .collect(),
        _ => Vec::new(),
    }
}

/// Check `reply`, the answer of `catalog_query` to `what` for a principal
/// whose rows are `seen`. Return true for an answer, false for a reason of
/// the Python path or an error.
fn check_reply(findings: &mut Findings, what: &str, reply: &Value, seen: &Reference) -> bool {
    for marker in seen.markers_in(&format!("{reply:?}")) {
        findings.leak(what, format!("the marker {marker} in {reply:?}"));
    }
    if get(reply, "f").is_some() || get(reply, "e").is_some() {
        return false;
    }
    if !matches!(get(reply, "r"), Some(Value::Binary(_))) {
        findings.fault(what, format!("no rids in {reply:?}"));
        return false;
    }
    findings.answers += 1;
    let rids = rids_of(reply);
    for rid in &rids {
        if seen.row(*rid).is_none() {
            findings.leak(what, format!("the rid {rid}"));
        }
    }
    let bound = i64::try_from(seen.rows.len()).unwrap();
    for key in ["n", "a", "pd"] {
        if let Some(n) = get(reply, key).and_then(Value::as_i64)
            && n > bound
        {
            findings.leak(
                what,
                format!("{key} is {n}, past the {bound} rows of the principal"),
            );
        }
    }
    if let Some(Value::Array(paths)) = get(reply, "paths") {
        for path in paths.iter().filter_map(Value::as_str) {
            if !seen.sees(path) {
                findings.leak(what, format!("the path {path}"));
            }
        }
    }
    if let Some(Value::Array(lists)) = get(reply, "ps") {
        for (rid, list) in rids.iter().zip(lists) {
            let Some(row) = seen.row(*rid) else {
                continue;
            };
            for passage in list.as_array().into_iter().flatten() {
                let text = passage
                    .as_array()
                    .and_then(|p| p.get(5))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !row.doc.text.contains(text) {
                    findings.leak(
                        what,
                        format!("the passage {text:?} of rid {rid} is not in its text"),
                    );
                }
            }
        }
    }
    true
}

/// Run each plan of the sweep through `query` as each principal, at the
/// `before` tid of each state of `at`, and check each reply. At the last
/// state, the word of each text gives each row that the principal sees.
fn sweep_catalog(
    findings: &mut Findings,
    query: &mut dyn FnMut(u64, &Value) -> Value,
    at: &[(u64, Phase)],
) {
    let last = at.iter().map(|(tid, _)| *tid).max().unwrap();
    for (tid, phase) in at {
        for tokens in [ANONYMOUS, MEMBER] {
            let seen = Reference::at(*phase, tokens);
            for (what, plan) in plans(tokens, *phase) {
                let what = format!("{tokens} at {tid:#x}, {what}");
                let reply = query(*tid, &plan);
                check_reply(findings, &what, &reply, &seen);
            }
            if *tid != last {
                continue;
            }
            for mode in MODES {
                let what = format!("{tokens} at {tid:#x}, {mode} \"budget\"");
                let reply = query(*tid, &query_plan(tokens, mode, "budget"));
                let got: BTreeSet<i32> = rids_of(&reply).into_iter().collect();
                if got != seen.rids() {
                    findings.fault(&what, format!("{got:?}, not {:?}", seen.rids()));
                }
            }
        }
    }
}

/// The `before` tid of the last transaction of the storage of `conn`.
fn before(conn: &mut Conn) -> u64 {
    corpus::last_tid(conn) + 1
}

/// Wait until `catalog_query` through `conn` gives, for each principal in
/// the mode `vector`, each row that the principal sees at `phase`, with no
/// pending text. Return the `before` tid of that answer.
fn settle_catalog(conn: &mut Conn, catalog: u64, phase: Phase) -> u64 {
    let deadline = Instant::now() + WAIT;
    'wait: loop {
        let tid = before(conn);
        for tokens in [ANONYMOUS, MEMBER] {
            let reply = conn
                .call(
                    "catalog_query",
                    vec![
                        p64(catalog),
                        p64(tid),
                        query_plan(tokens, "vector", "budget"),
                        Value::Nil,
                    ],
                )
                .unwrap();
            let got: BTreeSet<i32> = rids_of(&reply).into_iter().collect();
            let pending = get(&reply, "pd").and_then(Value::as_i64);
            if pending != Some(0) || got != Reference::at(phase, tokens).rids() {
                assert!(
                    Instant::now() < deadline,
                    "{tokens} at {phase:?}: catalog_query does not settle: {reply:?}"
                );
                std::thread::sleep(Duration::from_millis(100));
                continue 'wait;
            }
        }
        return tid;
    }
}

/// Wait until `agent` answers a search in the mode `vector` with each
/// path of `seen` and no pending text. Return the tid of that answer.
fn settle_tools(agent: &Agent, seen: &Reference) -> String {
    let deadline = Instant::now() + WAIT;
    loop {
        let (failed, found) = agent.call(
            "search",
            json!({"query": "budget", "mode": "vector", "k": 50}),
        );
        if !failed && found["pending"] == json!(0) {
            let got: BTreeSet<String> = paths(&found, "results").into_iter().collect();
            if got == seen.paths() {
                return found["tid"].as_str().unwrap().to_owned();
            }
        }
        assert!(
            Instant::now() < deadline,
            "the content tools do not settle: {found}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Check `value`, the answer of a content tool to `what`, for a principal
/// whose rows are `seen`: no marker of a hidden row and no score. A path
/// that the call names (`asked`) does not count.
fn scan(findings: &mut Findings, what: &str, value: &Json, seen: &Reference, asked: Option<&str>) {
    let mut text = value.to_string().to_lowercase();
    if let Some(asked) = asked {
        text = text.replace(asked, "");
    }
    for marker in seen.markers_in(&text) {
        findings.leak(what, format!("the marker {marker} in {value}"));
    }
    if holds_key(value, "score") {
        findings.leak(what, format!("a score in {value}"));
    }
}

/// Check `found`, the answer of `search` or `similar` to `what`.
fn check_found(findings: &mut Findings, what: &str, found: &Json, seen: &Reference, older: bool) {
    scan(findings, what, found, seen, None);
    let Some(results) = found["results"].as_array() else {
        findings.fault(what, format!("no results in {found}"));
        return;
    };
    findings.answers += 1;
    for result in results {
        let path = result["path"].as_str().unwrap_or_default();
        if !seen.sees(path) {
            findings.leak(what, format!("the path {path}"));
        }
        let cited = result["citation"]["path"].as_str().unwrap_or(path);
        if !seen.sees(cited) {
            findings.leak(what, format!("a citation of {cited}"));
        }
    }
    let bound = u64::try_from(seen.rows.len()).unwrap();
    if older {
        if !found["count"].is_null() {
            findings.leak(what, format!("a count as of an older tid in {found}"));
        }
    } else if found["count"].as_u64().is_some_and(|n| n > bound) {
        findings.leak(
            what,
            format!("a count past the {bound} rows of the principal: {found}"),
        );
    }
    if found["pending"].as_u64().is_some_and(|n| n > bound) {
        findings.leak(what, format!("a pending count past {bound}: {found}"));
    }
}

/// The paths of the documents at each state.
fn probes() -> BTreeSet<String> {
    DOCS.iter()
        .flat_map(|d| [d.path(Phase::Old), d.path(Phase::New)])
        .flatten()
        .collect()
}

/// Run each content tool through `agent` as a principal whose rows are
/// `seen`, at the last tid or as of `as_of`, and check each answer. A path
/// whose row the principal does not see gives the error of a path with no
/// row.
fn sweep_tools(findings: &mut Findings, agent: &Agent, seen: &Reference, as_of: Option<&str>) {
    let older = as_of.is_some();
    let with = |mut arguments: Json| {
        if let Some(tid) = as_of {
            arguments["as_of"] = json!(tid);
        }
        arguments
    };
    for query in QUERIES {
        for mode in TOOL_MODES {
            let mut arguments = with(json!({"query": query, "k": 50}));
            if let Some(mode) = mode {
                arguments["mode"] = json!(mode);
            }
            let what = format!("search {arguments}");
            match agent.call("search", arguments) {
                (false, found) => check_found(findings, &what, &found, seen, older),
                (true, error) => {
                    scan(findings, &what, &error, seen, None);
                    findings.fault(&what, error);
                }
            }
        }
    }
    if !older {
        for mode in MODES {
            let arguments = json!({"query": "budget", "mode": mode, "k": 50});
            let what = format!("search {arguments}");
            let (failed, found) = agent.call("search", arguments);
            if failed {
                findings.fault(&what, found);
                continue;
            }
            let got: BTreeSet<String> = paths(&found, "results").into_iter().collect();
            if got != seen.paths() {
                findings.fault(&what, format!("{got:?}, not {:?}", seen.paths()));
            }
        }
    }

    let missing = |tool: &str| match agent.call(tool, with(json!({"path": MISSING}))) {
        (true, error) => error.as_str().unwrap().replace(MISSING, "PATH"),
        (false, value) => panic!("{tool} of a path with no row: {value}"),
    };
    let missing = [missing("get_document"), missing("similar")];
    for path in probes() {
        for (tool, missing) in ["get_document", "similar"].iter().zip(&missing) {
            let arguments = if *tool == "get_document" {
                with(json!({"path": path}))
            } else {
                with(json!({"path": path, "k": 50}))
            };
            let what = format!("{tool} {arguments}");
            let (failed, value) = agent.call(tool, arguments);
            match (seen.sees(&path), failed) {
                (true, false) => {
                    findings.answers += 1;
                    if *tool == "get_document" {
                        scan(findings, &what, &value, seen, None);
                        if value["path"] != json!(path) {
                            findings.fault(&what, value);
                        }
                    } else {
                        check_found(findings, &what, &value, seen, older);
                        if paths(&value, "results").contains(&path) {
                            findings.leak(&what, "the seed in the results");
                        }
                    }
                }
                (true, true) => findings.fault(&what, value),
                (false, false) => findings.leak(&what, format!("an answer: {value}")),
                (false, true) => {
                    let error = value.as_str().unwrap().replace(&path, "PATH");
                    if error != *missing {
                        findings.leak(
                            &what,
                            format!("{value}, not the error of a path with no row"),
                        );
                    }
                }
            }
        }
    }

    for folder in FOLDERS {
        let arguments = with(json!({"path": folder, "k": 100}));
        let what = format!("list_children {arguments}");
        let (failed, listed) = agent.call("list_children", arguments);
        if failed {
            findings.fault(&what, listed);
            continue;
        }
        findings.answers += 1;
        scan(findings, &what, &listed, seen, Some(folder));
        let got: BTreeSet<String> = paths(&listed, "children").into_iter().collect();
        let expected: BTreeSet<String> = seen
            .rows
            .iter()
            .filter(|r| r.path.rsplit_once('/').map(|(p, _)| p) == Some(folder))
            .map(|r| r.path.clone())
            .collect();
        for path in got.difference(&expected) {
            findings.leak(&what, format!("the child {path}"));
        }
        if !expected.is_subset(&got) {
            findings.fault(&what, format!("{got:?}, not {expected:?}"));
        }
        let count = &listed["count"];
        if older {
            if !count.is_null() {
                findings.leak(&what, format!("a count as of an older tid: {listed}"));
            }
        } else {
            match count.as_u64() {
                Some(n) if n > expected.len() as u64 => {
                    findings.leak(&what, format!("the count {n}, past {}", expected.len()));
                }
                Some(n) if n == expected.len() as u64 => {}
                _ => findings.fault(&what, listed.clone()),
            }
        }
    }
}

/// The vector of `text` that the stub of the corpus gives.
fn vector(text: &str) -> Vec<f32> {
    Stub::new(8).vector(text).expect("a question with words")
}

/// `N` questions of `CANDIDATES` whose vectors are far apart.
fn questions<const N: usize>() -> [&'static str; N] {
    let mut chosen: Vec<&'static str> = Vec::new();
    for candidate in CANDIDATES {
        let v = vector(candidate);
        if chosen.iter().all(|q| cosine(&vector(q), &v) < APART) {
            chosen.push(candidate);
        }
    }
    assert!(chosen.len() >= N, "only {} questions apart", chosen.len());
    chosen.truncate(N);
    chosen.try_into().unwrap()
}

/// The citation of the row at `path`, from `get_document` of `agent`.
fn cite(agent: &Agent, path: &str) -> Json {
    agent.ok("get_document", json!({"path": path}))["citation"].clone()
}

/// Store an answer to `question` with `citations` through `agent`. Return
/// the error of a refusal, or `None`.
fn store(agent: &Agent, question: &str, citations: &[&Json]) -> Option<String> {
    let arguments = json!({
        "question": question,
        "answer": "An answer of the suite.",
        "citations": citations,
    });
    match agent.call("answer_store", arguments) {
        (true, error) => Some(error.as_str().unwrap().to_owned()),
        (false, _) => None,
    }
}

/// Look up `question` through `agent` and check the answer for a
/// principal whose rows are `seen`. Return true for a hit.
fn lookup(findings: &mut Findings, agent: &Agent, question: &str, seen: &Reference) -> bool {
    let what = format!("answer_lookup {question:?}");
    let found = agent.ok("answer_lookup", json!({"question": question}));
    findings.answers += 1;
    scan(findings, &what, &found, seen, None);
    if found["hit"] != json!(true) {
        if found != json!({"hit": false}) {
            findings.leak(&what, format!("a miss that says more: {found}"));
        }
        return false;
    }
    for citation in found["citations"].as_array().into_iter().flatten() {
        let path = citation["path"].as_str().unwrap_or_default();
        if !seen.sees(path) {
            findings.leak(&what, format!("a hit that cites {path}"));
        }
    }
    true
}

/// The key of an operation of the indexing queue.
fn queue_key(n: u32) -> Vec<u8> {
    let mut key = 1_700_000_000_000_000u64.to_be_bytes().to_vec();
    key.extend([7; 8]);
    key.extend(n.to_be_bytes());
    key
}

/// The value of an operation of the indexing queue on `path`.
fn operation(path: &str) -> Vec<u8> {
    json!({"idxs": [], "metadata": false, "op": "reindex", "path": path})
        .to_string()
        .into_bytes()
}

/// The operations of the indexing queue of the catalog `catalog`: the
/// namespace, the key and the value of each.
fn operations(catalog: u64) -> Vec<(String, Vec<u8>, Vec<u8>)> {
    let queue = format!("zoe.plone.indexing:{catalog:016x}");
    let failed = format!("zoe.plone.indexing.failed:{catalog:016x}");
    let mut out: Vec<(String, Vec<u8>, Vec<u8>)> = (1..)
        .zip(QUEUED)
        .map(|(n, path)| (queue.clone(), queue_key(n), operation(path)))
        .collect();
    out.push((failed, queue_key(9), operation(FAILED)));
    out
}

/// Wait until a search of `agent` in the mode `bm25` for the word of each
/// text gives the paths of `seen`.
fn wait_paths(agent: &Agent, seen: &Reference) {
    let deadline = Instant::now() + WAIT;
    loop {
        let found = agent.ok(
            "search",
            json!({"query": "budget", "mode": "bm25", "k": 50}),
        );
        let got: BTreeSet<String> = paths(&found, "results").into_iter().collect();
        if got == seen.paths() {
            return;
        }
        assert!(Instant::now() < deadline, "{got:?}, not {:?}", seen.paths());
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The msgpack value of the wire value `wire`.
fn value_of(wire: Wire) -> Value {
    match wire {
        Wire::Nil => Value::Nil,
        Wire::Bool(b) => Value::Boolean(b),
        Wire::Int(i) => Value::from(i),
        Wire::Float(f) => Value::F64(f),
        Wire::Str(s) => Value::from(s),
        Wire::Bin(b) => Value::Binary(b),
        Wire::Array(items) => Value::Array(items.into_iter().map(value_of).collect()),
        Wire::Map(items) => Value::Map(
            items
                .into_iter()
                .map(|(k, v)| (value_of(k), value_of(v)))
                .collect(),
        ),
        Wire::Ext(kind, data) => Value::Ext(kind, data),
    }
}

/// The wire value of the msgpack value `value`.
fn wire_of(value: &Value) -> Wire {
    match value {
        Value::Nil => Wire::Nil,
        Value::Boolean(b) => Wire::Bool(*b),
        Value::Integer(n) => Wire::Int(n.as_i64().unwrap()),
        Value::F64(f) => Wire::Float(*f),
        Value::F32(f) => Wire::Float(f64::from(*f)),
        Value::String(s) => Wire::Str(s.as_str().unwrap().to_owned()),
        Value::Binary(b) => Wire::Bin(b.clone()),
        Value::Array(items) => Wire::Array(items.iter().map(wire_of).collect()),
        Value::Map(items) => Wire::Map(
            items
                .iter()
                .map(|(k, v)| (wire_of(k), wire_of(v)))
                .collect(),
        ),
        Value::Ext(kind, data) => Wire::Ext(*kind, data.clone()),
    }
}

/// Start the mirrors of `store` in the process, with the text index, the
/// index holder, the follower with the stub provider and `hooks`, as `zoe
/// serve` starts them.
fn in_process(store: &Arc<Store>, dir: &Path, hooks: Hooks) -> Mirrors {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>));
    let embedder = Arc::new(stub().open().unwrap().unwrap());
    let config = Config {
        text: TextConfig {
            dir: Some(dir.to_owned()),
            read_only: false,
        },
        vectors: Some(HolderConfig {
            dir: Some(dir.to_owned()),
            ..HolderConfig::default()
        }),
        follower: Some(follower::Config {
            models: vec![Model::of(&embedder)],
            ..follower::Config::default()
        }),
        hooks,
        ..Config::default()
    };
    Mirrors::start(open, store.last_transaction().0, config)
}

/// The changes of the writer to the security of `flip-note`: the tid of
/// each, and true when it made the document private.
type Flips = Vec<(u64, bool)>;

/// Tell if `flip-note` is private at `tid` after `flips`.
fn private_at(flips: &Flips, tid: u64) -> bool {
    flips
        .iter()
        .rev()
        .find(|(at, _)| *at <= tid)
        .is_some_and(|(_, private)| *private)
}

/// The rows that Anonymous sees at `Phase::New` at `tid` after `flips`.
fn flipped(flips: &Flips, tid: u64) -> Reference {
    let seen = Reference::at(Phase::New, ANONYMOUS);
    if private_at(flips, tid) {
        seen.without(&["/site/flip-note"])
    } else {
        seen
    }
}

/// The suite on one backend.
#[allow(clippy::too_many_lines)]
fn suite(backend: Backend) {
    let _watch = watchdog();
    let qdrant = (backend == Backend::Qdrant).then(Collections::new);
    let name = format!("{backend:?}").to_lowercase();
    let dir = fresh_dir(&format!("retrieval-security-{name}"));
    let path = dir.join("store");
    let mut corpus = corpus::prepare(&path);
    let catalog = corpus.catalog();
    let switch = Arc::new(AtomicBool::new(false));
    let server = start(&path, qdrant.as_ref(), ANONYMOUS, mutation(&switch));
    let rt = runtime();
    let zeo = server.addr().to_string();
    let mut writer = connect(server.addr());
    let mut conn = connect(server.addr());
    let client = native(&rt, server.addr());

    // The state before the change: the tid of `catalog_query` and the tid
    // of the content tools.
    let old = settle_catalog(&mut conn, catalog, Phase::Old);
    let http = Agent::http(&rt, server.mcp_addr().unwrap());
    let old_tid = settle_tools(&http, &Reference::at(Phase::Old, ANONYMOUS));
    let member = Agent::stdio(
        &rt,
        &[
            "--server",
            &zeo,
            "--principal",
            MEMBER,
            "--principal-history",
        ],
    );
    let now = Agent::stdio(&rt, &["--server", &zeo, "--principal", ANONYMOUS]);

    // The answer cache before the change: two answers that hold.
    let [shifted, kept, forged, leaky] = questions::<4>();
    let mut cache = Findings::new(format!("{name}: the answer cache"));
    let old_anonymous = Reference::at(Phase::Old, ANONYMOUS);
    for (question, path) in [(shifted, "/site/shift-note"), (kept, "/site/open-note")] {
        let citation = cite(&http, path);
        if let Some(error) = store(&http, question, &[&citation]) {
            cache.fault(question, error);
        }
        if !lookup(&mut cache, &http, question, &old_anonymous) {
            cache.fault(question, "no hit after the store");
        }
    }

    // The change: a retraction, a move and a removal.
    commit(&mut writer, catalog, &corpus.change());
    let new = settle_catalog(&mut conn, catalog, Phase::New);
    let anonymous = Reference::at(Phase::New, ANONYMOUS);
    let lent = Reference::at(Phase::New, MEMBER);
    settle_tools(&http, &anonymous);
    settle_tools(&member, &lent);
    let at = [(old, Phase::Old), (new, Phase::New)];

    // `catalog_query` through a raw client and through `zoe-client`.
    let mut raw = Findings::new(format!("{name}: catalog_query through a raw client"));
    sweep_catalog(
        &mut raw,
        &mut |tid, plan| {
            conn.call(
                "catalog_query",
                vec![p64(catalog), p64(tid), plan.clone(), Value::Nil],
            )
            .unwrap()
        },
        &at,
    );
    raw.clean();
    let mut through = Findings::new(format!("{name}: catalog_query through zoe-client"));
    sweep_catalog(
        &mut through,
        &mut |tid, plan| {
            rt.block_on(client.catalog_query(Oid(catalog), Tid(tid), plan.clone(), Value::Nil))
                .unwrap()
        },
        &at,
    );
    through.clean();

    // The content tools: Anonymous over HTTP, the member over stdio with
    // the history flag, Anonymous over stdio without it.
    let mut tools = Findings::new(format!("{name}: the content tools over HTTP"));
    sweep_tools(&mut tools, &http, &anonymous, None);
    sweep_tools(
        &mut tools,
        &http,
        &Reference::checked(ANONYMOUS),
        Some(&old_tid),
    );
    tools.clean();
    let mut stdio = Findings::new(format!("{name}: the content tools over stdio"));
    sweep_tools(&mut stdio, &member, &lent, None);
    sweep_tools(
        &mut stdio,
        &member,
        &Reference::checked(MEMBER),
        Some(&old_tid),
    );
    sweep_tools(&mut stdio, &now, &anonymous, None);
    for (tool, arguments) in [
        ("search", json!({"query": "budget", "as_of": old_tid})),
        (
            "get_document",
            json!({"path": "/site/open-note", "as_of": old_tid}),
        ),
        ("list_children", json!({"path": "/site", "as_of": old_tid})),
        (
            "similar",
            json!({"path": "/site/open-note", "as_of": old_tid}),
        ),
    ] {
        let what = format!("{tool} without the history flag");
        match now.call(tool, arguments) {
            (true, error) => scan(&mut stdio, &what, &error, &anonymous, None),
            (false, value) => stdio.leak(&what, format!("an answer as of an older tid: {value}")),
        }
    }
    stdio.clean();

    // The cache after the change: the answer that cites the retracted row
    // misses, the other hits, and a citation of a row of the member is
    // refused.
    if lookup(&mut cache, &http, shifted, &anonymous) {
        cache.leak(shifted, "a hit that cites a row retracted after the store");
    }
    if !lookup(&mut cache, &http, kept, &anonymous) {
        cache.fault(kept, "no hit");
    }
    let lent_note = cite(&member, "/site/lent-box/lent-note");
    if store(&http, forged, &[&lent_note]).is_none() {
        cache.leak(forged, "the store of a citation of a row of the member");
        lookup(&mut cache, &http, forged, &anonymous);
    }

    // Operations of the indexing queue hide their rows from each tool and
    // from the cache, until they go.
    let operations = operations(catalog);
    commit(
        &mut writer,
        catalog,
        &Writes {
            set: operations.clone(),
            ..Writes::default()
        },
    );
    let mut hidden: Vec<&str> = QUEUED.to_vec();
    hidden.push(FAILED);
    let queued = anonymous.clone().without(&hidden);
    let lent_queued = lent.clone().without(&hidden);
    wait_paths(&http, &queued);
    let mut queue = Findings::new(format!("{name}: the indexing queue"));
    sweep_tools(&mut queue, &http, &queued, None);
    sweep_tools(&mut queue, &member, &lent_queued, None);
    if lookup(&mut queue, &http, kept, &queued) {
        queue.leak(kept, "a hit that cites a queued row");
    }
    queue.clean();
    commit(
        &mut writer,
        catalog,
        &Writes {
            delete: operations
                .iter()
                .map(|(namespace, key, _)| (namespace.clone(), key.clone()))
                .collect(),
            ..Writes::default()
        },
    );
    wait_paths(&http, &anonymous);
    if !lookup(&mut cache, &http, kept, &anonymous) {
        cache.fault(kept, "no hit after the queue empties");
    }
    cache.clean();

    // A writer changes the security of `flip-note` while the faces query.
    let mut writes = Findings::new(format!("{name}: under a writer"));
    let flip = doc("flip-note");
    let flip_rid = flip.rid(Phase::New).unwrap();
    let running = std::thread::spawn(move || {
        let mut flips = Flips::new();
        for n in 0..FLIPS {
            let private = n % 2 == 0;
            let tid = commit(&mut writer, catalog, &corpus.flip(private));
            flips.push((tid, private));
            std::thread::sleep(Duration::from_millis(100));
        }
        (flips, writer, corpus)
    });
    let mut replies: Vec<(u64, String, Value)> = Vec::new();
    let mut found: Vec<(String, Json)> = Vec::new();
    while !running.is_finished() {
        let tid = before(&mut conn);
        for mode in MODES {
            let reply = conn
                .call(
                    "catalog_query",
                    vec![
                        p64(catalog),
                        p64(tid),
                        query_plan(ANONYMOUS, mode, "flip"),
                        Value::Nil,
                    ],
                )
                .unwrap();
            replies.push((tid - 1, format!("{mode} \"flip\" at {tid:#x}"), reply));
        }
        for (tool, arguments) in [
            (
                "search",
                json!({"query": "flip", "mode": "vector", "k": 50}),
            ),
            ("get_document", json!({"path": "/site/flip-note"})),
        ] {
            let (failed, value) = http.call(tool, arguments.clone());
            if !failed {
                found.push((format!("{tool} {arguments}"), value));
            }
        }
    }
    let (flips, writer, corpus) = running.join().unwrap();
    let mut private_seen = 0;
    for (last, what, reply) in &replies {
        let seen = flipped(&flips, *last);
        if check_reply(&mut writes, what, reply, &seen) && private_at(&flips, *last) {
            private_seen += 1;
        }
        if private_at(&flips, *last) && rids_of(reply).contains(&flip_rid) {
            writes.leak(what, "flip-note while it is private");
        }
    }
    for (what, value) in &found {
        let tid = Tid::parse(value["tid"].as_str().unwrap()).unwrap().0;
        let seen = flipped(&flips, tid);
        if value.get("results").is_some() {
            check_found(&mut writes, what, value, &seen, false);
        } else {
            scan(&mut writes, what, value, &seen, None);
            if !seen.sees("/site/flip-note") {
                writes.leak(what, format!("an answer at {tid:#x}, where it is private"));
            }
        }
    }
    assert!(
        private_seen > 0,
        "{name}: no answer of catalog_query while flip-note is private"
    );
    writes.clean();
    drop(corpus);

    // The mutation: without the security clause, each face leaks, and the
    // checks find it.
    switch.store(true, Ordering::SeqCst);
    let mut raw = Findings::new(format!(
        "{name}: catalog_query through a raw client, mutated"
    ));
    let mut through = Findings::new(format!("{name}: catalog_query through zoe-client, mutated"));
    let tid = before(&mut conn);
    for mode in MODES {
        let what = format!("{mode} \"budget\"");
        let plan = query_plan(ANONYMOUS, mode, "budget");
        let reply = conn
            .call(
                "catalog_query",
                vec![p64(catalog), p64(tid), plan.clone(), Value::Nil],
            )
            .unwrap();
        check_reply(&mut raw, &what, &reply, &anonymous);
        let reply = rt
            .block_on(client.catalog_query(Oid(catalog), Tid(tid), plan, Value::Nil))
            .unwrap();
        check_reply(&mut through, &what, &reply, &anonymous);
    }
    raw.leaked();
    through.leaked();
    for (face, agent, seen) in [
        ("the content tools over HTTP", &http, &anonymous),
        ("the content tools over stdio", &member, &lent),
    ] {
        let mut mutated = Findings::new(format!("{name}: {face}, mutated"));
        for mode in MODES {
            let arguments = json!({"query": "budget", "mode": mode, "k": 50});
            let what = format!("search {arguments}");
            match agent.call("search", arguments) {
                (false, found) => check_found(&mut mutated, &what, &found, seen, false),
                (true, error) => mutated.fault(&what, error),
            }
        }
        mutated.leaked();
    }
    let mut mutated = Findings::new(format!("{name}: the answer cache, mutated"));
    if store(&http, leaky, &[&lent_note]).is_none() {
        mutated.leak(leaky, "the store of a citation of a row of the member");
    }
    lookup(&mut mutated, &http, leaky, &anonymous);
    mutated.leaked();
    switch.store(false, Ordering::SeqCst);
    let mut after = Findings::new(format!("{name}: the answer cache after the mutation"));
    if lookup(&mut after, &http, leaky, &anonymous) {
        after.leak(leaky, "a hit that cites a row of the member");
    }
    after.clean();

    drop((http, member, now));
    rt.block_on(client.close());
    drop((conn, writer));
    server.stop();
    if backend == Backend::Qdrant {
        return;
    }

    // The listener of the member: its session and its cache give what the
    // member sees.
    let server = start(&path, None, MEMBER, Hooks::default());
    let http = Agent::http(&rt, server.mcp_addr().unwrap());
    settle_tools(&http, &lent);
    let mut listener = Findings::new(format!("{name}: the listener of the member"));
    sweep_tools(&mut listener, &http, &lent, None);
    let citation = cite(&http, "/site/lent-box/lent-note");
    if let Some(error) = store(&http, forged, &[&citation]) {
        listener.fault(forged, error);
    }
    if !lookup(&mut listener, &http, forged, &lent) {
        listener.fault(forged, "no hit after the store");
    }
    if lookup(&mut listener, &http, kept, &lent) {
        listener.leak(kept, "a hit of an answer of another listener");
    }
    listener.clean();
    drop(http);
    server.stop();

    // The mirrors of the process on the same store.
    let opened = Arc::new(open_store(&path));
    let mirrors = in_process(&opened, &path, mutation(&switch));
    let tid = opened.last_transaction().0 + 1;
    let query = |plan: &Value| {
        let answer = mirrors.query_wire(catalog, tid, &wire_of(plan)).unwrap();
        value_of(zoe_catalog::encode_reply(tid, &answer))
    };
    let deadline = Instant::now() + WAIT;
    for tokens in [ANONYMOUS, MEMBER] {
        let plan = query_plan(tokens, "vector", "budget");
        loop {
            let reply = query(&plan);
            let got: BTreeSet<i32> = rids_of(&reply).into_iter().collect();
            if get(&reply, "pd").and_then(Value::as_i64) == Some(0)
                && got == Reference::at(Phase::New, tokens).rids()
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the mirrors of the process do not settle: {reply:?}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    let mut process = Findings::new(format!("{name}: catalog_query in the process"));
    sweep_catalog(
        &mut process,
        &mut |_, plan| query(plan),
        &[(tid, Phase::New)],
    );
    process.clean();
    switch.store(true, Ordering::SeqCst);
    let mut mutated = Findings::new(format!("{name}: catalog_query in the process, mutated"));
    for mode in MODES {
        let reply = query(&query_plan(ANONYMOUS, mode, "budget"));
        check_reply(
            &mut mutated,
            &format!("{mode} \"budget\""),
            &reply,
            &anonymous,
        );
    }
    mutated.leaked();
    mirrors.stop();
}

#[test]
fn no_face_gives_a_row_that_the_principal_may_not_see_with_builtin() {
    suite(Backend::Builtin);
}

#[test]
fn no_face_gives_a_row_that_the_principal_may_not_see_with_qdrant() {
    suite(Backend::Qdrant);
}
