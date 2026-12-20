//! Acceptance test of the answer cache of the MCP listener of `zoe serve`
//! (F37, G6, ADR 0074, sections 11 to 13).
//!
//! `zoe serve` runs in the process with the site of `mcp_content/site.rs`,
//! the stub provider and the MCP listener of the principal Anonymous. The
//! agent is the client of rmcp over streamable HTTP. It takes its
//! citations from `get_document`.
//!
//! - A store, then a lookup of the same question, or of a question with
//!   the same words in another order and case, hits: the answer, the tid
//!   of the store, the last published tid and the citations. A question
//!   whose cosine is below the threshold misses. A store near an entry that
//!   holds keeps that entry.
//! - A store refuses a forged citation: the rid of a hidden row, a hidden
//!   row, another oid, offsets that are not a passage of the cut. Each
//!   refusal has the same text, which names no hidden row.
//! - A lookup misses after a reindex that changes only a cited passage
//!   (check 3), after a change of the security of a cited row that writes
//!   no record of the cited object (check 1), and after a commit that
//!   writes a record of a cited object, which the follower drops. An
//!   operation of the indexing queue on a cited path gives a miss and
//!   keeps the entry, which hits again when the operation goes.
//! - A writer loop and a lookup loop on the same object: no hit comes at a
//!   tid at or after a commit that changed the cited object after the
//!   store.
//! - A principal with other tokens never hits: `zoe mcp --server` has no
//!   cache, so its sessions, with a principal or in the ops role, list no
//!   tool of the cache. The listener has one principal, so its cache
//!   holds the answers of that principal only.
//! - The bound drops the entry used least recently, and the bytes stay
//!   within it. The bound 0 turns the cache and its tools off. A restart
//!   empties the cache.
//! - `zoe_mcp_answers_total`, `zoe_mcp_answers_dropped_total`, the gauges
//!   `zoe_mcp_answers_entries` and `zoe_mcp_answers_bytes`, and
//!   `zoe_mcp_denied_total{reason="citation"}` count each case.

mod common;
#[path = "mcp_content/site.rs"]
mod site;
// The watch of the tests that start a holder or a follower of the vectors:
// a test past its bound ends the process and names its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};
use zoe_core::{Oid, Tid};
use zoe_server::serve::{Principal, ServeOptions, Server, StorageOptions};
use zoe_vectors::provider::cosine;
use zoe_vectors::stub::Stub;

use common::{Conn, Value, begin, fresh_dir, p64, spawn_lock, u64_of};
use site::{Agent, MEMBER, WAIT, commit, entry, prepare, runtime, sample, settle, stub};
use watch::watchdog;

/// The tools of a session of the listener with a principal and a cache.
const TOOLS: [&str; 6] = [
    "answer_lookup",
    "answer_store",
    "get_document",
    "list_children",
    "search",
    "similar",
];

/// The content tools, sorted.
const CONTENT: [&str; 4] = ["get_document", "list_children", "search", "similar"];

/// The outcomes of `zoe_mcp_answers_total`.
const OUTCOMES: [&str; 7] = [
    "hit",
    "miss",
    "stale",
    "unavailable",
    "stored",
    "kept",
    "refused",
];

/// The keys of a hit.
const HIT: [&str; 7] = [
    "answer",
    "citations",
    "hit",
    "question",
    "similarity",
    "stored_at",
    "tid",
];

/// The keys of a citation that the cache keeps and checks.
const CITED: [&str; 10] = [
    "catalog", "end", "index", "oid", "passage", "path", "rid", "serial", "start", "uid",
];

/// The questions of the tests. The test takes those whose vectors of the
/// stub are far apart.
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

/// The highest cosine of the stub between two questions that the test
/// takes as far apart: well below the threshold of a hit.
const APART: f32 = 0.6;

/// The paths of the cited rows.
const OPEN_NOTE: &str = "/site/open-note";
const OPEN_BOX: &str = "/site/open-box";
const OPEN_CHILD: &str = "/site/open-box/open-child";
const ALPHA_CHILD: &str = "/site/open-box/alpha-child";

/// The vector of `text` that the stub of the site gives.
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

/// `question` with its words in the reverse order and in upper case: the
/// same words, so the same vector of the stub.
fn reordered(question: &str) -> String {
    let words: Vec<String> = question
        .split_whitespace()
        .rev()
        .map(str::to_uppercase)
        .collect();
    words.join(" ")
}

/// Start `zoe serve` on the store of `path` with the stub provider, the
/// admin port and the MCP listener of the principal Anonymous, and the
/// bound `memory` of the cache, or the default.
fn start(path: &Path, memory: Option<usize>) -> Server {
    let local = SocketAddr::from(([127, 0, 0, 1], 0));
    let mut options =
        ServeOptions::with_storages([StorageOptions::new("1", path).embedding(stub())])
            .admin_listen(local)
            .mcp_listen(local)
            .mcp_principal(Principal::parse("Anonymous", false, false).unwrap());
    if let Some(bytes) = memory {
        options = options.mcp_answers_memory(bytes);
    }
    let _spawn = spawn_lock();
    Server::start(options).unwrap()
}

/// Connect to the ZEO port `addr` and register with the storage `1`, with
/// the extensions `kv` and `text`.
fn connect(addr: SocketAddr) -> Conn {
    let mut conn = Conn::open(addr);
    conn.call(
        "register",
        vec![
            Value::from("1"),
            Value::Boolean(false),
            Value::Array(vec![Value::from("kv"), Value::from("text")]),
        ],
    )
    .unwrap();
    conn
}

/// A write of a transaction that holds no record.
enum Write<'a> {
    /// The text of a rid in `SearchableText` of a catalog.
    Text(u64, i32, &'a str),
    /// The delete of a durable key.
    Unkey(&'a str, Vec<u8>),
}

/// Commit `writes` through `conn` in one transaction. Return the tid.
fn commit_writes(conn: &mut Conn, writes: &[Write<'_>]) -> Tid {
    let before = u64_of(&conn.call("lastTransaction", vec![]).unwrap()) + 1;
    begin(conn, 1);
    for write in writes {
        match write {
            Write::Text(catalog, rid, text) => conn.send_async(
                "text_set",
                vec![
                    p64(*catalog),
                    Value::from(site::TEXT),
                    Value::from(*rid),
                    Value::from("en"),
                    Value::from(*text),
                    p64(before),
                ],
            ),
            Write::Unkey(namespace, key) => conn.send_async(
                "kv_delete",
                vec![
                    Value::from("durable"),
                    Value::from(*namespace),
                    Value::Binary(key.clone()),
                ],
            ),
        }
    }
    conn.call("vote", vec![Value::from(1)]).unwrap();
    Tid(u64_of(
        &conn.call("tpc_finish", vec![Value::from(1)]).unwrap(),
    ))
}

/// The pickle of an object of the site without children, with the title
/// `title`, as the site writes it.
fn item(title: &str) -> Vec<u8> {
    let mut out = b"\x80\x03cm\nItem\n.\x80\x03}".to_vec();
    for text in ["title", title] {
        out.push(b'X');
        out.extend(u32::try_from(text.len()).unwrap().to_le_bytes());
        out.extend(text.as_bytes());
    }
    out.extend(b"s.");
    out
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

/// The citation of the row at `path`, from `get_document`.
fn cite(agent: &Agent, path: &str) -> Json {
    agent.ok("get_document", json!({"path": path}))["citation"].clone()
}

/// Store `answer` to `question` with `citations`, which must hold. Return
/// the result.
fn store(agent: &Agent, question: &str, answer: &str, citations: &[&Json]) -> Json {
    agent.ok(
        "answer_store",
        json!({"question": question, "answer": answer, "citations": citations}),
    )
}

/// Look up `question`. Return the result.
fn lookup(agent: &Agent, question: &str) -> Json {
    agent.ok("answer_lookup", json!({"question": question}))
}

/// The result of a lookup that misses.
fn missed() -> Json {
    json!({"hit": false})
}

/// The tid of the ZODB form `value`.
fn tid(value: &Json) -> Tid {
    Tid::parse(value.as_str().unwrap()).unwrap()
}

/// The counts of the cache of the storage `1` of the admin port `admin`:
/// each outcome, the drops (`dropped`) and the refused citations
/// (`denied`).
fn counts(admin: SocketAddr) -> BTreeMap<String, u64> {
    let mut counts = BTreeMap::new();
    for outcome in OUTCOMES {
        let labels = format!("storage=\"1\",outcome=\"{outcome}\"");
        counts.insert(
            outcome.to_owned(),
            sample(admin, "zoe_mcp_answers_total", &labels),
        );
    }
    counts.insert(
        "dropped".to_owned(),
        sample(admin, "zoe_mcp_answers_dropped_total", "storage=\"1\""),
    );
    counts.insert(
        "denied".to_owned(),
        sample(
            admin,
            "zoe_mcp_denied_total",
            "storage=\"1\",reason=\"citation\"",
        ),
    );
    counts
}

/// The counts that moved since `before`, with their change.
fn moved(admin: SocketAddr, before: &BTreeMap<String, u64>) -> BTreeMap<String, u64> {
    counts(admin)
        .into_iter()
        .filter_map(|(name, n)| {
            let change = n - before[&name];
            (change > 0).then_some((name, change))
        })
        .collect()
}

/// The map of `pairs`.
fn expect(pairs: &[(&str, u64)]) -> BTreeMap<String, u64> {
    pairs.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect()
}

/// The entries of the cache of the storage `1`.
fn entries(admin: SocketAddr) -> u64 {
    sample(admin, "zoe_mcp_answers_entries", "storage=\"1\"")
}

/// The bytes of the cache of the storage `1`.
fn bytes(admin: SocketAddr) -> u64 {
    sample(admin, "zoe_mcp_answers_bytes", "storage=\"1\"")
}

/// Wait until the cache of the storage `1` holds `n` entries.
fn wait_entries(admin: SocketAddr, n: u64) {
    let deadline = Instant::now() + WAIT;
    while entries(admin) != n {
        assert!(
            Instant::now() < deadline,
            "the cache holds {} entries, not {n}",
            entries(admin)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Check that the citation `got` of a hit holds the citation `cited` of
/// the store.
fn same_citation(got: &Json, cited: &Json) {
    for key in CITED {
        assert_eq!(got[key], cited[key], "{key}: {got} for {cited}");
    }
}

#[test]
fn a_cached_answer_holds_only_while_its_citations_hold() {
    let _watch = watchdog();
    let dir = fresh_dir("answers");
    let path = dir.join("store");
    let mut site = prepare(&path);
    let catalog = site.catalog();
    let server = start(&path, None);
    let admin = server.admin_addr().unwrap();
    let rt = runtime();
    let agent = Agent::http(&rt, server.mcp_addr().unwrap());
    assert_eq!(agent.tool_names(), TOOLS);
    settle(&agent, None);
    let [q1, q2, q3, q4, far] = questions::<5>();
    let mut zeo = connect(server.addr());

    // A store, then a lookup of the same question, hits.
    let note = cite(&agent, OPEN_NOTE);
    let before = counts(admin);
    let stored = store(&agent, q1, "The budget of the year.", &[&note]);
    assert_eq!(stored["stored"], json!(true), "{stored}");
    let hit = lookup(&agent, q1);
    let mut keys: Vec<&str> = hit
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, HIT, "{hit}");
    assert_eq!(hit["hit"], json!(true), "{hit}");
    assert_eq!(hit["answer"], json!("The budget of the year."));
    assert_eq!(hit["question"], json!(q1));
    assert_eq!(hit["stored_at"], stored["tid"], "{hit}");
    assert!(tid(&hit["tid"]) >= tid(&hit["stored_at"]), "{hit}");
    assert!(hit["similarity"].as_f64().unwrap() >= f64::from(zoe_mcp::ANSWER_THRESHOLD));
    let citations = hit["citations"].as_array().unwrap();
    assert_eq!(citations.len(), 1, "{hit}");
    same_citation(&citations[0], &note);

    // The same words in another order and case hit: the stub gives them
    // the same vector.
    let near = reordered(q1);
    assert_eq!(lookup(&agent, &near)["answer"], hit["answer"]);

    // A question below the threshold misses.
    assert!(cosine(&vector(q1), &vector(far)) < zoe_mcp::ANSWER_THRESHOLD);
    assert_eq!(lookup(&agent, far), missed());

    // A store near an entry that holds keeps that entry.
    let kept = store(&agent, &near, "Another answer.", &[&note]);
    assert_eq!(kept, json!({"stored": false}));
    assert_eq!(lookup(&agent, q1)["answer"], hit["answer"]);
    assert_eq!(
        moved(admin, &before),
        expect(&[("hit", 3), ("kept", 1), ("miss", 1), ("stored", 1)])
    );
    assert_eq!(entries(admin), 1);
    assert!(bytes(admin) > 0);

    // A store refuses a forged citation, with one text whatever the
    // cause. The forged citation comes second, after one that holds.
    let boxed = cite(&agent, OPEN_BOX);
    let hush = entry("/site/hush-note");
    let mut hidden_rid = note.clone();
    hidden_rid["rid"] = json!(hush.rid());
    let mut hidden_row = note.clone();
    hidden_row["path"] = json!(hush.path);
    hidden_row["uid"] = json!(hush.uid());
    hidden_row["rid"] = json!(hush.rid());
    hidden_row["oid"] = json!(Oid(hush.oid()).repr());
    let mut other_oid = note.clone();
    other_oid["oid"] = json!(Oid(entry(OPEN_BOX).oid()).repr());
    let mut off_cut = note.clone();
    off_cut["start"] = json!(note["start"].as_u64().unwrap() + 1);
    let before = counts(admin);
    let mut texts = Vec::new();
    for forged in [&hidden_rid, &hidden_row, &other_oid, &off_cut] {
        let text = agent.error(
            "answer_store",
            json!({"question": q2, "answer": "A forged answer.", "citations": [&boxed, forged]}),
        );
        assert!(
            text.starts_with("citation 2 does not hold at 0x"),
            "{forged}: {text}"
        );
        assert!(!text.contains("hush"), "{text}");
        texts.push(text);
    }
    assert!(texts.iter().all(|t| *t == texts[0]), "{texts:?}");
    assert_eq!(lookup(&agent, q2), missed());
    assert_eq!(
        moved(admin, &before),
        expect(&[("denied", 4), ("miss", 1), ("refused", 4)])
    );
    assert_eq!(entries(admin), 1);

    // Check 3: a reindex that changes only the cited passage makes the
    // next lookup miss and removes the entry.
    let stored = store(&agent, q2, "The box keeps more budget.", &[&boxed]);
    assert_eq!(stored["stored"], json!(true), "{stored}");
    assert_eq!(lookup(&agent, q2)["hit"], json!(true));
    let before = counts(admin);
    commit_writes(
        &mut zeo,
        &[Write::Text(
            catalog,
            entry(OPEN_BOX).rid(),
            "The open box now keeps a new text and more budget.",
        )],
    );
    assert_eq!(lookup(&agent, q2), missed());
    assert_eq!(moved(admin, &before), expect(&[("stale", 1)]));
    assert_eq!(entries(admin), 1);

    // Check 1: a change of the security of a cited row writes only the
    // records of the catalog, not the cited object. No lookup after it
    // hits, and the check of the row removes the entry.
    let child = entry(OPEN_CHILD);
    let cited = cite(&agent, OPEN_CHILD);
    let stored = store(&agent, q3, "The open child is small.", &[&cited]);
    assert_eq!(stored["stored"], json!(true), "{stored}");
    assert_eq!(lookup(&agent, q3)["hit"], json!(true));
    let before = counts(admin);
    let records = site.retract(child);
    assert!(records.iter().all(|(oid, _)| *oid != child.oid()));
    commit(&mut zeo, &records, &[]);
    let deadline = Instant::now() + WAIT;
    let mut lookups = 0;
    while entries(admin) == 2 {
        assert_eq!(lookup(&agent, q3), missed());
        lookups += 1;
        assert!(Instant::now() < deadline, "the entry stayed");
    }
    let changes = moved(admin, &before);
    assert_eq!(changes.get("stale"), Some(&1), "{changes:?}");
    assert_eq!(changes.values().sum::<u64>(), lookups, "{changes:?}");
    assert_eq!(entries(admin), 1);

    // An operation of the indexing queue on a cited path gives a miss and
    // keeps the entry, which hits again when the operation goes.
    let alpha = cite(&agent, ALPHA_CHILD);
    let stored = store(&agent, q4, "The alpha child is short.", &[&alpha]);
    assert_eq!(stored["stored"], json!(true), "{stored}");
    let before = counts(admin);
    let queue = format!("zoe.plone.indexing:{catalog:016x}");
    commit(
        &mut zeo,
        &[],
        &[(&queue, queue_key(1), operation(OPEN_BOX))],
    );
    assert_eq!(lookup(&agent, q4), missed());
    assert_eq!(entries(admin), 2);
    commit_writes(&mut zeo, &[Write::Unkey(&queue, queue_key(1))]);
    assert_eq!(lookup(&agent, q4)["hit"], json!(true));
    assert_eq!(
        moved(admin, &before),
        expect(&[("hit", 1), ("unavailable", 1)])
    );

    // A commit that writes a record of a cited object: the follower drops
    // the entry, and the next lookup misses.
    assert_eq!(lookup(&agent, q1)["hit"], json!(true));
    let before = counts(admin);
    let open_note = entry(OPEN_NOTE);
    commit(
        &mut zeo,
        &[(open_note.oid(), item("Open note, again"))],
        &[],
    );
    wait_entries(admin, 1);
    assert_eq!(lookup(&agent, q1), missed());
    assert_eq!(
        moved(admin, &before),
        expect(&[("dropped", 1), ("miss", 1)])
    );
    assert_eq!(lookup(&agent, q4)["hit"], json!(true));

    // A principal with other tokens: `zoe mcp --server` has no cache, so
    // its sessions list no tool of the cache, with a principal or in the
    // ops role, and a call of one is an unknown tool.
    let address = server.addr().to_string();
    let other = Agent::stdio(&rt, &["--server", &address, "--principal", MEMBER]);
    assert_eq!(other.tool_names(), CONTENT);
    let error = other
        .try_call("answer_lookup", json!({"question": q4}))
        .expect_err("no cache over --server");
    assert_eq!(error.code.0, -32602, "{error:?}");
    let ops = Agent::stdio(&rt, &["--server", &address]);
    let names = ops.tool_names();
    assert!(names.iter().any(|n| n == "search"), "{names:?}");
    assert!(!names.iter().any(|n| n.starts_with("answer_")), "{names:?}");
    drop((other, ops));

    // A restart empties the cache: the entry of `q4` still holds, and the
    // first lookup after the restart misses.
    drop(agent);
    drop(zeo);
    server.stop();
    let server = start(&path, None);
    let admin = server.admin_addr().unwrap();
    let agent = Agent::http(&rt, server.mcp_addr().unwrap());
    assert_eq!(entries(admin), 0);
    assert_eq!(lookup(&agent, q4), missed());
    assert_eq!(counts(admin)["miss"], 1);
    drop(agent);
    server.stop();
}

#[test]
fn no_hit_comes_after_a_commit_that_changed_a_cited_object() {
    let _watch = watchdog();
    let dir = fresh_dir("loops");
    let path = dir.join("store");
    prepare(&path);
    let server = start(&path, None);
    let admin = server.admin_addr().unwrap();
    let rt = runtime();
    let agent = Agent::http(&rt, server.mcp_addr().unwrap());
    settle(&agent, None);
    let [question] = questions::<1>();
    let oid = entry(OPEN_NOTE).oid();
    let addr = server.addr();
    let before = counts(admin);

    // The writer writes a record of the cited object at each round, and
    // gives the tid of each commit.
    let writer = std::thread::spawn(move || {
        let mut zeo = connect(addr);
        let mut tids = Vec::new();
        for round in 0..40 {
            let title = format!("Open note, round {round}");
            tids.push(commit(&mut zeo, &[(oid, item(&title))], &[]));
            std::thread::sleep(Duration::from_millis(50));
        }
        tids
    });

    // The agent looks the question up; after a miss, it stores the answer
    // again with a new citation, which a commit between can refuse.
    let mut hits: Vec<(Tid, Tid)> = Vec::new();
    let (mut misses, mut stores) = (0, 0);
    while !writer.is_finished() {
        let reply = lookup(&agent, question);
        if reply["hit"] == json!(true) {
            hits.push((tid(&reply["stored_at"]), tid(&reply["tid"])));
            continue;
        }
        assert_eq!(reply, missed());
        misses += 1;
        let note = cite(&agent, OPEN_NOTE);
        let _ = agent.call(
            "answer_store",
            json!({"question": question, "answer": "The budget of the year.", "citations": [note]}),
        );
        stores += 1;
    }
    let tids = writer.join().unwrap();
    for (stored_at, at) in &hits {
        for commit in &tids {
            assert!(
                commit <= stored_at || commit > at,
                "a hit at {at:?} stored at {stored_at:?} after the commit {commit:?}"
            );
        }
    }
    assert!(!hits.is_empty(), "no hit");
    assert!(misses > 0, "no miss");
    let changes = moved(admin, &before);
    let count = |names: &[&str]| -> u64 { names.iter().filter_map(|n| changes.get(*n)).sum() };
    assert_eq!(count(&["hit"]), hits.len() as u64, "{changes:?}");
    assert_eq!(
        count(&["miss", "stale", "unavailable"]),
        misses,
        "{changes:?}"
    );
    assert_eq!(count(&["stored", "kept", "refused"]), stores, "{changes:?}");
    drop(agent);
    server.stop();
}

#[test]
fn the_bound_drops_the_entry_used_least_recently() {
    let _watch = watchdog();
    let dir = fresh_dir("bound");
    let path = dir.join("store");
    prepare(&path);
    // Two entries of about 20,000 bytes fit, three do not.
    let bound = 50_000;
    let server = start(&path, Some(bound));
    let admin = server.admin_addr().unwrap();
    let rt = runtime();
    let agent = Agent::http(&rt, server.mcp_addr().unwrap());
    settle(&agent, None);
    let [a, b, c] = questions::<3>();
    let long = |n: u32| format!("{} {n}", "word ".repeat(4_000));
    let note = cite(&agent, OPEN_NOTE);
    let before = counts(admin);
    for (question, n) in [(a, 1), (b, 2)] {
        let stored = store(&agent, question, &long(n), &[&note]);
        assert_eq!(stored["stored"], json!(true), "{stored}");
        assert!(bytes(admin) <= bound as u64);
    }
    assert_eq!(entries(admin), 2);
    // `a` is now the entry used most recently, so `c` drops `b`.
    assert_eq!(lookup(&agent, a)["answer"], json!(long(1)));
    let stored = store(&agent, c, &long(3), &[&note]);
    assert_eq!(stored["stored"], json!(true), "{stored}");
    assert_eq!(entries(admin), 2);
    assert!(bytes(admin) <= bound as u64);
    assert_eq!(lookup(&agent, b), missed());
    assert_eq!(lookup(&agent, a)["answer"], json!(long(1)));
    assert_eq!(lookup(&agent, c)["answer"], json!(long(3)));
    assert_eq!(
        moved(admin, &before),
        expect(&[("dropped", 1), ("hit", 3), ("miss", 1), ("stored", 3)])
    );
    drop(agent);
    server.stop();

    // The bound 0 turns the cache and its tools off.
    let server = start(&path, Some(0));
    let agent = Agent::http(&rt, server.mcp_addr().unwrap());
    assert_eq!(agent.tool_names(), CONTENT);
    let error = agent
        .try_call("answer_lookup", json!({"question": a}))
        .expect_err("no cache with the bound 0");
    assert_eq!(error.code.0, -32602, "{error:?}");
    drop(agent);
    server.stop();
}
