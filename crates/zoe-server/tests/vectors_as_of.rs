//! Acceptance test of the search as of a tid under writes, through `zoe
//! serve` (ADR 0073, sections 2 and 6; G5).
//!
//! A store holds a catalog of `zoe_catalog::testing`, a text of each rid in
//! `SearchableText`, the settings of the text index and the policy of the
//! vectors. The server runs in the process with the stub provider. A writer
//! edits the text of a document, moves a document (a new rid with the same
//! text) and removes a document, in one transaction for each round, over
//! the protocol. The test keeps the rids and the live texts of each tid.
//! Readers query in the modes `vector` and `hybrid` at old and new tids
//! while the writer writes, and once more after it stops.
//!
//! - No reply names a rid that the snapshot of its tid does not hold.
//! - Each passage is a slice of the live text of its rid at the tid of its
//!   query: no passage comes from a text that is not live at that tid.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::{CatalogSettings, IndexSettings};
use zoe_catalog::value::Val;
use zoe_core::Flavour;
use zoe_server::serve::{ServeOptions, Server, StorageOptions};
use zoe_vectors::Settings;

mod common;

// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use common::{Conn, Value, fresh_dir, open_store, p64, spawn_lock, u64_of};
use watch::watchdog;

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(60);

const INDEX: &str = "SearchableText";
/// The rids of the first documents.
const FIRST: std::ops::Range<i32> = 2000..2024;
/// The rounds of the writer.
const ROUNDS: u32 = 18;
/// The readers.
const READERS: usize = 2;
/// The text of the vector queries.
const QUERY: &str = "second line of words";

/// The text of `rid` in its version `version`: three sentences.
fn text(rid: i32, version: u32) -> String {
    format!(
        "Item {rid} in version {version} holds a first line of words. It holds a second \
         line of words too. The third line ends the text of item {rid}."
    )
}

/// The rids and the live texts of a snapshot.
#[derive(Clone, Debug, Default)]
struct Snapshot {
    rids: BTreeSet<i32>,
    texts: BTreeMap<i32, String>,
}

/// The snapshot of each tid that the test made, in tid order.
type History = Arc<Mutex<Vec<(u64, Snapshot)>>>;

fn s(text: &str) -> Value {
    Value::from(text)
}

fn map(items: Vec<(&str, Value)>) -> Value {
    Value::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect())
}

/// A plan in the mode `mode`, with each passage of each rid.
fn plan(mode: &str) -> Value {
    let mut clauses = Vec::new();
    if mode == "hybrid" {
        clauses.push(map(vec![
            ("k", s("t")),
            ("i", s(INDEX)),
            (
                "q",
                map(vec![("n", s("atom")), ("w", Value::Array(vec![s("item")]))]),
            ),
            ("lg", Value::Nil),
            ("cl", Value::Array(vec![])),
            ("st", Value::Array(vec![])),
            ("set", Value::Nil),
        ]));
    }
    clauses.push(map(vec![
        ("k", s("e")),
        ("q", s(QUERY)),
        ("m", s(mode)),
        ("ps", Value::from(16)),
    ]));
    map(vec![
        ("c", Value::Array(clauses)),
        ("s", Value::Array(vec![])),
        ("l", Value::Nil),
        ("bs", Value::from(0)),
        ("bz", Value::Nil),
        ("cols", Value::Nil),
        ("rn", Value::from(1000)),
    ])
}

fn get<'a>(reply: &'a Value, key: &str) -> Option<&'a Value> {
    reply
        .as_map()
        .expect("a reply is a map")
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
        other => panic!("no rids: {other:?}"),
    }
}

/// The keys of the stub provider.
fn stub() -> Settings {
    let mut settings = Settings::default();
    settings.set("embed-provider", "stub").unwrap();
    settings.set("embed-dimension", "8").unwrap();
    settings
}

/// The writer: the catalog model, the serial of each record and the
/// snapshot after the last commit.
struct Writer {
    model: CatalogModel,
    catalog: u64,
    serials: HashMap<u64, u64>,
    now: Snapshot,
    next_rid: i32,
}

impl Writer {
    /// Make the store in `path`: the catalog, its texts, the settings of
    /// its text index and its policy. Return the writer and the tid of the
    /// last commit.
    fn prepare(path: &Path) -> (Writer, u64) {
        let store = open_store(path);
        let mut model = CatalogModel::new(10, &[("portal_type", IndexKind::Field)], &["getId"]);
        let mut now = Snapshot::default();
        for rid in FIRST {
            add(&mut model, rid);
            now.rids.insert(rid);
            now.texts.insert(rid, text(rid, 0));
        }
        let records = model.records();
        let first = testing::commit(&store, &records, &[model.key()], &[]).unwrap();
        let serials = records.iter().map(|(oid, _)| (*oid, first)).collect();
        let catalog = model.oid();
        let ops: Vec<TextOp<'_>> = now
            .texts
            .iter()
            .map(|(rid, text)| TextOp::Set {
                index: INDEX,
                rid: *rid,
                language: "en",
                text,
            })
            .collect();
        let mut settings = CatalogSettings::default();
        settings
            .indexes
            .insert(INDEX.into(), IndexSettings::enhanced(&["en"]));
        testing::commit_text(&store, catalog, &ops, Some(&settings), false).unwrap();
        let policy = r#"{"models": ["stub-8"], "size": 60, "overlap": 10}"#;
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.kv_set(
            Flavour::Durable,
            zoe_vectors::policy::NAMESPACE,
            &catalog.to_be_bytes(),
            policy.as_bytes(),
            None,
        )
        .unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap().0;
        let writer = Writer {
            model,
            catalog,
            serials,
            now,
            next_rid: FIRST.end,
        };
        (writer, tid)
    }

    /// One round of writes: an edit, and in some rounds a move and a
    /// removal, in one transaction of `conn`. Return the tid.
    fn round(&mut self, conn: &mut Conn, round: u32) -> u64 {
        let before = u64_of(&conn.call("lastTransaction", vec![]).unwrap()) + 1;
        let live: Vec<i32> = self.now.rids.iter().copied().collect();
        let catalog = self.catalog;
        let set = |rid: i32, text: &str| {
            vec![
                p64(catalog),
                s(INDEX),
                Value::from(rid),
                s("en"),
                s(text),
                p64(before),
            ]
        };
        let unindex = |rid: i32| vec![p64(catalog), s(INDEX), Value::from(rid), p64(before)];
        let mut calls: Vec<(&str, Vec<Value>)> = Vec::new();
        // The edit of a text.
        let edited = live[round as usize % live.len()];
        let edit = text(edited, round + 1);
        calls.push(("text_set", set(edited, &edit)));
        self.now.texts.insert(edited, edit);
        // The move of a document: a new rid with the same text.
        if round % 3 == 1 {
            let moved = live[(round as usize * 7 + 3) % live.len()];
            if moved != edited {
                let text = self.now.texts.remove(&moved).unwrap();
                self.model.uncatalog(&path_of(moved));
                self.now.rids.remove(&moved);
                let rid = self.next_rid;
                self.next_rid += 1;
                add(&mut self.model, rid);
                self.now.rids.insert(rid);
                calls.push(("text_unindex", unindex(moved)));
                calls.push(("text_set", set(rid, &text)));
                self.now.texts.insert(rid, text);
            }
        }
        // The removal of a document.
        if round % 4 == 2 {
            let removed = live[(round as usize * 5 + 1) % live.len()];
            if removed != edited && self.now.rids.contains(&removed) {
                self.model.uncatalog(&path_of(removed));
                self.now.rids.remove(&removed);
                self.now.texts.remove(&removed);
                calls.push(("text_unindex", unindex(removed)));
            }
        }
        let records = self.model.records();
        common::begin(conn, 1);
        for (oid, data) in &records {
            let serial = self.serials.get(oid).copied().unwrap_or(0);
            conn.send_async(
                "storea",
                vec![
                    p64(*oid),
                    p64(serial),
                    Value::Binary(data.clone()),
                    Value::from(1),
                ],
            );
        }
        for (method, args) in calls {
            conn.send_async(method, args);
        }
        conn.call("vote", vec![Value::from(1)]).unwrap();
        let tid = u64_of(&conn.call("tpc_finish", vec![Value::from(1)]).unwrap());
        for (oid, _) in &records {
            self.serials.insert(*oid, tid);
        }
        tid
    }
}

fn path_of(rid: i32) -> String {
    format!("/site/item-{rid}")
}

fn add(model: &mut CatalogModel, rid: i32) {
    model.catalog(
        rid,
        &path_of(rid),
        &[
            ("portal_type", Val::Str("Document".into())),
            ("getId", Val::Str(format!("item-{rid}").into())),
        ],
    );
}

fn start(path: &Path) -> Server {
    let storage = StorageOptions::new("1", path).embedding(stub());
    let options =
        ServeOptions::with_storages([storage]).admin_listen(SocketAddr::from(([127, 0, 0, 1], 0)));
    let _spawn = spawn_lock();
    Server::start(options).unwrap()
}

fn client(addr: SocketAddr) -> Conn {
    let mut conn = Conn::open(addr);
    conn.call(
        "register",
        vec![
            s("1"),
            Value::Boolean(false),
            Value::Array(vec![s("kv"), s("catalog_query"), s("text")]),
        ],
    )
    .unwrap();
    conn
}

fn query(conn: &mut Conn, catalog: u64, tid: u64, mode: &str) -> Value {
    conn.call(
        "catalog_query",
        vec![p64(catalog), p64(tid + 1), plan(mode), Value::Nil],
    )
    .unwrap()
}

/// What the checks of the replies counted.
#[derive(Debug, Default)]
struct Counts {
    answered: usize,
    passages: usize,
    skipped: usize,
}

/// Check `reply`, the reply of a query at `tid + 1`, against the snapshot
/// of `tid`.
fn check(reply: &Value, tid: u64, mode: &str, at: &Snapshot, counts: &mut Counts) {
    if get(reply, "f").is_some() {
        counts.skipped += 1;
        return;
    }
    if let Some(e) = get(reply, "e") {
        // The index may load or step: it answers later.
        assert_eq!(
            e.as_str(),
            Some("unavailable"),
            "{mode} at {tid:#x}: {reply:?}"
        );
        counts.skipped += 1;
        return;
    }
    let rids = rids_of(reply);
    for rid in &rids {
        assert!(
            at.rids.contains(rid),
            "{mode} at {tid:#x}: the rid {rid} is not in the snapshot"
        );
    }
    let Some(Value::Array(found)) = get(reply, "ps") else {
        panic!("{mode} at {tid:#x}: no passages in {reply:?}");
    };
    assert_eq!(found.len(), rids.len(), "{mode} at {tid:#x}");
    for (rid, list) in rids.iter().zip(found) {
        let list = list.as_array().expect("a list of passages");
        let live = at.texts.get(rid);
        for passage in list {
            let p = passage.as_array().expect("a passage");
            let (start, end) = (
                p[2].as_u64().unwrap() as usize,
                p[3].as_u64().unwrap() as usize,
            );
            let text = p[5].as_str().unwrap();
            let live = live.unwrap_or_else(|| {
                panic!("{mode} at {tid:#x}: a passage of {rid}, which has no live text")
            });
            assert_eq!(
                live.get(start..end),
                Some(text),
                "{mode} at {tid:#x}: the passage of {rid} is not a slice of its live text"
            );
            counts.passages += 1;
        }
    }
    counts.answered += 1;
}

#[test]
fn readers_at_old_and_new_tids_see_only_the_texts_and_rids_of_their_snapshot() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-as-of");
    let path = dir.join("store");
    let (mut writer, first) = Writer::prepare(&path);
    let catalog = writer.catalog;
    let history: History = Arc::new(Mutex::new(vec![(first, writer.now.clone())]));
    let server = start(&path);
    let addr = server.addr();

    // The follower puts the vectors of the first texts.
    let mut conn = client(addr);
    let deadline = Instant::now() + WAIT;
    loop {
        let reply = query(&mut conn, catalog, first, "vector");
        let pending = get(&reply, "pd").and_then(Value::as_u64);
        if pending == Some(0) && rids_of(&reply).len() == FIRST.len() {
            break;
        }
        assert!(Instant::now() < deadline, "the first vectors: {reply:?}");
        thread::sleep(Duration::from_millis(50));
    }

    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..READERS)
        .map(|n| {
            let history = Arc::clone(&history);
            let done = Arc::clone(&done);
            thread::spawn(move || {
                let mut conn = client(addr);
                let mut replies = Vec::new();
                let mut turn = n;
                while !done.load(Ordering::Acquire) {
                    let tid = {
                        let history = history.lock().unwrap();
                        // A new tid, then an old one, in turn.
                        let at = if turn % 2 == 0 {
                            history.len() - 1
                        } else {
                            (turn / 2) % history.len()
                        };
                        history[at].0
                    };
                    for mode in ["vector", "hybrid"] {
                        replies.push((tid, mode, query(&mut conn, catalog, tid, mode)));
                    }
                    turn += 1;
                    thread::sleep(Duration::from_millis(5));
                }
                replies
            })
        })
        .collect();

    for round in 0..ROUNDS {
        let tid = writer.round(&mut conn, round);
        history.lock().unwrap().push((tid, writer.now.clone()));
        thread::sleep(Duration::from_millis(20));
    }
    done.store(true, Ordering::Release);
    let mut replies: Vec<(u64, &str, Value)> = Vec::new();
    for reader in readers {
        replies.extend(reader.join().unwrap());
    }

    // Once the follower put the last vectors, each tid once more.
    let history = history.lock().unwrap().clone();
    let last = history.last().unwrap();
    let deadline = Instant::now() + WAIT;
    loop {
        let reply = query(&mut conn, catalog, last.0, "vector");
        let pending = get(&reply, "pd").and_then(Value::as_u64);
        if pending == Some(0) && rids_of(&reply).len() == last.1.rids.len() {
            break;
        }
        assert!(Instant::now() < deadline, "the last vectors: {reply:?}");
        thread::sleep(Duration::from_millis(50));
    }
    for (tid, _) in &history {
        for mode in ["vector", "hybrid"] {
            replies.push((*tid, mode, query(&mut conn, catalog, *tid, mode)));
        }
    }
    // At the last tid, each mode answers with each rid of the snapshot.
    for mode in ["vector", "hybrid"] {
        let reply = query(&mut conn, catalog, last.0, mode);
        let rids: BTreeSet<i32> = rids_of(&reply).into_iter().collect();
        assert_eq!(rids, last.1.rids, "{mode} at the last tid: {reply:?}");
        replies.push((last.0, mode, reply));
    }
    drop(conn);
    server.stop();

    let snapshots: BTreeMap<u64, &Snapshot> = history.iter().map(|(t, s)| (*t, s)).collect();
    let mut counts = Counts::default();
    for (tid, mode, reply) in &replies {
        check(reply, *tid, mode, snapshots[tid], &mut counts);
    }
    assert!(
        counts.answered >= history.len(),
        "{counts:?} for {} tids",
        history.len()
    );
    assert!(counts.passages > 0, "{counts:?}");
    // The writes changed the rids and the texts.
    assert_ne!(history[0].1.rids, last.1.rids);
}
