//! Acceptance test of the catalog mirror and the text index of a fork in
//! `zoe serve` (ADR 0063, section 8).
//!
//! A base holds a registered catalog of `zoe_catalog::testing`, with the
//! settings of its text index `Title` in `zoe.text` and a text for each
//! entry. After the fork tid F, the base goes on: it catalogs more
//! entries and gives one more entry the word `mite`. The fork reads the
//! base as of F.
//!
//! - Before any write, `catalog_query` and `text_query` through
//!   `zoe serve --path FORK` give the answers of the base at F, which a
//!   server on the base gave before the base went on.
//! - After commits of the fork, which catalog new entries, change a text
//!   and unindex one, the answers equal those of a server that builds the
//!   mirror and the text index of the fork from scratch, and those that
//!   the catalog model gives.
//! - No byte of the base changes.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::{CatalogSettings, IndexSettings};
use zoe_catalog::value::Val;
use zoe_core::{Store, Tid};
use zoe_server::serve::{ServeOptions, Server};

mod common;

use common::{Conn, Value, fresh_dir, open_store, p64, spawn_lock, u64_of};

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(30);

const DECLARED: &[&str] = &["kv", "catalog_query", "text"];

const TYPES: [&str; 3] = ["Document", "Folder", "News Item"];

/// The entries of the base at the fork tid.
const ENTRIES: usize = 12;

/// A catalog with a FieldIndex `portal_type` and the column `getId`. The
/// entry `i` has the rid `1000 + 2 i`, the type `TYPES[i % 3]` and the
/// text `kalo` in `Title`, with `mite` for each third entry.
struct Catalog {
    model: CatalogModel,
    /// The type of each rid.
    types: HashMap<i32, &'static str>,
    /// The text of each rid.
    texts: BTreeMap<i32, String>,
}

impl Catalog {
    fn new() -> Catalog {
        let model = CatalogModel::new(10, &[("portal_type", IndexKind::Field)], &["getId"]);
        let mut catalog = Catalog {
            model,
            types: HashMap::new(),
            texts: BTreeMap::new(),
        };
        for i in 0..ENTRIES {
            catalog.add(i);
        }
        catalog
    }

    fn rid(i: usize) -> i32 {
        1000 + 2 * i as i32
    }

    /// Catalog the entry `i`, with its text.
    fn add(&mut self, i: usize) {
        let rid = Catalog::rid(i);
        let kind = TYPES[i % 3];
        self.types.insert(rid, kind);
        self.model.catalog(
            rid,
            &format!("/site/item-{i}"),
            &[
                ("portal_type", Val::Str(kind.into())),
                ("getId", Val::Str(format!("item-{i}").into())),
            ],
        );
        let text = if i.is_multiple_of(3) {
            "kalo mite"
        } else {
            "kalo"
        };
        self.texts.insert(rid, text.to_owned());
    }

    fn oid(&self) -> u64 {
        self.model.oid()
    }

    /// The rids of the entries of the type `kind`, in ascending order.
    fn rids(&self, kind: &str) -> Vec<i32> {
        let mut rids: Vec<i32> = self
            .types
            .iter()
            .filter(|(_, t)| **t == kind)
            .map(|(r, _)| *r)
            .collect();
        rids.sort_unstable();
        rids
    }

    /// The rids whose text holds `word`, in ascending order.
    fn with_word(&self, word: &str) -> Vec<i32> {
        self.texts
            .iter()
            .filter(|(_, text)| text.split(' ').any(|w| w == word))
            .map(|(rid, _)| *rid)
            .collect()
    }

    /// The text ops that set the text of each rid of `rids`.
    fn text_ops(&self, rids: &[i32]) -> Vec<TextOp<'_>> {
        rids.iter()
            .map(|rid| TextOp::Set {
                index: "Title",
                rid: *rid,
                language: "en",
                text: &self.texts[rid],
            })
            .collect()
    }
}

/// The settings of the text index `Title`, in English.
fn settings() -> CatalogSettings {
    let mut out = CatalogSettings::default();
    out.indexes
        .insert("Title".into(), IndexSettings::enhanced(&["en"]));
    out
}

/// Write the catalog, its registration, its settings and its texts into
/// the store `store`. Return the tid of the records and the last tid.
fn prepare(store: &Store, catalog: &mut Catalog) -> (u64, u64) {
    let records = catalog.model.records();
    let first = testing::commit(store, &records, &[catalog.model.key()], &[]).unwrap();
    let rids: Vec<i32> = catalog.texts.keys().copied().collect();
    let last = testing::commit_text(
        store,
        catalog.oid(),
        &catalog.text_ops(&rids),
        Some(&settings()),
        false,
    )
    .unwrap();
    (first, last)
}

fn s(text: &str) -> Value {
    Value::from(text)
}

fn map(items: Vec<(&str, Value)>) -> Value {
    Value::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect())
}

/// The plan `portal_type == kind`, without sort and without rows.
fn of_type(kind: &str) -> Value {
    map(vec![
        (
            "c",
            Value::Array(vec![map(vec![
                ("k", s("v")),
                ("i", s("portal_type")),
                ("q", Value::Array(vec![s(kind)])),
                ("and", Value::Boolean(false)),
                ("r", Value::Nil),
                ("not", Value::Array(vec![])),
            ])]),
        ),
        ("s", Value::Array(vec![])),
        ("l", Value::Nil),
        ("bs", Value::from(0)),
        ("bz", Value::Nil),
        ("cols", Value::Nil),
        ("rn", Value::from(0)),
    ])
}

/// The text clause of `text_query` on `Title` for the word `word`.
fn word(word: &str) -> Value {
    map(vec![
        ("i", s("Title")),
        (
            "q",
            map(vec![
                ("n", s("atom")),
                ("w", Value::Array(vec![s(word)])),
            ]),
        ),
        ("lg", Value::Nil),
        ("cl", Value::Array(vec![])),
        ("st", Value::Array(vec![])),
        ("set", Value::Nil),
    ])
}

fn options(path: &Path) -> ServeOptions {
    ServeOptions::new(path).admin_listen(SocketAddr::from(([127, 0, 0, 1], 0)))
}

/// Start the server of `options` in the process. The start opens the
/// store, so it holds the mutex of the spawns, as `open_store` does.
fn start(options: ServeOptions) -> Server {
    let _spawn = spawn_lock();
    Server::start(options).unwrap()
}

/// Connect to `addr` and register with the storage `1`.
fn client(addr: SocketAddr) -> Conn {
    let mut conn = Conn::open(addr);
    conn.call(
        "register",
        vec![
            s("1"),
            Value::Boolean(false),
            Value::Array(DECLARED.iter().map(|e| s(e)).collect()),
        ],
    )
    .unwrap();
    conn
}

fn get<'a>(reply: &'a Value, key: &str) -> Option<&'a Value> {
    reply
        .as_map()
        .expect("a reply is a map")
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}

/// The rids of a native reply, or the reason of a fallback or an error.
fn answer(reply: &Value) -> Result<Vec<i32>, String> {
    for key in ["f", "e"] {
        if let Some(reason) = get(reply, key) {
            return Err(reason.as_str().unwrap_or("?").to_owned());
        }
    }
    let Some(Value::Binary(bytes)) = get(reply, "r") else {
        panic!("a reply without r: {reply:?}");
    };
    Ok(bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|c| i32::from_be_bytes(*c))
        .collect())
}

/// Call `method` until its reply is an answer, at most `WAIT`. Return the
/// last answer.
fn settled(conn: &mut Conn, method: &str, args: Vec<Value>) -> Result<Vec<i32>, String> {
    let deadline = Instant::now() + WAIT;
    loop {
        let found = answer(&conn.call(method, args.clone()).unwrap());
        if found.is_ok() || Instant::now() > deadline {
            return found;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The answers of the queries of the test at `tid`: the rids of each type,
/// then the rids with `kalo` and with `mite`, each sorted.
fn answers(conn: &mut Conn, catalog: u64, tid: u64) -> Vec<Vec<i32>> {
    let mut out = Vec::new();
    for kind in TYPES {
        let args = vec![p64(catalog), p64(tid), of_type(kind), Value::Nil];
        out.push(settled(conn, "catalog_query", args).unwrap());
    }
    for text in ["kalo", "mite"] {
        let args = vec![p64(catalog), p64(tid), word(text), Value::Nil];
        let mut rids = settled(conn, "text_query", args).unwrap();
        rids.sort_unstable();
        out.push(rids);
    }
    out
}

/// The answers that the model of `catalog` gives.
fn expected(catalog: &Catalog) -> Vec<Vec<i32>> {
    let mut out: Vec<Vec<i32>> = TYPES.iter().map(|kind| catalog.rids(kind)).collect();
    out.push(catalog.with_word("kalo"));
    out.push(catalog.with_word("mite"));
    out
}

fn last_tid(conn: &mut Conn) -> u64 {
    u64_of(&conn.call("lastTransaction", vec![]).unwrap())
}

/// Commit `records`, with the serials of `serials`, and the text calls
/// `texts` through `conn` in one transaction. Return the tid.
fn commit(
    conn: &mut Conn,
    serials: &mut HashMap<u64, u64>,
    records: &[(u64, Vec<u8>)],
    texts: Vec<(&str, Vec<Value>)>,
) -> u64 {
    let id = Value::from(1);
    common::begin(conn, 1);
    for (oid, data) in records {
        let serial = serials.get(oid).copied().unwrap_or(0);
        conn.send_async(
            "storea",
            vec![
                p64(*oid),
                p64(serial),
                Value::Binary(data.clone()),
                id.clone(),
            ],
        );
    }
    for (method, args) in texts {
        conn.send_async(method, args);
    }
    conn.call("vote", vec![id.clone()]).unwrap();
    let tid = u64_of(&conn.call("tpc_finish", vec![id]).unwrap());
    for (oid, _) in records {
        serials.insert(*oid, tid);
    }
    tid
}

/// Return the bytes of each file under `dir`, by path.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(next) = todo.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
            } else {
                found.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    found
}

#[test]
fn a_fork_answers_as_its_base_at_the_fork_tid_then_as_a_mirror_of_the_fork() {
    let dir = fresh_dir("fork-catalog");
    let (base, fork) = (dir.join("base"), dir.join("fork"));

    // The base at the fork tid, and the answers of a server on it.
    let mut at_fork = Catalog::new();
    let (records_tid, fork_tid) = {
        let store = open_store(&base);
        prepare(&store, &mut at_fork)
    };
    let catalog = at_fork.oid();
    let server = start(options(&base));
    let mut conn = client(server.addr());
    let of_base = answers(&mut conn, catalog, fork_tid + 1);
    assert_eq!(of_base, expected(&at_fork));
    drop(conn);
    server.stop();

    // The base goes on after the fork tid.
    let mut later = Catalog::new();
    later.model.records();
    for i in ENTRIES..ENTRIES + 3 {
        later.add(i);
    }
    later
        .texts
        .insert(Catalog::rid(1), "kalo mite".to_owned());
    {
        let store = open_store(&base);
        testing::commit(&store, &later.model.records(), &[], &[]).unwrap();
        let rids: Vec<i32> = (ENTRIES..ENTRIES + 3)
            .map(Catalog::rid)
            .chain([Catalog::rid(1)])
            .collect();
        testing::commit_text(&store, catalog, &later.text_ops(&rids), None, false).unwrap();
        assert!(store.last_transaction().0 > fork_tid);
    }
    assert_ne!(expected(&later), of_base);
    assert_eq!(
        Store::create_fork(&base, &fork, Some(Tid(fork_tid)), None).unwrap(),
        Tid(fork_tid)
    );
    let before = files(&base);

    // Before any write, the fork answers as the base at the fork tid.
    let server = start(options(&fork));
    let mut conn = client(server.addr());
    assert_eq!(last_tid(&mut conn), fork_tid);
    assert_eq!(answers(&mut conn, catalog, fork_tid + 1), of_base);

    // Commits of the fork: new entries, a changed text and an unindex.
    let mut mine = Catalog::new();
    // Each record of the catalog at the fork tid has the serial of the
    // first commit of the base.
    let mut serials: HashMap<u64, u64> = mine
        .model
        .records()
        .iter()
        .map(|(oid, _)| (*oid, records_tid))
        .collect();
    for i in ENTRIES..ENTRIES + 2 {
        mine.add(i);
    }
    let new = [Catalog::rid(ENTRIES), Catalog::rid(ENTRIES + 1)];
    let text_set = |rid: i32, text: &str, before: u64| {
        (
            "text_set",
            vec![
                p64(catalog),
                s("Title"),
                Value::from(rid),
                s("en"),
                s(text),
                p64(before),
            ],
        )
    };
    let before_tid = last_tid(&mut conn) + 1;
    let texts = new
        .iter()
        .map(|rid| text_set(*rid, &mine.texts[rid], before_tid))
        .collect();
    let first = commit(&mut conn, &mut serials, &mine.model.records(), texts);
    assert!(first > fork_tid);
    mine.texts.insert(Catalog::rid(2), "kalo mite".to_owned());
    mine.texts.remove(&Catalog::rid(3));
    let second = commit(
        &mut conn,
        &mut serials,
        &[],
        vec![
            text_set(Catalog::rid(2), "kalo mite", first + 1),
            (
                "text_unindex",
                vec![
                    p64(catalog),
                    s("Title"),
                    Value::from(Catalog::rid(3)),
                    p64(first + 1),
                ],
            ),
        ],
    );
    let of_fork = answers(&mut conn, catalog, second + 1);
    assert_eq!(of_fork, expected(&mine));
    assert_ne!(of_fork, of_base);
    // The snapshot of the fork tid keeps the answers of the base.
    assert_eq!(answers(&mut conn, catalog, fork_tid + 1), of_base);
    drop(conn);
    server.stop();

    // A server that builds the mirror and the text index of the fork from
    // scratch gives the same answers.
    let text = fork.join("text");
    assert!(text.is_dir(), "the fork keeps its text index in its folder");
    std::fs::remove_dir_all(&text).unwrap();
    let server = start(options(&fork));
    let mut conn = client(server.addr());
    assert_eq!(answers(&mut conn, catalog, second + 1), of_fork);
    drop(conn);
    server.stop();

    assert_eq!(files(&base), before);
}
