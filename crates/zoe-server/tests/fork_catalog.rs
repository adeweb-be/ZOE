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
            map(vec![("n", s("atom")), ("w", Value::Array(vec![s(word)]))]),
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
    later.texts.insert(Catalog::rid(1), "kalo mite".to_owned());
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

// The read of the text index of the base (ADR 0063, section 8): a fork
// whose base holds an index at or before the fork tid answers from that
// index, with the texts of the fork as staged texts. The fork builds an
// index of its own only after its first text write, or when the index of
// the base is after the fork tid.

use zoe_catalog::text::index::directory;

/// The plan `portal_type == kind` with the text clause `Title: text`,
/// without sort and without rows.
fn of_type_with(kind: &str, text: &str) -> Value {
    let Value::Map(mut clause) = word(text) else {
        unreachable!()
    };
    clause.insert(0, (s("k"), s("t")));
    let Value::Map(mut plan) = of_type(kind) else {
        unreachable!()
    };
    let (_, clauses) = plan
        .iter_mut()
        .find(|(k, _)| k.as_str() == Some("c"))
        .expect("a plan has clauses");
    let Value::Array(clauses) = clauses else {
        unreachable!()
    };
    clauses.push(Value::Map(clause));
    Value::Map(plan)
}

/// The answers of `answers` at `tid`, then the rids of each type whose
/// text holds `mite`, from a plan of `catalog_query` with a text clause,
/// each sorted.
fn all_answers(conn: &mut Conn, catalog: u64, tid: u64) -> Vec<Vec<i32>> {
    let mut out = answers(conn, catalog, tid);
    for kind in TYPES {
        let args = vec![
            p64(catalog),
            p64(tid),
            of_type_with(kind, "mite"),
            Value::Nil,
        ];
        let mut rids = settled(conn, "catalog_query", args).unwrap();
        rids.sort_unstable();
        out.push(rids);
    }
    out
}

/// The answers of `all_answers` that the model of `catalog` gives.
fn all_expected(catalog: &Catalog) -> Vec<Vec<i32>> {
    let mut out = expected(catalog);
    let mite = catalog.with_word("mite");
    for kind in TYPES {
        out.push(
            catalog
                .rids(kind)
                .into_iter()
                .filter(|rid| mite.contains(rid))
                .collect(),
        );
    }
    out
}

/// The call `text_set` of the text `text` of `rid` in `Title`, read before
/// `before`.
fn text_set_call(catalog: u64, rid: i32, text: &str, before: u64) -> (&'static str, Vec<Value>) {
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
}

/// The call `text_unindex` of `rid` in `Title`, read before `before`.
fn text_unindex_call(catalog: u64, rid: i32, before: u64) -> (&'static str, Vec<Value>) {
    (
        "text_unindex",
        vec![p64(catalog), s("Title"), Value::from(rid), p64(before)],
    )
}

/// Tell if `test` holds within `WAIT`.
fn eventually(test: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + WAIT;
    while !test() {
        if Instant::now() > deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    true
}

/// Write the catalog of `at_fork` into a new store in `base`, then start
/// and stop a server on it, which builds its text index at the last tid.
/// Return the tid of the records, the last tid and the answers of the
/// server at the last tid.
fn base_with_index(base: &Path, at_fork: &mut Catalog) -> (u64, u64, Vec<Vec<i32>>) {
    let (records_tid, fork_tid) = {
        let store = open_store(base);
        prepare(&store, at_fork)
    };
    let catalog = at_fork.oid();
    let server = start(options(base));
    let mut conn = client(server.addr());
    let of_base = all_answers(&mut conn, catalog, fork_tid + 1);
    assert_eq!(of_base, all_expected(at_fork));
    drop(conn);
    server.stop();
    assert!(
        directory(base, catalog).is_dir(),
        "the base holds its index"
    );
    (records_tid, fork_tid, of_base)
}

/// Commit, with no server, the changes of the base after the fork tid:
/// three new entries with their texts, and the word `mite` for the entry
/// 1. Return the model of the base after them.
fn base_goes_on(base: &Path, catalog: u64) -> Catalog {
    let mut later = Catalog::new();
    later.model.records();
    for i in ENTRIES..ENTRIES + 3 {
        later.add(i);
    }
    later.texts.insert(Catalog::rid(1), "kalo mite".to_owned());
    let store = open_store(base);
    testing::commit(&store, &later.model.records(), &[], &[]).unwrap();
    let rids: Vec<i32> = (ENTRIES..ENTRIES + 3)
        .map(Catalog::rid)
        .chain([Catalog::rid(1)])
        .collect();
    testing::commit_text(&store, catalog, &later.text_ops(&rids), None, false).unwrap();
    later
}

#[test]
fn a_fork_reads_the_text_index_of_its_base_until_its_first_text_write() {
    let dir = fresh_dir("fork-catalog-base-index");
    let (base, fork) = (dir.join("base"), dir.join("fork"));

    // The base holds its text index at the fork tid. It goes on after the
    // fork tid with no server, so its index stays at the fork tid.
    let mut at_fork = Catalog::new();
    let (records_tid, fork_tid, of_base) = base_with_index(&base, &mut at_fork);
    let catalog = at_fork.oid();
    let later = base_goes_on(&base, catalog);
    assert_ne!(all_expected(&later), of_base);
    assert_eq!(
        Store::create_fork(&base, &fork, Some(Tid(fork_tid)), None).unwrap(),
        Tid(fork_tid)
    );
    let before = files(&base);

    // The first text query and the first catalog query give the answers of
    // the base at the fork tid, from the index of the base: the fork folder
    // holds no index.
    let server = start(options(&fork));
    let mut conn = client(server.addr());
    assert_eq!(last_tid(&mut conn), fork_tid);
    assert_eq!(all_answers(&mut conn, catalog, fork_tid + 1), of_base);
    assert!(
        !directory(&fork, catalog).exists(),
        "the fork reads the index of its base and builds none"
    );

    // A commit of the fork without a text: a new entry with no text. It
    // needs no index of the fork.
    let mut mine = Catalog::new();
    let mut serials: HashMap<u64, u64> = mine
        .model
        .records()
        .iter()
        .map(|(oid, _)| (*oid, records_tid))
        .collect();
    let new = Catalog::rid(ENTRIES);
    mine.add(ENTRIES);
    mine.texts.remove(&new);
    let first = commit(&mut conn, &mut serials, &mine.model.records(), vec![]);
    assert!(first > fork_tid);
    let at_first = all_expected(&mine);
    assert_eq!(all_answers(&mut conn, catalog, first + 1), at_first);
    assert!(
        !directory(&fork, catalog).exists(),
        "a commit without a text needs no index of the fork"
    );

    // The first text write of the fork: the text of the new entry, a
    // changed text and an unindex.
    mine.texts.insert(new, "kalo mite".to_owned());
    mine.texts.insert(Catalog::rid(2), "kalo mite".to_owned());
    mine.texts.remove(&Catalog::rid(3));
    let second = commit(
        &mut conn,
        &mut serials,
        &[],
        vec![
            text_set_call(catalog, new, "kalo mite", first + 1),
            text_set_call(catalog, Catalog::rid(2), "kalo mite", first + 1),
            text_unindex_call(catalog, Catalog::rid(3), first + 1),
        ],
    );
    let of_fork = all_answers(&mut conn, catalog, second + 1);
    assert_eq!(of_fork, all_expected(&mine));
    assert_ne!(of_fork, of_base);
    // The earlier snapshots keep their answers.
    assert_eq!(all_answers(&mut conn, catalog, first + 1), at_first);
    assert_eq!(all_answers(&mut conn, catalog, fork_tid + 1), of_base);
    // The first text write makes the fork build an index of its own.
    assert!(
        eventually(|| directory(&fork, catalog).is_dir()),
        "the fork builds its own index after its first text write"
    );
    assert_eq!(all_answers(&mut conn, catalog, second + 1), of_fork);
    drop(conn);
    server.stop();

    // A server on the fork with its own index, then a server that builds
    // the mirror and the text index of the fork from scratch, give the
    // same answers.
    let server = start(options(&fork));
    let mut conn = client(server.addr());
    assert_eq!(all_answers(&mut conn, catalog, second + 1), of_fork);
    drop(conn);
    server.stop();
    std::fs::remove_dir_all(fork.join("text")).unwrap();
    let server = start(options(&fork));
    let mut conn = client(server.addr());
    assert_eq!(all_answers(&mut conn, catalog, second + 1), of_fork);
    // The mirror starts at the last tid, so only the text queries, which
    // need no mirror, read the fork tid.
    for (n, text) in ["kalo", "mite"].into_iter().enumerate() {
        let args = vec![p64(catalog), p64(fork_tid + 1), word(text), Value::Nil];
        let mut rids = settled(&mut conn, "text_query", args).unwrap();
        rids.sort_unstable();
        assert_eq!(rids, of_base[TYPES.len() + n]);
    }
    drop(conn);
    server.stop();

    assert_eq!(files(&base), before);
}

#[test]
fn a_fork_whose_base_holds_an_index_after_the_fork_tid_builds_its_own() {
    let dir = fresh_dir("fork-catalog-index-after");
    let (base, fork) = (dir.join("base"), dir.join("fork"));

    // The base goes on after the fork tid, then a server on it builds its
    // text index at its last tid, after the fork tid.
    let mut at_fork = Catalog::new();
    let fork_tid = {
        let store = open_store(&base);
        prepare(&store, &mut at_fork).1
    };
    let catalog = at_fork.oid();
    let later = base_goes_on(&base, catalog);
    let last = {
        let store = open_store(&base);
        store.last_transaction().0
    };
    assert!(last > fork_tid);
    let server = start(options(&base));
    let mut conn = client(server.addr());
    assert_eq!(
        all_answers(&mut conn, catalog, last + 1),
        all_expected(&later)
    );
    drop(conn);
    server.stop();
    assert!(
        directory(&base, catalog).is_dir(),
        "the base holds its index"
    );
    assert_eq!(
        Store::create_fork(&base, &fork, Some(Tid(fork_tid)), None).unwrap(),
        Tid(fork_tid)
    );
    let before = files(&base);

    // The fork builds an index of its own, and answers as the base at the
    // fork tid.
    let server = start(options(&fork));
    let mut conn = client(server.addr());
    assert_eq!(
        all_answers(&mut conn, catalog, fork_tid + 1),
        all_expected(&at_fork)
    );
    assert!(
        directory(&fork, catalog).is_dir(),
        "the fork builds its own index"
    );
    drop(conn);
    server.stop();

    assert_eq!(files(&base), before);
}

#[test]
fn a_fork_of_a_fork_reads_the_text_index_of_the_level_that_holds_one() {
    let dir = fresh_dir("fork-catalog-two-levels");
    let (base, middle, fork) = (dir.join("base"), dir.join("middle"), dir.join("fork"));

    // The base holds its text index at the fork tid of the middle fork.
    let mut at_fork = Catalog::new();
    let (_, fork_tid, of_base) = base_with_index(&base, &mut at_fork);
    let catalog = at_fork.oid();
    base_goes_on(&base, catalog);
    Store::create_fork(&base, &middle, Some(Tid(fork_tid)), None).unwrap();

    // The middle fork commits a new entry with no text, with no server: it
    // holds no index. The top fork forks it at that commit.
    let mut mine = Catalog::new();
    mine.model.records();
    mine.add(ENTRIES);
    mine.texts.remove(&Catalog::rid(ENTRIES));
    let middle_tid = {
        let store = open_store(&middle);
        testing::commit(&store, &mine.model.records(), &[], &[]).unwrap()
    };
    assert!(middle_tid > fork_tid);
    assert_eq!(
        Store::create_fork(&middle, &fork, None, None).unwrap(),
        Tid(middle_tid)
    );
    let base_files = files(&base);
    let middle_files = files(&middle);

    // The top fork answers from the index of the base, and no fork folder
    // holds an index. Its mirror starts at the tid of the middle fork, so
    // only the text queries, which need no mirror, read the fork tid of
    // the middle fork.
    let server = start(options(&fork));
    let mut conn = client(server.addr());
    assert_eq!(
        all_answers(&mut conn, catalog, middle_tid + 1),
        all_expected(&mine)
    );
    for (n, text) in ["kalo", "mite"].into_iter().enumerate() {
        let args = vec![p64(catalog), p64(fork_tid + 1), word(text), Value::Nil];
        let mut rids = settled(&mut conn, "text_query", args).unwrap();
        rids.sort_unstable();
        assert_eq!(rids, of_base[TYPES.len() + n]);
    }
    assert!(!directory(&fork, catalog).exists());
    assert!(!directory(&middle, catalog).exists());
    drop(conn);
    server.stop();

    assert_eq!(files(&base), base_files);
    assert_eq!(files(&middle), middle_files);
}
