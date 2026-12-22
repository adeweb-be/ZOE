//! Acceptance test of the extension `text` over the protocol (ADR 0060,
//! sections 8, 10, 12 and 13): the text deltas in the transaction of a
//! connection, the text clause of `catalog_query`, and `text_query` and
//! `text_info` on the text index of each catalog in `zoe serve`.
//!
//! A store holds a catalog of `zoe_catalog::testing`, its registration key
//! and the settings of its text indexes in `zoe.text`. The server opens the
//! text index of the catalog in `text/<oid>/` of the store directory, or
//! builds it, in the background after its open. The tests run the server in
//! the process, so a test hook can hold a rebuild; the test of the threads
//! runs in a process of its own.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::CatalogSettings;
use zoe_catalog::value::Val;
use zoe_catalog::{Config, Hooks, Mirrors, Wire};
use zoe_core::Store;

#[path = "common/catalog.rs"]
mod catalog;
mod common;

use catalog::{
    QUERY_AND_TEXT as DECLARED, atom, commit_over_current, get, ints, mirrors, of_type, options,
    plan, s, start, text_clause as plan_clause, text_config, text_query_clause as clause, value_of,
    wire_of,
};
use common::admin::metrics;
use common::{Conn, Value, fresh_dir, last_tid, open_store, p64};

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(30);

/// The settings of the text index `Title`, in English.
fn settings() -> CatalogSettings {
    catalog::settings("Title")
}

/// A catalog of `n` entries of the types Document and Folder, with the
/// column `getId` of `cell` bytes, and its texts in `Title`: `kalo` in
/// each, and `mite` in one entry in 3. Return the model and the tid.
fn prepare(path: &Path, n: i32, cell: usize, register: bool) -> (CatalogModel, u64) {
    let store = open_store(path);
    let mut model = CatalogModel::new(10, &[("portal_type", IndexKind::Field)], &["getId"]);
    let mut texts = Vec::new();
    for i in 0..n {
        let rid = 1000 + i;
        let kind = if i % 2 == 0 { "Document" } else { "Folder" };
        let id = format!("{i:04}{}", "x".repeat(cell.saturating_sub(4)));
        model.catalog(
            rid,
            &format!("/site/item-{i}"),
            &[
                ("portal_type", Val::Str(kind.into())),
                ("getId", Val::Str(id.into())),
            ],
        );
        let text = if i % 3 == 0 { "kalo mite" } else { "kalo" };
        texts.push((rid, text));
    }
    let keys: Vec<[u8; 8]> = if register { vec![model.key()] } else { vec![] };
    testing::commit(&store, &model.records(), &keys, &[]).unwrap();
    let ops: Vec<TextOp<'_>> = texts
        .iter()
        .map(|(rid, text)| TextOp::Set {
            index: "Title",
            rid: *rid,
            language: "en",
            text,
        })
        .collect();
    let settings = register.then(settings);
    let tid = testing::commit_text(&store, model.oid(), &ops, settings.as_ref(), false).unwrap();
    (model, tid)
}

/// Connect to `addr` and register with the storage `1`, declaring
/// `extensions`.
fn client(addr: SocketAddr, extensions: &[&str]) -> Conn {
    Conn::open_with(addr, "1", false, extensions)
}

/// `text_query` at `tid` with no filter.
fn text_query(conn: &mut Conn, catalog: u64, tid: u64, clause: &Value) -> Value {
    conn.call(
        "text_query",
        vec![p64(catalog), p64(tid), clause.clone(), Value::Nil],
    )
    .unwrap()
}

/// `text_query` until the index answers, at most `WAIT`.
fn answered(conn: &mut Conn, catalog: u64, tid: u64, clause: &Value) -> Value {
    let deadline = Instant::now() + WAIT;
    loop {
        let reply = text_query(conn, catalog, tid, clause);
        if get(&reply, "e").is_none() || Instant::now() > deadline {
            return reply;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Commit the text deltas `calls`, each a method and its arguments, in one
/// transaction of `conn`. Return the tid.
fn commit_texts(conn: &mut Conn, calls: Vec<(&str, Vec<Value>)>) -> u64 {
    commit_over_current(conn, &[], calls)
}

fn text_set(catalog: u64, rid: i32, text: &str, before: u64) -> (&'static str, Vec<Value>) {
    catalog::text_set(catalog, "Title", rid, text, before)
}

#[test]
fn deltas_commit_with_their_transaction_and_abort_with_it() {
    let dir = fresh_dir("text-commit");
    let path = dir.join("store");
    let (model, tid) = prepare(&path, 6, 4, true);
    let server = start(options(&path));
    let mut conn = client(server.addr(), DECLARED);
    let catalog = model.oid();
    let q = clause("Title", atom(&["ruso"]));
    assert_eq!(
        ints(get(&answered(&mut conn, catalog, tid + 1, &q), "r")),
        Vec::<i32>::new()
    );
    let before = last_tid(&mut conn) + 1;
    let committed = commit_texts(&mut conn, vec![text_set(catalog, 1001, "ruso", before)]);
    let reply = answered(&mut conn, catalog, committed + 1, &q);
    assert_eq!(ints(get(&reply, "r")), vec![1001]);
    // An aborted transaction leaves nothing.
    common::begin(&mut conn, 2);
    conn.send_async("text_set", text_set(catalog, 1002, "ruso", committed + 1).1);
    conn.call("tpc_abort", vec![Value::from(2)]).unwrap();
    let now = last_tid(&mut conn) + 1;
    assert_eq!(
        ints(get(&answered(&mut conn, catalog, now, &q), "r")),
        vec![1001]
    );
    // An unindex and a clear in a transaction.
    let tid = commit_texts(
        &mut conn,
        vec![(
            "text_unindex",
            vec![p64(catalog), s("Title"), Value::from(1001), p64(now)],
        )],
    );
    assert_eq!(
        ints(get(&answered(&mut conn, catalog, tid + 1, &q), "r")),
        Vec::<i32>::new()
    );
    let tid = commit_texts(
        &mut conn,
        vec![("text_clear", vec![p64(catalog), s("Title")])],
    );
    let all = clause("Title", atom(&["kalo"]));
    assert_eq!(
        ints(get(&answered(&mut conn, catalog, tid + 1, &all), "r")),
        Vec::<i32>::new()
    );
    server.stop();
}

#[test]
fn a_text_conflict_fails_the_vote_of_the_second_client() {
    let dir = fresh_dir("text-conflict");
    let path = dir.join("store");
    let (model, _) = prepare(&path, 4, 4, true);
    let server = start(options(&path));
    let catalog = model.oid();
    let mut first = client(server.addr(), DECLARED);
    let mut second = client(server.addr(), DECLARED);
    let before = last_tid(&mut first) + 1;
    commit_texts(&mut first, vec![text_set(catalog, 1000, "ruso", before)]);
    common::begin(&mut second, 1);
    second.send_async("text_set", text_set(catalog, 1000, "vite", before).1);
    let fault = second.call("vote", vec![Value::from(1)]).unwrap_err();
    assert_eq!(fault.class, "ZODB.POSException.ConflictError");
    second.call("tpc_abort", vec![Value::from(1)]).unwrap();
    // A bad rid fails the vote with `ValueError`.
    common::begin(&mut second, 2);
    second.send_async(
        "text_set",
        vec![
            p64(catalog),
            s("Title"),
            Value::from(1i64 << 40),
            s("en"),
            s("x"),
            p64(before),
        ],
    );
    let fault = second.call("vote", vec![Value::from(2)]).unwrap_err();
    assert_eq!(fault.class, "builtins.ValueError");
    server.stop();
}

#[test]
fn a_connection_that_did_not_declare_text_gets_value_error() {
    let dir = fresh_dir("text-undeclared");
    let path = dir.join("store");
    let (model, tid) = prepare(&path, 4, 4, true);
    let server = start(options(&path));
    let catalog = model.oid();
    let mut conn = client(server.addr(), &["kv", "catalog_query"]);
    let calls: Vec<(&str, Vec<Value>)> = vec![
        (
            "text_query",
            vec![
                p64(catalog),
                p64(tid + 1),
                clause("Title", atom(&["kalo"])),
                Value::Nil,
            ],
        ),
        (
            "text_info",
            vec![p64(catalog), s("Title"), p64(tid + 1), Value::Nil],
        ),
        text_set(catalog, 1, "x", tid + 1),
        (
            "text_unindex",
            vec![p64(catalog), s("Title"), Value::from(1), p64(tid + 1)],
        ),
        ("text_clear", vec![p64(catalog), s("Title")]),
    ];
    for (method, args) in calls {
        let fault = conn.call(method, args).unwrap_err();
        assert_eq!(fault.class, "builtins.ValueError", "{method}");
    }
    // The connection stays open.
    assert!(conn.call("lastTransaction", vec![]).is_ok());
    // A stock register gets no `extensions` key.
    let mut stock = Conn::open(server.addr());
    stock.register("1", false).unwrap();
    let info = stock.call("get_info", vec![]).unwrap();
    assert!(get(&info, "extensions").is_none());
    server.stop();
}

/// Start the mirrors of `store` in the process, with its text indexes in
/// `dir`.
fn in_process(store: &Arc<Store>, dir: &Path) -> Mirrors {
    let config = Config {
        text: text_config(dir),
        ..Config::default()
    };
    mirrors(store, config)
}

#[test]
fn zoe_serve_gives_the_replies_of_the_index_in_the_process() {
    let dir = fresh_dir("text-same");
    let path = dir.join("store");
    let (model, tid) = prepare(&path, 30, 4, true);
    let catalog = model.oid();
    let queries = [
        plan(
            vec![of_type("Document"), plan_clause("Title", atom(&["mite"]))],
            None,
            0,
        ),
        plan(
            vec![plan_clause("Title", atom(&["kalo"]))],
            Some(&["getId"]),
            5,
        ),
    ];
    let text = clause("Title", atom(&["mite"]));
    let server = start(options(&path));
    let mut conn = client(server.addr(), DECLARED);
    answered(&mut conn, catalog, tid + 1, &text);
    let deadline = Instant::now() + WAIT;
    let mut served = Vec::new();
    for q in &queries {
        let reply = loop {
            let reply = conn
                .call(
                    "catalog_query",
                    vec![p64(catalog), p64(tid + 1), q.clone(), Value::Nil],
                )
                .unwrap();
            let pending = get(&reply, "f")
                .and_then(Value::as_str)
                .is_some_and(|f| f == "not_ready" || f == "not_registered");
            if !pending || Instant::now() > deadline {
                break reply;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(get(&reply, "r").is_some(), "{reply:?}");
        served.push(reply);
    }
    let served_text = text_query(&mut conn, catalog, tid + 1, &text);
    server.stop();
    let store = Arc::new(open_store(&path));
    let mirrors = in_process(&store, &path);
    assert!(mirrors.wait_for(catalog, WAIT, |s| s.is_some_and(|s| s.state == "ready")));
    let texts = mirrors.texts().unwrap();
    assert!(texts.wait_for(catalog, WAIT, |c| c.is_some_and(|c| c.ready)));
    for (q, reply) in queries.iter().zip(&served) {
        let answer = mirrors.query_wire(catalog, tid + 1, &wire_of(q)).unwrap();
        let local = value_of(zoe_catalog::encode_reply(tid + 1, &answer));
        assert_eq!(&local, reply);
    }
    let local = zoe_catalog::text::engine::text_query(
        Some(texts),
        &store,
        catalog,
        tid + 1,
        &wire_of(&text),
        &Wire::Nil,
    )
    .unwrap();
    let local = value_of(zoe_catalog::text::clause::encode_hits(tid + 1, &local));
    assert_eq!(local, served_text);
    mirrors.stop();
}

/// A hook that holds the thread until the test releases it.
#[derive(Clone, Default)]
struct Hold(Arc<(Mutex<(bool, bool)>, Condvar)>);

impl Hold {
    fn wait(&self) {
        let (lock, cv) = &*self.0;
        let mut state = lock.lock().unwrap();
        state.0 = true;
        cv.notify_all();
        while !state.1 {
            state = cv.wait(state).unwrap();
        }
    }

    fn reached(&self) {
        let (lock, cv) = &*self.0;
        let mut state = lock.lock().unwrap();
        while !state.0 {
            state = cv.wait_timeout(state, WAIT).unwrap().0;
        }
    }

    fn release(&self) {
        let (lock, cv) = &*self.0;
        lock.lock().unwrap().1 = true;
        cv.notify_all();
    }
}

#[test]
fn while_the_directory_builds_a_text_clause_is_unavailable_and_a_plan_without_one_is_answered() {
    let dir = fresh_dir("text-building");
    let path = dir.join("store");
    let (model, tid) = prepare(&path, 10, 4, true);
    let catalog = model.oid();
    let hold = Hold::default();
    let hook = hold.clone();
    let hooks = Hooks {
        before_text_build: Some(Arc::new(move |_| hook.wait())),
        ..Hooks::default()
    };
    let wait = Duration::from_millis(300);
    let server = start(options(&path).catalog_wait(wait).catalog_hooks(hooks));
    hold.reached();
    let mut conn = client(server.addr(), DECLARED);
    let plain = plan(vec![of_type("Document")], None, 0);
    let deadline = Instant::now() + WAIT;
    loop {
        let reply = conn
            .call(
                "catalog_query",
                vec![p64(catalog), p64(tid + 1), plain.clone(), Value::Nil],
            )
            .unwrap();
        if get(&reply, "r").is_some() {
            assert_eq!(ints(get(&reply, "r")).len(), 5);
            break;
        }
        assert!(Instant::now() < deadline, "{reply:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    let with_text = plan(
        vec![of_type("Document"), plan_clause("Title", atom(&["kalo"]))],
        None,
        0,
    );
    let started = Instant::now();
    let reply = conn
        .call(
            "catalog_query",
            vec![p64(catalog), p64(tid + 1), with_text, Value::Nil],
        )
        .unwrap();
    assert_eq!(
        get(&reply, "e").and_then(Value::as_str),
        Some("unavailable")
    );
    assert!(started.elapsed() >= wait);
    let reply = text_query(
        &mut conn,
        catalog,
        tid + 1,
        &clause("Title", atom(&["kalo"])),
    );
    assert_eq!(
        get(&reply, "e").and_then(Value::as_str),
        Some("unavailable")
    );
    hold.release();
    let reply = answered(
        &mut conn,
        catalog,
        tid + 1,
        &clause("Title", atom(&["kalo"])),
    );
    assert_eq!(ints(get(&reply, "r")).len(), 10);
    server.stop();
}

#[test]
fn a_reply_over_16_mib_gets_too_large() {
    let dir = fresh_dir("text-too-large");
    let path = dir.join("store");
    // 180 rows of 100 KB each: 18 MB of cells.
    let (model, tid) = prepare(&path, 180, 100_000, true);
    let catalog = model.oid();
    let server = start(options(&path));
    let mut conn = client(server.addr(), DECLARED);
    answered(
        &mut conn,
        catalog,
        tid + 1,
        &clause("Title", atom(&["kalo"])),
    );
    let q = plan(
        vec![plan_clause("Title", atom(&["kalo"]))],
        Some(&["getId"]),
        180,
    );
    let small = plan(
        vec![plan_clause("Title", atom(&["kalo"]))],
        Some(&["getId"]),
        10,
    );
    let deadline = Instant::now() + WAIT;
    loop {
        let reply = conn
            .call(
                "catalog_query",
                vec![p64(catalog), p64(tid + 1), small.clone(), Value::Nil],
            )
            .unwrap();
        if get(&reply, "r").is_some() {
            break;
        }
        assert!(Instant::now() < deadline, "{reply:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    let reply = conn
        .call(
            "catalog_query",
            vec![p64(catalog), p64(tid + 1), q, Value::Nil],
        )
        .unwrap();
    assert_eq!(get(&reply, "e").and_then(Value::as_str), Some("too_large"));
    server.stop();
}

#[test]
fn metrics_give_zoe_text_commit_lag_seconds() {
    let dir = fresh_dir("text-metrics");
    let path = dir.join("store");
    let (model, tid) = prepare(&path, 4, 4, true);
    let catalog = model.oid();
    let server = start(options(&path));
    let mut conn = client(server.addr(), DECLARED);
    answered(
        &mut conn,
        catalog,
        tid + 1,
        &clause("Title", atom(&["kalo"])),
    );
    let line = format!("zoe_text_commit_lag_seconds{{storage=\"1\",catalog=\"{catalog:016x}\"}} 0");
    let deadline = Instant::now() + WAIT;
    while !metrics(server.admin_addr().unwrap())
        .lines()
        .any(|l| l == line)
    {
        assert!(
            Instant::now() < deadline,
            "{}",
            metrics(server.admin_addr().unwrap())
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        metrics(server.admin_addr().unwrap()).contains("# TYPE zoe_text_commit_lag_seconds gauge")
    );
    server.stop();
}

/// The names of the threads of this process.
#[cfg(target_os = "linux")]
fn threads() -> Vec<String> {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|t| std::fs::read_to_string(t.ok()?.path().join("comm")).ok())
        .map(|n| n.trim().to_owned())
        .collect()
}

/// The child of `the_threads_of_tantivy_start_with_a_registered_catalog`:
/// a server in a process of its own, so no other test adds threads.
#[test]
#[ignore = "runs in a process of its own"]
fn tantivy_threads_child() {
    let Ok(mode) = std::env::var("ZOE_TEXT_THREADS") else {
        return;
    };
    let dir = fresh_dir(&format!("text-threads-{mode}"));
    let path = dir.join("store");
    let registered = mode == "registered";
    let (model, tid) = prepare(&path, 4, 4, registered);
    let server = start(options(&path));
    let mut conn = client(server.addr(), DECLARED);
    if registered {
        let reply = answered(
            &mut conn,
            model.oid(),
            tid + 1,
            &clause("Title", atom(&["kalo"])),
        );
        assert_eq!(ints(get(&reply, "r")).len(), 4);
    } else {
        std::thread::sleep(Duration::from_millis(500));
    }
    #[cfg(target_os = "linux")]
    {
        let has_tantivy = |names: &[String]| names.iter().any(|n| n.starts_with("thrd-tantivy"));
        // A commit of the index writer ends its thread and starts a new one,
        // which sets its name after its start. So wait for the name.
        let deadline = Instant::now() + WAIT;
        let mut names = threads();
        while registered && !has_tantivy(&names) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
            names = threads();
        }
        let tantivy = has_tantivy(&names);
        let text = names.iter().any(|n| n == "zoe-text");
        assert_eq!(tantivy, registered, "{names:?}");
        assert_eq!(text, registered, "{names:?}");
    }
    server.stop();
}

#[test]
fn the_threads_of_tantivy_start_with_a_registered_catalog() {
    for mode in ["registered", "none"] {
        // The child inherits the standard streams, so the output is empty.
        let status = common::output(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tantivy_threads_child",
                    "--include-ignored",
                    "--nocapture",
                ])
                .env("ZOE_TEXT_THREADS", mode),
        )
        .status;
        assert!(status.success(), "{mode}");
    }
}
