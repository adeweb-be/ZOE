//! Acceptance test of the follower of the vectors in `zoe serve` (ADR
//! 0071, sections 6, 7 and 11).
//!
//! A store holds a catalog of `zoe_catalog::testing` with its registration
//! key, a text of each rid in `SearchableText`, and the policy of the
//! catalog in `zoe.vectors`. The server runs in the process with the stub
//! provider, or with an endpoint on the loopback whose answers wait while
//! the test holds them. The tests commit over the protocol, wait for the
//! consumer of the follower on the admin port, stop the server, and read
//! the vectors in the store.
//!
//! - A commit gets the vectors of the cut of its text, under the key of
//!   its delta.
//! - An unindex leaves no live vector of its rid.
//! - A restart steps from the position of the consumer, and each live text
//!   gets its vectors.
//! - A change of the policy embeds the live texts again with the new cut,
//!   and a type with `null` loses its vectors.
//! - `zoe_vectors_lag_tids` and `zoe_vectors_lag_seconds` rise under the
//!   commits while the provider holds its answer, and return to 0.
//! - An encrypted store starts no follower.
//! - A pack during the follow removes a delta that the follower is about to
//!   put: the put is a miss, and the later delta gets its vectors.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use zoe_catalog::testing::{self as catalog_testing, CatalogModel, IndexKind, TextOp};
use zoe_catalog::value::Val;
use zoe_core::crypt::WrappingKey;
use zoe_core::{Oid, Options, Store, Tid};
use zoe_server::serve::{Server, StorageOptions};
use zoe_vectors::Settings;
use zoe_vectors::chunk::passages;
use zoe_vectors::stub::Stub;

#[path = "common/catalog.rs"]
mod catalog;
mod common;
// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use catalog::{
    commit_over_current, kind, kv_set, policy, set_policy, start_storage, stub, text_of as text,
    text_set, text_unindex,
};
use common::admin::{self, get as admin};
use common::keys::{key, open_encrypted};
use common::{Conn, Value, fresh_dir, last_tid, open_store, spawn_lock, u64_of};
use watch::watchdog;

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(60);

const INDEX: &str = "SearchableText";
const STUB: &str = "stub-8";
const GATE: &str = "gate-8";
const RIDS: std::ops::Range<i32> = 1000..1006;

/// Make the store in `path`: the catalog, a text of each rid of `RIDS` and
/// the policy `policy`. Return the oid of the catalog.
fn prepare(path: &Path, policy: &str, key: Option<&WrappingKey>) -> u64 {
    let store = match key {
        None => open_store(path),
        Some(key) => open_encrypted(path, key),
    };
    let mut model = CatalogModel::new(10, &[("portal_type", IndexKind::Field)], &["getId"]);
    for rid in RIDS {
        model.catalog(
            rid,
            &format!("/site/item-{rid}"),
            &[
                ("portal_type", Val::Str(kind(rid).into())),
                ("getId", Val::Str(format!("item-{rid}").into())),
            ],
        );
    }
    catalog_testing::commit(&store, &model.records(), &[model.key()], &[]).unwrap();
    let catalog = model.oid();
    let texts: Vec<(i32, String)> = RIDS.map(|rid| (rid, text(rid, 0))).collect();
    let ops: Vec<TextOp<'_>> = texts
        .iter()
        .map(|(rid, text)| TextOp::Set {
            index: INDEX,
            rid: *rid,
            language: "en",
            text,
        })
        .collect();
    catalog_testing::commit_text(&store, catalog, &ops, None, false).unwrap();
    set_policy(&store, catalog, policy);
    catalog
}

/// Start the server of the store in `path` with the provider of
/// `embedding`.
fn start(path: &Path, embedding: Settings, key: Option<&WrappingKey>) -> Server {
    let mut storage = StorageOptions::new("1", path).embedding(embedding);
    if let Some(key) = key {
        storage = storage.encryption_key(key.clone());
    }
    start_storage(storage)
}

/// Connect to the server and register with the storage `1`.
fn client(server: &Server) -> Conn {
    Conn::open_with(server.addr(), "1", false, &["kv", "text"])
}

/// One write of a transaction.
enum Op<'a> {
    /// The text of a rid.
    Text(i32, &'a str),
    /// An unindex of a rid.
    Unindex(i32),
    /// The policy of the catalog.
    Policy(&'a str),
}

/// Commit `ops` on `catalog` in one transaction of `conn`. Return the tid.
fn commit(conn: &mut Conn, catalog: u64, ops: &[Op<'_>]) -> u64 {
    let before = last_tid(conn) + 1;
    let calls = ops
        .iter()
        .map(|op| match *op {
            Op::Text(rid, text) => text_set(catalog, INDEX, rid, text, before),
            Op::Unindex(rid) => text_unindex(catalog, INDEX, rid, before),
            Op::Policy(policy) => kv_set("zoe.vectors", &catalog.to_be_bytes(), policy.as_bytes()),
        })
        .collect();
    commit_over_current(conn, &[], calls)
}

/// The value of the sample of `name` for `catalog` and `model` in the
/// metrics of the server.
fn sample(server: &Server, name: &str, catalog: u64, model: &str) -> Option<f64> {
    let labels = format!("storage=\"1\",catalog=\"{catalog:016x}\",model=\"{model}\"");
    admin::sample(server.admin_addr().unwrap(), name, &labels)
}

/// The value of `zoe_vector_index_tid_lag` of `catalog`.
fn index_lag(server: &Server, catalog: u64) -> Option<f64> {
    let labels = format!("storage=\"1\",catalog=\"{catalog:016x}\"");
    let admin = server.admin_addr().unwrap();
    admin::sample(admin, "zoe_vector_index_tid_lag", &labels)
}

/// The value of `zoe_vectors_puts_total` for `model` and `outcome`.
fn puts(server: &Server, model: &str, outcome: &str) -> u64 {
    let labels = format!("storage=\"1\",model=\"{model}\",outcome=\"{outcome}\"");
    let admin = server.admin_addr().unwrap();
    admin::sample(admin, "zoe_vectors_puts_total", &labels).map_or(0, |puts| puts as u64)
}

/// Wait until a live consumer of the follower for `catalog` and `model`,
/// other than `other`, has its position at `tid` or later and nothing
/// behind it. Return its name.
fn followed(server: &Server, catalog: u64, model: &str, tid: u64, other: Option<&str>) -> String {
    let prefix = format!("zoe.vectors/{catalog:016x}/{model}/");
    let deadline = Instant::now() + WAIT;
    loop {
        let body = admin(server.admin_addr().unwrap(), "/admin/consumers?storage=1");
        let json: serde_json::Value = serde_json::from_str(&body).unwrap();
        for c in json["consumers"].as_array().unwrap() {
            let name = c["consumer"].as_str().unwrap();
            let position = c["position"].as_str().unwrap().trim_start_matches("0x");
            let position = u64::from_str_radix(position, 16).unwrap();
            if name.starts_with(&prefix)
                && Some(name) != other
                && c["state"] == "live"
                && position >= tid
                && c["behind"] == 0
            {
                return name.to_owned();
            }
        }
        assert!(
            Instant::now() < deadline,
            "no consumer reached {tid:#x}: {body}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The consumers of the follower in `store`.
fn consumers(store: &Store) -> Vec<String> {
    store
        .outbox_consumers()
        .unwrap()
        .into_iter()
        .map(|c| c.name)
        .filter(|name| name.starts_with("zoe.vectors/"))
        .collect()
}

/// Check that the live text of `rid` in `store` before `before` has the
/// vectors of its cut with `size` and `overlap`, as the stub gives them.
/// Return the tid of its delta.
fn has_vectors(store: &Store, catalog: u64, rid: i32, before: u64, size: u64, overlap: u64) -> Tid {
    let (tid, live) = store
        .text_delta_before(Oid(catalog), INDEX, rid, Tid(before))
        .unwrap()
        .unwrap_or_else(|| panic!("rid {rid} has no live text"));
    let rows = store.vectors(Oid(catalog), INDEX, rid, tid, STUB).unwrap();
    let cut = passages(&live.text, size, overlap);
    let offsets: Vec<(usize, usize)> = rows
        .iter()
        .map(|v| (v.start as usize, v.end as usize))
        .collect();
    let expected: Vec<(usize, usize)> = cut.iter().map(|p| (p.start, p.end)).collect();
    assert_eq!(offsets, expected, "rid {rid} at {tid:?}");
    let stub = Stub::new(8);
    for row in &rows {
        let passage = &live.text[row.start as usize..row.end as usize];
        let want = stub.vector(passage).unwrap();
        let got = row.components.to_f32();
        let dot: f32 = want.iter().zip(&got).map(|(a, b)| a * b).sum();
        assert!(dot > 0.99, "rid {rid}: {passage}");
    }
    tid
}

/// Open the store in `path` after the server stopped.
fn reopen(path: &Path) -> Store {
    open_store(path)
}

#[test]
fn a_commit_gets_the_vectors_of_its_cut_under_the_key_of_its_delta() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-commit");
    let path = dir.join("store");
    let catalog = prepare(&path, &policy(STUB), None);
    let server = start(&path, stub(), None);
    let mut conn = client(&server);
    // The first pass embeds the live texts at its start, so it must end
    // before the edit.
    let first = u64_of(&conn.call("lastTransaction", vec![]).unwrap());
    followed(&server, catalog, STUB, first, None);
    let edit = text(1001, 1);
    let tid = commit(&mut conn, catalog, &[Op::Text(1001, &edit)]);
    followed(&server, catalog, STUB, tid, None);
    assert!(puts(&server, STUB, "put") > RIDS.len() as u64);
    server.stop();

    let store = reopen(&path);
    for rid in RIDS {
        has_vectors(&store, catalog, rid, tid + 1, 60, 10);
    }
    let (delta, _) = store
        .text_delta_before(Oid(catalog), INDEX, 1001, Tid(tid + 1))
        .unwrap()
        .unwrap();
    assert_eq!(delta, Tid(tid));
}

#[test]
fn an_unindex_leaves_no_live_vector_of_its_rid() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-unindex");
    let path = dir.join("store");
    let catalog = prepare(&path, &policy(STUB), None);
    let server = start(&path, stub(), None);
    let mut conn = client(&server);
    // The first pass embeds the live texts at its start, so it must end
    // before the unindex.
    let first = u64_of(&conn.call("lastTransaction", vec![]).unwrap());
    followed(&server, catalog, STUB, first, None);
    let tid = commit(&mut conn, catalog, &[Op::Unindex(1002)]);
    followed(&server, catalog, STUB, tid, None);
    server.stop();

    let store = reopen(&path);
    let live = |before: u64| {
        let mut rids = Vec::new();
        store
            .vectors_as_of(Oid(catalog), INDEX, STUB, Tid(before), |v| {
                assert!(!v.vectors.is_empty());
                rids.push(v.rid);
            })
            .unwrap();
        rids
    };
    let all: Vec<i32> = RIDS.collect();
    assert_eq!(live(tid), all);
    let after: Vec<i32> = RIDS.filter(|rid| *rid != 1002).collect();
    assert_eq!(live(tid + 1), after);
}

#[test]
fn a_restart_steps_from_the_position_and_leaves_no_text_without_vectors() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-restart");
    let path = dir.join("store");
    let catalog = prepare(&path, &policy(STUB), None);
    let server = start(&path, stub(), None);
    let mut conn = client(&server);
    let edit = text(1000, 1);
    let tid = commit(&mut conn, catalog, &[Op::Text(1000, &edit)]);
    let name = followed(&server, catalog, STUB, tid, None);
    drop(conn);
    server.stop();

    // Commits while the server is down.
    let last = {
        let store = reopen(&path);
        let texts: Vec<(i32, String)> = RIDS.map(|rid| (rid, text(rid, 2))).collect();
        let ops: Vec<TextOp<'_>> = texts
            .iter()
            .map(|(rid, text)| TextOp::Set {
                index: INDEX,
                rid: *rid,
                language: "en",
                text,
            })
            .collect();
        catalog_testing::commit_text(&store, catalog, &ops, None, false).unwrap()
    };

    let server = start(&path, stub(), None);
    assert_eq!(followed(&server, catalog, STUB, last, None), name);
    server.stop();

    let store = reopen(&path);
    assert_eq!(consumers(&store), [name]);
    for rid in RIDS {
        assert_eq!(
            has_vectors(&store, catalog, rid, last + 1, 60, 10),
            Tid(last)
        );
    }
}

#[test]
fn a_change_of_the_policy_embeds_the_live_texts_again() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-policy");
    let path = dir.join("store");
    let catalog = prepare(&path, &policy(STUB), None);
    let server = start(&path, stub(), None);
    let mut conn = client(&server);
    let tid = u64_of(&conn.call("lastTransaction", vec![]).unwrap());
    let old = followed(&server, catalog, STUB, tid, None);

    let changed = r#"{"models": ["stub-8"], "size": 40, "overlap": 0, "types": {"Folder": null}}"#;
    let tid = commit(&mut conn, catalog, &[Op::Policy(changed)]);
    let new = followed(&server, catalog, STUB, tid, Some(&old));
    assert_ne!(new, old);
    server.stop();

    let store = reopen(&path);
    assert_eq!(consumers(&store), [new]);
    for rid in RIDS {
        if kind(rid) == "Folder" {
            let (delta, _) = store
                .text_delta_before(Oid(catalog), INDEX, rid, Tid(tid + 1))
                .unwrap()
                .unwrap();
            assert!(
                store
                    .vectors(Oid(catalog), INDEX, rid, delta, STUB)
                    .unwrap()
                    .is_empty()
            );
        } else {
            has_vectors(&store, catalog, rid, tid + 1, 40, 0);
        }
    }
}

/// A server of the embeddings API on the loopback. Its vectors are those
/// of the stub of 8 components. While the gate is closed, each request
/// waits.
struct Gate {
    address: SocketAddr,
    state: Arc<(Mutex<GateState>, Condvar)>,
}

#[derive(Default)]
struct GateState {
    closed: bool,
    waiting: usize,
}

impl Gate {
    fn start() -> Gate {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let state: Arc<(Mutex<GateState>, Condvar)> = Arc::default();
        let shared = Arc::clone(&state);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let state = Arc::clone(&shared);
                std::thread::spawn(move || serve(stream, &state));
            }
        });
        Gate { address, state }
    }

    fn settings(&self) -> Settings {
        let mut settings = Settings::default();
        settings.set("embed-provider", "endpoint").unwrap();
        settings.set("embed-model", GATE).unwrap();
        let url = format!("http://{}/v1/embeddings", self.address);
        settings.set("embed-endpoint", &url).unwrap();
        settings.set("embed-timeout", "120").unwrap();
        settings
    }

    fn set(&self, closed: bool) {
        let (state, changed) = &*self.state;
        state.lock().unwrap().closed = closed;
        changed.notify_all();
    }

    /// Wait until a request waits at the closed gate.
    fn holds(&self) {
        let (state, changed) = &*self.state;
        let state = state.lock().unwrap();
        let (state, _) = changed
            .wait_timeout_while(state, WAIT, |s| s.waiting == 0)
            .unwrap();
        assert!(state.waiting > 0, "no request reached the gate");
    }
}

/// Answer the requests of one connection.
fn serve(stream: TcpStream, state: &(Mutex<GateState>, Condvar)) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut writer = stream;
    let stub = Stub::new(8);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut length = 0;
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                return;
            }
            if header == "\r\n" {
                break;
            }
            let lower = header.to_ascii_lowercase();
            if let Some(value) = lower.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap_or(0);
            }
        }
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        {
            let (state, changed) = state;
            let mut s = state.lock().unwrap();
            s.waiting += 1;
            changed.notify_all();
            while s.closed {
                s = changed.wait(s).unwrap();
            }
            s.waiting -= 1;
        }
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let data: Vec<serde_json::Value> = request["input"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(index, input)| {
                let vector = stub.vector(input.as_str().unwrap()).unwrap();
                serde_json::json!({"index": index, "embedding": vector})
            })
            .collect();
        let answer = serde_json::json!({"data": data}).to_string();
        let head = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
            answer.len()
        );
        if writer.write_all(head.as_bytes()).is_err()
            || writer.write_all(answer.as_bytes()).is_err()
        {
            return;
        }
    }
}

#[test]
fn the_lag_rises_under_the_commits_and_returns_to_0() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-lag");
    let path = dir.join("store");
    let catalog = prepare(&path, &policy(GATE), None);
    let gate = Gate::start();
    let server = start(&path, gate.settings(), None);
    let mut conn = client(&server);
    let tid = u64_of(&conn.call("lastTransaction", vec![]).unwrap());
    followed(&server, catalog, GATE, tid, None);
    assert_eq!(
        sample(&server, "zoe_vectors_lag_tids", catalog, GATE),
        Some(0.0)
    );
    assert_eq!(
        sample(&server, "zoe_vectors_lag_seconds", catalog, GATE),
        Some(0.0)
    );

    // The provider holds its answer: the follower stays in its step.
    gate.set(true);
    let first = text(1000, 1);
    commit(&mut conn, catalog, &[Op::Text(1000, &first)]);
    gate.holds();
    let mut last = 0;
    for rid in 1001..1004 {
        let edit = text(rid, 1);
        last = commit(&mut conn, catalog, &[Op::Text(rid, &edit)]);
    }
    let deadline = Instant::now() + WAIT;
    while sample(&server, "zoe_vectors_lag_tids", catalog, GATE) != Some(4.0) {
        assert!(Instant::now() < deadline, "the lag does not reach 4 tids");
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(50));
    let seconds = sample(&server, "zoe_vectors_lag_seconds", catalog, GATE).unwrap();
    assert!(seconds > 0.0, "{seconds}");

    gate.set(false);
    followed(&server, catalog, GATE, last, None);
    assert_eq!(
        sample(&server, "zoe_vectors_lag_tids", catalog, GATE),
        Some(0.0)
    );
    assert_eq!(
        sample(&server, "zoe_vectors_lag_seconds", catalog, GATE),
        Some(0.0)
    );
    assert!(puts(&server, GATE, "put") >= RIDS.len() as u64 + 4);
    server.stop();
}

#[test]
fn an_encrypted_store_starts_no_follower() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-encrypted");
    let path = dir.join("store");
    let key = key();
    let catalog = prepare(&path, &policy(STUB), Some(&key));
    let server = start(&path, stub(), Some(&key));
    let mut conn = client(&server);
    let edit = text(1000, 1);
    commit(&mut conn, catalog, &[Op::Text(1000, &edit)]);
    std::thread::sleep(Duration::from_millis(500));
    let metrics = admin(server.admin_addr().unwrap(), "/metrics");
    assert!(metrics.contains("# TYPE zoe_vectors_lag_tids gauge"));
    assert!(!metrics.contains("zoe_vectors_lag_tids{"), "{metrics}");
    server.stop();

    let store = {
        let _spawn = spawn_lock();
        Store::open_with(
            &path,
            Options {
                encryption_key: Some(key),
                ..Options::default()
            },
        )
        .unwrap()
    };
    assert!(!store.has_vectors().unwrap());
    assert!(consumers(&store).is_empty());
}

#[test]
fn a_pack_during_the_follow_removes_no_delta_that_the_follower_did_not_pass() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-pack");
    let path = dir.join("store");
    let catalog = prepare(&path, &policy(GATE), None);
    let gate = Gate::start();
    // No root refers to the catalog of the test: a pack with garbage
    // collection would remove its deltas. So the pack collects no garbage,
    // and removes only the deltas that later deltas replace.
    let storage = StorageOptions::new("1", &path)
        .embedding(gate.settings())
        .pack_gc(false);
    let server = start_storage(storage);
    let mut conn = client(&server);
    let tid = u64_of(&conn.call("lastTransaction", vec![]).unwrap());
    followed(&server, catalog, GATE, tid, None);

    // The follower holds the text of the first edit in its step. A second
    // edit replaces it, and a pack removes its delta.
    gate.set(true);
    let first = text(1000, 1);
    commit(&mut conn, catalog, &[Op::Text(1000, &first)]);
    gate.holds();
    let second = text(1000, 2);
    let last = commit(&mut conn, catalog, &[Op::Text(1000, &second)]);
    // The index holder caps the pack at the tid of its index (ADR 0073,
    // section 3). When its index holds the last tid, the pack can remove
    // the replaced delta.
    let deadline = Instant::now() + WAIT;
    while index_lag(&server, catalog) != Some(0.0) {
        assert!(
            Instant::now() < deadline,
            "the vector index does not reach the last tid"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        + 1.0;
    conn.call("pack", vec![Value::F64(now)]).unwrap();
    gate.set(false);

    followed(&server, catalog, GATE, last, None);
    assert_eq!(puts(&server, GATE, "miss"), 1);
    server.stop();

    // Each live text at the last tid has its vectors, and no read as of a
    // tid gives a vector of a text that is not live at that tid.
    let store = reopen(&path);
    for rid in RIDS {
        let (delta, live) = store
            .text_delta_before(Oid(catalog), INDEX, rid, Tid(last + 1))
            .unwrap()
            .unwrap();
        let rows = store
            .vectors(Oid(catalog), INDEX, rid, delta, GATE)
            .unwrap();
        let cut = passages(&live.text, 60, 10);
        assert_eq!(rows.len(), cut.len(), "rid {rid}");
    }
    let mut seen = 0;
    store
        .vectors_as_of(Oid(catalog), INDEX, GATE, Tid(last + 1), |v| {
            assert_eq!(
                store
                    .text_before(Oid(catalog), INDEX, v.rid, Tid(last + 1))
                    .unwrap()
                    .map(|t| t.text),
                Some(v.text)
            );
            seen += 1;
        })
        .unwrap();
    assert_eq!(seen, RIDS.len());
}
