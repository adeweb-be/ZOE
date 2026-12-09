//! The acceptance test of the records of conflicts of `zoe serve` and of
//! `zoe replay` (ADR 0068).
//!
//! `zoe serve --conflict-log FILE` writes one record for each conflict of a
//! vote: the native client sends a read set in its extension, so its record
//! holds it; a stock client sends none, so its records have `read_set`
//! null and hold all the rest. `zoe replay --conflict ID` makes a fork at
//! the fork tid of the record and raises the conflict again there. Its
//! report names the oid, the class and the serials of the conflict, and
//! holds no pickle byte. The base keeps its bytes. An unknown id exits with
//! 1 and makes no fork.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value as Json;
use zoe_client::{Client, Options, Tokio};
use zoe_core::{Oid, Tid};

mod common;

use common::{Server, Value, assert_exit, begin, commit, fresh_dir, p64, record, s, zoe};

/// The class of the records of `common::record`.
const MAPPING: &str = "persistent.mapping.PersistentMapping";

/// The key of the read set in the transaction extension.
const READ_SET: &str = "zoe.read_set";

/// Return every file under `dir` with its bytes.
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

/// Return the records of the conflict log `path`.
fn records(path: &Path) -> Vec<Json> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// Return the text of the standard output of a command.
fn stdout(output: &std::process::Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

/// Return the read set of the pairs `(oid, serial)`: 16 bytes a pair, in
/// oid order.
fn read_set(pairs: &[(u64, u64)]) -> Vec<u8> {
    let mut sorted = pairs.to_vec();
    sorted.sort();
    sorted
        .iter()
        .flat_map(|(oid, serial)| [oid.to_be_bytes(), serial.to_be_bytes()].concat())
        .collect()
}

/// Return the msgpack bytes of an extension map with the read set `bytes`.
fn extension(bytes: &[u8]) -> Vec<u8> {
    let map = Value::Map(vec![(Value::from(READ_SET), Value::Binary(bytes.to_vec()))]);
    let mut out = Vec::new();
    rmpv::encode::write_value(&mut out, &map).unwrap();
    out
}

/// Return the standard base64 of `bytes`, with its padding.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// The text of an id in the form of a record: `0x` and 16 hex digits.
fn hex(id: u64) -> String {
    format!("{id:#018x}")
}

/// Run `zoe replay` on the conflict `id` of `log`, with the fork in `fork`.
fn replay(store: &Path, fork: &Path, log: &Path, id: &str) -> std::process::Output {
    zoe(
        &[
            "replay",
            "--path",
            s(store),
            "--fork",
            s(fork),
            "--conflict",
            id,
            "--conflict-log",
            s(log),
        ],
        &[],
    )
}

#[test]
fn a_conflict_through_zoe_serve_is_recorded_and_raised_again_on_a_fork() {
    let dir = fresh_dir("recorded");
    let store = dir.join("store");
    let log = dir.join("conflicts.log");
    let mut server = Server::start(&["--path", s(&store), "--conflict-log", s(&log)], &[]);
    let mut writer = server.client("1");
    // Three objects, then a second revision of each: the clients below
    // store over the first revision, or read it as current.
    let first = commit(
        &mut writer,
        1,
        &[
            (1, 0, record(b"a1")),
            (2, 0, record(b"b1")),
            (3, 0, record(b"c1")),
        ],
    )
    .unwrap();
    let second = commit(
        &mut writer,
        2,
        &[
            (1, first, record(b"a2")),
            (2, first, record(b"b2")),
            (3, first, record(b"c2")),
        ],
    )
    .unwrap();

    // The native client sends a read set. Its vote lists the conflict on
    // oid 1, and the client aborts: the side `client`.
    let pairs = read_set(&[(1, first), (2, second)]);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let client = Client::open(Arc::new(Tokio), server.addr, "1", &Options::default())
            .await
            .unwrap();
        let mut txn = client.begin(b"", b"", &extension(&pairs)).await.unwrap();
        txn.store(Oid(1), Tid(first), &record(b"native"))
            .await
            .unwrap();
        let voted = txn.vote_listed().await.unwrap();
        assert_eq!(voted.conflicts.len(), 1, "the vote lists oid 1");
        txn.abort().await.unwrap();
        client.close().await;
    });

    // A stock client: its vote lists the conflict on oid 2, and it aborts.
    let mut stock = server.client("1");
    begin(&mut stock, 10);
    stock.send_async(
        "storea",
        vec![
            p64(2),
            p64(first),
            Value::Binary(record(b"stock")),
            Value::from(10),
        ],
    );
    let listed = stock.call("vote", vec![Value::from(10)]).unwrap();
    assert_eq!(common::items(&listed).len(), 1, "the vote lists oid 2");
    stock.call("tpc_abort", vec![Value::from(10)]).unwrap();

    // A stock client that read oid 3 as current at its first revision: the
    // vote fails with `ReadConflictError`, the side `server`.
    begin(&mut stock, 11);
    stock.send_async(
        "checkCurrentSerialInTransaction",
        vec![p64(3), p64(first), Value::from(11)],
    );
    stock.send_async(
        "storea",
        vec![
            p64(2),
            p64(second),
            Value::Binary(record(b"other")),
            Value::from(11),
        ],
    );
    let fault = stock.call("vote", vec![Value::from(11)]).unwrap_err();
    assert!(fault.class.ends_with("ReadConflictError"), "{fault:?}");
    drop(stock);
    drop(writer);
    server.terminate(Duration::from_secs(30));

    let found = records(&log);
    assert_eq!(found.len(), 3, "{found:#?}");
    let [native, listed, read] = [&found[0], &found[1], &found[2]];

    // The record of the native client holds its read set.
    assert_eq!(native["side"], "client");
    assert_eq!(native["read_set"], Json::from(base64(&pairs)));
    assert_eq!(native["unresolved"], serde_json::json!([hex(1)]));
    assert_eq!(native["fork_tid"], Json::from(hex(second)));
    assert_eq!(native["raised"], Json::Null);
    let stores = native["stores"].as_array().unwrap();
    assert_eq!(stores.len(), 1);
    assert_eq!(stores[0]["oid"], Json::from(hex(1)));
    assert_eq!(stores[0]["serial"], Json::from(hex(first)));
    assert_eq!(stores[0]["class"], Json::from(MAPPING));
    assert_eq!(stores[0]["data"], Json::from(base64(&record(b"native"))));

    // A stock client sends no read set: its records hold all the rest.
    assert_eq!(listed["side"], "client");
    assert_eq!(listed["read_set"], Json::Null);
    assert_eq!(listed["unresolved"], serde_json::json!([hex(2)]));
    assert_eq!(
        listed["listed"],
        serde_json::json!([{"oid": hex(2), "committed": hex(second), "read": hex(first)}])
    );
    assert_eq!(read["side"], "server");
    assert_eq!(read["read_set"], Json::Null);
    assert_eq!(
        read["raised"]["error"],
        "ZODB.POSException.ReadConflictError"
    );
    assert_eq!(read["raised"]["oid"], Json::from(hex(3)));
    assert_eq!(
        read["raised"]["serials"],
        serde_json::json!([hex(second), hex(first)])
    );
    assert_eq!(
        read["read_current"],
        serde_json::json!([{"oid": hex(3), "serial": hex(first)}])
    );
    let ids: Vec<&str> = found.iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]), "{ids:?}");

    // Each replay makes a fork, raises the conflict again, exits with 0,
    // and changes no byte of the base. Its report names the oid, the class
    // and the serials, and holds no pickle byte.
    let base = files(&store);
    let pickles = [record(b"native"), record(b"stock"), record(b"other")];
    let expected = [
        (hex(1), Some(MAPPING)),
        (hex(2), Some(MAPPING)),
        (hex(3), None),
    ];
    for (n, (found, (oid, class))) in found.iter().zip(expected).enumerate() {
        let fork = dir.join(format!("fork-{n}"));
        let id = found["id"].as_str().unwrap();
        let output = replay(&store, &fork, &log, id);
        assert_exit(&output, 0, "a replay of a recorded conflict");
        let report = stdout(&output);
        assert!(report.contains(&oid), "{report}");
        assert!(report.contains(&hex(second)), "{report}");
        assert!(report.contains(&hex(first)), "{report}");
        if let Some(class) = class {
            assert!(report.contains(class), "{report}");
        }
        for pickle in &pickles {
            assert!(!report.contains(&base64(pickle)), "{report}");
            assert!(
                !output
                    .stdout
                    .windows(pickle.len())
                    .any(|window| window == pickle.as_slice()),
                "{report}"
            );
        }
        assert!(fork.join("zoe.redb").exists(), "the fork is there");
        assert_eq!(files(&store), base, "the base keeps its bytes");
    }

    // `--list` gives one line for each record.
    let output = zoe(&["replay", "--list", "--conflict-log", s(&log)], &[]);
    assert_exit(&output, 0, "the list of the records");
    let report = stdout(&output);
    assert_eq!(report.lines().count(), 3, "{report}");
    for id in &ids {
        assert!(report.contains(id), "{report}");
    }

    // An unknown id exits with 1 and makes no fork.
    let fork = dir.join("unknown");
    let output = replay(&store, &fork, &log, &hex(1));
    assert_exit(&output, 1, "an unknown id");
    assert!(!fork.exists(), "no fork");
    assert_eq!(files(&store), base, "the base keeps its bytes");
}

#[test]
fn the_binary_refuses_python_and_names_the_console_script() {
    let dir = fresh_dir("python");
    let output = zoe(
        &[
            "replay",
            "--path",
            s(&dir.join("store")),
            "--fork",
            s(&dir.join("fork")),
            "--conflict",
            &hex(1),
            "--conflict-log",
            s(&dir.join("conflicts.log")),
            "--python",
        ],
        &[],
    );
    assert_exit(&output, 1, "--python in the binary");
    let message = String::from_utf8_lossy(&output.stderr);
    assert!(message.contains("zoedb"), "{message}");
    assert!(!dir.join("fork").exists(), "no fork");
}

#[test]
fn an_encrypted_store_refuses_the_conflict_log() {
    let dir = fresh_dir("encrypted");
    let key = "11".repeat(32);
    let output = zoe(
        &[
            "serve",
            "--path",
            s(&dir.join("store")),
            "--conflict-log",
            s(&dir.join("conflicts.log")),
        ],
        &[("ZOE_ENCRYPTION_KEY", key.as_str())],
    );
    assert_exit(&output, 2, "--conflict-log with a key");
    let message = String::from_utf8_lossy(&output.stderr);
    assert!(message.contains("--conflict-log"), "{message}");
    assert!(message.contains("encrypt"), "{message}");
    assert!(!dir.join("store").exists(), "nothing on disk");
}

/// The open of the conflict log ends a cut last line with a line feed, and
/// gives the next record an id after the last one that parses.
#[test]
fn a_cut_last_line_is_ended_and_the_ids_go_on() {
    let dir = fresh_dir("cut");
    let store = dir.join("store");
    let log = dir.join("conflicts.log");
    let last = hex(u64::MAX - 1000);
    std::fs::write(
        &log,
        format!("{{\"id\":\"{last}\",\"side\":\"server\"}}\n{{\"id\":\"0x01"),
    )
    .unwrap();
    let mut server = Server::start(&["--path", s(&store), "--conflict-log", s(&log)], &[]);
    let mut conn = server.client("1");
    let first = commit(&mut conn, 1, &[(1, 0, record(b"a"))]).unwrap();
    commit(&mut conn, 2, &[(1, first, record(b"b"))]).unwrap();
    let fault = commit(&mut conn, 3, &[(1, 0, record(b"c"))]).unwrap_err();
    assert!(fault.class.ends_with("ConflictError"), "{fault:?}");
    drop(conn);
    server.terminate(Duration::from_secs(30));
    let text = std::fs::read_to_string(&log).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 3, "{text}");
    let record: Json = serde_json::from_str(lines[2]).unwrap();
    assert!(record["id"].as_str().unwrap() > last.as_str(), "{text}");
    assert_eq!(record["side"], "server");
}
