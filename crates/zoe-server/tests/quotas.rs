//! Acceptance test of the guardrails of `zoe serve` (N16).
//!
//! `--max-record-size`, `--max-transaction-size` and `--max-blob-size`
//! (`ZOE_MAX_RECORD_SIZE`, `ZOE_MAX_TRANSACTION_SIZE`, `ZOE_MAX_BLOB_SIZE`,
//! and the keys of the configuration file) give the size limits of each
//! store. A store over a limit fails the vote with `StorageError`, whose
//! text names the key of the limit, and the connection stays open.
//! `--staging-memory` (`ZOE_STAGING_MEMORY`) gives the staged pickles that
//! one transaction keeps in memory: the others go to a spill file in
//! `staging/` of the store.
//!
//! A lock held longer than `--lock-warn` counts in `zoe_long_locks_total`,
//! and a transaction open longer than `--transaction-warn` in
//! `zoe_slow_transactions_total`, by storage.
//!
//! `--quota` (`ZOE_QUOTA`, the key `quota` of the configuration file) gives
//! the quota of the store of `--path`, and the key `quota` of a
//! `[storages.NAME]` table the quota of that store. A vote that stores a
//! record while its store holds its quota or more fails with
//! `StorageError`, whose text names the storage and the key `quota`. The
//! connection stays open, and the other storages go on.
//! `zoe_store_bytes` gives the bytes that the store holds, and
//! `zoe_quota_bytes` its quota, 0 without a quota, for each storage.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::time::{Duration, Instant};

mod common;

use common::{
    Conn, Fault, Server, Value, assert_exit, begin, commit, fresh_dir, load, new_oids, p64, s, zoe,
};

/// The class pickle of every record of this test.
const CLASS: &[u8] = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.";

/// The pickle of a blob record.
const BLOB_PICKLE: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// The class name of the error of a size limit.
const STORAGE_ERROR: &str = "ZODB.POSException.StorageError";

/// A pickle of exactly `len` bytes: the class pickle, then a text.
fn pickle(len: usize) -> Vec<u8> {
    let text_len = len - CLASS.len() - 8;
    let mut data = CLASS.to_vec();
    data.extend_from_slice(b"\x80\x03X");
    data.extend_from_slice(&(text_len as u32).to_le_bytes());
    data.extend(std::iter::repeat_n(b'x', text_len));
    data.push(b'.');
    assert_eq!(data.len(), len);
    data
}

/// Commit one transaction that stores the blob `content` for `oid`, as a
/// stock client does: `storea` of the pickle, then the upload.
fn commit_blob(conn: &mut Conn, txn: i64, oid: u64, content: &[u8]) -> Result<u64, Fault> {
    let id = Value::from(txn);
    begin(conn, txn);
    conn.send_async(
        "storea",
        vec![
            p64(oid),
            p64(0),
            Value::Binary(BLOB_PICKLE.to_vec()),
            id.clone(),
        ],
    );
    conn.send_async("storeBlobStart", vec![]);
    for chunk in content.chunks(1_000) {
        conn.send_async("storeBlobChunk", vec![Value::Binary(chunk.to_vec())]);
    }
    conn.send_async(
        "storeBlobEnd",
        vec![
            p64(oid),
            p64(0),
            Value::Binary(BLOB_PICKLE.to_vec()),
            id.clone(),
        ],
    );
    conn.call("vote", vec![id.clone()])?;
    let tid = conn.call("tpc_finish", vec![id])?;
    Ok(common::u64_of(&tid))
}

/// Check that `fault` is a `StorageError` whose text names `key`.
fn assert_refused(fault: &Fault, key: &str) {
    assert_eq!(fault.class, STORAGE_ERROR, "{fault:?}");
    assert!(format!("{:?}", fault.args).contains(key), "{fault:?}");
}

/// The ways to give an option to `zoe serve`.
#[derive(Clone, Copy, Debug)]
enum Source {
    CommandLine,
    Twin,
    File,
}

const SOURCES: [Source; 3] = [Source::CommandLine, Source::Twin, Source::File];

/// Start a server on the store `store` with `options`, each a key of the
/// configuration file and its value, given by `source`.
fn start(dir: &Path, store: &Path, source: Source, options: &[(&str, &str)]) -> Server {
    let mut args = vec!["--path".to_owned(), s(store).to_owned()];
    let mut env = Vec::new();
    match source {
        Source::CommandLine => {
            for (key, value) in options {
                args.extend([format!("--{key}"), (*value).to_owned()]);
            }
        }
        Source::Twin => {
            for (key, value) in options {
                let twin = format!("ZOE_{}", key.to_uppercase().replace('-', "_"));
                env.push((twin, (*value).to_owned()));
            }
        }
        Source::File => {
            let config = dir.join("zoe.toml");
            let lines: String = options
                .iter()
                .map(|(key, value)| format!("{key} = \"{value}\"\n"))
                .collect();
            std::fs::write(&config, lines).unwrap();
            args.extend(["--config".to_owned(), s(&config).to_owned()]);
        }
    }
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    Server::start(&args, &env)
}

#[test]
fn each_size_limit_comes_from_the_command_line_its_twin_and_the_file() {
    for source in SOURCES {
        let dir = fresh_dir("limits");
        let store = dir.join("store");
        let server = start(
            &dir,
            &store,
            source,
            &[
                ("max-record-size", "1KB"),
                ("max-transaction-size", "2kb"),
                ("max-blob-size", "4096"),
            ],
        );
        let mut conn = server.client("1");
        let oids = new_oids(&mut conn, 8);

        // A record of exactly the limit commits, one byte more is refused.
        let first = commit(&mut conn, 1, &[(oids[0], 0, pickle(1024))]).unwrap();
        let fault = commit(&mut conn, 2, &[(oids[1], 0, pickle(1025))]).unwrap_err();
        assert_refused(&fault, "max-record-size");
        conn.call("tpc_abort", vec![Value::from(2)]).unwrap();
        assert!(load(&mut conn, oids[1]).is_err(), "{source:?}");

        // A transaction of exactly the limit commits, one byte more is
        // refused.
        let sizes = [700, 700, 648];
        let stores: Vec<_> = (0..3).map(|n| (oids[1 + n], 0, pickle(sizes[n]))).collect();
        commit(&mut conn, 3, &stores).unwrap();
        let sizes = [700, 700, 649];
        let stores: Vec<_> = (0..3).map(|n| (oids[4 + n], 0, pickle(sizes[n]))).collect();
        let fault = commit(&mut conn, 4, &stores).unwrap_err();
        assert_refused(&fault, "max-transaction-size");
        conn.call("tpc_abort", vec![Value::from(4)]).unwrap();
        assert!(load(&mut conn, oids[4]).is_err(), "{source:?}");

        // A blob of exactly the limit commits, one byte more is refused.
        let fault = commit_blob(&mut conn, 5, oids[7], &[7; 4097]).unwrap_err();
        assert_refused(&fault, "max-blob-size");
        conn.call("tpc_abort", vec![Value::from(5)]).unwrap();
        commit_blob(&mut conn, 6, oids[7], &[7; 4096]).unwrap();

        // The connection stayed open through each refusal.
        commit(&mut conn, 7, &[(oids[0], first, pickle(100))]).unwrap();
        drop(server);
    }
}

/// Return the spill files in `staging/` of `store`.
fn spill_files(store: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(store.join("staging")) else {
        return Vec::new();
    };
    entries
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".spill"))
        .collect()
}

#[test]
fn staging_memory_comes_from_the_command_line_its_twin_and_the_file() {
    for source in SOURCES {
        let dir = fresh_dir("staging");
        let store = dir.join("store");
        let server = start(&dir, &store, source, &[("staging-memory", "1KB")]);
        let mut conn = server.client("1");
        let oid = new_oids(&mut conn, 1)[0];
        let id = Value::from(1);
        begin(&mut conn, 1);
        // The pickle is larger than the staging memory: it goes to the
        // spill file of the transaction.
        conn.send_async(
            "storea",
            vec![p64(oid), p64(0), Value::Binary(pickle(4096)), id.clone()],
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while spill_files(&store).is_empty() {
            assert!(Instant::now() < deadline, "{source:?}: no spill file");
            std::thread::sleep(Duration::from_millis(10));
        }
        conn.call("vote", vec![id.clone()]).unwrap();
        let tid = common::u64_of(&conn.call("tpc_finish", vec![id]).unwrap());
        assert_eq!(load(&mut conn, oid).unwrap(), (pickle(4096), tid));
        drop(server);
    }
}

#[test]
fn a_size_that_does_not_parse_is_a_usage_error() {
    let dir = fresh_dir("usage");
    let store = dir.join("store");
    for (option, value) in [
        ("--max-record-size", "0"),
        ("--max-transaction-size", "many"),
        ("--max-blob-size", "-1"),
        ("--staging-memory", "1TB"),
        ("--quota", "0"),
    ] {
        let output = zoe(&["serve", "--path", s(&store), option, value], &[]);
        assert_exit(&output, 2, &format!("{option} {value}"));
        assert!(!store.exists(), "{option} {value} created the store");
    }
}

/// Return the body of the reply to `GET path` on the admin port `addr`.
fn get(addr: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(10)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    response.split_once("\r\n\r\n").unwrap().1.to_string()
}

/// Return the value of each sample of the metrics of the server, by its
/// name and labels.
fn samples(addr: SocketAddr) -> BTreeMap<String, f64> {
    get(addr, "/metrics")
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .map(|line| {
            let (name, value) = line.rsplit_once(' ').unwrap();
            (name.to_string(), value.parse().unwrap())
        })
        .collect()
}

/// Wait until the sample `name` of the storage `storage` is below
/// `value`, and fail after 10 seconds.
fn wait_below(addr: SocketAddr, name: &str, storage: &str, value: f64) {
    let key = format!("{name}{{storage=\"{storage}\"}}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let found = samples(addr).get(&key).copied();
        if found.is_some_and(|found| found < value) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{key} is {found:?}, not below {value}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Return the sample `name` of the storage `storage`.
fn sample(addr: SocketAddr, name: &str, storage: &str) -> f64 {
    let key = format!("{name}{{storage=\"{storage}\"}}");
    let found = samples(addr).get(&key).copied();
    found.unwrap_or_else(|| panic!("no sample {key}"))
}

/// The quota of the tests, in bytes: 64 KiB.
const QUOTA: f64 = 65_536.0;

/// Commit a record of 4 KiB for each oid of `oids` on `conn`, one
/// transaction each, until a vote fails. Return the tids of the commits
/// and the fault of the vote that failed, after the abort of its
/// transaction.
fn fill(conn: &mut Conn, oids: &[u64]) -> (Vec<u64>, Fault) {
    let mut tids = Vec::new();
    for &oid in oids {
        let txn = tids.len() as i64 + 1;
        match commit(conn, txn, &[(oid, 0, pickle(4096))]) {
            Ok(tid) => tids.push(tid),
            Err(fault) => {
                conn.call("tpc_abort", vec![Value::from(txn)]).unwrap();
                return (tids, fault);
            }
        }
    }
    panic!("the quota refused no vote in {} commits", oids.len());
}

#[test]
fn a_storage_at_its_quota_refuses_the_vote_and_the_other_storage_commits() {
    let dir = fresh_dir("quota");
    let config = dir.join("zoe.toml");
    let table = format!(
        "[storages.full]\npath = \"{}\"\nquota = \"64KB\"\n",
        s(&dir.join("full"))
    );
    std::fs::write(&config, table).unwrap();
    let server = Server::start(
        &[
            "--path",
            s(&dir.join("one")),
            "--admin-listen",
            "127.0.0.1:0",
            "--config",
            s(&config),
        ],
        &[],
    );
    let admin = server.admin.unwrap();
    // Both storages give both metrics. A storage without a quota gives 0.
    assert_eq!(sample(admin, "zoe_quota_bytes", "full"), QUOTA);
    assert_eq!(sample(admin, "zoe_quota_bytes", "1"), 0.0);
    // The walk of the tables at the open ends soon: the number of an empty
    // store is then far below the quota.
    wait_below(admin, "zoe_store_bytes", "full", QUOTA / 4.0);
    wait_below(admin, "zoe_store_bytes", "1", QUOTA / 4.0);

    // The store takes commits up to its quota, then refuses the vote.
    let mut full = server.client("full");
    let oids = new_oids(&mut full, 64);
    let (tids, fault) = fill(&mut full, &oids);
    assert!(tids.len() >= 8, "{} commits", tids.len());
    assert_refused(&fault, "quota");
    assert!(format!("{:?}", fault.args).contains("full"), "{fault:?}");
    assert!(sample(admin, "zoe_store_bytes", "full") >= QUOTA);

    // The refused vote wrote nothing, and the connection stays open: it
    // reads, and its next vote fails the same way.
    assert!(load(&mut full, oids[tids.len()]).is_err());
    assert_eq!(load(&mut full, oids[0]).unwrap(), (pickle(4096), tids[0]));
    let fault = commit(&mut full, 100, &[(oids[63], 0, pickle(100))]).unwrap_err();
    assert_refused(&fault, "quota");
    full.call("tpc_abort", vec![Value::from(100)]).unwrap();

    // The other storage has no quota: it takes more than the quota of the
    // first one.
    let mut other = server.client("1");
    let oids = new_oids(&mut other, 24);
    for (n, &oid) in oids.iter().enumerate() {
        commit(&mut other, n as i64 + 1, &[(oid, 0, pickle(4096))]).unwrap();
    }
    assert!(sample(admin, "zoe_store_bytes", "1") > QUOTA);
    assert_eq!(sample(admin, "zoe_quota_bytes", "1"), 0.0);
}

#[test]
fn quota_comes_from_the_command_line_its_twin_and_the_file() {
    for source in SOURCES {
        let dir = fresh_dir("quota-sources");
        let store = dir.join("store");
        let options = [("quota", "64KB"), ("admin-listen", "127.0.0.1:0")];
        let server = start(&dir, &store, source, &options);
        let admin = server.admin.unwrap();
        assert_eq!(sample(admin, "zoe_quota_bytes", "1"), QUOTA, "{source:?}");
        wait_below(admin, "zoe_store_bytes", "1", QUOTA / 4.0);
        let mut conn = server.client("1");
        let oids = new_oids(&mut conn, 64);
        let (tids, fault) = fill(&mut conn, &oids);
        assert!(tids.len() >= 8, "{source:?}: {} commits", tids.len());
        assert_refused(&fault, "quota");
        drop(server);
    }
}

#[test]
fn quota_without_path_is_a_usage_error() {
    let dir = fresh_dir("quota-usage");
    let store = dir.join("store");
    let storage = format!("main={}", s(&store));
    let output = zoe(&["serve", "--storage", &storage, "--quota", "1MB"], &[]);
    assert_exit(&output, 2, "--quota without --path");
    assert!(!store.exists(), "--quota without --path created the store");
}

/// Wait until the sample `name` of the storage `storage` is `value`, and
/// fail after 10 seconds.
fn wait_for_sample(addr: SocketAddr, name: &str, storage: &str, value: f64) {
    let key = format!("{name}{{storage=\"{storage}\"}}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let found = samples(addr).get(&key).copied();
        if found == Some(value) {
            return;
        }
        assert!(Instant::now() < deadline, "{key} is {found:?}, not {value}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_lock_held_past_lock_warn_raises_zoe_long_locks_total() {
    let dir = fresh_dir("counters");
    let server = Server::start(
        &[
            "--path",
            s(&dir.join("one")),
            "--storage",
            &format!("two={}", s(&dir.join("two"))),
            "--admin-listen",
            "127.0.0.1:0",
            "--lock-warn",
            "1",
            "--transaction-warn",
            "1",
        ],
        &[],
    );
    let admin = server.admin.unwrap();
    for name in ["zoe_long_locks_total", "zoe_slow_transactions_total"] {
        for storage in ["1", "two"] {
            wait_for_sample(admin, name, storage, 0.0);
        }
    }
    let mut conn = server.client("1");
    let oids = new_oids(&mut conn, 3);

    // A quick commit counts nothing.
    commit(&mut conn, 1, &[(oids[0], 0, pickle(100))]).unwrap();

    // Two locks held for 1.5 s, in a transaction open for 1.5 s.
    let id = Value::from(2);
    begin(&mut conn, 2);
    for &oid in &oids[1..] {
        conn.send_async(
            "storea",
            vec![p64(oid), p64(0), Value::Binary(pickle(100)), id.clone()],
        );
    }
    conn.call("vote", vec![id.clone()]).unwrap();
    std::thread::sleep(Duration::from_millis(1_500));
    conn.call("tpc_finish", vec![id]).unwrap();

    wait_for_sample(admin, "zoe_long_locks_total", "1", 2.0);
    wait_for_sample(admin, "zoe_slow_transactions_total", "1", 1.0);
    // The other storage counts nothing.
    wait_for_sample(admin, "zoe_long_locks_total", "two", 0.0);
    wait_for_sample(admin, "zoe_slow_transactions_total", "two", 0.0);
}
