//! Acceptance test of `zoe scrub` and of the scrub of `zoe serve` (N13,
//! gate item G3).
//!
//! `zoe scrub --path STORE` opens the store as `zoe verify` does and walks
//! every frame and every blob file. It lists each fault once, with its key
//! space and its key, never with a payload, a text or a key of a
//! namespace: as text, or as one JSON document with `--format json`. It
//! exits with 1 on a fault, with 0 on a sound store, whose bytes it does
//! not change, and with 2 on a usage error.
//!
//! `zoe serve --scrub-interval SECONDS` walks each store every interval on
//! a thread of its own, at most `--scrub-rate` bytes in a second. Each
//! walk logs each fault once at ERROR, and `GET /metrics` gives
//! `zoe_scrub_frames_total`, `zoe_scrub_faults` and
//! `zoe_scrub_last_end_seconds`. A stop during a walk ends within the
//! shutdown timeout, and the store closes cleanly.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;
use zoe_core::testing::{self, Key};
use zoe_core::{Compression, Flavour, Oid, Options, Store, Tid};

mod common;

use common::{ZOE, assert_exit, fresh_dir, record, s, spawn_lock, zoe};

/// The longest time that a test waits for the server.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The texts that the payloads hold. No report, log line or message holds
/// one of them.
const MARKS: [&str; 5] = [
    "PAYLOAD-MARK",
    "DESCRIPTION-MARK",
    "KEY-MARK",
    "VALUE-MARK",
    "TEXT-MARK",
];

const CATALOG: Oid = Oid(9);
const INDEX: &str = "SearchableText";
const BLOB_PICKLE: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// The places of a store that the tests damage.
struct Corpus {
    record: (Oid, Tid),
    txn: Tid,
    blob: (Oid, Tid),
    kv: Vec<u8>,
    delta: (Vec<u8>, i32, Tid),
}

/// Write a store into `dir`, without compression, so that the marks are in
/// the files: records, a blob, a sequence, a durable row and a text delta.
fn corpus(dir: &Path) -> Corpus {
    let store = {
        let _spawn = spawn_lock();
        let options = Options {
            compression: Compression::None,
            ..Options::default()
        };
        Store::open_with(dir, options).unwrap()
    };
    let mut txn = store.tpc_begin(b"user", b"DESCRIPTION-MARK", b"").unwrap();
    for oid in 1..=3 {
        txn.store(Oid(oid), Tid::ZERO, &record(b"PAYLOAD-MARK"))
            .unwrap();
    }
    txn.kv_set(
        Flavour::Durable,
        "settings",
        b"KEY-MARK",
        b"VALUE-MARK",
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    let first = txn.finish().unwrap();

    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"user", b"DESCRIPTION-MARK", b"").unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"BLOB-MARK BLOB-MARK BLOB-MARK").unwrap();
    txn.store_blob(Oid(4), Tid::ZERO, BLOB_PICKLE, file)
        .unwrap();
    txn.text_set(CATALOG, INDEX, 5, "en", "TEXT-MARK words", before)
        .unwrap();
    txn.vote().unwrap();
    let second = txn.finish().unwrap();
    store.sequence("intids").next().unwrap();
    Corpus {
        record: (Oid(2), first),
        txn: first,
        blob: (Oid(4), second),
        kv: testing::kv_row_key(b"settings", b"KEY-MARK"),
        delta: (
            testing::text_delta_key(CATALOG, INDEX, Some(5), second),
            5,
            second,
        ),
    }
}

/// Flip the last bit of `bytes`.
fn flipped(bytes: &[u8]) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    bytes
}

/// Damage a frame of a record of the store in `dir`.
fn damage_record(dir: &Path, corpus: &Corpus) {
    let store = common::open_store(dir);
    let key = Key::Record(corpus.record.0, corpus.record.1);
    let bytes = testing::read_frame(&store, key).unwrap();
    testing::write_frame(&store, key, &flipped(&bytes)).unwrap();
}

/// Damage one place of each kind in the store in `dir`: a record, a
/// transaction row, a durable row, a text delta and a blob file.
fn damage(dir: &Path, corpus: &Corpus) {
    damage_record(dir, corpus);
    let store = common::open_store(dir);
    let key = Key::Txn(corpus.txn);
    let bytes = testing::read_frame(&store, key).unwrap();
    testing::write_frame(&store, key, &flipped(&bytes)).unwrap();
    let bytes = testing::read_kv_frame(&store, Flavour::Durable, &corpus.kv).unwrap();
    testing::write_kv_frame(&store, Flavour::Durable, &corpus.kv, Some(&flipped(&bytes))).unwrap();
    let bytes = testing::read_text_frame(&store, &corpus.delta.0).unwrap();
    testing::write_text_frame(&store, &corpus.delta.0, Some(&flipped(&bytes))).unwrap();
    let path = store.blob_path(corpus.blob.0, corpus.blob.1).unwrap();
    drop(store);
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    #[allow(clippy::permissions_set_readonly_false)]
    permissions.set_readonly(false);
    std::fs::set_permissions(&path, permissions).unwrap();
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, flipped(&bytes)).unwrap();
}

/// Return the bytes of each file under `dir`, by path.
fn digest(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(path) = stack.pop() {
        for entry in std::fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap().path();
            if entry.is_dir() {
                stack.push(entry);
            } else {
                files.push((entry.display().to_string(), std::fs::read(&entry).unwrap()));
            }
        }
    }
    files.sort();
    files
}

/// Check that `text` holds no mark of a payload.
fn assert_no_payload(text: &str, what: &str) {
    for mark in MARKS.iter().chain(&["BLOB-MARK"]) {
        assert!(!text.contains(mark), "{what} holds {mark}:\n{text}");
    }
}

/// Return the text of stdout and of stderr of `output`.
fn texts(output: &std::process::Output) -> (String, String) {
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn scrub_lists_each_fault_of_a_damaged_store_and_no_payload() {
    let dir = fresh_dir("damaged");
    let corpus = corpus(&dir);
    damage(&dir, &corpus);

    let output = zoe(&["scrub", "--path", s(&dir)], &[]);
    assert_exit(&output, 1, "zoe scrub of a damaged store");
    let (stdout, stderr) = texts(&output);
    assert_no_payload(&stdout, "the report");
    assert_no_payload(&stderr, "stderr");
    assert!(stdout.contains("Faults: 5\n"), "{stdout}");
    for space in [
        "records ",
        "txns ",
        "kv_durable ",
        "text_deltas ",
        "blob_files ",
    ] {
        let lines = stdout
            .lines()
            .filter(|line| line.starts_with(&format!("  {space}")))
            .count();
        assert_eq!(lines, 1, "{space}in:\n{stdout}");
    }
    assert!(
        stderr.contains(&format!(
            "zoe scrub: {}: 5 faults: the report lists them",
            dir.display()
        )),
        "{stderr}"
    );

    let output = zoe(&["scrub", "--path", s(&dir), "--format", "json"], &[]);
    assert_exit(&output, 1, "zoe scrub --format json of a damaged store");
    let (stdout, stderr) = texts(&output);
    assert_no_payload(&stdout, "the JSON report");
    assert_no_payload(&stderr, "stderr");
    let json: Value = serde_json::from_str(&stdout).unwrap();
    let faults = json["faults"].as_array().unwrap();
    let found: BTreeSet<String> = faults
        .iter()
        .map(|fault| {
            let mut fault = fault.clone();
            let problem = fault.as_object_mut().unwrap().remove("problem");
            assert!(problem.is_some_and(|p| p.is_string()), "{fault}");
            fault.to_string()
        })
        .collect();
    assert_eq!(found.len(), faults.len(), "a fault comes twice: {json}");
    let key_hash = faults
        .iter()
        .find(|fault| fault["space"] == "kv_durable")
        .and_then(|fault| fault["key_hash"].as_u64())
        .expect("the hash of the key of the durable row");
    let (oid, tid) = corpus.record;
    let (blob, blob_tid) = corpus.blob;
    let expected: BTreeSet<String> = [
        serde_json::json!({"space": "records", "oid": oid.0, "tid": tid.0}),
        serde_json::json!({"space": "txns", "tid": corpus.txn.0}),
        serde_json::json!({"space": "kv_durable", "namespace": "settings", "key_hash": key_hash}),
        serde_json::json!({
            "space": "text_deltas",
            "catalog": CATALOG.0,
            "index": INDEX,
            "rid": corpus.delta.1,
            "tid": corpus.delta.2.0,
        }),
        serde_json::json!({"space": "blob_files", "oid": blob.0, "tid": blob_tid.0}),
    ]
    .iter()
    .map(Value::to_string)
    .collect();
    assert_eq!(found, expected, "{json}");
    assert!(json["frames"].as_u64().unwrap() > 0, "{json}");
    assert_eq!(json["blob_files"], 1, "{json}");
}

#[test]
fn scrub_of_a_sound_store_exits_with_0_and_changes_no_byte() {
    let dir = fresh_dir("sound");
    corpus(&dir);
    let before = digest(&dir);
    let output = zoe(&["scrub", "--path", s(&dir)], &[]);
    assert_exit(&output, 0, "zoe scrub of a sound store");
    let (stdout, _) = texts(&output);
    assert!(stdout.contains("Faults: 0\n"), "{stdout}");
    let output = zoe(&["scrub"], &[("ZOE_PATH", s(&dir)), ("ZOE_FORMAT", "json")]);
    assert_exit(&output, 0, "zoe scrub with its twins");
    let json: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(json["faults"], serde_json::json!([]));
    assert_eq!(digest(&dir), before, "zoe scrub changed the store");

    // A usage error exits with 2.
    let output = zoe(&["scrub", "--path", s(&dir), "--format", "xml"], &[]);
    assert_exit(&output, 2, "zoe scrub with an unknown format");
}

/// GET `path` on the admin port `addr`. Return the body of a 200 reply.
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

/// The value of each sample of the storage `1`, by its name.
fn scrub_samples(admin: SocketAddr) -> BTreeMap<String, u64> {
    get(admin, "/metrics")
        .lines()
        .filter(|line| line.starts_with("zoe_scrub_") && line.contains("storage=\"1\""))
        .map(|line| {
            let (name, value) = line.rsplit_once(' ').unwrap();
            let name = name.split('{').next().unwrap().to_owned();
            (name, value.parse().unwrap())
        })
        .collect()
}

/// Read the samples of the scrub of the server on `admin` until `done`
/// holds, and return them.
fn wait_for(
    admin: SocketAddr,
    done: impl Fn(&BTreeMap<String, u64>) -> bool,
) -> BTreeMap<String, u64> {
    let start = Instant::now();
    loop {
        let samples = scrub_samples(admin);
        if done(&samples) {
            return samples;
        }
        assert!(start.elapsed() < TIMEOUT, "{samples:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A `zoe serve` process whose stderr goes to a file.
struct Serving {
    child: Child,
    admin: SocketAddr,
}

impl Serving {
    /// Start `zoe serve` with `args`, the admin port and the JSON logs,
    /// with stderr into `log`.
    fn start(args: &[&str], log: &Path) -> Self {
        let mut command = Command::new(ZOE);
        common::clear_zoe_env(&mut command)
            .args([
                "serve",
                "--listen",
                "127.0.0.1:0",
                "--admin-listen",
                "127.0.0.1:0",
            ])
            .args(["--log-format", "json"])
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(File::create(log).unwrap());
        let (child, mut stdout) = common::spawn_until_output(&mut command);
        let mut admin = None;
        loop {
            let mut line = String::new();
            assert!(
                stdout.read_line(&mut line).unwrap() > 0,
                "the server stopped"
            );
            let line = line.trim_end();
            if let Some(addr) = line.strip_prefix("admin ") {
                admin = Some(addr.parse().unwrap());
            } else if line.starts_with("listening ") {
                break;
            }
        }
        Self {
            child,
            admin: admin.expect("the admin port"),
        }
    }

    /// Send SIGTERM and wait for the exit. Return its status.
    fn terminate(mut self) -> ExitStatus {
        let sent = {
            let _spawn = spawn_lock();
            Command::new("kill")
                .args(["-TERM", &self.child.id().to_string()])
                .status()
                .unwrap()
        };
        assert!(sent.success());
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            if start.elapsed() > TIMEOUT {
                let _ = self.child.kill();
                panic!("zoe serve did not stop");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

/// Return each event of the JSON log `text` whose message is `message`.
fn events(text: &str, message: &str) -> Vec<Value> {
    text.lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("a log line is not JSON"))
        .filter(|event| event["fields"]["message"] == message)
        .collect()
}

#[test]
fn serve_counts_a_fault_in_the_metrics_and_logs_it_once_per_walk() {
    let dir = fresh_dir("serve");
    let store = dir.join("store");
    let corpus = corpus(&store);
    damage_record(&store, &corpus);
    let log = dir.join("stderr.log");
    let serving = Serving::start(&["--path", s(&store), "--scrub-interval", "2"], &log);
    let admin = serving.admin;

    let first = wait_for(admin, |samples| samples["zoe_scrub_last_end_seconds"] > 0);
    assert_eq!(first["zoe_scrub_faults"], 1, "{first:?}");
    let frames = first["zoe_scrub_frames_total"];
    assert!(frames > 0, "{first:?}");
    // The second walk starts 2 seconds after the end of the first one.
    let end = first["zoe_scrub_last_end_seconds"];
    let second = wait_for(admin, |samples| samples["zoe_scrub_last_end_seconds"] > end);
    assert_eq!(second["zoe_scrub_faults"], 1, "{second:?}");
    assert_eq!(second["zoe_scrub_frames_total"], 2 * frames, "{second:?}");
    let status = serving.terminate();
    assert!(status.success(), "{status}");

    let text = std::fs::read_to_string(&log).unwrap();
    assert_no_payload(&text, "the log");
    let found = events(&text, "the scrub found a fault");
    assert_eq!(found.len(), 2, "one line for each walk:\n{text}");
    let (oid, tid) = corpus.record;
    for event in found {
        assert_eq!(event["level"], "ERROR", "{event}");
        let fields = &event["fields"];
        assert_eq!(fields["storage"], "1", "{event}");
        assert_eq!(fields["space"], "records", "{event}");
        let key = format!("oid {}, tid {}", oid_hex(oid.0), oid_hex(tid.0));
        assert_eq!(fields["key"], key, "{event}");
    }
}

/// Return `n` as ZODB writes an oid or a tid: `0x` and 16 hex digits.
fn oid_hex(n: u64) -> String {
    format!("{n:#018x}")
}

#[test]
fn a_stop_during_a_walk_ends_within_the_shutdown_timeout() {
    let dir = fresh_dir("stop");
    let store = dir.join("store");
    corpus(&store);
    let log = dir.join("stderr.log");
    // One byte in a second: the walk waits after its first chunk.
    let args = [
        "--path",
        s(&store),
        "--scrub-interval",
        "1",
        "--scrub-rate",
        "1",
        "--shutdown-timeout",
        "5",
    ];
    let serving = Serving::start(&args, &log);
    let during = wait_for(serving.admin, |samples| {
        samples["zoe_scrub_frames_total"] > 0
    });
    assert_eq!(during["zoe_scrub_last_end_seconds"], 0, "{during:?}");
    let start = Instant::now();
    let status = serving.terminate();
    let took = start.elapsed();
    assert!(status.success(), "{status}");
    assert!(took < Duration::from_secs(5), "the stop took {took:?}");
    // The strict open proves that the stop closed the store cleanly.
    let _spawn = spawn_lock();
    Store::open_read_only(&store).unwrap();
}
