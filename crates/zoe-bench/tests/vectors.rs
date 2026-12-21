//! Acceptance test of `zoe-bench vectors`: its three scenarios against
//! `zoe serve` on a small store of `zoe_catalog::testing`, with the stub
//! provider (ADR 0072, section 6).
//!
//! The store holds a catalog with a keyword index `Subject`, a text of
//! each rid in `SearchableText`, the settings of its text index and the
//! policy of the vectors of the stub. Each server is a `zoe serve` of the
//! `zoe` binary that `cargo test --workspace` builds next to `zoe-bench`,
//! or of `ZOE_BINARY`, on a copy of the store.
//!
//! - `agree` gives, for each prefilter, the recall at 10 of `builtin` and
//!   of `qdrant` against the truth and their overlap. On a store this
//!   small, `builtin` takes its exact way, so it equals the truth. Qdrant
//!   is at the gRPC address of `ZOE_TEST_QDRANT_URL`, as for the tests of
//!   `zoe-server`.
//! - `lag` gives the spread of the gauges of the follower and the rate of
//!   the commits of a writer of the test.
//! - `asof` checks the passages of readers at old and new tids while the
//!   writer edits the texts, and finds no dead passage.
//! - Each entry is valid against `bench/schema/vectors.schema.json`.
//! - A run that cannot reach Qdrant, a server with no follower and a
//!   server with no provider fail, and give no number.

#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

mod support;

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value as Json, json};
use zoe_bench::machine::{Machine, Run};
use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::{CatalogSettings, IndexSettings};
use zoe_catalog::value::Val;
use zoe_client::{Client, Options, Tokio};
use zoe_core::{Flavour, Oid, Store, Tid};
use zoe_wire::extension::{KV, TEXT};

use support::fresh_dir;

const BENCH: &str = env!("CARGO_BIN_EXE_zoe-bench");

/// The schema of the family `vectors`.
const SCHEMA: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../bench/schema/vectors.schema.json"
);

const INDEX: &str = "SearchableText";
/// The rids of the documents.
const DOCS: std::ops::Range<i32> = 1000..1080;
/// The variable of the gRPC address of Qdrant.
const QDRANT: &str = "ZOE_TEST_QDRANT_URL";
/// The longest wait for `zoe serve` to listen.
const START: Duration = Duration::from_secs(60);

fn zoe_binary() -> PathBuf {
    if let Some(binary) = std::env::var_os("ZOE_BINARY") {
        return PathBuf::from(binary);
    }
    let binary = Path::new(BENCH).with_file_name("zoe");
    assert!(
        binary.is_file(),
        "{} is missing: run `cargo build -p zoe-server --bin zoe`, or set ZOE_BINARY",
        binary.display()
    );
    binary
}

/// The words of the generated vocabulary.
const WORDS: [&str; 12] = [
    "kalo", "mire", "tosu", "vena", "plok", "rudi", "sefa", "gana", "lumo", "pira", "dovo", "taki",
];

/// The text of `rid` in its `version`: three sentences of generated words,
/// so that the cut gives several passages.
fn text(rid: i32, version: u32) -> String {
    let word = |n: i32| WORDS[(n.unsigned_abs() as usize) % WORDS.len()];
    (0..3)
        .map(|s| {
            format!(
                "{} {} {} item{rid} {} v{version}.",
                word(rid + s),
                word(rid * 3 + s),
                word(rid * 7 + s * 5),
                word(rid + version as i32 + s),
            )
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// The subjects of `rid`: `share-30` for 30 % of the rids, `share-1` for
/// one rid of a hundred.
fn subjects(rid: i32) -> Vec<Val> {
    let mut found = Vec::new();
    if (rid * 19) % 100 < 30 {
        found.push(Val::Str("share-30".into()));
    }
    if (rid * 19) % 100 < 1 {
        found.push(Val::Str("share-1".into()));
    }
    found
}

/// Make the store in `dir/store`: the catalog, its texts, the settings of
/// its text index and its policy. Return the store and the catalog.
fn prepare(dir: &Path) -> (PathBuf, Oid) {
    let path = dir.join("store");
    let store = Store::open(&path).unwrap();
    let mut model = CatalogModel::new(
        10,
        &[
            ("portal_type", IndexKind::Field),
            ("Subject", IndexKind::Keyword),
        ],
        &["getId"],
    );
    for rid in DOCS {
        model.catalog(
            rid,
            &format!("/site/item-{rid}"),
            &[
                ("portal_type", Val::Str("Document".into())),
                ("Subject", Val::List(subjects(rid).into())),
                ("getId", Val::Str(format!("item-{rid}").into())),
            ],
        );
    }
    testing::commit(&store, &model.records(), &[model.key()], &[]).unwrap();
    let catalog = model.oid();
    let texts: Vec<(i32, String)> = DOCS.map(|rid| (rid, text(rid, 0))).collect();
    let ops: Vec<TextOp<'_>> = texts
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
    let policy =
        r#"{"models": ["stub-8"], "indexes": ["SearchableText"], "size": 60, "overlap": 10}"#;
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Durable,
        "zoe.vectors",
        &catalog.to_be_bytes(),
        policy.as_bytes(),
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    drop(store);
    (path, Oid(catalog))
}

/// Copy the directory `from` into the new directory `to`.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A `zoe serve` of the test.
struct Serve {
    child: Child,
    addr: SocketAddr,
    admin: SocketAddr,
}

impl Drop for Serve {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Start `zoe serve` on `store` with the options `args`. Return the exit
/// status when it stops before it listens.
fn serve(store: &Path, args: &[&str]) -> Result<Serve, String> {
    let mut command = Command::new(zoe_binary());
    command
        .arg("serve")
        .arg("--path")
        .arg(store)
        .args(["--listen", "127.0.0.1:0", "--admin-listen", "127.0.0.1:0"])
        .args(args);
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("ZOE_") {
            command.env_remove(key);
        }
    }
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (lines, received) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if lines.send(line).is_err() {
                break;
            }
        }
    });
    let started = Instant::now();
    let mut admin = None;
    loop {
        match received.recv_timeout(START.saturating_sub(started.elapsed())) {
            Ok(line) => {
                if let Some(rest) = line.strip_prefix("admin ") {
                    admin = Some(rest.trim().parse().unwrap());
                } else if let Some(rest) = line.strip_prefix("listening ") {
                    let addr = rest.trim().parse().unwrap();
                    let admin = admin.expect("zoe serve gives its admin address first");
                    return Ok(Serve { child, addr, admin });
                }
            }
            Err(_) => {
                let _ = child.kill();
                let status = child.wait().unwrap();
                return Err(format!("zoe serve did not listen: {status}"));
            }
        }
    }
}

/// The options of the stub provider.
const STUB: [&str; 4] = ["--embed-provider", "stub", "--embed-dimension", "8"];

fn with_stub(more: &[&str]) -> Vec<String> {
    STUB.iter().chain(more).map(|s| (*s).to_owned()).collect()
}

fn strs(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}

/// Run `zoe-bench vectors` with `args`.
fn bench(args: &[&str]) -> Output {
    Command::new(BENCH)
        .arg("vectors")
        .args(args)
        .output()
        .unwrap()
}

/// The entry that `output` printed, after a check of its exit code.
fn entry(output: &Output, what: &str) -> Json {
    assert!(
        output.status.success(),
        "{what}: {}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let entry: Json = serde_json::from_slice(&output.stdout).expect("the entry is JSON");
    valid(&entry);
    entry
}

/// Check that a document of the family with the entry `entry` is valid
/// against the schema.
fn valid(entry: &Json) {
    let run = Run::now();
    let doc = json!({
        "schema_version": 1,
        "machine": Machine::describe(),
        "run": {"started": run.started, "commit": null, "dirty": null},
        "vectors": {"name": "test", "preset": "custom", "counts": {"documents": DOCS.len()}},
        "server": {"provider": "stub", "model": "stub-8"},
        "scenarios": [entry],
    });
    let schema: Json = serde_json::from_str(&std::fs::read_to_string(SCHEMA).unwrap()).unwrap();
    let validator = jsonschema::validator_for(&schema).expect("the schema is valid");
    let errors: Vec<String> = validator
        .iter_errors(&doc)
        .map(|e| format!("{}: {e}", e.instance_path()))
        .collect();
    assert!(
        errors.is_empty(),
        "the document is not valid against {SCHEMA}:\n{}",
        errors.join("\n")
    );
}

/// The file of the queries: a few words of the vocabulary each.
fn queries(dir: &Path) -> PathBuf {
    let path = dir.join("queries.txt");
    let lines: Vec<String> = (0..12)
        .map(|i| {
            format!(
                "{} {} item{}",
                WORDS[i % WORDS.len()],
                WORDS[(i * 5 + 1) % WORDS.len()],
                i * 7
            )
        })
        .collect();
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    path
}

/// A closed port of the loopback.
fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// The writer: an edit of the text of one rid in each commit, every 50 ms,
/// for `time` or until `stop`. Return the commits.
fn write(
    addr: SocketAddr,
    catalog: Oid,
    time: Duration,
    stop: Arc<AtomicBool>,
) -> thread::JoinHandle<u64> {
    thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let options = Options {
                extensions: vec![KV.into(), TEXT.into()],
                ..Options::default()
            };
            let client = Client::open(Arc::new(Tokio), addr, "1", &options)
                .await
                .unwrap();
            let mut commits = 0u64;
            let mut round = 0u32;
            let started = Instant::now();
            while !stop.load(Ordering::SeqCst) && started.elapsed() < time {
                round += 1;
                let rid = DOCS.start + (round as i32 * 7) % DOCS.len() as i32;
                let before = Tid(client.last_transaction().0 + 1);
                let mut txn = client.begin(b"test", b"edit", b"").await.unwrap();
                txn.text_set(catalog, INDEX, rid, "en", &text(rid, round), before)
                    .await
                    .unwrap();
                txn.vote().await.unwrap();
                txn.finish().await.unwrap();
                commits += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            commits
        })
    })
}

#[test]
fn agree_gives_the_recall_of_each_backend_at_each_prefilter() {
    let _watch = watch::watchdog();
    let url = std::env::var(QDRANT).unwrap_or_else(|_| {
        panic!(
            "{QDRANT} is not set: start Qdrant with `just qdrant`, then run the tests with \
             {QDRANT}=http://127.0.0.1:6334"
        )
    });
    let dir = fresh_dir("vectors-agree");
    let (store, _) = prepare(&dir);
    for name in ["truth", "builtin", "qdrant"] {
        copy_dir(&store, &dir.join(name));
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let prefix = format!("test-bench-{}-{:x}", std::process::id(), nanos as u64);
    let truth = serve(
        &dir.join("truth"),
        &strs(&with_stub(&["--vector-graph-rows", "1000000000"])),
    )
    .unwrap();
    let builtin = serve(&dir.join("builtin"), &STUB).unwrap();
    let qdrant = serve(
        &dir.join("qdrant"),
        &strs(&with_stub(&[
            "--vector-backend",
            "qdrant",
            "--qdrant-url",
            &url,
            "--qdrant-prefix",
            &prefix,
        ])),
    )
    .unwrap();
    let queries = queries(&dir);
    let output = bench(&[
        "agree",
        "--truth",
        &truth.addr.to_string(),
        "--builtin",
        &builtin.addr.to_string(),
        "--qdrant",
        &qdrant.addr.to_string(),
        "--queries",
        queries.to_str().unwrap(),
        "--prefilter",
        "none",
        "--prefilter",
        "30%=Subject:share-30",
        "--prefilter",
        "1%=Subject:share-1",
        "--ready-timeout",
        "300",
    ]);
    let entry = entry(&output, "agree");
    assert_eq!(entry["name"], "agree");
    assert_eq!(entry["queries"], 12);
    assert_eq!(entry["k"], 10);
    let prefilters = entry["prefilters"].as_array().unwrap();
    let names: Vec<&str> = prefilters
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["none", "30%", "1%"]);
    let share = |n: i32| DOCS.filter(|rid| (rid * 19) % 100 < n).count();
    assert_eq!(prefilters[0]["rows"], DOCS.len());
    assert_eq!(prefilters[1]["rows"], share(30));
    assert_eq!(prefilters[2]["rows"], share(1));
    for p in prefilters {
        let name = &p["name"];
        // A store this small takes the exact way of builtin.
        assert_eq!(p["builtin"]["mean_recall"], 1.0, "{name}: {p}");
        assert_eq!(p["builtin"]["worst_recall"], 1.0, "{name}: {p}");
        assert_eq!(p["builtin"]["equal"], 12, "{name}: {p}");
        // Qdrant searches a collection this small exactly.
        let qdrant = p["qdrant"]["mean_recall"].as_f64().unwrap();
        assert!(qdrant >= 0.95, "{name}: the recall of qdrant {qdrant}");
        let overlap = p["overlap"].as_f64().unwrap();
        assert!(overlap >= 0.9, "{name}: the overlap {overlap}");
    }
}

#[test]
fn agree_fails_when_a_server_cannot_reach_qdrant() {
    let _watch = watch::watchdog();
    let dir = fresh_dir("vectors-agree-down");
    let (store, _) = prepare(&dir);
    for name in ["truth", "builtin", "qdrant"] {
        copy_dir(&store, &dir.join(name));
    }
    let url = format!("http://127.0.0.1:{}", closed_port());
    let truth = serve(
        &dir.join("truth"),
        &strs(&with_stub(&["--vector-graph-rows", "1000000000"])),
    )
    .unwrap();
    let builtin = serve(&dir.join("builtin"), &STUB).unwrap();
    let Ok(qdrant) = serve(
        &dir.join("qdrant"),
        &strs(&with_stub(&[
            "--vector-backend",
            "qdrant",
            "--qdrant-url",
            &url,
            "--qdrant-prefix",
            "test-bench-down",
        ])),
    ) else {
        // A server that refuses to start fails the run as well.
        return;
    };
    let queries = queries(&dir);
    let output = bench(&[
        "agree",
        "--truth",
        &truth.addr.to_string(),
        "--builtin",
        &builtin.addr.to_string(),
        "--qdrant",
        &qdrant.addr.to_string(),
        "--queries",
        queries.to_str().unwrap(),
        "--ready-timeout",
        "20",
    ]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "a failed run gives no number");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("qdrant") && stderr.contains("not ready"),
        "{stderr}"
    );
}

#[test]
fn lag_gives_the_spread_of_the_gauges_and_the_rate_of_commits() {
    let _watch = watch::watchdog();
    let dir = fresh_dir("vectors-lag");
    let (store, catalog) = prepare(&dir);
    let server = serve(&store, &STUB).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    // The writer stops before the end of the window, so the follower
    // catches up.
    let writer = write(server.addr, catalog, Duration::from_secs(2), stop.clone());
    let output = bench(&[
        "lag",
        "--admin",
        &server.admin.to_string(),
        "--seconds",
        "3",
        "--interval",
        "0.25",
        "--drain-timeout",
        "120",
    ]);
    stop.store(true, Ordering::SeqCst);
    let commits = writer.join().unwrap();
    let entry = entry(&output, "lag");
    assert_eq!(entry["name"], "lag");
    assert!(entry["samples"].as_u64().unwrap() >= 10, "{entry}");
    let counted = entry["commits"].as_u64().unwrap();
    assert!(counted > 0 && counted <= commits, "{counted} of {commits}");
    assert!(entry["commits_per_second"].as_f64().unwrap() > 0.0);
    for gauge in ["lag_seconds", "lag_tids"] {
        let spread = &entry[gauge];
        let (p50, p99, max) = (
            spread["p50"].as_f64().unwrap(),
            spread["p99"].as_f64().unwrap(),
            spread["max"].as_f64().unwrap(),
        );
        assert!(p50 <= p99 && p99 <= max, "{gauge}: {spread}");
    }
}

#[test]
fn lag_fails_on_a_server_with_no_follower() {
    let _watch = watch::watchdog();
    let dir = fresh_dir("vectors-lag-none");
    let (store, _) = prepare(&dir);
    // No provider: no follower of the vectors.
    let server = serve(&store, &[]).unwrap();
    let output = bench(&[
        "lag",
        "--admin",
        &server.admin.to_string(),
        "--seconds",
        "1",
        "--ready-timeout",
        "3",
    ]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "a failed run gives no number");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("no follower"), "{stderr}");
}

#[test]
fn asof_finds_no_dead_passage_at_old_and_new_tids_under_writes() {
    let _watch = watch::watchdog();
    let dir = fresh_dir("vectors-asof");
    let (store, catalog) = prepare(&dir);
    let server = serve(&store, &STUB).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let writer = write(server.addr, catalog, Duration::from_secs(4), stop.clone());
    let queries = queries(&dir);
    let output = bench(&[
        "asof",
        "--server",
        &server.addr.to_string(),
        "--queries",
        queries.to_str().unwrap(),
        "--seconds",
        "4",
        "--readers",
        "3",
        "--ready-timeout",
        "120",
    ]);
    stop.store(true, Ordering::SeqCst);
    let commits = writer.join().unwrap();
    assert!(commits > 0);
    let entry = entry(&output, "asof");
    assert_eq!(entry["name"], "asof");
    assert_eq!(entry["readers"], 3);
    assert!(entry["queries"].as_u64().unwrap() > 0, "{entry}");
    assert!(entry["answered"].as_u64().unwrap() > 0, "{entry}");
    assert!(entry["tids"].as_u64().unwrap() >= 2, "{entry}");
    assert!(entry["passages"].as_u64().unwrap() > 0, "{entry}");
    assert_eq!(entry["dead_passages"], 0, "{entry}");
}

#[test]
fn asof_fails_on_a_server_with_no_provider() {
    let _watch = watch::watchdog();
    let dir = fresh_dir("vectors-asof-none");
    let (store, _) = prepare(&dir);
    let server = serve(&store, &[]).unwrap();
    let queries = queries(&dir);
    let output = bench(&[
        "asof",
        "--server",
        &server.addr.to_string(),
        "--queries",
        queries.to_str().unwrap(),
        "--seconds",
        "1",
        "--ready-timeout",
        "3",
    ]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "a failed run gives no number");
}
