//! Acceptance test of `zoe catalog rebuild-vectors` (ADR 0071; ADR 0073,
//! section 3): the vectors of each catalog with retrieval of a store
//! folder, embedded again with the provider of the options, and the vector
//! indexes made again from the vectors of the store with `--index-only`.
//!
//! A store holds a registered catalog, its policy in `zoe.vectors` and
//! its texts in `SearchableText`. The provider of the options is the stub,
//! whose model id is `stub-<dimension>`.
//!
//! - Vectors that a drop removed come back equal, and the consumer of the
//!   follower stands at the last tid. The files of `vectors/` of the
//!   catalog go.
//! - A run with another model, after the policy lists it, writes its
//!   vectors and drops those of the old model. A catalog whose policy does
//!   not list the model of the provider stays as it is, and `--catalog`
//!   that names it fails with 1.
//! - `--index-only` makes the file of the backend `builtin` again, with
//!   its graph, and the collection of the backend `qdrant` in the Qdrant
//!   of the tests. It calls no provider: the provider of the options is an
//!   endpoint at a closed port. The holder opens the file with its graph.
//! - A store that another process holds fails with 1, and no file changes.
//! - An encrypted store fails with 1, and no file changes.
//! - No report holds a word of a text.
//!
//! The case of `qdrant` finds Qdrant at the gRPC address of
//! `ZOE_TEST_QDRANT_URL`, and fails when it is not set.

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use zoe_core::crypt::WrappingKey;
use zoe_core::{ConsumerState, Flavour, LiveVectors, Oid, Options, Store, Tid};
use zoe_server::qdrant::{Client, Qdrant};
use zoe_vectors::builtin::{GRAPH_ROWS, Settings, file};
use zoe_vectors::index::{
    External, Holder, HolderConfig, IndexId, Labels, LabelsOf, Opener, StoreRef, VectorIndex,
};

mod common;

// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use common::{assert_exit, fresh_dir, open_store, s, spawn_lock, zoe};
use watch::watchdog;

/// The catalog of the tests.
const CATALOG: u64 = 0x10;

/// The text index of the catalog.
const INDEX: &str = "SearchableText";

/// The rids of the texts.
const RIDS: std::ops::RangeInclusive<i32> = 1..=12;

/// The words of the texts. No report may hold one.
const WORDS: [&str; 6] = [
    "zelkova", "quillon", "marram", "tussock", "ferrule", "gambrel",
];

/// The longest wait of a test for an index.
const WAIT: Duration = Duration::from_secs(120);

/// The variable of the address of the Qdrant of the tests.
const QDRANT: &str = "ZOE_TEST_QDRANT_URL";

/// The JSON text of a policy of `model`.
fn policy(model: &str) -> String {
    format!(r#"{{"models": ["{model}"], "size": 60, "overlap": 10}}"#)
}

/// The text of `rid`: three sentences of the words of `WORDS`.
fn text_of(rid: i32) -> String {
    let n = WORDS.len();
    let at = |k: i32| WORDS[(rid + k).unsigned_abs() as usize % n];
    format!(
        "Item {rid} holds {} and {}. It holds {} too. The text of item {rid} ends with {}.",
        at(0),
        at(1),
        at(2),
        at(3)
    )
}

/// Commit the registration of the catalog and the policy `json` in one
/// transaction. Return its tid.
fn set_policy(store: &Store, json: &str) -> Tid {
    let key = CATALOG.to_be_bytes();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(Flavour::Durable, "zoe.catalog", &key, b"", None)
        .unwrap();
    txn.kv_set(Flavour::Durable, "zoe.vectors", &key, json.as_bytes(), None)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Commit the text of each rid of `RIDS`. Return the tid.
fn commit_texts(store: &Store) -> Tid {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for rid in RIDS {
        txn.text_set(Oid(CATALOG), INDEX, rid, "en", &text_of(rid), before)
            .unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Make the store in `dir` with the policy of `model` and the texts.
/// Return the last tid.
fn prepare(dir: &Path, model: &str) -> Tid {
    let store = open_store(dir);
    set_policy(&store, &policy(model));
    commit_texts(&store)
}

/// The live vectors of `model` in the store `dir` at its last tid.
fn live(dir: &Path, model: &str) -> Vec<LiveVectors> {
    let store = open_store(dir);
    let before = Tid(store.last_transaction().0 + 1);
    let mut out = Vec::new();
    store
        .vectors_as_of(Oid(CATALOG), INDEX, model, before, |l| out.push(l))
        .unwrap();
    out
}

/// The passages of `vectors`.
fn passages(vectors: &[LiveVectors]) -> usize {
    vectors.iter().map(|l| l.vectors.len()).sum()
}

/// The live consumers of the follower of the catalog in the store `dir`,
/// with their positions.
fn consumers(dir: &Path) -> BTreeMap<String, Tid> {
    let store = open_store(dir);
    let prefix = format!("zoe.vectors/{CATALOG:016x}/");
    store
        .outbox_consumers()
        .unwrap()
        .into_iter()
        .filter(|c| c.topic.is_empty() && c.state == ConsumerState::Live)
        .filter(|c| c.name.starts_with(&prefix))
        .map(|c| (c.name, c.position))
        .collect()
}

/// Drop every vector of the catalog in the store `dir`.
fn drop_vectors(dir: &Path) {
    let store = open_store(dir);
    let mut after: Option<Vec<u8>> = None;
    loop {
        let dropped = store
            .vector_drop(Oid(CATALOG), &[], &[], after.as_deref(), 1024)
            .unwrap();
        match dropped.last {
            Some(last) => after = Some(last),
            None => break,
        }
    }
}

/// Run `zoe catalog rebuild-vectors` with `args` on the store `dir`.
fn rebuild(dir: &Path, args: &[&str]) -> Output {
    let mut all = vec!["catalog", "rebuild-vectors", s(dir)];
    all.extend_from_slice(args);
    zoe(&all, &[])
}

/// The options of the stub of `dimension`.
fn stub(dimension: &str) -> Vec<&str> {
    vec!["--embed-provider", "stub", "--embed-dimension", dimension]
}

/// The options of an endpoint at a closed port of the loopback: a call of
/// the provider fails.
fn closed_endpoint() -> Vec<String> {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    vec![
        "--embed-endpoint".into(),
        format!("http://127.0.0.1:{port}/v1/embeddings"),
        "--embed-model".into(),
        "model-x".into(),
    ]
}

/// Assert that `output` holds no word of a text.
fn assert_no_text(output: &Output) {
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    for word in WORDS {
        assert!(!all.contains(word), "a word of a text in:\n{all}");
    }
}

/// The line of the catalog in the report of `output`.
fn line_of(output: &Output) -> String {
    let report = String::from_utf8_lossy(&output.stdout).into_owned();
    report
        .lines()
        .find(|l| l.contains(&format!("catalog {CATALOG:#018x}")))
        .unwrap_or_else(|| panic!("no line of the catalog in:\n{report}"))
        .to_owned()
}

/// Each file below `dir` with its bytes, by its path from `dir`.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut todo = vec![dir.to_owned()];
    while let Some(at) = todo.pop() {
        let Ok(entries) = std::fs::read_dir(&at) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
            } else {
                let rel = path.strip_prefix(dir).unwrap().to_owned();
                out.insert(rel, std::fs::read(&path).unwrap());
            }
        }
    }
    out
}

/// The id of the index of `model`.
fn id(model: &str) -> IndexId {
    IndexId {
        catalog: CATALOG,
        index: INDEX.to_owned(),
        model: model.to_owned(),
    }
}

#[test]
fn dropped_vectors_come_back_equal() {
    let _watch = watchdog();
    let dir = fresh_dir("rebuild-vectors-equal");
    let last = prepare(&dir, "stub-8");

    // Without a provider and without --index-only, the command has nothing
    // to do: a usage error.
    let output = rebuild(&dir, &[]);
    assert_exit(&output, 2, "rebuild-vectors with no provider");

    let output = rebuild(&dir, &stub("8"));
    assert_exit(&output, 0, "rebuild-vectors");
    assert_no_text(&output);
    let first = live(&dir, "stub-8");
    assert_eq!(first.len(), RIDS.count(), "a text has no vectors");
    assert!(passages(&first) > first.len(), "each text has passages");
    let line = line_of(&output);
    let documents = format!("{} documents", RIDS.count());
    assert!(line.contains(&documents), "{documents} is not in: {line}");
    let embedded = format!("{} passages", passages(&first));
    assert!(line.contains(&embedded), "{embedded} is not in: {line}");
    assert!(
        line.contains("0 bytes sent"),
        "the stub sends nothing: {line}"
    );
    assert!(line.contains(" s"), "no time in: {line}");

    // The consumer of the follower stands at the last tid.
    let found = consumers(&dir);
    assert_eq!(found.len(), 1, "{found:?}");
    let (name, position) = found.iter().next().unwrap();
    assert!(name.contains("/stub-8/"), "{name}");
    assert_eq!(*position, last);

    drop_vectors(&dir);
    assert!(
        live(&dir, "stub-8").is_empty(),
        "the drop removes the vectors"
    );
    // A file of the backend builtin of the catalog goes.
    let path = file::path(&dir, CATALOG, INDEX, "stub-8");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"an old file").unwrap();

    let output = rebuild(&dir, &stub("8"));
    assert_exit(&output, 0, "rebuild-vectors after the drop");
    assert_no_text(&output);
    assert_eq!(live(&dir, "stub-8"), first, "the vectors come back equal");
    assert!(!file::folder(&dir, CATALOG).exists(), "the files stay");
    assert_eq!(consumers(&dir), found);
}

#[test]
fn a_run_with_another_model_writes_its_vectors_and_drops_the_old_ones() {
    let _watch = watchdog();
    let dir = fresh_dir("rebuild-vectors-model");
    prepare(&dir, "stub-4");
    let output = rebuild(&dir, &stub("4"));
    assert_exit(&output, 0, "rebuild-vectors with stub-4");
    let old = live(&dir, "stub-4");
    assert_eq!(old.len(), RIDS.count());

    // The policy lists the new model.
    let last = {
        let store = open_store(&dir);
        set_policy(&store, &policy("stub-8"))
    };
    // Until the run, the vectors of the old model stay.
    assert_eq!(live(&dir, "stub-4"), old);

    let output = rebuild(&dir, &stub("8"));
    assert_exit(&output, 0, "rebuild-vectors with stub-8");
    assert_no_text(&output);
    let new = live(&dir, "stub-8");
    assert_eq!(new.len(), RIDS.count(), "a text has no vectors of stub-8");
    assert!(
        new.iter()
            .all(|l| l.vectors.iter().all(|v| v.components.to_f32().len() == 8))
    );
    assert!(live(&dir, "stub-4").is_empty(), "the old vectors stay");
    // The consumer of the new model stands at the last tid, and the one of
    // the old model goes.
    let found = consumers(&dir);
    assert_eq!(found.len(), 1, "{found:?}");
    let (name, position) = found.iter().next().unwrap();
    assert!(name.contains("/stub-8/"), "{name}");
    assert_eq!(*position, last);

    // A catalog whose policy does not list the model of the provider stays
    // as it is.
    let output = rebuild(&dir, &stub("4"));
    assert_exit(&output, 0, "rebuild-vectors with a model of no policy");
    assert!(line_of(&output).contains("skipped"), "{}", line_of(&output));
    assert_eq!(live(&dir, "stub-8"), new);
    assert!(live(&dir, "stub-4").is_empty());

    // --catalog that names it fails with 1.
    let oid = format!("{CATALOG:#x}");
    let mut args = stub("4");
    args.extend(["--catalog", &oid]);
    let output = rebuild(&dir, &args);
    assert_exit(
        &output,
        1,
        "rebuild-vectors --catalog with a model of no policy",
    );
    assert_eq!(live(&dir, "stub-8"), new);
    // So does --catalog that names no catalog with retrieval.
    let mut args = stub("8");
    args.extend(["--catalog", "0x30"]);
    let output = rebuild(&dir, &args);
    assert_exit(&output, 1, "rebuild-vectors --catalog of no catalog");
    assert_eq!(live(&dir, "stub-8"), new);
}

/// Start a holder on `store` whose settings build no graph.
fn holder(store: &Arc<Store>, dir: &Path) -> Holder {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn StoreRef>));
    let config = HolderConfig {
        dir: Some(dir.to_owned()),
        settings: Settings {
            graph_rows: GRAPH_ROWS,
            threads: 2,
        },
        wait: WAIT,
        ..HolderConfig::default()
    };
    Holder::start(open, store.last_transaction().0, config)
}

#[test]
fn index_only_makes_the_file_of_builtin_again_with_its_graph_and_calls_no_provider() {
    let _watch = watchdog();
    let dir = fresh_dir("rebuild-vectors-builtin");
    let last = prepare(&dir, "stub-8");
    let output = rebuild(&dir, &stub("8"));
    assert_exit(&output, 0, "rebuild-vectors");
    let vectors = live(&dir, "stub-8");
    let path = file::path(&dir, CATALOG, INDEX, "stub-8");
    // A damaged file goes.
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"a damaged file").unwrap();
    let other = file::folder(&dir, CATALOG).join("0123456789abcdef");
    std::fs::write(&other, b"the file of an index of no policy").unwrap();

    let endpoint = closed_endpoint();
    let mut args: Vec<&str> = vec!["--index-only", "--vector-graph-rows", "0"];
    args.extend(endpoint.iter().map(String::as_str));
    let output = rebuild(&dir, &args);
    assert_exit(&output, 0, "rebuild-vectors --index-only");
    assert_no_text(&output);
    let report = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(line_of(&output).contains("1 index"), "{report}");
    let index_line = report
        .lines()
        .find(|l| l.contains(INDEX))
        .unwrap_or_else(|| panic!("no line of the index in:\n{report}"));
    let documents = format!("{} documents", vectors.len());
    assert!(index_line.contains(&documents), "{index_line}");
    assert!(index_line.contains(&format!("{} passages", passages(&vectors))));
    assert!(index_line.ends_with("  graph"), "{index_line}");
    assert!(path.exists(), "no file of the index");
    assert!(!other.exists(), "the file of an index of no policy stays");
    // The vectors of the store do not change.
    assert_eq!(live(&dir, "stub-8"), vectors);

    // The holder opens the file with its graph: its settings build none.
    let store = Arc::new(open_store(&dir));
    let holder = holder(&store, &dir);
    assert!(
        holder.wait_for(WAIT, |c| c
            .iter()
            .any(|c| c.state == "ready" && c.tid >= last.0)),
        "the index loads: {:?}",
        holder.counts()
    );
    let counts = holder.counts();
    assert_eq!(counts.len(), 1, "{counts:?}");
    assert_eq!(counts[0].rids, vectors.len());
    assert_eq!(counts[0].rows, passages(&vectors));
    assert!(
        counts[0].graph_rows > 0,
        "the file has no graph: {counts:?}"
    );
    holder.stop();
}

/// The Qdrant of the tests, a prefix of its own and a runtime for its
/// client. The drop deletes the collection of the index of `stub-8`.
struct Service {
    runtime: tokio::runtime::Runtime,
    url: String,
    prefix: String,
}

impl Service {
    fn new() -> Service {
        let url = std::env::var(QDRANT).unwrap_or_else(|_| {
            panic!(
                "{QDRANT} is not set: start Qdrant with `just qdrant`, then run the tests with \
                 {QDRANT}=http://127.0.0.1:6334"
            )
        });
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;
        let prefix = format!("test-rebuild-{}-{nanos:x}", std::process::id());
        Service {
            runtime,
            url,
            prefix,
        }
    }

    /// The index of `model` in its collection.
    fn index(&self, model: &str) -> Qdrant {
        let client =
            Client::new(&self.url, None, &self.prefix, self.runtime.handle().clone()).unwrap();
        let labels: LabelsOf = Arc::new(|_, _, _| Labels::default());
        Qdrant::new(client, &id(model), labels)
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        let name = self.index("stub-8").collection().to_owned();
        let raw = qdrant_client::Qdrant::from_url(&self.url)
            .skip_compatibility_check()
            .build()
            .unwrap();
        let _ = self
            .runtime
            .block_on(async move { raw.delete_collection(name).await });
    }
}

#[test]
fn index_only_makes_the_collection_of_qdrant_again_and_calls_no_provider() {
    let _watch = watchdog();
    let service = Service::new();
    let dir = fresh_dir("rebuild-vectors-qdrant");
    let last = prepare(&dir, "stub-8");
    let output = rebuild(&dir, &stub("8"));
    assert_exit(&output, 0, "rebuild-vectors");
    let vectors = live(&dir, "stub-8");

    let endpoint = closed_endpoint();
    let mut args: Vec<&str> = vec![
        "--index-only",
        "--vector-backend",
        "qdrant",
        "--qdrant-url",
        &service.url,
        "--qdrant-prefix",
        &service.prefix,
    ];
    args.extend(endpoint.iter().map(String::as_str));
    for round in ["a missing collection", "a collection that serves"] {
        let output = rebuild(&dir, &args);
        assert_exit(&output, 0, round);
        assert_no_text(&output);
        let report = String::from_utf8_lossy(&output.stdout).into_owned();
        assert!(
            report.contains("in the backend qdrant"),
            "{round}: {report}"
        );
        let documents = format!("{} documents", vectors.len());
        assert!(report.contains(&documents), "{round}: {report}");

        let index = service.index("stub-8");
        let head = index
            .open()
            .unwrap()
            .unwrap_or_else(|| panic!("{round}: the collection holds no whole index"));
        assert_eq!(head.tid, last.0, "{round}");
        assert_eq!(head.model, "stub-8", "{round}");
        assert_eq!(head.dimension, 8, "{round}");
        let mut rids = index.rids();
        rids.sort_unstable();
        assert_eq!(rids, RIDS.collect::<Vec<_>>(), "{round}");
        assert_eq!(index.len(), vectors.len(), "{round}");
    }
    // The command writes no file of builtin, and keeps the vectors.
    assert!(!file::folder(&dir, CATALOG).exists());
    assert_eq!(live(&dir, "stub-8"), vectors);
}

#[test]
fn a_held_store_fails_with_1_and_nothing_changes() {
    let _watch = watchdog();
    let dir = fresh_dir("rebuild-vectors-held");
    prepare(&dir, "stub-8");
    let store = open_store(&dir);
    let before = files(&dir);
    for args in [stub("8"), vec!["--index-only"]] {
        let output = rebuild(&dir, &args);
        assert_exit(&output, 1, "rebuild-vectors of a held store");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("locked"), "{stderr}");
        assert_eq!(files(&dir), before, "a file changed");
    }
    drop(store);
}

/// A new key text: 64 hexadecimal digits from the clock and the process.
fn key() -> WrappingKey {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let mut state = nanos ^ u64::from(std::process::id());
    let hex: String = (0..32)
        .map(|_| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            format!("{:02x}", (state >> 56) as u8)
        })
        .collect();
    WrappingKey::parse(hex.as_bytes()).unwrap()
}

#[test]
fn an_encrypted_store_fails_with_1_and_nothing_changes() {
    let _watch = watchdog();
    let dir = fresh_dir("rebuild-vectors-encrypted");
    let key = key();
    {
        let _spawn = spawn_lock();
        let store = Store::open_with(
            &dir,
            Options {
                encryption_key: Some(key.clone()),
                ..Options::default()
            },
        )
        .unwrap();
        set_policy(&store, &policy("stub-8"));
        commit_texts(&store);
    }
    let before = files(&dir);
    for args in [stub("8"), vec!["--index-only"]] {
        let output = rebuild(&dir, &args);
        assert_exit(&output, 1, "rebuild-vectors of an encrypted store");
        assert_no_text(&output);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("encrypted"), "{stderr}");
        assert_eq!(files(&dir), before, "a file changed");
    }
}
