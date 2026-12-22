//! Acceptance test of `zoe rename-class`: the class names of a store
//! rewritten without Python.
//!
//! The command reads a map of old and new class names. It renames each
//! class of the map in the current records of the store: the class of a
//! record, and the class hint of a persistent reference. It stores each
//! changed record in a new transaction, so the old revisions keep the old
//! names. A record that names an old class inside an opaque node stays as
//! it is, the report names it, and the command exits with 1. A map where a
//! new class is also an old class is refused, so a run after a stop gives
//! each record the class that one whole run gives.
//!
//! The records of this test are hand-built pickles of protocol 3, as ZODB
//! writes them.

use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Output;

use serde_json::Value;
use zoe_core::{Oid, Store, Tid, TxnInfo};

mod common;

use common::{assert_exit, fresh_dir, s, zoe};

/// The map of the tests: one old class and its new name.
const MAP: &str = "app.old.Item app.new.Item\n";

/// The user of the transactions of a rename.
const USER: &[u8] = b"zoe:rename-class";

/// A record: the class pickle of `module.name` with the memo put 0, then
/// a state pickle with `state` between PROTO 3 and STOP.
fn record(module: &str, name: &str, state: &[u8]) -> Vec<u8> {
    [
        b"\x80\x03c",
        module.as_bytes(),
        b"\n",
        name.as_bytes(),
        b"\nq\x00.\x80\x03",
        state,
        b".",
    ]
    .concat()
}

/// A record of the old class.
fn item(state: &[u8]) -> Vec<u8> {
    record("app.old", "Item", state)
}

/// A record of the class that the map does not name.
fn thing(state: &[u8]) -> Vec<u8> {
    record("app.other", "Thing", state)
}

/// The state `{"v": value}`.
fn dict(value: &[u8]) -> Vec<u8> {
    [&b"}X\x01\x00\x00\x00v"[..], value, b"s"].concat()
}

/// A str of protocol 3.
fn text(value: &str) -> Vec<u8> {
    let len = u32::try_from(value.len()).unwrap().to_le_bytes();
    [&b"X"[..], &len, value.as_bytes()].concat()
}

/// The oid of a persistent reference: SHORT_BINBYTES of 8 bytes.
fn oid(oid: u64) -> Vec<u8> {
    [&b"C\x08"[..], &oid.to_be_bytes()].concat()
}

/// A persistent reference `(oid, class)` whose class hint is the class of
/// the record: a memo get of the put 0, as ZODB writes it.
fn hinted(to: u64) -> Vec<u8> {
    [&oid(to)[..], b"h\x00\x86Q"].concat()
}

/// A persistent reference `(oid, class)` whose class hint is the global
/// `module.name`.
fn hinted_by(to: u64, module: &str, name: &str) -> Vec<u8> {
    let global = format!("c{module}\n{name}\n");
    [&oid(to)[..], global.as_bytes(), b"\x86Q"].concat()
}

/// A persistent reference by its oid alone, without a class hint.
fn bare(to: u64) -> Vec<u8> {
    [&oid(to)[..], b"Q"].concat()
}

/// Open the store in `dir`, or make a new one there.
fn open(dir: &Path) -> Store {
    common::open_store(dir)
}

/// Commit `records` in one transaction of `store` and return its tid.
fn commit(store: &Store, records: &[(u64, Vec<u8>)]) -> Tid {
    let mut txn = store.tpc_begin(b"test", b"", b"").unwrap();
    for (oid, data) in records {
        let serial = store.load(Oid(*oid)).map_or(Tid(0), |(_, tid)| tid);
        txn.store(Oid(*oid), serial, data).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// The records of the store of two classes, by oid, as the first
/// transaction writes them.
fn first_records() -> Vec<(u64, Vec<u8>)> {
    vec![
        // Two records of the old class. The second refers to the first
        // with a class hint.
        (1, item(&dict(&text("x")))),
        (2, item(&dict(&hinted(1)))),
        // A record of the other class with a class hint of the old class.
        (3, thing(&dict(&hinted_by(1, "app.old", "Item")))),
        // Records of the other class that do not name the old class: a
        // class hint of their own class, a text, a reference without a
        // class hint.
        (4, thing(&dict(&hinted(5)))),
        (5, thing(&dict(&text("app.old.Item")))),
        (6, thing(&dict(&bare(1)))),
    ]
}

/// The second revision of the record 1.
fn second_item() -> Vec<u8> {
    item(&dict(&text("y")))
}

/// Make the store of two classes in `dir`. Return the tids of its two
/// transactions.
fn two_classes(dir: &Path) -> (Tid, Tid) {
    let store = open(dir);
    let first = commit(&store, &first_records());
    let second = commit(&store, &[(1, second_item())]);
    (first, second)
}

/// Write the map `text` into `dir` and return its path.
fn map_file(dir: &Path, text: &str) -> PathBuf {
    let path = dir.join("classes.map");
    std::fs::write(&path, text).unwrap();
    path
}

/// The bytes of every file under `dir`, by path.
fn files(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(path) = stack.pop() {
        for entry in std::fs::read_dir(&path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                files.push((path, bytes));
            }
        }
    }
    files.sort();
    files
}

/// Every transaction of the store after `after`, with its records.
fn after(store: &Store, after: Tid) -> Vec<TxnInfo> {
    store
        .iterator(Some(Tid(after.0 + 1)), None)
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Run `zoe rename-class` with `args` and the JSON format. Return the
/// output and its report.
fn rename(store: &Path, map: &Path, args: &[&str]) -> (Output, Value) {
    let mut all = vec![
        "rename-class",
        "--path",
        s(store),
        "--map",
        s(map),
        "--format",
        "json",
    ];
    all.extend_from_slice(args);
    let output = zoe(&all, &[]);
    let report = serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "the report is not JSON: {e}\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    });
    (output, report)
}

/// Return the report without its key `dry_run`.
fn without_dry_run(report: &Value) -> Value {
    let mut report = report.clone();
    report.as_object_mut().unwrap().remove("dry_run");
    report
}

#[test]
fn a_rename_rewrites_the_records_of_the_class_and_their_referrers_only() {
    let dir = fresh_dir("two-classes");
    let store_dir = dir.join("zoe");
    let (first, second) = two_classes(&store_dir);
    let map = map_file(&dir, MAP);

    // A dry run changes no byte, and gives the report of the run.
    let before = files(&store_dir);
    let (output, dry) = rename(&store_dir, &map, &["--dry-run"]);
    assert_exit(&output, 0, "a dry run");
    assert_eq!(files(&store_dir), before, "a dry run changed a byte");
    assert_eq!(dry["dry_run"], true, "{dry}");

    let (output, report) = rename(&store_dir, &map, &[]);
    assert_exit(&output, 0, "a rename");
    assert_eq!(report["dry_run"], false, "{report}");
    assert_eq!(without_dry_run(&report), without_dry_run(&dry));
    assert_eq!(report["records"], 6, "{report}");
    assert_eq!(report["rewritten"], 3, "{report}");
    assert_eq!(report["transactions"], 1, "{report}");
    let class = &report["classes"][0];
    assert_eq!(
        (&class["old"], &class["new"]),
        (&Value::from("app.old.Item"), &Value::from("app.new.Item"))
    );
    assert_eq!(class["records"], 2, "{report}");
    assert_eq!(class["states"], 0, "{report}");
    assert_eq!(class["references"], 2, "{report}");
    assert_eq!(class["unchanged"], 0, "{report}");
    assert_eq!(report["unchanged"], Value::Array(vec![]), "{report}");
    assert_eq!(report["unreadable"], Value::Array(vec![]), "{report}");

    let store = open(&store_dir);
    // The run changed what its report says: one transaction of the rename
    // user, whose description names the map, with the records 1 to 3.
    let txns = after(&store, second);
    assert_eq!(txns.len(), 1);
    assert_eq!(txns[0].user, USER);
    let description = String::from_utf8(txns[0].description.clone()).unwrap();
    assert!(description.contains(s(&map)), "{description}");
    let oids: Vec<u64> = txns[0].records.iter().map(|r| r.oid.0).collect();
    assert_eq!(oids, [1, 2, 3]);

    // Each current record names the new class in place of the old one,
    // and every other byte stays.
    let mut current = first_records();
    current[0].1 = second_item();
    for (oid, data) in &current {
        let (now, _) = store.load(Oid(*oid)).unwrap();
        let expected = if *oid <= 3 {
            record_renamed(data)
        } else {
            data.clone()
        };
        assert_eq!(now, expected, "oid {oid}");
    }

    // The old revisions keep the old names.
    for (oid, data) in first_records() {
        assert_eq!(store.load_serial(Oid(oid), first).unwrap(), data, "{oid}");
    }
    assert_eq!(store.load_serial(Oid(1), second).unwrap(), second_item());
    let last = store.last_transaction();
    drop(store);

    // A second run changes nothing and exits with 0.
    let (output, again) = rename(&store_dir, &map, &[]);
    assert_exit(&output, 0, "a second rename");
    assert_eq!(again["records"], 6, "{again}");
    assert_eq!(again["rewritten"], 0, "{again}");
    assert_eq!(again["transactions"], 0, "{again}");
    assert_eq!(open(&store_dir).last_transaction(), last);

    // `zoe verify` finds nothing after the run.
    let output = zoe(&["verify", "--path", s(&store_dir)], &[]);
    assert_exit(&output, 0, "verify after the rename");
}

/// Return `data` with each GLOBAL of the old class replaced by the new
/// class. The test records hold the old class only in GLOBAL opcodes.
fn record_renamed(data: &[u8]) -> Vec<u8> {
    let (old, new) = (b"capp.old\nItem\n", b"capp.new\nItem\n");
    let mut out = Vec::with_capacity(data.len());
    let mut at = 0;
    while at < data.len() {
        if data[at..].starts_with(old) {
            out.extend_from_slice(new);
            at += old.len();
        } else {
            out.push(data[at]);
            at += 1;
        }
    }
    out
}

#[test]
fn a_store_that_a_process_holds_is_refused() {
    let dir = fresh_dir("held");
    let store_dir = dir.join("zoe");
    two_classes(&store_dir);
    let map = map_file(&dir, MAP);

    let running = open(&store_dir);
    let last = running.last_transaction();
    for args in [&[][..], &["--dry-run"][..]] {
        let mut all = vec!["rename-class", "--path", s(&store_dir), "--map", s(&map)];
        all.extend_from_slice(args);
        let output = zoe(&all, &[]);
        assert_exit(&output, 1, "a rename of a store that a process holds");
        assert!(output.stdout.is_empty(), "a refused rename wrote a report");
        assert!(!output.stderr.is_empty(), "the refusal has no message");
    }
    assert_eq!(running.last_transaction(), last);
    assert_eq!(running.load(Oid(1)).unwrap().0, second_item());
}

#[test]
fn a_name_inside_an_opaque_node_is_reported_and_exits_with_1() {
    let dir = fresh_dir("opaque");
    let store_dir = dir.join("zoe");
    // The state of the record 1 makes an instance of the old class with
    // NEWOBJ: a construct that the tree keeps as an opaque node.
    let opaque = thing(&dict(b"capp.old\nItem\nq\x01)\x81q\x02}q\x03b"));
    let plain = item(&dict(&text("x")));
    let tid = {
        let store = open(&store_dir);
        commit(&store, &[(1, opaque.clone()), (2, plain.clone())])
    };
    let map = map_file(&dir, MAP);

    let (output, dry) = rename(&store_dir, &map, &["--dry-run"]);
    assert_exit(&output, 1, "a dry run with a name inside an opaque node");
    let (output, report) = rename(&store_dir, &map, &[]);
    assert_exit(&output, 1, "a rename with a name inside an opaque node");
    assert_eq!(without_dry_run(&report), without_dry_run(&dry));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("1 record"), "{stderr}");

    // The report names the record, its tid and the class, and no byte of
    // a pickle.
    let unchanged = report["unchanged"].as_array().unwrap();
    assert_eq!(unchanged.len(), 1, "{report}");
    assert_eq!(unchanged[0]["oid"], 1, "{report}");
    assert_eq!(unchanged[0]["tid"], tid.0, "{report}");
    assert_eq!(unchanged[0]["classes"][0], "app.old.Item", "{report}");
    assert_eq!(report["classes"][0]["unchanged"], 1, "{report}");
    assert_eq!(report["rewritten"], 1, "{report}");

    // The record stays as it is. The other record of the old class gets
    // the new class.
    let store = open(&store_dir);
    assert_eq!(store.load(Oid(1)).unwrap(), (opaque, tid));
    assert_eq!(store.load(Oid(2)).unwrap().0, record_renamed(&plain));
}

#[test]
fn a_renamed_blob_record_keeps_its_blob_file() {
    let dir = fresh_dir("blob");
    let store_dir = dir.join("zoe");
    // A subclass of `ZODB.blob.Blob` in the old module.
    let data = record("app.old", "File", b"N");
    let content = vec![7u8; 100_000];
    let tid = {
        let store = open(&store_dir);
        let mut txn = store.tpc_begin(b"test", b"blob", b"").unwrap();
        let mut file = store.new_blob_file().unwrap();
        file.write_all(&content).unwrap();
        txn.store_blob(Oid(1), Tid(0), &data, file).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap()
    };
    let map = map_file(&dir, "app.old.File app.new.File\n");

    let (output, report) = rename(&store_dir, &map, &[]);
    assert_exit(&output, 0, "a rename of a blob record");
    assert_eq!(report["rewritten"], 1, "{report}");

    let store = open(&store_dir);
    let (now, renamed) = store.load(Oid(1)).unwrap();
    assert_eq!(now, record("app.new", "File", b"N"));
    assert_eq!(store.load_serial(Oid(1), tid).unwrap(), data);
    for at in [tid, renamed] {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut store.open_blob(Oid(1), at).unwrap(), &mut bytes).unwrap();
        assert_eq!(bytes, content, "the blob of tid {}", at.hex());
    }
    // As an undo does, the new revision links the blob file of the old
    // one.
    let ino = |at: Tid| {
        let path = store.blob_path(Oid(1), at).unwrap();
        std::fs::metadata(path).unwrap().ino()
    };
    assert_eq!(ino(renamed), ino(tid));
    drop(store);

    let output = zoe(&["verify", "--path", s(&store_dir)], &[]);
    assert_exit(&output, 0, "verify after the rename of a blob record");
}

#[test]
fn a_rename_on_a_fork_makes_no_link_to_a_blob_file_of_the_base() {
    let dir = fresh_dir("blob-fork");
    let (base_dir, fork_dir) = (dir.join("base"), dir.join("fork"));
    let content = vec![7u8; 100_000];
    let tid = {
        let store = open(&base_dir);
        let mut txn = store.tpc_begin(b"test", b"blob", b"").unwrap();
        let mut file = store.new_blob_file().unwrap();
        file.write_all(&content).unwrap();
        let data = record("app.old", "File", b"N");
        txn.store_blob(Oid(1), Tid(0), &data, file).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap()
    };
    {
        let _spawn = common::spawn_lock();
        Store::create_fork(&base_dir, &fork_dir, None, None).unwrap();
    }
    let map = map_file(&dir, "app.old.File app.new.File\n");

    let (output, report) = rename(&fork_dir, &map, &[]);
    assert_exit(&output, 0, "a rename of a blob record of the base");
    assert_eq!(report["rewritten"], 1, "{report}");

    let store = open(&fork_dir);
    let (now, renamed) = store.load(Oid(1)).unwrap();
    assert_eq!(now, record("app.new", "File", b"N"));
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(&mut store.open_blob(Oid(1), renamed).unwrap(), &mut bytes).unwrap();
    assert_eq!(bytes, content);
    let file = |at: Tid| {
        let path = store.blob_path(Oid(1), at).unwrap();
        std::fs::metadata(path).unwrap()
    };
    assert_ne!(file(renamed).ino(), file(tid).ino());
    assert_eq!(file(tid).nlink(), 1, "the blob file of the base has a link");
}

#[test]
fn a_map_that_does_not_read_fails_before_the_store_opens() {
    let dir = fresh_dir("bad-map");
    let store_dir = dir.join("zoe");
    two_classes(&store_dir);
    let before = files(&store_dir);

    for (text, message) in [
        ("app.old.Item\n", "line 1"),
        ("app.old.Item Item\n", "line 1"),
        ("\n", "no class"),
    ] {
        let map = map_file(&dir, text);
        let output = zoe(
            &["rename-class", "--path", s(&store_dir), "--map", s(&map)],
            &[],
        );
        assert_exit(&output, 1, text);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(message), "{text:?}: {stderr}");
    }
    let missing = dir.join("missing.map");
    let output = zoe(
        &[
            "rename-class",
            "--path",
            s(&store_dir),
            "--map",
            s(&missing),
        ],
        &[],
    );
    assert_exit(&output, 1, "a missing map");
    assert_eq!(files(&store_dir), before, "a refused map changed a byte");

    // A directory without a store fails, and the command creates nothing.
    let map = map_file(&dir, MAP);
    let nowhere = dir.join("nowhere");
    for args in [&[][..], &["--dry-run"][..]] {
        let mut all = vec!["rename-class", "--path", s(&nowhere), "--map", s(&map)];
        all.extend_from_slice(args);
        assert_exit(&zoe(&all, &[]), 1, "a rename without a store");
        assert!(!nowhere.exists(), "the rename created a store");
    }

    // The map is required.
    let output = zoe(&["rename-class", "--path", s(&store_dir)], &[]);
    assert_exit(&output, 2, "a rename without a map");
}

#[test]
fn a_rename_that_stops_and_runs_again_gives_the_classes_of_one_whole_run() {
    let dir = fresh_dir("stopped");
    let store_dir = dir.join("zoe");
    let class = |name: &str| record("app", name, b"}");
    // The records of `app.B` fill the first transaction. The blob record
    // after them stops the rename while its blob file is not there.
    let batch = zoe_convert::RENAME_BATCH as u64;
    let blob_oid = batch + 2;
    let mut names = vec![(1, "A")];
    names.extend((2..=batch + 1).map(|oid| (oid, "B")));
    names.extend([(blob_oid + 1, "B"), (blob_oid + 2, "A")]);
    let blob = {
        let store = open(&store_dir);
        let records: Vec<(u64, Vec<u8>)> = names
            .iter()
            .map(|(oid, name)| (*oid, class(name)))
            .collect();
        commit(&store, &records);
        let mut txn = store.tpc_begin(b"test", b"blob", b"").unwrap();
        let mut file = store.new_blob_file().unwrap();
        file.write_all(b"blob bytes").unwrap();
        txn.store_blob(Oid(blob_oid), Tid(0), &class("B"), file)
            .unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        store.blob_path(Oid(blob_oid), tid).unwrap()
    };
    names.push((blob_oid, "B"));

    // One map with both lines is refused, in both orders, and so is a swap.
    // The refusal names the line, and changes no byte of the store.
    let before = files(&store_dir);
    for (text, line) in [
        ("app.A app.B\napp.B app.C\n", "line 1: "),
        ("app.B app.C\napp.A app.B\n", "line 2: "),
        ("app.A app.B\napp.B app.A\n", "line 1: "),
    ] {
        let map = map_file(&dir, text);
        let output = zoe(
            &["rename-class", "--path", s(&store_dir), "--map", s(&map)],
            &[],
        );
        assert_exit(&output, 1, text);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(line), "{text:?}: {stderr}");
        assert!(stderr.contains("app.B"), "{text:?}: {stderr}");
    }
    assert_eq!(files(&store_dir), before, "a refused map changed a byte");

    // The line that the error names first, `app.B`, stops after its first
    // transaction.
    let map = map_file(&dir, "app.B app.C\n");
    let last = open(&store_dir).last_transaction();
    let away = dir.join("blob");
    std::fs::rename(&blob, &away).unwrap();
    let output = zoe(
        &["rename-class", "--path", s(&store_dir), "--map", s(&map)],
        &[],
    );
    assert_exit(&output, 1, "a rename without a blob file");
    std::fs::rename(&away, &blob).unwrap();
    {
        let txns = after(&open(&store_dir), last);
        let sizes: Vec<usize> = txns.iter().map(|txn| txn.records.len()).collect();
        assert_eq!(sizes, [zoe_convert::RENAME_BATCH]);
    }

    // The second run renames only what the first one left. Then the other
    // line runs, twice.
    for (text, rewritten) in [
        ("app.B app.C\n", 2),
        ("app.B app.C\n", 0),
        ("app.A app.B\n", 2),
        ("app.A app.B\n", 0),
    ] {
        let (output, report) = rename(&store_dir, &map_file(&dir, text), &[]);
        assert_exit(&output, 0, text);
        assert_eq!(report["rewritten"], rewritten, "{text:?}: {report}");
    }

    // Each record of `app.A` is an `app.B`, and each record of `app.B` an
    // `app.C`, as the two lines say.
    let store = open(&store_dir);
    for (oid, name) in names {
        let new = if name == "A" { "B" } else { "C" };
        assert_eq!(store.load(Oid(oid)).unwrap().0, class(new), "oid {oid}");
    }
}

#[test]
fn the_options_have_twins() {
    let dir = fresh_dir("twins");
    let store_dir = dir.join("zoe");
    two_classes(&store_dir);
    let map = map_file(&dir, MAP);
    let before = files(&store_dir);

    let env = [
        ("ZOE_PATH", s(&store_dir)),
        ("ZOE_MAP", s(&map)),
        ("ZOE_DRY_RUN", "true"),
        ("ZOE_FORMAT", "json"),
    ];
    let output = zoe(&["rename-class"], &env);
    assert_exit(&output, 0, "a dry run from the twins");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["dry_run"], true, "{report}");
    assert_eq!(report["rewritten"], 3, "{report}");
    assert_eq!(files(&store_dir), before, "a dry run changed a byte");

    // An option on the command line wins over its twin.
    let output = zoe(&["rename-class", "--dry-run=false"], &env);
    assert_exit(&output, 0, "a rename over the twin of the dry run");
    let store = open(&store_dir);
    for (oid, data) in first_records().into_iter().take(3) {
        let data = if oid == 1 { second_item() } else { data };
        assert_eq!(store.load(Oid(oid)).unwrap().0, record_renamed(&data));
    }
}
