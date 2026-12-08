//! Acceptance test of the tools of `zoe` on a fork (ADR 0063, section 10).
//!
//! A base holds records and a blob. A fork of it commits new revisions of
//! an object of the base, and a new object with a blob. Then:
//!
//! - `zoe scrub` walks the overlay: on a sound fork it exits with 0, and a
//!   damaged record of the overlay is its one fault.
//! - `zoe backup` refuses a fork with exit code 1 and writes no dump, so
//!   no dump of a fork exists for `zoe restore`.
//! - `zoe convert --to-data-fs` writes the whole view of the fork, the
//!   base at the fork tid and the overlay, into one `Data.fs`: a store
//!   that `zoe convert --from-data-fs` makes from it loads each object as
//!   the fork does.
//! - `zoe pack --dry-run` reports for the overlay and changes nothing, and
//!   `zoe pack` then removes what the dry run reported.
//! - `zoe migrate` finds the overlay in the format of this build and
//!   changes nothing; on a fork whose base has another format, it exits
//!   with 1 and names the base.
//! - No command changes a byte of the base.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::Value as Json;
use zoe_core::testing::{self, Key};
use zoe_core::{Oid, Store, Tid, ZoeError};

mod common;

use common::{assert_exit, fresh_dir, open_store, record, s, zoe};

const BLOB_PICKLE: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// The root: a pickle that refers to each oid of `refs`.
fn root(refs: &[Oid]) -> Vec<u8> {
    let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.".to_vec();
    pickle.extend_from_slice(b"\x80\x03}q\x00(");
    for (n, oid) in refs.iter().enumerate() {
        pickle.push(b'X');
        pickle.extend_from_slice(&1u32.to_le_bytes());
        pickle.push(b'a' + n as u8);
        pickle.extend_from_slice(b"C\x08");
        pickle.extend_from_slice(&oid.0.to_be_bytes());
        pickle.push(b'Q');
    }
    pickle.extend_from_slice(b"u.");
    pickle
}

/// Commit `records` into `store` with the serials that the store holds,
/// and the blob `blob` of the oid that has one. Return the tid.
fn commit(store: &Store, records: &[(Oid, Vec<u8>)], blob: Option<(Oid, &[u8])>) -> Tid {
    let serial = |oid| store.load(oid).map_or(Tid::ZERO, |(_, serial)| serial);
    let mut txn = store.tpc_begin(b"user", b"a commit", b"").unwrap();
    for (oid, data) in records {
        txn.store(*oid, serial(*oid), data).unwrap();
    }
    if let Some((oid, bytes)) = blob {
        let mut file = store.new_blob_file().unwrap();
        file.write_all(bytes).unwrap();
        txn.store_blob(oid, serial(oid), BLOB_PICKLE, file).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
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

/// Return the text of stdout and of stderr of `output`.
fn texts(output: &std::process::Output) -> (String, String) {
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// The current record of each oid of `oids` in the store in `dir`, and
/// the bytes of its blob, if any.
type View = Vec<(Oid, Vec<u8>, Option<Vec<u8>>)>;

fn view(dir: &Path, oids: &[Oid]) -> View {
    let store = open_store(dir);
    let view = oids
        .iter()
        .map(|&oid| {
            let (data, serial) = store.load(oid).unwrap();
            // A record without a blob record has no blob.
            let blob = match store.blob_path(oid, serial) {
                Ok(path) => Some(std::fs::read(path).unwrap()),
                Err(ZoeError::NotFound { .. }) => None,
                Err(e) => panic!("{e}"),
            };
            (oid, data, blob)
        })
        .collect();
    drop(store);
    view
}

/// The places of the base and the fork.
struct Corpus {
    base: PathBuf,
    fork: PathBuf,
    fork_tid: Tid,
    /// Every oid of the view of the fork.
    oids: Vec<Oid>,
    /// The last commit of the fork, which writes `Oid(1)`.
    last: Tid,
}

/// A base with a root, two objects and a blob, and a fork of it that
/// commits two revisions of `Oid(1)` and a new object with a blob.
fn corpus(dir: &Path) -> Corpus {
    let (base, fork) = (dir.join("base"), dir.join("fork"));
    let store = open_store(&base);
    commit(
        &store,
        &[
            (Oid(0), root(&[Oid(1), Oid(2), Oid(3)])),
            (Oid(1), record(b"one in the base")),
            (Oid(2), record(b"two in the base")),
        ],
        Some((Oid(3), b"a blob of the base")),
    );
    commit(&store, &[(Oid(1), record(b"one again in the base"))], None);
    drop(store);
    let output = zoe(&["fork", s(&base), s(&fork)], &[]);
    assert_exit(&output, 0, "zoe fork");
    let fork_tid = Tid::parse(texts(&output).0.trim()).unwrap();

    let store = open_store(&fork);
    commit(&store, &[(Oid(1), record(b"one in the fork"))], None);
    commit(
        &store,
        &[(Oid(0), root(&[Oid(1), Oid(2), Oid(3), Oid(4)]))],
        Some((Oid(4), b"a blob of the fork")),
    );
    let last = commit(&store, &[(Oid(1), record(b"one again in the fork"))], None);
    drop(store);
    Corpus {
        base,
        fork,
        fork_tid,
        oids: (0..5).map(Oid).collect(),
        last,
    }
}

#[test]
fn scrub_walks_the_overlay_and_backup_refuses_a_fork() {
    let dir = fresh_dir("fork-scrub");
    let corpus = corpus(&dir);
    let before = files(&corpus.base);

    let output = zoe(
        &["scrub", "--path", s(&corpus.fork), "--format", "json"],
        &[],
    );
    assert_exit(&output, 0, "zoe scrub of a sound fork");
    let json: Json = serde_json::from_str(&texts(&output).0).unwrap();
    assert_eq!(json["faults"].as_array().unwrap().len(), 0, "{json}");
    // The overlay holds one blob file; the base holds the other one.
    assert_eq!(json["blob_files"], 1, "{json}");

    // A damaged record of the overlay is the one fault.
    let store = open_store(&corpus.fork);
    let key = Key::Record(Oid(1), corpus.last);
    let mut bytes = testing::read_frame(&store, key).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    testing::write_frame(&store, key, &bytes).unwrap();
    drop(store);
    let output = zoe(
        &["scrub", "--path", s(&corpus.fork), "--format", "json"],
        &[],
    );
    assert_exit(&output, 1, "zoe scrub of a damaged fork");
    let json: Json = serde_json::from_str(&texts(&output).0).unwrap();
    let expected = serde_json::json!([
        {"space": "records", "oid": 1, "tid": corpus.last.0},
    ]);
    let mut faults = json["faults"].clone();
    for fault in faults.as_array_mut().unwrap() {
        fault.as_object_mut().unwrap().remove("problem");
    }
    assert_eq!(faults, expected, "{json}");

    // `zoe backup` refuses the fork and writes no dump.
    let dumps = dir.join("dumps");
    let output = zoe(
        &["backup", "--path", s(&corpus.fork), "--to", s(&dumps)],
        &[],
    );
    assert_exit(&output, 1, "zoe backup of a fork");
    assert!(texts(&output).1.contains("fork"), "{}", texts(&output).1);
    assert!(
        !dumps.exists() || std::fs::read_dir(&dumps).unwrap().next().is_none(),
        "a refused backup wrote into the backup directory"
    );
    assert!(files(&corpus.base) == before, "a tool changed the base");
}

#[test]
fn convert_writes_the_whole_view_of_a_fork_into_one_data_fs() {
    let dir = fresh_dir("fork-convert");
    let corpus = corpus(&dir);
    let before = files(&corpus.base);
    let expected = view(&corpus.fork, &corpus.oids);
    assert_eq!(expected[1].1, record(b"one again in the fork"));
    assert_eq!(expected[2].1, record(b"two in the base"));

    let data_fs = dir.join("Data.fs");
    let blobs = dir.join("blobs");
    let output = zoe(
        &[
            "convert",
            "--to-data-fs",
            s(&data_fs),
            "--data-fs-blob-dir",
            s(&blobs),
            "--path",
            s(&corpus.fork),
        ],
        &[],
    );
    assert_exit(&output, 0, "zoe convert --to-data-fs of a fork");
    let copy = dir.join("copy");
    let output = zoe(
        &[
            "convert",
            "--from-data-fs",
            s(&data_fs),
            "--data-fs-blob-dir",
            s(&blobs),
            "--path",
            s(&copy),
        ],
        &[],
    );
    assert_exit(&output, 0, "zoe convert --from-data-fs of the Data.fs");
    assert_eq!(view(&copy, &corpus.oids), expected);
    // The copy holds the history of the base up to the fork tid, then the
    // history of the fork.
    let store = open_store(&copy);
    let tids: Vec<Tid> = store
        .history(Oid(1), 10)
        .unwrap()
        .iter()
        .map(|entry| entry.tid)
        .collect();
    drop(store);
    assert_eq!(tids.len(), 4, "{tids:?}");
    assert_eq!(tids[0], corpus.last);
    assert!(tids[1] > corpus.fork_tid && tids[2] <= corpus.fork_tid);
    assert!(files(&corpus.base) == before, "a tool changed the base");
}

#[test]
fn pack_reports_and_packs_the_overlay_and_migrate_leaves_a_fork_as_it_is() {
    let dir = fresh_dir("fork-pack");
    let corpus = corpus(&dir);
    let before = files(&corpus.base);
    let fork = s(&corpus.fork);

    // The dry run reports the older revision of `Oid(1)` in the fork, and
    // changes nothing.
    let fork_before = files(&corpus.fork);
    let output = zoe(&["pack", "--path", fork, "--days", "0", "--dry-run"], &[]);
    assert_exit(&output, 0, "zoe pack --dry-run of a fork");
    let dry = texts(&output).0;
    assert!(dry.contains("records"), "{dry}");
    assert!(
        files(&corpus.fork) == fork_before,
        "a dry run changed the fork"
    );

    let output = zoe(&["pack", "--path", fork, "--days", "0"], &[]);
    assert_exit(&output, 0, "zoe pack of a fork");
    let store = open_store(&corpus.fork);
    let history = store.history(Oid(1), 10).unwrap();
    // The newest revision of the fork stays, then the revisions of the
    // base; the older revision of the fork goes.
    assert_eq!(history.len(), 3, "{history:?}");
    assert_eq!(history[0].tid, corpus.last);
    assert!(history[1].tid <= corpus.fork_tid);
    drop(store);
    assert!(files(&corpus.base) == before, "a pack changed the base");

    // `zoe migrate` finds the overlay in the format of this build.
    let fork_before = files(&corpus.fork);
    let output = zoe(&["migrate", fork], &[]);
    assert_exit(&output, 0, "zoe migrate of a fork");
    assert!(texts(&output).0.contains("nothing changed"));
    assert!(
        files(&corpus.fork) == fork_before,
        "migrate changed the fork"
    );

    // A base of another format: `zoe migrate` of the fork refuses it and
    // names the base, which its owner migrates first.
    let store = open_store(&corpus.base);
    testing::write_meta(&store, "format", b"ZOE format 4").unwrap();
    drop(store);
    let before = files(&corpus.base);
    let output = zoe(&["migrate", fork], &[]);
    assert_exit(
        &output,
        1,
        "zoe migrate of a fork whose base has another format",
    );
    let stderr = texts(&output).1;
    assert!(stderr.contains(s(&corpus.base)), "{stderr}");
    assert!(files(&corpus.base) == before, "migrate changed the base");
}
