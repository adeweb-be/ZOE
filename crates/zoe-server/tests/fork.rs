//! Acceptance test of `zoe fork` (ADR 0063).
//!
//! - `zoe fork BASE FORK` makes a fork at the last tid of the base and
//!   prints the fork tid. With `--at TID`, the fork tid is the newest tid
//!   of the base at or before TID. A store opens the fork, reads the base
//!   as of the fork tid, and writes into the fork only. The twins
//!   `ZOE_BASE`, `ZOE_PATH`, `ZOE_AT` and `ZOE_BASE_BLOB_DIR` give the
//!   arguments.
//! - The refusals exit with 1, write nothing in the folder of the fork and
//!   change no byte of the base: a folder of the fork that holds a file, a
//!   missing base, a base that a writer holds, a tid before the first
//!   transaction of the base, and a base packed after the fork tid. A tid
//!   that is not in ZODB form and a missing argument exit with 2.
//! - `zoe fork` and `zoe replay` refuse a folder of the fork in a directory
//!   of the base with 1. The message names both paths, and no file or
//!   folder is created.
//! - The time of `zoe fork` on a base of 100,000 records is under a bound
//!   that does not grow with the base.
//! - `zoe serve --path FORK` serves a ZEO client: it loads an object of the
//!   base, and a commit lands in the fork with a tid after the fork tid.
//! - `zoe verify` on a fork reads the overlay and the base, exits with 0
//!   and names the base, the fork tid and the branch id. On a fork whose
//!   base is gone, it exits with 1.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::Value as Json;
use zoe_core::{Oid, Store, Tid};

mod common;

use common::{Server, assert_exit, commit, fresh_dir, load, open_store, record, s, zoe};

/// The longest time of `zoe fork`, whatever the size of the base.
const FORK_BOUND: Duration = Duration::from_secs(5);

/// Commit one transaction that stores each `(oid, serial, value)` of
/// `stores` into `store`, and return its tid.
fn commit_values(store: &Store, stores: &[(Oid, Tid, Vec<u8>)]) -> Tid {
    let mut txn = store.tpc_begin(b"user", b"a commit", b"").unwrap();
    for (oid, serial, value) in stores {
        txn.store(*oid, *serial, &record(value)).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Make a base in `dir` with three revisions of the root and of one other
/// object, and return the tids of the commits and the other oid.
fn write_base(dir: &Path) -> (Vec<Tid>, Oid) {
    let store = open_store(dir);
    let oid = Oid(1);
    let mut tids = Vec::new();
    let mut serial = Tid::ZERO;
    for n in 0..3u8 {
        let tid = commit_values(
            &store,
            &[
                (Oid(0), serial, vec![b'r', n]),
                (oid, serial, vec![b'o', n]),
            ],
        );
        tids.push(tid);
        serial = tid;
    }
    drop(store);
    (tids, oid)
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

/// Return the text of the standard output of a command.
fn stdout(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Return the value of `oid` in the store of `dir` and its serial.
fn value(dir: &Path, oid: Oid) -> (Vec<u8>, Tid) {
    let store = open_store(dir);
    let (data, serial) = store.load(oid).unwrap();
    drop(store);
    (data, serial)
}

#[test]
fn fork_makes_a_fork_that_reads_the_base_as_of_its_tid() {
    let root = fresh_dir("make");
    let base = root.join("base");
    let (tids, oid) = write_base(&base);
    let before = files(&base);

    // At the last tid of the base.
    let last = root.join("last");
    let output = zoe(&["fork", s(&base), s(&last)], &[]);
    assert_exit(&output, 0, "zoe fork");
    assert_eq!(stdout(&output), format!("{}\n", tids[2].hex()));
    assert_eq!(value(&last, oid), (record(&[b'o', 2]), tids[2]));

    // At a tid between two commits, from the twins.
    let old = root.join("old");
    let at = Tid(tids[1].0 - 1).hex();
    let env = [
        ("ZOE_BASE", s(&base)),
        ("ZOE_PATH", s(&old)),
        ("ZOE_AT", at.as_str()),
    ];
    let output = zoe(&["fork"], &env);
    assert_exit(&output, 0, "zoe fork from the twins");
    assert_eq!(stdout(&output), format!("{}\n", tids[0].hex()));
    assert_eq!(value(&old, oid), (record(&[b'o', 0]), tids[0]));

    // A commit of the fork lands in the fork, after the fork tid.
    let store = open_store(&old);
    let tid = commit_values(&store, &[(oid, tids[0], b"fork".to_vec())]);
    assert!(tid > tids[0]);
    assert_eq!(store.load(oid).unwrap(), (record(b"fork"), tid));
    drop(store);

    // `--base-blob-dir` names the blob directory of the base.
    let blobs = root.join("blob-dir");
    let output = zoe(
        &[
            "fork",
            s(&base),
            s(&blobs),
            "--base-blob-dir",
            s(&base.join("blobs")),
        ],
        &[],
    );
    assert_exit(&output, 0, "zoe fork --base-blob-dir");
    let store = open_store(&blobs);
    let info = store.fork_info().unwrap().clone();
    drop(store);
    assert_eq!(info.base_blob_dir, Some(base.join("blobs")));

    assert!(files(&base) == before, "a fork changed a byte of the base");
    assert_eq!(value(&base, oid), (record(&[b'o', 2]), tids[2]));
}

#[test]
fn each_refusal_exits_with_1_and_changes_nothing() {
    let root = fresh_dir("refusals");
    let base = root.join("base");
    let (tids, _) = write_base(&base);
    let fork = root.join("fork");

    let before = files(&base);

    // A folder that holds a file.
    std::fs::create_dir_all(&fork).unwrap();
    std::fs::write(fork.join("note"), b"a file").unwrap();
    assert_exit(&zoe(&["fork", s(&base), s(&fork)], &[]), 1, "a full folder");
    assert_eq!(files(&fork).len(), 1, "the command wrote into the folder");
    std::fs::remove_dir_all(&fork).unwrap();

    // A missing base.
    let output = zoe(&["fork", s(&root.join("nothing")), s(&fork)], &[]);
    assert_exit(&output, 1, "a missing base");
    assert!(String::from_utf8_lossy(&output.stderr).contains("missing"));
    assert!(!fork.exists(), "a refused fork created its folder");

    // A tid before the first transaction of the base.
    let output = zoe(&["fork", s(&base), s(&fork), "--at", "0x01"], &[]);
    assert_exit(&output, 1, "a tid before the first transaction");
    assert!(!fork.exists());
    assert!(files(&base) == before, "a refused fork changed the base");

    // A usage error changes nothing.
    assert_exit(
        &zoe(&["fork", s(&base), s(&fork), "--at", "many"], &[]),
        2,
        "a tid that is not in ZODB form",
    );
    assert_exit(&zoe(&["fork", s(&base)], &[]), 2, "a missing FORK");
    assert!(!fork.exists());

    // A base packed after the fork tid.
    let store = open_store(&base);
    store.pack(tids[2]).unwrap();
    drop(store);
    let before = files(&base);
    let output = zoe(&["fork", s(&base), s(&fork), "--at", &tids[0].hex()], &[]);
    assert_exit(&output, 1, "a base packed after the fork tid");
    assert!(String::from_utf8_lossy(&output.stderr).contains("packed"));
    assert!(!fork.exists());
    assert!(files(&base) == before, "a refused fork changed the base");
}

#[test]
fn a_fork_in_a_directory_of_its_base_exits_with_1_and_names_both_paths() {
    let root = fresh_dir("in-base");
    let base = root.join("base");
    let (tids, _) = write_base(&base);
    let staging = base.join("staging");
    std::fs::create_dir_all(&staging).unwrap();
    let link = root.join("link");
    std::os::unix::fs::symlink(&base, &link).unwrap();
    let before = files(&base);

    let missing = [
        base.join("fork"),
        base.join("blobs/fork"),
        link.join("fork"),
    ];
    for fork in missing.iter().chain([&staging]) {
        let tid = tids[1].hex();
        let replay = ["replay", "--path", s(&base), "--fork", s(fork), &tid];
        for args in [&["fork", s(&base), s(fork)][..], &replay[..]] {
            let output = zoe(args, &[]);
            assert_exit(&output, 1, "a fork in its base");
            let message = String::from_utf8_lossy(&output.stderr);
            let named = format!("{} is in {},", fork.display(), base.display());
            assert!(message.contains(&named), "{message}");
        }
    }
    assert!(files(&base) == before, "a refused fork changed the base");
    for fork in &missing {
        assert!(!fork.exists(), "a refused fork created its folder");
    }
    assert!(!base.join("blobs").exists(), "a refused fork made a folder");
    assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 0);
}

#[test]
fn a_base_that_a_writer_holds_fails_with_1() {
    let root = fresh_dir("held");
    let base = root.join("base");
    write_base(&base);
    let fork = root.join("fork");
    // The writer opens before the spawn, under the mutex of the spawns,
    // so the child holds no descriptor of the test process.
    let held = open_store(&base);
    let output = zoe(&["fork", s(&base), s(&fork)], &[]);
    assert_exit(&output, 1, "a base that a writer holds");
    drop(held);
    assert!(!fork.exists(), "a refused fork created its folder");
}

#[test]
fn the_time_of_a_fork_does_not_grow_with_the_base() {
    let root = fresh_dir("time");
    let small = root.join("small");
    write_base(&small);
    let large = root.join("large");
    {
        let store = open_store(&large);
        let mut oid = 0u64;
        for _ in 0..10 {
            let stores: Vec<(Oid, Tid, Vec<u8>)> = (0..10_000)
                .map(|_| {
                    oid += 1;
                    (Oid(oid), Tid::ZERO, oid.to_le_bytes().to_vec())
                })
                .collect();
            commit_values(&store, &stores);
        }
        assert_eq!(store.object_count(), Some(100_000));
    }
    let time = |base: &Path, name: &str| {
        let start = Instant::now();
        let output = zoe(&["fork", s(base), s(&root.join(name))], &[]);
        let took = start.elapsed();
        assert_exit(&output, 0, name);
        took
    };
    let small_time = time(&small, "small-fork");
    let large_time = time(&large, "large-fork");
    eprintln!("zoe fork: {small_time:?} on 6 records, {large_time:?} on 100,000 records");
    assert!(
        large_time < FORK_BOUND,
        "zoe fork took {large_time:?} on 100,000 records"
    );
    let store = open_store(&root.join("large-fork"));
    assert_eq!(store.object_count(), Some(100_000));
    assert_eq!(
        store.load(Oid(77_777)).unwrap().0,
        record(&77_777u64.to_le_bytes())
    );
}

#[test]
fn serve_serves_a_fork_to_a_zeo_client() {
    let root = fresh_dir("serve");
    let base = root.join("base");
    let (tids, oid) = write_base(&base);
    let before = files(&base);
    let fork = root.join("fork");
    assert_exit(&zoe(&["fork", s(&base), s(&fork)], &[]), 0, "zoe fork");

    let server = Server::path(&fork);
    let mut conn = server.client("1");
    let (data, serial) = load(&mut conn, oid.0).unwrap();
    assert_eq!((data, serial), (record(&[b'o', 2]), tids[2].0));
    let tid = commit(&mut conn, 1, &[(oid.0, serial, record(b"served"))]).unwrap();
    assert!(tid > tids[2].0);
    assert_eq!(load(&mut conn, oid.0).unwrap(), (record(b"served"), tid));
    drop(conn);
    drop(server);

    assert!(
        files(&base) == before,
        "the server changed a byte of the base"
    );
    assert_eq!(value(&fork, oid), (record(b"served"), Tid(tid)));
}

#[test]
fn verify_checks_a_fork_through_its_base() {
    let root = fresh_dir("verify");
    let base = root.join("base");
    let (tids, oid) = write_base(&base);
    let fork = root.join("fork");
    assert_exit(&zoe(&["fork", s(&base), s(&fork)], &[]), 0, "zoe fork");
    {
        let store = open_store(&fork);
        commit_values(&store, &[(oid, tids[2], b"overlay".to_vec())]);
    }

    let output = zoe(&["verify", "--path", s(&fork)], &[]);
    assert_exit(&output, 0, "zoe verify on a fork");
    let report = stdout(&output);
    assert!(report.contains("fork of"), "{report}");
    assert!(report.contains(&tids[2].hex()), "{report}");

    let output = zoe(&["verify", "--path", s(&fork), "--format", "json"], &[]);
    assert_exit(&output, 0, "zoe verify --format json on a fork");
    let json: Json = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(json["fork"]["tid"], Json::from(tids[2].0));
    assert!(json["fork"]["branch"].as_u64().is_some_and(|b| b > 0));
    assert_eq!(json["fork"]["base"], Json::from(s(&base)));
    // The fork counts the objects of the base at the fork tid and of the
    // overlay, and the walk finds the same count.
    assert_eq!(json["object_count"], Json::from(2));
    assert_eq!(json["count"], Json::Null);

    // A store that is not a fork has no fork rows.
    let output = zoe(&["verify", "--path", s(&base), "--format", "json"], &[]);
    assert_exit(&output, 0, "zoe verify on the base");
    let json: Json = serde_json::from_slice(&output.stdout).unwrap();
    assert!(json["fork"].is_null());

    // A fork whose base is gone fails.
    let moved = root.join("moved");
    std::fs::rename(&base, &moved).unwrap();
    let output = zoe(&["verify", "--path", s(&fork)], &[]);
    assert_exit(&output, 1, "zoe verify on a fork without its base");
    assert!(String::from_utf8_lossy(&output.stderr).contains("missing"));
}
