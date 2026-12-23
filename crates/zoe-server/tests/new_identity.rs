//! Acceptance test of `zoe new-identity` (ADR 0075, section "What format 7
//! declares").
//!
//! - `zoe new-identity STORE` gives a store and its blob directory a new
//!   identity, prints it and exits with 0. The data stays. Each run gives
//!   another identity.
//! - A copy of the folder of a store has the identity of the original.
//!   After the command, neither of the two opens for writes with the blob
//!   directory of the other: the command that tries exits with 1, names
//!   `--blob-dir`, and changes nothing.
//! - `--blob-dir` and its twin give a blob directory in another place. A
//!   wrong one exits with 1, and the store keeps its identity.
//! - The command exits with 1 and changes nothing on a store that another
//!   process holds, on a standby and on a directory without a store. It
//!   needs the key of an encrypted store.
//! - `zoe fork`, `zoe restore`, `zoe convert --from-data-fs` and `zoe pack
//!   --revert` give a new identity.

mod common;

use std::io::Write;
use std::path::Path;

use common::commands::{Case, backup, data_fs_fixture};
use common::files::{copy_dir, files};
use common::keys::{key_text, open_encrypted, write_key};
use common::records::BLOB_RECORD;
use common::streams::{stderr, stdout};
use common::{assert_exit, fresh_dir, open_store, record, s, spawn_lock, zoe};
use zoe_core::crypt::WrappingKey;
use zoe_core::{Identity, Oid, Options, Standby, Store, Tid};

/// The oid of the blob of each store.
const BLOB: Oid = Oid(1);

/// Open the store in `dir` with the blob directory `blobs`.
fn open_with(dir: &Path, blobs: &Path) -> Store {
    let _spawn = spawn_lock();
    let options = Options {
        blob_dir: Some(blobs.to_path_buf()),
        ..Options::default()
    };
    Store::open_with(dir, options).unwrap()
}

/// Commit the root and a blob into `store`. Return the tid.
fn fill(store: &Store) -> Tid {
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of a blob").unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(0), Tid::ZERO, &record(b"root")).unwrap();
    txn.store_blob(BLOB, Tid::ZERO, BLOB_RECORD, file).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Return the identity of the store in `dir`.
fn identity(dir: &Path) -> Identity {
    let _spawn = spawn_lock();
    Store::open_read_only(dir).unwrap().identity()
}

/// Return the text of the file `.identity` of the blob directory `blobs`.
fn held(blobs: &Path) -> String {
    std::fs::read_to_string(blobs.join(".identity")).unwrap()
}

/// Run `zoe new-identity` with the arguments `args`. Check that it exits
/// with 1, that its message holds `named`, and that no file of `root`
/// changes. An open for writes can write the database file and the log
/// again, so the check leaves them out.
fn refused(args: &[&str], env: &[(&str, &str)], root: &Path, named: &str) {
    let others = || {
        let mut files = files(root);
        files.retain(|(path, _)| !path.ends_with("zoe.redb") && !path.iter().any(|p| p == "wal"));
        files
    };
    let before = others();
    let output = zoe(&[&["new-identity"][..], args].concat(), env);
    assert_exit(&output, 1, &args.join(" "));
    assert!(stderr(&output).contains(named), "{}", stderr(&output));
    assert_eq!(stdout(&output), "");
    assert!(others() == before, "{args:?} changed a file");
}

#[test]
fn a_copy_gets_its_own_identity_and_keeps_its_data() {
    let root = fresh_dir("copy");
    let (original, copy) = (root.join("original"), root.join("copy"));
    let store = open_store(&original);
    let tid = fill(&store);
    let first = store.identity();
    drop(store);
    copy_dir(&original, &copy);
    assert_eq!(identity(&copy), first);

    let mut seen = vec![first];
    for _ in 0..2 {
        let output = zoe(&["new-identity", s(&copy)], &[]);
        assert_exit(&output, 0, "zoe new-identity");
        let new = identity(&copy);
        assert!(!seen.contains(&new), "{new}");
        assert!(stdout(&output).contains(&new.to_string()));
        assert_eq!(held(&copy.join("blobs")), new.to_string());
        seen.push(new);
    }
    assert_eq!(identity(&original), first);
    assert_eq!(held(&original.join("blobs")), first.to_string());

    // Neither store takes the blob directory of the other.
    for (dir, blobs) in [(&copy, &original), (&original, &copy)] {
        let blobs = blobs.join("blobs");
        let before = files(&blobs);
        let args = ["pack", "--path", s(dir), "--days", "0"];
        let output = zoe(&[&args[..], &["--blob-dir", s(&blobs)]].concat(), &[]);
        assert_exit(&output, 1, "a pack with the blob directory of the other");
        let message = stderr(&output);
        assert!(message.contains("another store"), "{message}");
        assert!(message.contains("--blob-dir"), "{message}");
        assert!(files(&blobs) == before);
    }
    for dir in [&copy, &original] {
        let output = zoe(&["verify", "--path", s(dir)], &[]);
        assert_exit(&output, 0, "zoe verify");
        let store = open_store(dir);
        assert_eq!(store.load(Oid(0)).unwrap(), (record(b"root"), tid));
    }
}

#[test]
fn the_command_takes_a_blob_directory_in_another_place() {
    let root = fresh_dir("blob-dir");
    let (dir, blobs) = (root.join("store"), root.join("elsewhere"));
    let store = open_with(&dir, &blobs);
    fill(&store);
    let first = store.identity();
    drop(store);

    // Without the option, or with another directory, the store has blob
    // records and no blob directory.
    refused(&[s(&dir)], &[], &root, "--blob-dir");
    let empty = root.join("empty");
    std::fs::create_dir(&empty).unwrap();
    let wrong = [s(&dir), "--blob-dir", s(&empty)];
    refused(&wrong, &[], &root, "--blob-dir");
    assert_eq!(identity(&dir), first);

    let option = [s(&dir), "--blob-dir", s(&blobs)];
    let twins = [("ZOE_PATH", s(&dir)), ("ZOE_BLOB_DIR", s(&blobs))];
    let runs: [Case<'_>; 2] = [("the option", &option, &[]), ("the twins", &[], &twins)];
    let mut last = first;
    for (what, args, env) in runs {
        let output = zoe(&[&["new-identity"][..], args].concat(), env);
        assert_exit(&output, 0, what);
        assert_ne!(identity(&dir), last);
        last = identity(&dir);
        assert_eq!(held(&blobs), last.to_string());
    }
    assert!(!dir.join("blobs").exists());
}

#[test]
fn a_store_that_does_not_open_for_writes_keeps_its_identity() {
    let root = fresh_dir("refused");
    let dir = root.join("store");
    // A directory without a store.
    refused(&[s(&dir)], &[], &root, s(&dir));
    assert!(!dir.exists());

    // A store that another process holds.
    let store = open_store(&dir);
    fill(&store);
    let first = store.identity();
    refused(&[s(&dir)], &[], &root, "locked");

    // A standby.
    store.set_standby(Standby::Complete, first, &[]).unwrap();
    drop(store);
    refused(&[s(&dir)], &[], &root, "zoe admin promote");
    assert_eq!(identity(&dir), first);
}

#[test]
fn an_encrypted_store_needs_its_key() {
    let root = fresh_dir("encrypted");
    let dir = root.join("store");
    let text = key_text(1);
    let key = WrappingKey::parse(text.as_bytes()).unwrap();
    let store = open_encrypted(&dir, &key);
    fill(&store);
    let first = store.identity();
    drop(store);
    refused(&[s(&dir)], &[], &root, "key");

    let file = root.join("key");
    write_key(&file, &text);
    let args = ["new-identity", s(&dir), "--encryption-key-file", s(&file)];
    assert_exit(&zoe(&args, &[]), 0, "zoe new-identity with the key");
    let store = open_encrypted(&dir, &key);
    assert_ne!(store.identity(), first);
    assert_eq!(held(&dir.join("blobs")), store.identity().to_string());
}

#[test]
fn each_command_that_makes_another_history_gives_a_new_identity() {
    let root = fresh_dir("others");
    let path = |name: &str| root.join(name);
    let store = open_store(&path("store"));
    let tid = fill(&store);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(0), tid, &record(b"root again")).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    drop(store);
    let mut seen = vec![identity(&path("store"))];
    let mut is_new = |dir: &Path, what: &str| {
        let identity = identity(dir);
        assert!(!seen.contains(&identity), "{what}");
        seen.push(identity);
    };
    let run = |args: &[&str]| assert_exit(&zoe(args, &[]), 0, &args.join(" "));

    run(&["fork", s(&path("store")), s(&path("fork"))]);
    is_new(&path("fork"), "a fork");

    backup(&path("store"), &path("dumps"), "a backup");
    for target in ["restored", "restored again"] {
        let (dumps, target) = (path("dumps"), path(target));
        run(&["restore", "--from", s(&dumps), "--path", s(&target)]);
        is_new(&target, "a restore");
        assert_eq!(held(&target.join("blobs")), identity(&target).to_string());
    }

    let data_fs = data_fs_fixture();
    for target in ["converted", "converted again"] {
        run(&[
            "convert",
            "--from-data-fs",
            s(&data_fs.join("Data.fs")),
            "--data-fs-blob-dir",
            s(&data_fs.join("blobs-bushy")),
            "--path",
            s(&path(target)),
        ]);
        is_new(&path(target), "a conversion");
    }

    let store = path("restored");
    let before = identity(&store);
    let pack = ["pack", "--path", s(&store)];
    run(&[&pack[..], &["--days", "0", "--pack-retention", "7"]].concat());
    assert_eq!(identity(&store), before, "a pack changed the identity");
    run(&[&pack[..], &["--revert"]].concat());
    is_new(&store, "a revert of a pack");
}
