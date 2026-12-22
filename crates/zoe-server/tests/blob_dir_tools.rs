//! Acceptance test of the blob directory of a store in `zoe backup`,
//! `zoe pack`, `zoe rename-class` and `zoe catalog rebuild-vectors`
//! (ADR 0027).
//!
//! A store can keep its blob files outside the store directory. It does
//! not record that directory, so each open must give it. `--blob-dir DIR`
//! (`ZOE_BLOB_DIR`) gives it to these commands, as to `zoe verify`.
//!
//! - With the blob directory, `zoe backup` writes dumps that restore with
//!   every blob, `zoe pack` removes the blob files that it reports from
//!   that directory, and `zoe pack --revert` gives them back.
//!   `zoe rename-class` writes the blob of a changed record there. No
//!   command creates, changes or removes a file in `<path>/blobs`.
//! - Without it, a store with blobs fails each command with 1. The message
//!   names the blob directory and `--blob-dir`. No record, no blob file and
//!   no backup directory changes.
//! - A dry run reads no blob file. It needs no blob directory.
//! - A backup directory in the blob directory of the option is refused.

use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::Output;

use zoe_core::{Oid, Options, Store, Tid};

mod common;

use common::{Fresh, assert_exit, fresh_dir, s, spawn_lock, zoe};

/// The record of a `ZODB.blob.Blob`.
const BLOB_RECORD: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// The oid of the blob of the corpus, and the bytes of its two revisions.
/// Each has 11 bytes.
const BLOB: Oid = Oid(1);
const FIRST: &[u8] = b"first blob.";
const SECOND: &[u8] = b"second blob";

/// The map of a rename of the class of the blob.
const MAP: &str = "ZODB.blob.Blob app.files.Blob\n";

/// The options of a store whose blob files are in `blobs`.
fn options(blobs: &Path) -> Options {
    Options {
        blob_dir: Some(blobs.to_path_buf()),
        ..Options::default()
    }
}

/// Open the store in `dir` for reads, with its blob files in `blobs`. The
/// open fails on a store that a writer did not close cleanly.
fn open(dir: &Path, blobs: &Path) -> Store {
    let _spawn = spawn_lock();
    Store::open_read_only_with(dir, options(blobs)).unwrap()
}

/// The root record: a `PersistentMapping` that refers to the blob.
fn root_record() -> Vec<u8> {
    let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.".to_vec();
    pickle.extend_from_slice(b"\x80\x03}X\x04\x00\x00\x00blobC\x08");
    pickle.extend_from_slice(&BLOB.0.to_be_bytes());
    pickle.extend_from_slice(b"cZODB.blob\nBlob\n\x86Qs.");
    pickle
}

/// A store whose blob files are in a directory beside the store directory:
/// a root that refers to a blob with two revisions.
struct Corpus {
    /// The store directory.
    dir: PathBuf,
    /// The blob directory, beside the store directory.
    blobs: PathBuf,
    /// The tids of the two revisions of the blob.
    first: Tid,
    second: Tid,
    /// The directory of the test, which holds the two others.
    root: Fresh,
}

impl Corpus {
    fn new(name: &str) -> Self {
        let root = fresh_dir(name);
        let (dir, blobs) = (root.join("store"), root.join("blobs-elsewhere"));
        let store = {
            let _spawn = spawn_lock();
            Store::open_with(&dir, options(&blobs)).unwrap()
        };
        let commit = |serial: Tid, bytes: &[u8]| {
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            if serial == Tid(0) {
                txn.store(Oid(0), Tid(0), &root_record()).unwrap();
            }
            let mut file = store.new_blob_file().unwrap();
            file.write_all(bytes).unwrap();
            txn.store_blob(BLOB, serial, BLOB_RECORD, file).unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap()
        };
        let first = commit(Tid(0), FIRST);
        let second = commit(first, SECOND);
        drop(store);
        Self {
            dir,
            blobs,
            first,
            second,
            root,
        }
    }

    /// The last tid, the records and the blobs of the store. The bytes of
    /// `zoe.redb` do not compare: redb writes its own state into the file
    /// at each open for writes.
    fn content(&self) -> (Tid, Vec<Vec<u8>>) {
        let store = open(&self.dir, &self.blobs);
        let mut found = vec![store.load_serial(Oid(0), self.first).unwrap()];
        for tid in [self.first, self.second] {
            found.push(store.load_serial(BLOB, tid).unwrap());
            found.push(blob(&store, tid));
        }
        (store.last_transaction(), found)
    }

    /// The arguments of `zoe` for `command` on the store, then `extra`.
    fn args<'a>(&'a self, command: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
        let mut args = vec![command, "--path", s(&self.dir)];
        args.extend_from_slice(extra);
        args
    }

    /// Write the map of the rename and return its path.
    fn map(&self) -> PathBuf {
        let path = self.root.join("classes.map");
        std::fs::write(&path, MAP).unwrap();
        path
    }
}

/// The bytes of the blob that `tid` wrote.
fn blob(store: &Store, tid: Tid) -> Vec<u8> {
    let mut found = Vec::new();
    let mut reader = store.open_blob(BLOB, tid).unwrap();
    reader.read_to_end(&mut found).unwrap();
    found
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

/// Copy the tree `from` to `to`, which does not exist.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for (path, bytes) in files(from) {
        let target = to.join(path.strip_prefix(from).unwrap());
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, bytes).unwrap();
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Return the values of the line `name` of the report of `output`.
fn count(output: &Output, name: &str) -> String {
    let report = stdout(output);
    report
        .lines()
        .find_map(|line| line.trim_start().strip_prefix(name))
        .unwrap_or_else(|| panic!("no line {name:?} in:\n{report}"))
        .trim()
        .to_owned()
}

#[test]
fn the_help_names_the_option_and_its_twin() {
    for command in [
        &["backup"][..],
        &["pack"],
        &["rename-class"],
        &["catalog", "rebuild-vectors"],
    ] {
        let mut args = command.to_vec();
        args.push("--help");
        let output = zoe(&args, &[]);
        assert_exit(&output, 0, &format!("{command:?}"));
        let help = stdout(&output);
        assert!(help.contains("--blob-dir"), "{command:?}:\n{help}");
        assert!(help.contains("ZOE_BLOB_DIR"), "{command:?}:\n{help}");
    }
}

#[test]
fn a_command_without_the_blob_directory_changes_nothing() {
    let corpus = Corpus::new("refused");
    let (map, dumps) = (corpus.map(), corpus.root.join("dumps"));
    let empty = corpus.root.join("empty");
    std::fs::create_dir(&empty).unwrap();
    let before = (corpus.content(), files(&corpus.blobs));

    let commands = [
        corpus.args("backup", &["--to", s(&dumps)]),
        corpus.args("pack", &["--days", "0"]),
        corpus.args("pack", &["--revert"]),
        corpus.args("rename-class", &["--map", s(&map)]),
        vec!["catalog", "rebuild-vectors", s(&corpus.dir), "--index-only"],
    ];
    for command in commands {
        // No option: the blob directory is `blobs` in the store directory,
        // which does not exist. A wrong option: an empty directory.
        let mut wrong = command.clone();
        wrong.extend_from_slice(&["--blob-dir", s(&empty)]);
        for (args, blobs) in [
            (&command, corpus.dir.join("blobs")),
            (&wrong, empty.clone()),
        ] {
            let output = zoe(args, &[]);
            assert_exit(&output, 1, &format!("{args:?}"));
            let message = stderr(&output);
            assert!(message.contains("--blob-dir"), "{args:?}: {message}");
            assert!(message.contains(s(&blobs)), "{args:?}: {message}");
            assert_eq!(stdout(&output), "", "{args:?}");
        }
        assert!(!corpus.dir.join("blobs").exists(), "{command:?}");
        assert!(!dumps.exists(), "{command:?}");
        assert!(files(&empty).is_empty(), "{command:?}");
        assert_eq!(
            (corpus.content(), files(&corpus.blobs)),
            before,
            "{command:?}"
        );
    }
}

#[test]
fn a_dry_run_needs_no_blob_directory() {
    let corpus = Corpus::new("dry-run");
    let map = corpus.map();
    let before = (files(&corpus.dir), files(&corpus.blobs));
    for command in [
        corpus.args("pack", &["--days", "0", "--dry-run"]),
        corpus.args("rename-class", &["--map", s(&map), "--dry-run"]),
    ] {
        let mut with = command.clone();
        with.extend_from_slice(&["--blob-dir", s(&corpus.blobs)]);
        let without = zoe(&command, &[]);
        assert_exit(&without, 0, &format!("{command:?}"));
        assert_exit(&zoe(&with, &[]), 0, &format!("{with:?}"));
        // The read-only open changes no byte in either directory.
        assert_eq!((files(&corpus.dir), files(&corpus.blobs)), before);
        if command[0] == "pack" {
            assert_eq!(count(&without, "blobs"), "1 (11 bytes)");
        }
    }
}

#[test]
fn a_backup_with_the_blob_directory_restores_every_blob() {
    let corpus = Corpus::new("backup");
    let before = (files(&corpus.dir), files(&corpus.blobs));
    let (option, twin) = (corpus.root.join("dumps"), corpus.root.join("dumps-twin"));

    let args = corpus.args(
        "backup",
        &["--to", s(&option), "--blob-dir", s(&corpus.blobs)],
    );
    assert_exit(&zoe(&args, &[]), 0, "a backup with --blob-dir");
    let args = corpus.args("backup", &["--to", s(&twin)]);
    let env = [("ZOE_BLOB_DIR", s(&corpus.blobs))];
    assert_exit(&zoe(&args, &env), 0, "a backup with ZOE_BLOB_DIR");
    assert_eq!((files(&corpus.dir), files(&corpus.blobs)), before);

    for dumps in [option, twin] {
        let target = dumps.with_extension("restored");
        let output = zoe(&["restore", "--from", s(&dumps), "--path", s(&target)], &[]);
        assert_exit(&output, 0, "restore");
        let store = open(&target, &target.join("blobs"));
        assert_eq!(blob(&store, corpus.first), FIRST);
        assert_eq!(blob(&store, corpus.second), SECOND);
    }
}

#[test]
fn a_backup_directory_in_the_blob_directory_of_the_option_is_refused() {
    let corpus = Corpus::new("backup-inside");
    let before = files(&corpus.blobs);
    let dumps = corpus.blobs.join("dumps");
    let args = corpus.args(
        "backup",
        &["--to", s(&dumps), "--blob-dir", s(&corpus.blobs)],
    );
    let output = zoe(&args, &[]);
    assert_exit(&output, 1, "a backup into the blob directory");
    let message = stderr(&output);
    assert!(message.contains(s(&dumps)), "{message}");
    assert!(message.contains("outside"), "{message}");
    assert!(!dumps.exists());
    assert_eq!(files(&corpus.blobs), before);
}

#[test]
fn a_pack_removes_the_blob_files_from_the_blob_directory_that_it_gets() {
    for twin in [false, true] {
        let corpus = Corpus::new(if twin { "pack-twin" } else { "pack" });
        // `blobs` in the store directory holds files with the same names.
        // They are not files of this store.
        let decoy = corpus.dir.join("blobs");
        if twin {
            copy_tree(&corpus.blobs, &decoy);
        }
        let path = |tid| {
            open(&corpus.dir, &corpus.blobs)
                .blob_path(BLOB, tid)
                .unwrap()
        };
        let (old, current) = (path(corpus.first), path(corpus.second));
        assert!(old.starts_with(&corpus.blobs), "{}", old.display());
        let before = files(&corpus.blobs);

        let output = if twin {
            let env = [("ZOE_BLOB_DIR", s(&corpus.blobs))];
            zoe(&corpus.args("pack", &["--days", "0"]), &env)
        } else {
            let extra = ["--days", "0", "--blob-dir", s(&corpus.blobs)];
            zoe(&corpus.args("pack", &extra), &[])
        };
        assert_exit(&output, 0, "a pack");

        // The report counts the one file that went.
        assert_eq!(count(&output, "blobs"), "1 (11 bytes)");
        let mut kept = before.clone();
        kept.retain(|(path, _)| *path != old);
        assert_eq!(kept.len() + 1, before.len());
        assert_eq!(files(&corpus.blobs), kept);
        assert_eq!(std::fs::read(&current).unwrap(), SECOND);
        if twin {
            let inner = |root: &Path, all: Vec<(PathBuf, Vec<u8>)>| -> Vec<(PathBuf, Vec<u8>)> {
                all.into_iter()
                    .map(|(path, bytes)| (path.strip_prefix(root).unwrap().to_owned(), bytes))
                    .collect()
            };
            let untouched = inner(&decoy, files(&decoy));
            assert_eq!(untouched, inner(&corpus.blobs, before));
        } else {
            assert!(!decoy.exists());
        }
    }
}

#[test]
fn a_revert_gives_the_blob_files_back_in_the_blob_directory_that_it_gets() {
    let corpus = Corpus::new("revert");
    let before = corpus.content();
    let pack = ["--days", "0", "--pack-retention", "7"];
    let blob_dir = ["--blob-dir", s(&corpus.blobs)];
    let args = corpus.args("pack", &[&pack[..], &blob_dir].concat());
    assert_exit(&zoe(&args, &[]), 0, "a pack with a window");
    let store = open(&corpus.dir, &corpus.blobs);
    assert!(store.load_serial(BLOB, corpus.first).is_err());
    drop(store);

    let args = corpus.args("pack", &[&["--revert"][..], &blob_dir].concat());
    assert_exit(&zoe(&args, &[]), 0, "a revert");
    assert_eq!(corpus.content(), before);
    assert!(!corpus.dir.join("blobs").exists());
}

#[test]
fn a_rename_writes_the_blob_into_the_blob_directory_that_it_gets() {
    for twin in [false, true] {
        let corpus = Corpus::new(if twin { "rename-twin" } else { "rename" });
        let map = corpus.map();
        let before = corpus.content().1;
        let output = if twin {
            let env = [("ZOE_BLOB_DIR", s(&corpus.blobs))];
            zoe(&corpus.args("rename-class", &["--map", s(&map)]), &env)
        } else {
            let extra = ["--map", s(&map), "--blob-dir", s(&corpus.blobs)];
            zoe(&corpus.args("rename-class", &extra), &[])
        };
        assert_exit(&output, 0, "a rename");
        assert!(!corpus.dir.join("blobs").exists());

        // The old revisions stay, and the new one has the same blob.
        assert_eq!(corpus.content().1, before);
        let store = open(&corpus.dir, &corpus.blobs);
        let last = store.last_transaction();
        assert!(last > corpus.second);
        let record = store.load_serial(BLOB, last).unwrap();
        assert!(record.windows(9).any(|part| part == b"app.files"));
        assert_eq!(blob(&store, last), SECOND);
        let path = store.blob_path(BLOB, last).unwrap();
        assert!(path.starts_with(&corpus.blobs), "{}", path.display());
    }
}

#[test]
fn a_rebuild_of_the_vectors_opens_a_store_with_the_blob_directory_that_it_gets() {
    let corpus = Corpus::new("rebuild-vectors");
    let before = (corpus.content(), files(&corpus.blobs));
    let command = ["catalog", "rebuild-vectors", s(&corpus.dir), "--index-only"];
    let with = [&command[..], &["--blob-dir", s(&corpus.blobs)]].concat();
    let env = [("ZOE_BLOB_DIR", s(&corpus.blobs))];
    for (args, env) in [(&with[..], &[][..]), (&command[..], &env[..])] {
        let output = zoe(args, env);
        assert_exit(&output, 0, &format!("{args:?} {env:?}"));
        assert!(stdout(&output).contains("nothing changed"));
    }
    assert_eq!((corpus.content(), files(&corpus.blobs)), before);
    assert!(!corpus.dir.join("blobs").exists());
}
