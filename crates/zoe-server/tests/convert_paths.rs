//! Acceptance test of the paths of `zoe convert`: a conversion never mixes
//! its files with those of its source.
//!
//! The store and the `Data.fs` give their blob files the same names. So one
//! blob directory for both would put the files of the target in the place
//! of the files of the source: plain bytes over the sealed files of an
//! encrypted store, or sealed files over those of the `Data.fs`.
//!
//! - `--to-data-fs` refuses a `Data.fs` or a blob directory in the store
//!   directory, in its blob directory, or in those of a base below a fork.
//! - `--from-data-fs` refuses a blob directory of the store that is the one
//!   of the `Data.fs`, that lies in it or that holds it. It makes no store.
//! - Each refusal exits with 1, names both paths and changes no file, also
//!   through a symbolic link, with a key and without one.
//! - `--to-data-fs` refuses a path that leads into the store through a
//!   missing folder and `..`, and does not create the folder.
//! - Separate directories convert, also beside each other.

use std::collections::BTreeMap;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

mod common;

use common::{assert_exit, fresh_dir, s, zoe};

/// The text of a wrapping key.
const KEY: &str = "0707070707070707070707070707070707070707070707070707070707070707";

/// The variables of a plain store, then those of an encrypted one.
const KEYS: [&[(&str, &str)]; 2] = [&[], &[("ZOE_ENCRYPTION_KEY", KEY)]];

/// The `Data.fs` fixture of the zoe-convert tests.
fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../zoe-convert/tests/data-fs")
}

/// The bytes of each file under `dir`, by path. A directory has no bytes.
fn entries(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut found = BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(next) = todo.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() && !path.is_symlink() {
                todo.push(path.clone());
                found.insert(path, None);
            } else {
                let bytes = std::fs::read(&path).unwrap_or_default();
                found.insert(path, Some(bytes));
            }
        }
    }
    found
}

/// Return the arguments of a conversion in the direction `direction`, with
/// the store in `path` and its blob directory `blob_dir`.
fn convert<'a>(
    direction: &'a str,
    data_fs: &'a Path,
    data_fs_blobs: &'a Path,
    path: &'a Path,
    blob_dir: Option<&'a Path>,
) -> Vec<&'a str> {
    let mut args = vec!["convert", direction, s(data_fs)];
    args.extend(["--data-fs-blob-dir", s(data_fs_blobs), "--path", s(path)]);
    if let Some(blob_dir) = blob_dir {
        args.extend(["--blob-dir", s(blob_dir)]);
    }
    args
}

/// Convert the fixture into the store in `path`.
fn store(path: &Path, blob_dir: Option<&Path>, env: &[(&str, &str)]) {
    let (data_fs, blobs) = (fixture().join("Data.fs"), fixture().join("blobs-bushy"));
    let args = convert("--from-data-fs", &data_fs, &blobs, path, blob_dir);
    assert_exit(&zoe(&args, env), 0, "convert the fixture");
}

/// Run `zoe` with `args`. Check that it exits with 1, that its message
/// holds the paths `named`, and that nothing changes in `root`.
fn refused(args: &[&str], env: &[(&str, &str)], named: [&Path; 2], root: &Path) {
    let before = entries(root);
    let output = zoe(args, env);
    assert_exit(&output, 1, &args.join(" "));
    let stderr = String::from_utf8_lossy(&output.stderr);
    for path in named {
        assert!(stderr.contains(s(path)), "{args:?}: {stderr}");
    }
    assert!(entries(root) == before, "{args:?}: a file changed");
}

#[test]
fn a_conversion_to_a_data_fs_writes_nothing_in_the_directories_of_the_store() {
    for env in KEYS {
        let root = fresh_dir("to");
        let (path, elsewhere, out) = (root.join("zoe"), root.join("elsewhere"), root.join("out"));
        std::fs::create_dir(&out).unwrap();
        store(&path, None, env);
        let blobs = path.join("blobs");
        let (path_link, blobs_link) = (root.join("path-link"), root.join("blobs-link"));
        symlink(&path, &path_link).unwrap();
        symlink(&blobs, &blobs_link).unwrap();

        let folder = std::fs::canonicalize(&path).unwrap();
        let data_fs = out.join("Data.fs");
        for inside in [
            blobs.clone(),
            blobs.join("new"),
            path.clone(),
            path.join("new"),
            blobs_link.clone(),
            path_link.join("new"),
        ] {
            let args = convert("--to-data-fs", &data_fs, &inside, &path, None);
            refused(&args, env, [&inside, &folder], &root);
        }
        let out_blobs = out.join("blobs");
        for inside in [
            path.join("Data.fs"),
            path.join("zoe.redb"),
            blobs.join("Data.fs"),
            path_link.join("Data.fs"),
        ] {
            let args = convert("--to-data-fs", &inside, &out_blobs, &path, None);
            refused(&args, env, [&inside, &folder], &root);
        }

        // A store with its blob directory in another place.
        let other = root.join("other");
        store(&other, Some(&elsewhere), env);
        let folder = std::fs::canonicalize(&elsewhere).unwrap();
        let args = convert(
            "--to-data-fs",
            &data_fs,
            &elsewhere,
            &other,
            Some(&elsewhere),
        );
        refused(&args, env, [&elsewhere, &folder], &root);

        // Separate directories, beside the store.
        let before = entries(&path);
        let (data_fs, blobs) = (root.join("Data.fs"), root.join("blobs"));
        let args = convert("--to-data-fs", &data_fs, &blobs, &path, None);
        assert_exit(&zoe(&args, env), 0, "convert beside the store");
        assert!(entries(&path) == before, "the store changed");
    }
}

#[test]
fn a_conversion_to_a_data_fs_follows_a_parent_step_after_a_missing_folder() {
    let root = fresh_dir("steps");
    let (path, out, deep) = (root.join("zoe"), root.join("out"), root.join("deep"));
    std::fs::create_dir(&out).unwrap();
    std::fs::create_dir_all(deep.join("folder")).unwrap();
    symlink(deep.join("folder"), root.join("link")).unwrap();
    store(&path, None, &[]);

    let folder = std::fs::canonicalize(&path).unwrap();
    let (data_fs, blobs) = (out.join("Data.fs"), out.join("blobs"));
    for steps in ["missing/..", "link/../..", "missing/../link/../.."] {
        let inside = root.join(steps).join("zoe/blobs");
        let args = convert("--to-data-fs", &data_fs, &inside, &path, None);
        refused(&args, &[], [&inside, &folder], &root);
        let inside = root.join(steps).join("zoe/Data.fs");
        let args = convert("--to-data-fs", &inside, &blobs, &path, None);
        refused(&args, &[], [&inside, &folder], &root);
    }

    // The same steps to a blob directory beside the store.
    let before = entries(&path);
    let beside = root.join("missing/../link/../../blobs");
    let args = convert("--to-data-fs", &data_fs, &beside, &path, None);
    assert_exit(&zoe(&args, &[]), 0, "convert beside the store");
    assert!(root.join("blobs").is_dir());
    assert!(entries(&path) == before, "the store changed");
}

#[test]
fn a_conversion_of_a_fork_writes_nothing_in_the_directories_of_its_base() {
    let root = fresh_dir("fork");
    let (base, fork, out) = (root.join("base"), root.join("fork"), root.join("out"));
    std::fs::create_dir(&out).unwrap();
    store(&base, None, &[]);
    assert_exit(&zoe(&["fork", s(&base), s(&fork)], &[]), 0, "zoe fork");

    let folder = std::fs::canonicalize(&base).unwrap();
    let (data_fs, blobs) = (out.join("Data.fs"), out.join("blobs"));
    let inside = base.join("blobs");
    let args = convert("--to-data-fs", &data_fs, &inside, &fork, None);
    refused(&args, &[], [&inside, &folder], &root);
    let inside = base.join("Data.fs");
    let args = convert("--to-data-fs", &inside, &blobs, &fork, None);
    refused(&args, &[], [&inside, &folder], &root);

    let before = entries(&base);
    let args = convert("--to-data-fs", &data_fs, &blobs, &fork, None);
    assert_exit(&zoe(&args, &[]), 0, "convert the fork beside its base");
    assert!(entries(&base) == before, "the base changed");
}

#[test]
fn a_conversion_from_a_data_fs_writes_nothing_in_its_blob_directory() {
    // The source is a copy of the fixture, so that no failure of the test
    // changes the fixture.
    let root = fresh_dir("from");
    let (first, source) = (root.join("first"), root.join("source"));
    store(&first, None, &[]);
    std::fs::create_dir(&source).unwrap();
    let (data_fs, blobs) = (source.join("Data.fs"), source.join("blobs"));
    let args = convert("--to-data-fs", &data_fs, &blobs, &first, None);
    assert_exit(&zoe(&args, &[]), 0, "write the source");
    let link = root.join("link");
    symlink(&blobs, &link).unwrap();
    let written = entries(&source);

    for (n, env) in KEYS.into_iter().enumerate() {
        let target = root.join("target");
        for (data_fs_blobs, blob_dir) in [
            (&blobs, &blobs),
            (&blobs, &link),
            (&link, &blobs),
            (&blobs, &blobs.join("new")),
            (&blobs, &source),
        ] {
            let args = convert(
                "--from-data-fs",
                &data_fs,
                data_fs_blobs,
                &target,
                Some(blob_dir),
            );
            refused(&args, env, [data_fs_blobs, blob_dir], &root);
        }
        // The default blob directory of a store in `source` is the one of
        // the Data.fs.
        let args = convert("--from-data-fs", &data_fs, &blobs, &source, None);
        refused(&args, env, [&blobs, &source], &root);

        // Separate directories, beside those of the source.
        let beside = source.join(format!("zoe-blobs-{n}"));
        let target = source.join(format!("zoe-{n}"));
        let args = convert("--from-data-fs", &data_fs, &blobs, &target, Some(&beside));
        assert_exit(&zoe(&args, env), 0, "convert beside the source");
        let now = entries(&source);
        for (path, bytes) in &written {
            assert!(now.get(path) == Some(bytes), "{path:?} changed");
        }
    }
}
