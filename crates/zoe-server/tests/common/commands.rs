//! The commands of `zoe` on a store, and the files that they write.

use std::path::{Path, PathBuf};
use std::process::Output;

use super::{assert_exit, s, zoe};

/// A command: what it does, its arguments and its environment.
pub type Case<'a> = (&'a str, &'a [&'a str], &'a [(&'a str, &'a str)]);

/// Return the directory of the `Data.fs` fixture of the tests of
/// `zoe-convert`.
pub fn data_fs_fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../zoe-convert/tests/data-fs")
}

/// Return the names of the entries of `dir` that start with `Data.fs`: the
/// target of a conversion, its temporary file and its lock file.
pub fn data_fs_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with("Data.fs"))
        .collect();
    names.sort();
    names
}

/// Run `zoe verify --format json` on the store in `dir` with the arguments
/// `extra` and the variables `env`. Return the exit code and the report.
pub fn verify_report(dir: &Path, extra: &[&str], env: &[(&str, &str)]) -> (i32, serde_json::Value) {
    let mut args = vec!["verify", "--path", s(dir), "--format", "json"];
    args.extend_from_slice(extra);
    let output = zoe(&args, env);
    let json = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
        panic!(
            "no JSON report\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    });
    (output.status.code().unwrap(), json)
}

/// Run `zoe backup` of the store in `source` into `dumps`. `what` names
/// the backup in the message of a failure.
pub fn backup(source: &Path, dumps: &Path, what: &str) {
    assert_exit(
        &zoe(&["backup", "--path", s(source), "--to", s(dumps)], &[]),
        0,
        what,
    );
}

/// Run `zoe verify --backup` of the store in `source` against `dumps`.
pub fn verify_backup(source: &Path, dumps: &Path) -> Output {
    zoe(&["verify", "--path", s(source), "--backup", s(dumps)], &[])
}

/// Return the dump files of `dir`, in order.
pub fn dump_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "zoedump"))
        .collect();
    files.sort();
    files
}

/// Convert the store in `dir/store` into `dir/Data.fs`. Return the output
/// and the path of the file.
pub fn convert_to_data_fs(dir: &Path) -> (Output, PathBuf) {
    let data_fs = dir.join("Data.fs");
    let blobs = dir.join("blobs.fs");
    let output = zoe(
        &[
            "convert",
            "--path",
            s(&dir.join("store")),
            "--to-data-fs",
            s(&data_fs),
            "--data-fs-blob-dir",
            s(&blobs),
        ],
        &[],
    );
    (output, data_fs)
}
