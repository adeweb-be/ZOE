//! Acceptance test of the vectors in `zoe convert` (ADR 0071, section 9;
//! F14).
//!
//! A `Data.fs` holds no vector. `zoe convert --to-data-fs` of a store with
//! vectors writes the file of the same store without its vectors, byte for
//! byte, and its report and its warning count the vectors, with no text and
//! no component. `zoe convert --from-data-fs` makes no vector.

use std::path::{Path, PathBuf};

use zoe_core::{Oid, Passage, Store, Tid, VectorEncoding};

mod common;

// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use common::{assert_exit, fresh_dir, open_store, record, s, zoe};
use watch::watchdog;

const CATALOG: Oid = Oid(1);
const INDEX: &str = "SearchableText";

/// The words of each text. No output may hold them.
const SECRET: &str = "confidential-words";

/// A component of each vector. No output and no file may hold it.
const COMPONENT: f32 = 1_234.567_8;

/// The first tid of the stores.
const BASE: u64 = 0x03f6_db4f_2222_2222;

/// The number of vectors that `build` puts.
const VECTORS: u64 = 5;

/// Build in `dir` a store of two transactions at fixed tids, with the
/// texts of rids 1 and 2. With `vectors`, put 5 vectors: two models for
/// the text of rid 1 at the first tid, one model for its text at the
/// second tid.
fn build(dir: &Path, vectors: bool) {
    let store = open_store(dir);
    let mut txn = store
        .tpc_begin_restore(Tid(BASE + 1), b"user", b"create", b"")
        .unwrap();
    txn.restore(Oid(0), Some(&record(b"root"))).unwrap();
    txn.restore(CATALOG, Some(&record(b"catalog"))).unwrap();
    for rid in [1, 2] {
        let text = format!("{SECRET} {rid}");
        txn.restore_text(CATALOG, INDEX, rid, "en", Some(&text))
            .unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();

    let mut txn = store
        .tpc_begin_restore(Tid(BASE + 2), b"", b"edit", b"")
        .unwrap();
    txn.restore(CATALOG, Some(&record(b"catalog 2"))).unwrap();
    txn.restore_text(CATALOG, INDEX, 1, "en", Some(&format!("{SECRET} again")))
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    if !vectors {
        return;
    }
    let vector = [COMPONENT, 0.5, -0.25];
    let two = [(0, 12), (13, 18)];
    for (tid, model, offsets) in [
        (BASE + 1, "model-a", &two[..]),
        (BASE + 1, "model-b", &two[..1]),
        (BASE + 2, "model-a", &two[..]),
    ] {
        let passages: Vec<Passage<'_>> = offsets
            .iter()
            .map(|&(start, end)| Passage {
                start,
                end,
                vector: &vector,
            })
            .collect();
        store
            .vector_put(
                CATALOG,
                INDEX,
                1,
                Tid(tid),
                model,
                &passages,
                VectorEncoding::Float32,
            )
            .unwrap();
    }
    let check = store.verify_vectors().unwrap();
    assert!(check.findings.is_empty(), "{check:?}");
    let passages: u64 = check.totals.values().map(|totals| totals.passages).sum();
    assert_eq!(passages, VECTORS);
}

/// Convert the store in `dir` into `dir/Data.fs`. Return the output and
/// the path of the file.
fn convert(dir: &Path) -> (std::process::Output, PathBuf) {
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

/// The text of both streams of `output`.
fn streams(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// Tell if `haystack` holds `needle`.
fn holds(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

#[test]
fn a_conversion_to_a_data_fs_writes_no_vector_and_counts_them() {
    let _watch = watchdog();
    let dir = fresh_dir("to-data-fs");
    let (with, without) = (dir.join("with"), dir.join("without"));
    build(&with.join("store"), true);
    build(&without.join("store"), false);

    let (output, with_file) = convert(&with);
    assert_exit(&output, 0, "the store with vectors");
    let report = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        report.contains(&format!(
            "left out      {VECTORS} vectors: a Data.fs holds no vector"
        )),
        "{report}"
    );
    let warning = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(
        warning.contains(&format!(
            "warning: the Data.fs leaves out {VECTORS} vectors"
        )),
        "{warning}"
    );
    let all = streams(&output);
    assert!(!all.contains(SECRET), "the output holds a text:\n{all}");
    assert!(
        !all.contains("1234.5"),
        "the output holds a component:\n{all}"
    );

    let (output, without_file) = convert(&without);
    assert_exit(&output, 0, "the store without vectors");
    // The paths of the test hold the word "vectors": look for the line.
    let plain = streams(&output);
    assert!(!plain.contains("no vector"), "{plain}");

    // The same transactions and the same records, byte for byte, and no
    // component.
    let with_bytes = std::fs::read(&with_file).unwrap();
    assert!(with_bytes.len() > 4);
    assert_eq!(with_bytes, std::fs::read(&without_file).unwrap());
    assert!(!holds(&with_bytes, &COMPONENT.to_le_bytes()));
    assert!(!holds(&with_bytes, &COMPONENT.to_be_bytes()));
}

#[test]
fn a_conversion_from_a_data_fs_makes_no_vector() {
    let _watch = watchdog();
    let dir = fresh_dir("from-data-fs");
    build(&dir.join("store"), true);
    let (output, data_fs) = convert(&dir);
    assert_exit(&output, 0, "the store with vectors");

    let copy = dir.join("copy");
    let output = zoe(
        &["convert", "--from-data-fs", s(&data_fs), "--path", s(&copy)],
        &[],
    );
    assert_exit(&output, 0, "the conversion from the Data.fs");
    let all = streams(&output);
    assert!(!all.contains("no vector"), "{all}");
    let store: Store = open_store(&copy);
    assert_eq!(store.last_transaction(), Tid(BASE + 2));
    assert!(!store.has_vectors().unwrap());
    let check = store.verify_vectors().unwrap();
    assert!(check.totals.is_empty() && check.findings.is_empty());
}
