//! Acceptance test of the vectors in `zoe backup`, `zoe restore` and
//! `zoe verify --backup` (ADR 0071, section 10; the amendment of ADR 0030;
//! N15).
//!
//! A dump of version 5 carries the vectors of the text deltas of each
//! transaction after its deltas: the entry `V`, with the payload of each
//! row byte for byte. A restore puts them back, through a full dump and an
//! incremental dump, so each vector of the dumps reads the same in the new
//! store. A vector that a put writes after the dump of its transaction is
//! in no dump. A restore into an encrypted store leaves the vectors out
//! and counts them. A sealed dump keeps its form, `ZOESDMP` `0x01`, around
//! a plain dump of version 5. `zoe verify --backup` finds a vector that
//! differs and names it without a text or a component. It finds no
//! difference for a vector that a pack removed with its delta, nor for the
//! other passages of a text that the follower embedded again. `zoe backup`
//! refuses a directory with a dump of version 4, and `zoe restore` refuses
//! such a dump.

use std::io::Read;
use std::path::{Path, PathBuf};

use zoe_core::crypt::{SealedDumpReader, WrappingKey};
use zoe_core::{DeltaVectors, Oid, Options, Passage, Store, Tid, VectorEncoding};

mod common;

// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use common::{assert_exit, fresh_dir, open_store, s, spawn_lock, zoe};
use watch::watchdog;

const ROOT: Oid = Oid(0);
const CATALOG: Oid = Oid(1);
const INDEX: &str = "SearchableText";
const MODEL: &str = "model-a";
const OTHER_MODEL: &str = "model-b";

/// The words of each text. No output may hold them.
const SECRET: &str = "confidential-words";

/// A component of each vector. No output may hold its digits.
const COMPONENT: f32 = 0.123_456_78;

/// The bytes of the wrapping key of the encrypted stores.
const KEY: [u8; 32] = [0x5a; 32];

/// Return a record of class `m.C` whose state is a dict that holds a
/// reference to each oid of `refs`.
fn record(refs: &[Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03cm\nC\nq\x00.\x80\x03}".to_vec();
    if !refs.is_empty() {
        p.push(b'(');
        for (i, oid) in refs.iter().enumerate() {
            p.extend_from_slice(b"K");
            p.push(u8::try_from(i).unwrap());
            p.extend_from_slice(b"C\x08");
            p.extend_from_slice(&oid.0.to_be_bytes());
            p.extend_from_slice(b"h\x00\x86Q");
        }
        p.push(b'u');
    }
    p.push(b'.');
    p
}

fn snapshot(store: &Store) -> Tid {
    Tid(store.last_transaction().0 + 1)
}

/// The text of `rid` in its version `n`.
fn text(rid: i32, n: u32) -> String {
    match n {
        0 => format!("{SECRET} {rid}"),
        _ => format!("{SECRET} again {n} {rid}"),
    }
}

/// Commit the root and the catalog, with the texts of rids 1 and 2.
fn create(store: &Store) -> Tid {
    let before = snapshot(store);
    let mut txn = store.tpc_begin(b"user", b"create", b"").unwrap();
    txn.store(ROOT, Tid::ZERO, &record(&[CATALOG])).unwrap();
    txn.store(CATALOG, Tid::ZERO, &record(&[])).unwrap();
    for rid in [1, 2] {
        txn.text_set(CATALOG, INDEX, rid, "en", &text(rid, 0), before)
            .unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Commit the version `n` of the text of rid 1, in a transaction of deltas
/// only.
fn edit(store: &Store, n: u32) -> Tid {
    let before = snapshot(store);
    let mut txn = store.tpc_begin(b"", b"edit", b"").unwrap();
    txn.text_set(CATALOG, INDEX, 1, "en", &text(1, n), before)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Put the vectors of the text of `rid` at `tid` for `model`, in
/// `encoding`: one passage for each word, each with the components that
/// `seed` gives.
fn put(store: &Store, rid: i32, tid: Tid, model: &str, encoding: VectorEncoding, seed: f32) {
    let live = store
        .text_before(CATALOG, INDEX, rid, Tid(tid.0 + 1))
        .unwrap()
        .unwrap();
    let mut words = Vec::new();
    let mut start = 0;
    for word in live.text.split(' ') {
        words.push((start as u32, (start + word.len()) as u32));
        start += word.len() + 1;
    }
    put_passages(store, rid, tid, model, encoding, seed, &words);
}

/// Put the vectors of the text of `rid` at `tid` for `model`, one for each
/// passage of `offsets`.
fn put_passages(
    store: &Store,
    rid: i32,
    tid: Tid,
    model: &str,
    encoding: VectorEncoding,
    seed: f32,
    offsets: &[(u32, u32)],
) {
    let vectors: Vec<[f32; 4]> = (0..offsets.len())
        .map(|n| [COMPONENT, seed, -seed / 2.0, n as f32 + 0.5])
        .collect();
    let passages: Vec<Passage<'_>> = offsets
        .iter()
        .zip(&vectors)
        .map(|(&(start, end), vector)| Passage { start, end, vector })
        .collect();
    store
        .vector_put(CATALOG, INDEX, rid, tid, model, &passages, encoding)
        .unwrap();
}

/// The rows of the vectors of the delta of `rid` at `tid`, by model.
fn rows(store: &Store, rid: i32, tid: Tid) -> Vec<DeltaVectors> {
    store.delta_vectors(CATALOG, INDEX, rid, tid).unwrap()
}

/// The number of rows of `models`.
fn count(models: &[DeltaVectors]) -> usize {
    models.iter().map(|model| model.rows.len()).sum()
}

fn backup(source: &Path, dumps: &Path, what: &str) {
    assert_exit(
        &zoe(&["backup", "--path", s(source), "--to", s(dumps)], &[]),
        0,
        what,
    );
}

fn restore(dumps: &Path, target: &Path, key: Option<&Path>) -> std::process::Output {
    let mut args = vec!["restore", "--from", s(dumps), "--path", s(target)];
    if let Some(key) = key {
        args.extend(["--encryption-key-file", s(key)]);
    }
    zoe(&args, &[])
}

fn verify(source: &Path, dumps: &Path) -> std::process::Output {
    zoe(&["verify", "--path", s(source), "--backup", s(dumps)], &[])
}

/// The text of both streams of `output`.
fn streams(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// Check that `all` holds no text and no component.
fn assert_no_content(all: &str) {
    assert!(!all.contains(SECRET), "the output holds a text:\n{all}");
    assert!(
        !all.contains("0.1234"),
        "the output holds a component:\n{all}"
    );
}

/// The dump files of `dir`, in order.
fn dump_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "zoedump"))
        .collect();
    files.sort();
    files
}

/// Write the key file of `KEY` into `path`: 64 hexadecimal digits.
fn write_key(path: &Path) {
    let hex: String = KEY.iter().map(|byte| format!("{byte:02x}")).collect();
    std::fs::write(path, format!("{hex}\n")).unwrap();
}

/// Open the encrypted store in `dir` under `KEY`, or make a new one there.
fn open_encrypted(dir: &Path) -> Store {
    let _spawn = spawn_lock();
    let options = Options {
        encryption_key: Some(WrappingKey::from_bytes(KEY)),
        ..Options::default()
    };
    Store::open_with(dir, options).unwrap()
}

/// The deltas of the texts of `store` at each tid.
fn deltas(store: &Store) -> Vec<(Tid, Vec<zoe_core::TextDelta>)> {
    store
        .iterator(None, None)
        .unwrap()
        .map(|txn| {
            let tid = txn.unwrap().tid;
            (tid, store.text_deltas_at(tid).unwrap())
        })
        .collect()
}

#[test]
fn a_restore_gives_each_vector_of_the_dumps_byte_for_byte() {
    let _watch = watchdog();
    let dir = fresh_dir("restore");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let first = {
        let store = open_store(&source);
        let first = create(&store);
        put(&store, 1, first, MODEL, VectorEncoding::Float32, 1.0);
        put(&store, 1, first, OTHER_MODEL, VectorEncoding::Float16, 2.0);
        put(&store, 2, first, MODEL, VectorEncoding::Int8, 3.0);
        first
    };
    backup(&source, &dumps, "full");
    let second = {
        let store = open_store(&source);
        let second = edit(&store, 1);
        put(&store, 1, second, MODEL, VectorEncoding::Float16, 4.0);
        // A put for a delta of the full dump, after that dump: no dump
        // holds it.
        put(&store, 2, first, OTHER_MODEL, VectorEncoding::Float32, 5.0);
        second
    };
    backup(&source, &dumps, "incremental");
    assert_eq!(dump_files(&dumps).len(), 2);

    let output = restore(&dumps, &target, None);
    assert_exit(&output, 0, "restore");
    let all = streams(&output);
    assert_no_content(&all);
    let source = open_store(&source);
    let target = open_store(&target);
    let models = rows(&source, 2, first);
    assert_eq!(models.len(), 2, "{models:?}");
    assert_eq!(models[0].model, MODEL);
    let written =
        count(&rows(&source, 1, first)) + models[0].rows.len() + count(&rows(&source, 1, second));
    assert!(
        all.contains(&format!("  vectors       {written}\n")),
        "{all}"
    );

    assert_eq!(rows(&target, 1, first), rows(&source, 1, first));
    assert_eq!(rows(&target, 1, second), rows(&source, 1, second));
    assert_eq!(rows(&target, 2, first), vec![models[0].clone()]);
    for (rid, tid) in [(1, first), (1, second), (2, first)] {
        assert_eq!(
            target.vectors(CATALOG, INDEX, rid, tid, MODEL).unwrap(),
            source.vectors(CATALOG, INDEX, rid, tid, MODEL).unwrap(),
            "rid {rid} at {tid:?}"
        );
    }
    let checked = target.verify_vectors().unwrap();
    assert!(checked.findings.is_empty(), "{checked:?}");
    drop(source);
    drop(target);

    // The store holds a vector that the dumps lack: no difference.
    let output = verify(&dir.join("source"), &dumps);
    assert_exit(
        &output,
        0,
        "verify of a store with a vector after the dumps",
    );
    assert_no_content(&streams(&output));
}

#[test]
fn a_restore_into_an_encrypted_store_leaves_the_vectors_out_and_counts_them() {
    let _watch = watchdog();
    let dir = fresh_dir("encrypted-target");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let key = dir.join("key");
    write_key(&key);
    let written = {
        let store = open_store(&source);
        let tid = create(&store);
        put(&store, 1, tid, MODEL, VectorEncoding::Float32, 1.0);
        put(&store, 2, tid, MODEL, VectorEncoding::Float16, 2.0);
        count(&rows(&store, 1, tid)) + count(&rows(&store, 2, tid))
    };
    backup(&source, &dumps, "full");

    let output = restore(&dumps, &target, Some(&key));
    assert_exit(&output, 0, "a restore of plain dumps with a key");
    let all = streams(&output);
    assert!(
        all.contains(&format!(
            "  vectors       0 ({written} left out: an encrypted store holds no vector)\n"
        )),
        "{all}"
    );
    assert_no_content(&all);
    let source = open_store(&source);
    let target = open_encrypted(&target);
    assert!(target.is_encrypted());
    assert!(!target.has_vectors().unwrap());
    assert_eq!(deltas(&target), deltas(&source));
}

#[test]
fn a_sealed_dump_keeps_its_form_around_a_plain_dump_of_version_5() {
    let _watch = watchdog();
    let dir = fresh_dir("sealed");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let key = dir.join("key");
    write_key(&key);
    {
        let store = open_encrypted(&source);
        let tid = create(&store);
        // An encrypted store takes no vector, so its dumps hold none.
        let vector = [COMPONENT; 4];
        let passages = [Passage {
            start: 0,
            end: 4,
            vector: &vector,
        }];
        let refused = store.vector_put(
            CATALOG,
            INDEX,
            1,
            tid,
            MODEL,
            &passages,
            VectorEncoding::Float32,
        );
        assert!(refused.is_err(), "{refused:?}");
        assert!(!store.has_vectors().unwrap());
    }
    let output = zoe(
        &[
            "backup",
            "--path",
            s(&source),
            "--to",
            s(&dumps),
            "--encryption-key-file",
            s(&key),
        ],
        &[],
    );
    assert_exit(&output, 0, "a backup of an encrypted store");
    let all = streams(&output);
    assert!(all.contains("  vectors       0\n"), "{all}");

    let files = dump_files(&dumps);
    assert_eq!(files.len(), 1);
    let bytes = std::fs::read(&files[0]).unwrap();
    assert_eq!(&bytes[..8], b"ZOESDMP\x01", "the sealed form changed");
    let wrapping = WrappingKey::from_bytes(KEY);
    let mut sealed = SealedDumpReader::open(&bytes[..], bytes.len() as u64, Some(&wrapping))
        .expect("the sealed dump opens with its key");
    let mut plain = Vec::new();
    sealed.read_to_end(&mut plain).unwrap();
    assert_eq!(&plain[..8], b"ZOEDUMP\x05", "the plain dump inside");

    let output = restore(&dumps, &target, Some(&key));
    assert_exit(&output, 0, "a restore of sealed dumps");
    assert!(streams(&output).contains("  vectors       0\n"));
    let source = open_encrypted(&source);
    let target = open_encrypted(&target);
    assert!(!target.has_vectors().unwrap());
    assert_eq!(deltas(&target), deltas(&source));
}

#[test]
fn verify_finds_a_vector_that_differs_and_names_it_without_its_content() {
    let _watch = watchdog();
    let dir = fresh_dir("differs");
    let (source, dumps) = (dir.join("source"), dir.join("dumps"));
    let tid = {
        let store = open_store(&source);
        let tid = create(&store);
        put(&store, 1, tid, MODEL, VectorEncoding::Float32, 1.0);
        put(&store, 2, tid, MODEL, VectorEncoding::Float32, 2.0);
        tid
    };
    backup(&source, &dumps, "backup");
    assert_exit(&verify(&source, &dumps), 0, "fresh dumps");

    // The same passages and the same encoding, with other components.
    {
        let store = open_store(&source);
        put(&store, 1, tid, MODEL, VectorEncoding::Float32, 7.0);
    }
    let output = verify(&source, &dumps);
    assert_exit(&output, 1, "a vector that differs");
    let all = streams(&output);
    assert!(
        all.contains(&format!("the vectors of model {MODEL:?} differ")),
        "{all}"
    );
    assert!(all.contains("rid 1 "), "{all}");
    assert!(!all.contains("rid 2 "), "{all}");
    assert_no_content(&all);

    // The follower embedded the text again with another cut: other
    // passages are no difference, and neither is another encoding.
    {
        let store = open_store(&source);
        put_passages(
            &store,
            1,
            tid,
            MODEL,
            VectorEncoding::Float32,
            7.0,
            &[(0, 12)],
        );
        put(&store, 2, tid, MODEL, VectorEncoding::Float16, 2.0);
    }
    let output = verify(&source, &dumps);
    assert_exit(&output, 0, "the vectors of another cut and encoding");

    // A store that lost the vectors of a model of the dumps differs.
    {
        let store = open_store(&source);
        put_passages(&store, 2, tid, MODEL, VectorEncoding::Float32, 2.0, &[]);
    }
    let output = verify(&source, &dumps);
    assert_exit(&output, 1, "the vectors that the store lacks");
    let all = streams(&output);
    assert!(
        all.contains(&format!("the store lacks the vectors of model {MODEL:?}")),
        "{all}"
    );
    assert!(all.contains("rid 2 "), "{all}");
    assert_no_content(&all);
}

#[test]
fn verify_finds_no_difference_for_a_vector_that_a_pack_removed() {
    let _watch = watchdog();
    let dir = fresh_dir("packed");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let (first, last) = {
        let store = open_store(&source);
        let first = create(&store);
        put(&store, 1, first, MODEL, VectorEncoding::Float32, 1.0);
        let last = edit(&store, 1);
        put(&store, 1, last, MODEL, VectorEncoding::Float32, 2.0);
        (first, last)
    };
    backup(&source, &dumps, "full");
    {
        // The pack removes the old delta of rid 1 with its vectors.
        let store = open_store(&source);
        let report = store.pack(last).unwrap();
        assert!(report.vectors > 0, "{report:?}");
        assert!(rows(&store, 1, first).is_empty());
        assert!(!rows(&store, 1, last).is_empty());
    }
    let output = verify(&source, &dumps);
    assert_exit(&output, 0, "verify after the pack");
    assert_no_content(&streams(&output));

    // The dumps keep the vectors that the pack removed.
    assert_exit(&restore(&dumps, &target, None), 0, "restore");
    let target = open_store(&target);
    assert!(!rows(&target, 1, first).is_empty());
}

/// Give the dump `path` the version byte 4. The header comes first: the
/// commands read it before the hash of the file.
fn make_version_4(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    assert_eq!(&bytes[..8], b"ZOEDUMP\x05");
    bytes[7] = 4;
    std::fs::write(path, bytes).unwrap();
}

#[test]
fn a_dump_of_version_4_is_refused_by_backup_and_by_restore() {
    let _watch = watchdog();
    let dir = fresh_dir("version-4");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    {
        let store = open_store(&source);
        let tid = create(&store);
        put(&store, 1, tid, MODEL, VectorEncoding::Float32, 1.0);
    }
    backup(&source, &dumps, "full");
    let files = dump_files(&dumps);
    make_version_4(&files[0]);
    {
        let store = open_store(&source);
        edit(&store, 1);
    }
    let output = zoe(&["backup", "--path", s(&source), "--to", s(&dumps)], &[]);
    assert_exit(&output, 1, "a backup into a directory of version 4");
    let all = streams(&output);
    assert!(
        all.contains("version 4") && all.contains("new full dump"),
        "{all}"
    );
    assert_eq!(dump_files(&dumps), files, "the backup wrote a dump");

    let output = restore(&dumps, &target, None);
    assert_exit(&output, 1, "a restore of a dump of version 4");
    let all = streams(&output);
    assert!(
        all.contains("version 4") && all.contains("new full dump"),
        "{all}"
    );
    assert!(!target.exists());
}
