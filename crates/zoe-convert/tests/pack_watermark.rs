//! Acceptance test of the pack watermark in the conversions (F11). Nothing
//! is undoable at or before the last pack, and FileStorage marks each
//! transaction that a pack kept with the status `p`.
//!
//! The fixture is a `Data.fs` that FileStorage packed. Its conversion, in
//! one run or in two, gives a store that refuses the undo of each packed
//! transaction. A store that ZOE packed gives a `Data.fs` with the status
//! `p` at or before the pack. The Python test `test_zoe_convert_pack.py`
//! opens such a file in FileStorage.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use zoe_convert::{from_datafs, to_datafs};
use zoe_core::{Oid, Store, Tid, ZoeError};

mod support;
use support::fresh_dir;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data-fs")
        .join(name)
}

/// One transaction of a `Data.fs`.
struct Header {
    tid: Tid,
    packed: bool,
    /// The offset after the transaction.
    end: usize,
}

/// Read the headers of the transactions of a `Data.fs`.
fn headers(data: &[u8]) -> Vec<Header> {
    let number = |at: usize| u64::from_be_bytes(data[at..at + 8].try_into().unwrap());
    let mut headers = Vec::new();
    let mut pos = 4;
    while pos < data.len() {
        let end = pos + number(pos + 8) as usize + 8;
        headers.push(Header {
            tid: Tid(number(pos)),
            packed: data[pos + 16] == b'p',
            end,
        });
        pos = end;
    }
    headers
}

/// Return the tids of the packed transactions of the file at `path`, and
/// the tids of the others.
fn tids(path: &Path) -> (Vec<Tid>, Vec<Tid>) {
    let (packed, others): (Vec<_>, Vec<_>) = headers(&std::fs::read(path).unwrap())
        .into_iter()
        .partition(|header| header.packed);
    let tids = |headers: Vec<Header>| headers.into_iter().map(|header| header.tid).collect();
    (tids(packed), tids(others))
}

/// Undo `tid` in a transaction of its own.
fn undo(store: &Store, tid: Tid) -> Result<Tid, ZoeError> {
    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    txn.undo(tid)?;
    txn.vote()?;
    txn.finish()
}

/// Return the tids of the undo log of `store`, in ascending order.
fn undoable(store: &Store) -> Vec<Tid> {
    let log = store.undo_log(Tid::MAX, 100).unwrap();
    log.iter().rev().map(|row| row.tid).collect()
}

/// Check that `store`, a conversion of the fixture, refuses the undo of
/// each packed transaction, that its undo log gives the others only, and
/// that each object loads.
fn assert_packed_as_the_fixture(store: &Store) {
    let (packed, others) = tids(&fixture("Data.fs"));
    assert_eq!(packed.len(), 4);
    for &tid in &packed {
        let undone = undo(store, tid);
        assert!(
            matches!(undone, Err(ZoeError::Undo { .. })),
            "{tid:?}: {undone:?}"
        );
    }
    assert_eq!(undoable(store), others);
    assert_eq!(store.pack_watermark().unwrap(), *packed.last().unwrap());

    let mut newest: BTreeMap<Oid, Option<Vec<u8>>> = BTreeMap::new();
    for txn in store.iterator(None, None).unwrap() {
        for record in txn.unwrap().records {
            newest.insert(record.oid, record.data);
        }
    }
    for (oid, data) in newest {
        match (store.load(oid), data) {
            (Ok((loaded, _)), Some(data)) => assert_eq!(loaded, data, "{oid:?}"),
            (Err(ZoeError::NotFound { .. }), None) => {}
            (loaded, _) => panic!("{oid:?}: {loaded:?}"),
        }
    }
}

#[test]
fn a_converted_store_refuses_the_undo_of_a_packed_transaction() {
    let dir = fresh_dir("one-run");
    let store = Store::open(&dir).unwrap();
    let blobs = fixture("blobs-bushy");
    let report = from_datafs(&fixture("Data.fs"), Some(&blobs), &store).unwrap();
    assert!(report.problems.is_empty(), "{report:?}");
    assert_packed_as_the_fixture(&store);
}

#[test]
fn a_conversion_that_resumes_gives_the_watermark_of_one_run() {
    let data = std::fs::read(fixture("Data.fs")).unwrap();
    let blobs = fixture("blobs-bushy");
    // The first run ends after each transaction in turn, also inside the
    // packed ones and after the last one.
    for (count, header) in headers(&data).iter().enumerate() {
        let dir = fresh_dir(&format!("two-runs-{count}"));
        let part = dir.join("part.fs");
        std::fs::write(&part, &data[..header.end]).unwrap();
        let store = Store::open(dir.join("store")).unwrap();
        let report = from_datafs(&part, Some(&blobs), &store).unwrap();
        assert!(report.problems.is_empty(), "{report:?}");
        // The part of the file gives the watermark of that part.
        let (packed, _) = tids(&part);
        assert_eq!(store.pack_watermark().unwrap(), *packed.last().unwrap());

        let report = from_datafs(&fixture("Data.fs"), Some(&blobs), &store).unwrap();
        assert!(report.problems.is_empty(), "{report:?}");
        assert_packed_as_the_fixture(&store);
    }
}

#[test]
fn the_data_fs_of_a_packed_store_marks_the_packed_transactions() {
    let dir = fresh_dir("export");
    let store = Store::open(dir.join("store")).unwrap();
    let blobs = fixture("blobs-bushy");
    from_datafs(&fixture("Data.fs"), Some(&blobs), &store).unwrap();
    // A pack of ZOE after the pack of FileStorage.
    let (_, others) = tids(&fixture("Data.fs"));
    let at = others[3];
    store.pack(at).unwrap();
    assert_eq!(store.pack_watermark().unwrap(), at);

    let (data_fs, out_blobs) = (dir.join("Data.fs"), dir.join("blobs"));
    let report = to_datafs(&store, &data_fs, &out_blobs).unwrap();
    assert!(report.problems.is_empty(), "{report:?}");
    let (packed, after) = tids(&data_fs);
    assert!(!packed.is_empty());
    assert!(packed.iter().all(|&tid| tid <= at), "{packed:?}");
    assert_eq!(after, others[4..]);

    // The file gives the pack back to a store.
    let again = Store::open(dir.join("again")).unwrap();
    from_datafs(&data_fs, Some(&out_blobs), &again).unwrap();
    assert_eq!(undoable(&again), others[4..]);
    assert_eq!(undoable(&again), undoable(&store));
}
