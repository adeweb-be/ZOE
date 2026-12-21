//! Acceptance test of the retention window of a pack (ADR 0066, sections 1
//! to 6).
//!
//! - After a pack with a window, every read equals the read after the same
//!   pack without a window.
//! - After `pack_revert`, a walk of the store equals the walk before the
//!   pack: every record, key of the transaction index, blob record, blob
//!   file, transaction row with its oid count, text delta with its key of
//!   `text_txn`, mark and kept revision, and `object_count` and the pack
//!   watermark.
//! - A revert after later commits keeps those commits.
//! - Each refusal of the ADR refuses whole and changes nothing.
//! - After the close of the window, its rows and its blob files are gone,
//!   and a revert is refused.
//! - A stop after the first batch of rows of a close ends the close there.
//!   The store opens and reads as packed, and the next close ends the work.
//! - The crash simulation at each point of a pack, of a revert and of a
//!   close leaves a store from which the same call ends.
//! - A power loss can bring back the intent file of a commit of a blob
//!   whose record a pack moved into a window. The open keeps the blob file,
//!   the revert gives the blob back, and the close removes the file. A blob
//!   file that no blob record and no window names goes at the open.
//! - A store without `pack-retention` packs byte for byte as before: no
//!   window, and every other row as with a window.
//! - A header that does not read refuses every writer open, and the
//!   message names the pack tid and `zoe scrub`; the open of the check
//!   (`Options::damaged_headers`) opens the store, and the check and the
//!   scrub name the header. A header in the state reverting refuses the
//!   open of the check.
//!
//! The stores of a test run on a `ManualClock`, so two stores with the same
//! history have the same tids.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::time::Duration;

use zoe_core::crypt::WrappingKey;
use zoe_core::testing::format::{self, KeySpace, window};
use zoe_core::testing::{self, ManualClock};
use zoe_core::vfs::{MemVfs, Vfs};
use zoe_core::{
    Fault, Flavour, Oid, Options, PackReport, Row, Space, Store, Tid, Txn, WindowFinding,
    WindowState, ZoeError,
};

const ROOT: Oid = Oid(0);
const A: Oid = Oid(1);
const B: Oid = Oid(2);
const C: Oid = Oid(3);
const CAT: Oid = Oid(4);
const D: Oid = Oid(5);
const TEXT: &str = "SearchableText";
const OWNER: &str = "versions";
const FIRST: &[u8] = b"the first revision of the blob";
const SECOND: &[u8] = b"the second revision of the blob";
const DAY: Duration = Duration::from_secs(86_400);
const DAY_MILLIS: u64 = 86_400_000;

/// The tag of `pack_window`.
const WINDOW_TAG: u8 = KeySpace::PackWindow.tag();

/// A test that tells if an error is the refusal of a damaged row.
type Refusal = fn(&ZoeError) -> bool;

fn global(p: &mut Vec<u8>, module: &str, name: &str) {
    p.push(b'c');
    p.extend_from_slice(module.as_bytes());
    p.push(b'\n');
    p.extend_from_slice(name.as_bytes());
    p.push(b'\n');
}

fn text(p: &mut Vec<u8>, s: &str) {
    p.push(b'X');
    p.extend_from_slice(&(s.len() as u32).to_le_bytes());
    p.extend_from_slice(s.as_bytes());
}

/// Return a protocol-3 record of a mapping whose state holds `title` and a
/// reference to each oid of `refs`.
fn record(title: &str, refs: &[Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03".to_vec();
    global(&mut p, "persistent.mapping", "PersistentMapping");
    p.extend_from_slice(b".\x80\x03}(");
    text(&mut p, "title");
    text(&mut p, title);
    for (i, oid) in refs.iter().enumerate() {
        text(&mut p, &format!("ref{i}"));
        p.extend_from_slice(b"C\x08");
        p.extend_from_slice(&oid.0.to_be_bytes());
        global(&mut p, "app.content", "Item");
        p.extend_from_slice(b"\x86Q");
    }
    p.extend_from_slice(b"u.");
    p
}

/// The pickle of a blob record.
fn blob_record() -> Vec<u8> {
    let mut p = b"\x80\x03".to_vec();
    global(&mut p, "ZODB.blob", "Blob");
    p.extend_from_slice(b".\x80\x03}.");
    p
}

fn options(days: u64) -> Options {
    Options {
        pack_retention: days,
        ..Options::default()
    }
}

/// Open the store in `vfs` on `clock` with `days` of retention.
fn open(vfs: &MemVfs, clock: &ManualClock, days: u64) -> Store {
    Store::open_full(vfs.clone(), clock.clone(), options(days)).unwrap()
}

/// Open the store in `vfs` for a revert: a store whose window reverts
/// opens.
fn open_reverting(vfs: &MemVfs, clock: &ManualClock) -> Store {
    let options = Options {
        pack_revert: true,
        ..Options::default()
    };
    Store::open_full(vfs.clone(), clock.clone(), options).unwrap()
}

/// One write of a commit.
enum Step {
    Record(Oid, Vec<u8>),
    Blob(Oid, &'static [u8]),
    Text(Oid, i32, &'static str),
    Kv(&'static [u8]),
    Keep(Oid, Tid),
    Release(Oid, Tid),
}

/// Commit `steps` in one transaction. Each record goes over the current
/// serial of its oid. Return the tid.
fn commit(store: &Store, steps: &[Step]) -> Tid {
    let mut txn = store.tpc_begin(b"someone", b"window test", b"").unwrap();
    stage(store, &mut txn, steps);
    txn.vote().unwrap();
    txn.finish().unwrap()
}

fn serial(store: &Store, oid: Oid) -> Tid {
    store.load(oid).map_or(Tid::ZERO, |(_, serial)| serial)
}

fn stage(store: &Store, txn: &mut Txn<&Store>, steps: &[Step]) {
    let before = Tid(store.last_transaction().0 + 1);
    for step in steps {
        match step {
            Step::Record(oid, data) => txn.store(*oid, serial(store, *oid), data).unwrap(),
            Step::Blob(oid, bytes) => {
                let mut file = store.new_blob_file().unwrap();
                file.write_all(bytes).unwrap();
                txn.store_blob(*oid, serial(store, *oid), &blob_record(), file)
                    .unwrap();
            }
            Step::Text(catalog, rid, text) => txn
                .text_set(*catalog, TEXT, *rid, "en", text, before)
                .unwrap(),
            Step::Kv(value) => txn
                .kv_set(Flavour::Durable, "settings", b"key", value, None)
                .unwrap(),
            Step::Keep(oid, tid) => txn.keep(*oid, Some(*tid), OWNER).unwrap(),
            Step::Release(oid, tid) => txn.release(*oid, *tid, OWNER).unwrap(),
        }
    }
}

/// Write the history of the main scenario and return its six tids. A pack
/// at the fifth tid, with garbage collection:
///
/// 1. The root holds a, b (a blob) and the catalog, which gets a text.
///    The pack removes the root, a and b of this commit, and lowers the oid
///    count of its row, which keeps the catalog.
/// 2. c alone, and the root links it. The pack removes both records, so
///    the row goes.
/// 3. a and b change, the root drops c, and the text of the catalog
///    changes. The pack removes a and the first text, and c goes whole.
/// 4. A commit of a namespace only: the pack removes its row.
/// 5. a changes: the pack tid.
/// 6. a changes, and the catalog gets a second text.
fn scenario(store: &Store) -> [Tid; 6] {
    let t1 = commit(
        store,
        &[
            Step::Record(ROOT, record("root", &[A, B, CAT])),
            Step::Record(A, record("a1", &[])),
            Step::Blob(B, FIRST),
            Step::Record(CAT, record("catalog", &[])),
            Step::Text(CAT, 1, "one"),
        ],
    );
    let t2 = commit(
        store,
        &[
            Step::Record(C, record("c2", &[])),
            Step::Record(ROOT, record("root", &[A, B, C, CAT])),
        ],
    );
    let t3 = commit(
        store,
        &[
            Step::Record(A, record("a3", &[])),
            Step::Blob(B, SECOND),
            Step::Record(ROOT, record("root", &[A, B, CAT])),
            Step::Text(CAT, 1, "two"),
        ],
    );
    let t4 = commit(store, &[Step::Kv(b"v4")]);
    let t5 = commit(store, &[Step::Record(A, record("a5", &[]))]);
    let t6 = commit(
        store,
        &[Step::Record(A, record("a6", &[])), Step::Text(CAT, 2, "x")],
    );
    [t1, t2, t3, t4, t5, t6]
}

/// The names of the blob files of `vfs`, outside `blobs/tmp/`.
fn blob_files(vfs: &MemVfs) -> Vec<String> {
    vfs.names()
        .into_iter()
        .filter(|name| {
            name.starts_with("blobs/") && name.ends_with(".blob") && !name.starts_with("blobs/tmp/")
        })
        .collect()
}

/// The bytes of the file `name` of `vfs`.
fn file_bytes(vfs: &MemVfs, name: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    vfs.read_file(name)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

/// A walk of a store: every frame of its tables, as stored, but the rows
/// of `pack_window`; the keys of its two indexes; the blob files with
/// their bytes; the object count, the pack watermark and the last tid.
#[derive(Debug, PartialEq, Eq)]
struct Walk {
    frames: Vec<(u8, Vec<u8>, Vec<u8>)>,
    index: Vec<Vec<u8>>,
    blobs: BTreeMap<String, Vec<u8>>,
    objects: Option<u64>,
    watermark: Tid,
    last: Tid,
}

fn walk(store: &Store, vfs: &MemVfs) -> Walk {
    let frames = testing::stored_frames(store)
        .unwrap()
        .into_iter()
        .filter(|frame| frame.space.tag() != WINDOW_TAG)
        .map(|frame| (frame.space.tag(), frame.key, frame.frame))
        .collect();
    Walk {
        frames,
        index: testing::index_keys(store).unwrap(),
        blobs: blob_files(vfs)
            .into_iter()
            .map(|name| {
                let bytes = file_bytes(vfs, &name);
                (name, bytes)
            })
            .collect(),
        objects: store.object_count(),
        watermark: store.pack_watermark().unwrap(),
        last: store.last_transaction(),
    }
}

/// Every frame of the tables of `store`, `pack_window` included.
fn all_frames(store: &Store) -> Vec<(u8, Vec<u8>, Vec<u8>)> {
    testing::stored_frames(store)
        .unwrap()
        .into_iter()
        .map(|frame| (frame.space.tag(), frame.key, frame.frame))
        .collect()
}

fn read_blob(store: &Store, oid: Oid, tid: Tid) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    let mut reader = store.open_blob(oid, tid).map_err(|e| e.to_string())?;
    reader.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
    Ok(bytes)
}

/// What the reads of `store` give for the oids of the scenario at each tid
/// of `tids`: `load`, `load_before`, `load_serial`, the blobs, `history`,
/// the iterator, the texts, the undo log, `object_count`, the last tid
/// and the watermark.
fn reads(store: &Store, tids: &[Tid]) -> String {
    let mut out = String::new();
    for oid in [ROOT, A, B, C, CAT, D] {
        out += &format!("load {oid:?}: {:?}\n", store.load(oid).ok());
        for &tid in tids {
            let before = store
                .load_before(oid, Tid(tid.0 + 1))
                .map(|r| r.map(|r| (r.data, r.serial, r.next)));
            out += &format!("before {oid:?} {tid:?}: {before:?}\n");
            let serial = store.load_serial(oid, tid).map_err(|e| e.to_string());
            out += &format!("serial {oid:?} {tid:?}: {serial:?}\n");
            let blob = store.load_blob(oid, tid).map_err(|e| e.to_string());
            out += &format!("blob {oid:?} {tid:?}: {blob:?}\n");
            if matches!(blob, Ok(Some(_))) {
                out += &format!("bytes {oid:?} {tid:?}: {:?}\n", read_blob(store, oid, tid));
            }
        }
        let history: Vec<_> = store
            .history(oid, 100)
            .map(|h| h.into_iter().map(|e| (e.tid, e.size)).collect())
            .unwrap_or_default();
        out += &format!("history {oid:?}: {history:?}\n");
    }
    for txn in store.iterator(None, None).unwrap() {
        let txn = txn.unwrap();
        let records: Vec<_> = txn
            .records
            .iter()
            .map(|r| (r.oid, r.data.clone()))
            .collect();
        out += &format!("txn {:?}: {records:?}\n", txn.tid);
    }
    for &tid in tids {
        for rid in [1, 2] {
            let live = store.text_before(CAT, TEXT, rid, Tid(tid.0 + 1)).ok();
            out += &format!("text {rid} {tid:?}: {live:?}\n");
        }
    }
    let undo: Vec<Tid> = store
        .undo_log(Tid::MAX, 100)
        .unwrap()
        .into_iter()
        .map(|row| row.tid)
        .collect();
    out += &format!("undo log: {undo:?}\n");
    out += &format!("objects {:?}\n", store.object_count());
    out += &format!("last {:?}\n", store.last_transaction());
    out += &format!("watermark {:?}\n", store.pack_watermark().unwrap());
    out
}

/// Tell if `result` is the refusal of a revert, with the oid `oid`.
fn refused<T: std::fmt::Debug>(result: zoe_core::Result<T>, oid: Option<Oid>) -> bool {
    match result {
        Err(ZoeError::Undo { oid: found, .. }) => found == oid,
        other => panic!("not a refusal of a revert: {other:?}"),
    }
}

#[test]
fn a_store_packed_with_a_window_reads_as_the_same_store_packed_without_one() {
    for gc in [true, false] {
        let clock = ManualClock::new();
        let options = |days| Options {
            pack_gc: gc,
            ..options(days)
        };
        let plain = Store::open_full(MemVfs::new(), clock.clone(), options(0)).unwrap();
        let windowed = Store::open_full(MemVfs::new(), clock.clone(), options(7)).unwrap();
        let tids = scenario(&plain);
        assert_eq!(scenario(&windowed), tids);
        let plain_report = plain.pack(tids[4]).unwrap();
        let windowed_report = windowed.pack(tids[4]).unwrap();
        assert_eq!(plain_report.window, None, "gc {gc}");
        assert_eq!(windowed_report.window, Some(tids[4]), "gc {gc}");
        assert_eq!(
            PackReport {
                window: None,
                ..windowed_report
            },
            plain_report,
            "gc {gc}"
        );
        assert_eq!(reads(&windowed, &tids), reads(&plain, &tids), "gc {gc}");
        // The removed revisions read as removed, the blob too.
        assert!(matches!(
            windowed.load_serial(A, tids[0]),
            Err(ZoeError::NotFound { .. })
        ));
        assert!(
            matches!(windowed.load_blob(B, tids[0]), Ok(None)),
            "gc {gc}"
        );
        // The window holds the rows: one window, open, at the pack tid.
        let windows = windowed.pack_windows().unwrap();
        assert_eq!(windows.len(), 1, "gc {gc}: {windows:?}");
        let window = &windows[0];
        assert_eq!(window.pack, tids[4]);
        assert!(window.rows > 0 && window.bytes > 0, "{window:?}");
        let header = window.header.unwrap();
        assert_eq!(header.state, WindowState::Open);
        assert_eq!(header.time, clock.millis());
        assert_eq!(header.watermark, Tid::ZERO);
        assert_eq!(header.close, clock.millis() + 7 * DAY_MILLIS);
        assert!(plain.pack_windows().unwrap().is_empty());
    }
}

#[test]
fn a_revert_gives_back_every_row_that_the_pack_moved() {
    for gc in [true, false] {
        let clock = ManualClock::new();
        let vfs = MemVfs::new();
        let options = Options {
            pack_gc: gc,
            ..options(1)
        };
        let store = Store::open_full(vfs.clone(), clock.clone(), options).unwrap();
        let tids = scenario(&store);
        let before = walk(&store, &vfs);
        let report = store.pack(tids[4]).unwrap();
        assert!(report.records > 0, "gc {gc}: {report:?}");
        assert_ne!(walk(&store, &vfs).frames, before.frames, "gc {gc}");
        // The blob file of the first revision of b stays in the window.
        assert_eq!(walk(&store, &vfs).blobs, before.blobs, "gc {gc}");

        let reverted = store.pack_revert().unwrap();
        assert_eq!(reverted.pack, tids[4]);
        assert!(reverted.records > 0, "gc {gc}: {reverted:?}");
        assert_eq!(walk(&store, &vfs), before, "gc {gc}");
        assert!(store.pack_windows().unwrap().is_empty(), "gc {gc}");
        assert!(testing::window_keys(&store).unwrap().is_empty(), "gc {gc}");
        assert_eq!(store.load_serial(A, tids[0]).unwrap(), record("a1", &[]));
        assert_eq!(read_blob(&store, B, tids[0]), Ok(FIRST.to_vec()));
        assert_eq!(
            store
                .text_before(CAT, TEXT, 1, tids[1])
                .unwrap()
                .unwrap()
                .text,
            "one"
        );
        // The reopen reads the same store.
        drop(store);
        let store = open(&vfs, &clock, 1);
        assert_eq!(walk(&store, &vfs), before, "gc {gc}");
    }
}

#[test]
fn a_revert_keeps_the_commits_after_the_pack() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let reference_vfs = MemVfs::new();
    let reference = open(&reference_vfs, &clock, 0);
    let tids = scenario(&store);
    assert_eq!(scenario(&reference), tids);
    store.pack(tids[4]).unwrap();

    // Commits after the pack: a changes, d comes, a changes again, and
    // the undo of that last change.
    let later = [
        Step::Record(A, record("a7", &[])),
        Step::Record(D, record("d7", &[])),
        Step::Record(ROOT, record("root", &[A, B, CAT, D])),
    ];
    let t7 = commit(&store, &later);
    assert_eq!(commit(&reference, &later), t7);
    let t8 = commit(&store, &[Step::Record(A, record("a8", &[]))]);
    assert_eq!(
        commit(&reference, &[Step::Record(A, record("a8", &[]))]),
        t8
    );
    for target in [&store, &reference] {
        let mut txn = target.tpc_begin(b"", b"undo", b"").unwrap();
        txn.undo(t8).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
    }

    store.pack_revert().unwrap();
    assert_eq!(walk(&store, &vfs), walk(&reference, &reference_vfs));
    let tids = [tids.as_slice(), &[t7, t8]].concat();
    assert_eq!(reads(&store, &tids), reads(&reference, &tids));
}

#[test]
fn an_undo_at_or_before_the_pack_tid_waits_for_the_revert() {
    let clock = ManualClock::new();
    let store = open(&MemVfs::new(), &clock, 1);
    let tids = scenario(&store);
    store.pack(tids[4]).unwrap();
    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    assert!(matches!(txn.undo(tids[2]), Err(ZoeError::Undo { .. })));
    drop(txn);
    // An undo after the pack tid works during the window.
    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    txn.undo(tids[5]).unwrap();
    drop(txn);

    store.pack_revert().unwrap();
    assert_eq!(store.pack_watermark().unwrap(), Tid::ZERO);
    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    txn.undo(tids[2]).unwrap();
}

#[test]
fn a_kept_revision_and_a_mark_come_back_where_the_pack_found_them() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let tids = scenario(&store);
    // A mark on a at 1 and on b at 1.
    commit(&store, &[Step::Keep(A, tids[0]), Step::Keep(B, tids[0])]);
    let before = walk(&store, &vfs);

    // The pack moves the marked revisions into `pack_kept`, and the
    // others into the window. The revert puts them all back in `records`.
    let report = store.pack(tids[4]).unwrap();
    assert_eq!(report.kept, 2, "{report:?}");
    assert_eq!(store.kept_revisions(None, 10).unwrap().len(), 2);
    store.pack_revert().unwrap();
    assert_eq!(walk(&store, &vfs), before);

    // A pack, the release of the mark of a, then a second pack: it moves
    // the kept revision of a into its own window.
    store.pack(tids[4]).unwrap();
    let released = commit(&store, &[Step::Release(A, tids[0])]);
    let after_release = walk(&store, &vfs);
    let report = store.pack(released).unwrap();
    assert_eq!(report.window, Some(released), "{report:?}");
    assert_eq!(store.kept_revisions(None, 10).unwrap().len(), 1);
    assert_eq!(store.pack_windows().unwrap().len(), 2);
    // The second revert gives back the kept revision, the first one the
    // records.
    assert_eq!(store.pack_revert().unwrap().pack, released);
    assert_eq!(walk(&store, &vfs), after_release);
    assert_eq!(store.pack_revert().unwrap().pack, tids[4]);
    let reverted = walk(&store, &vfs);
    assert_eq!(reverted.blobs, before.blobs);
    assert_eq!(store.load_serial(A, tids[0]).unwrap(), record("a1", &[]));
    assert_eq!(store.kept_revisions(None, 10).unwrap(), Vec::new());
    assert_eq!(store.marks(None, 10).unwrap().len(), 1);

    // A pack with `pack_keep` false moves the mark and the kept revision
    // into the window, and the revert gives them back.
    store.pack(tids[4]).unwrap();
    let kept = walk(&store, &vfs);
    drop(store);
    let options = Options {
        pack_keep: false,
        ..options(1)
    };
    let store = Store::open_full(vfs.clone(), clock.clone(), options).unwrap();
    let report = store.pack(store.last_transaction()).unwrap();
    assert_eq!(report.marks, 1, "{report:?}");
    assert!(store.marks(None, 10).unwrap().is_empty());
    assert!(store.kept_revisions(None, 10).unwrap().is_empty());
    store.pack_revert().unwrap();
    assert_eq!(walk(&store, &vfs), kept);
}

#[test]
fn a_revert_without_an_open_window_at_the_watermark_is_refused_and_changes_nothing() {
    let clock = ManualClock::new();

    // No pack, and a pack without retention.
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 0);
    let tids = scenario(&store);
    assert!(refused(store.pack_revert(), None));
    store.pack(tids[4]).unwrap();
    let before = all_frames(&store);
    assert!(refused(store.pack_revert(), None));
    assert_eq!(all_frames(&store), before);

    // A pack with retention, then a later pack without: the window below
    // the watermark does not revert.
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let tids = scenario(&store);
    store.pack(tids[4]).unwrap();
    drop(store);
    let store = open(&vfs, &clock, 0);
    store.pack(tids[5]).unwrap();
    assert_eq!(store.pack_watermark().unwrap(), tids[5]);
    assert_eq!(store.pack_windows().unwrap().len(), 1);
    let before = all_frames(&store);
    assert!(refused(store.pack_revert(), None));
    assert_eq!(all_frames(&store), before);
}

#[test]
fn a_revert_of_an_object_written_again_is_refused_and_changes_nothing() {
    let clock = ManualClock::new();
    let store = open(&MemVfs::new(), &clock, 1);
    let tids = scenario(&store);
    store.pack(tids[4]).unwrap();
    assert!(matches!(store.load(C), Err(ZoeError::NotFound { .. })));
    // A commit creates c again, with the serial 0.
    let mut txn = store.tpc_begin(b"", b"again", b"").unwrap();
    txn.store(C, Tid::ZERO, &record("c again", &[])).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    let before = all_frames(&store);
    assert!(refused(store.pack_revert(), Some(C)));
    assert_eq!(all_frames(&store), before);
}

#[test]
fn a_revert_with_a_missing_blob_file_is_refused_and_changes_nothing() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let tids = scenario(&store);
    let file = format!("{:#018x}.blob", tids[0].0);
    let name = blob_files(&vfs)
        .into_iter()
        .find(|name| name.ends_with(&file))
        .unwrap();
    store.pack(tids[4]).unwrap();
    vfs.remove(&name).unwrap();
    let before = all_frames(&store);
    assert!(refused(store.pack_revert(), Some(B)));
    assert_eq!(all_frames(&store), before);
}

#[test]
fn a_damaged_row_of_the_window_refuses_the_revert_with_its_own_error() {
    let clock = ManualClock::new();
    let store = open(&MemVfs::new(), &clock, 1);
    let tids = scenario(&store);
    store.pack(tids[4]).unwrap();
    let keys = testing::window_keys(&store).unwrap();
    let row = |space, key: &[u8]| window::row_key(space, tids[4], key).unwrap();
    let record_key = row(KeySpace::Records, &format::record_key(A, tids[0]));
    let txn_key = row(KeySpace::Txns, &format::txn_key(tids[1]));
    let delta = testing::text_delta_key(CAT, TEXT, Some(1), tids[0]);
    let delta_key = row(KeySpace::TextDeltas, &delta);
    for key in [&record_key, &txn_key, &delta_key] {
        assert!(keys.contains(key), "{key:?} not in {keys:?}");
    }
    let cases: [(&Vec<u8>, Refusal); 3] = [
        (&record_key, |e| matches!(e, ZoeError::CorruptRecord { .. })),
        (&txn_key, |e| matches!(e, ZoeError::CorruptTxn { .. })),
        (&delta_key, |e| matches!(e, ZoeError::CorruptText { .. })),
    ];
    for (key, expected) in cases {
        let good = testing::read_window_frame(&store, key).unwrap();
        let mut bad = good.clone();
        let last = bad.len() - 1;
        bad[last] ^= 0x01;
        testing::write_window_frame(&store, key, Some(&bad)).unwrap();
        let before = all_frames(&store);
        let error = store.pack_revert().unwrap_err();
        assert!(expected(&error), "{key:?}: {error:?}");
        assert_eq!(all_frames(&store), before, "{key:?}");
        testing::write_window_frame(&store, key, Some(&good)).unwrap();
    }
    store.pack_revert().unwrap();
}

/// Write the header of the window at `pack` of `store` again with the
/// state byte `state`.
fn forge_state(store: &Store, pack: Tid, state: u8) {
    let window = store.pack_windows().unwrap();
    let header = window
        .iter()
        .find(|w| w.pack == pack)
        .unwrap()
        .header
        .unwrap();
    let mut payload = header.encode();
    payload[16] = state;
    let key = window::header_key(pack);
    let frame = format::encode_frame(
        KeySpace::PackWindow,
        &key,
        format::MAIN_BRANCH,
        Tid::ZERO,
        &payload,
    );
    testing::write_window_frame(store, &key, Some(&frame)).unwrap();
}

#[test]
fn a_header_in_the_state_reverting_opens_only_for_the_revert() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let tids = scenario(&store);
    let before = walk(&store, &vfs);
    store.pack(tids[4]).unwrap();
    forge_state(&store, tids[4], 1);
    drop(store);
    match Store::open_full(vfs.clone(), clock.clone(), options(1)) {
        Err(ZoeError::Format(message)) => {
            assert!(message.contains("zoe pack --revert"), "{message}");
        }
        other => panic!("{:?}", other.map(|_| ())),
    }
    // The revert opens it, and goes on with no check.
    let store = open_reverting(&vfs, &clock);
    store.pack_revert().unwrap();
    assert_eq!(walk(&store, &vfs), before);
    drop(store);
    open(&vfs, &clock, 1);
}

#[test]
fn a_header_with_another_state_refuses_every_open() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let tids = scenario(&store);
    store.pack(tids[4]).unwrap();
    forge_state(&store, tids[4], 2);
    drop(store);
    for revert in [false, true] {
        let options = Options {
            pack_revert: revert,
            ..options(1)
        };
        match Store::open_full(vfs.clone(), clock.clone(), options) {
            Err(ZoeError::Format(_)) => {}
            other => panic!("revert {revert}: {:?}", other.map(|_| ())),
        }
    }
}

/// Make a store in `dir` with the scenario, packed at its fifth tid with a
/// retention of 1 day, and return the pack tid.
fn packed_in(dir: &std::path::Path) -> Tid {
    let store = Store::open_with(dir, options(1)).unwrap();
    let tids = scenario(&store);
    store.pack(tids[4]).unwrap();
    tids[4]
}

/// The options of the open of `zoe scrub` and `zoe verify`.
fn checking() -> Options {
    Options {
        damaged_headers: true,
        ..Options::default()
    }
}

/// Return the faults of a walk of the whole `store`.
fn faults(store: &Store) -> Vec<Fault> {
    store
        .scrub(&mut |_| std::ops::ControlFlow::Continue(()))
        .into_report()
        .faults
}

#[test]
fn a_damaged_header_refuses_the_writer_opens_and_opens_for_the_check() {
    let dir = testing::fresh_dir("window-damaged-header");
    let pack = packed_in(dir.path());
    let key = window::header_key(pack);
    {
        let store = Store::open_with(dir.path(), Options::default()).unwrap();
        let mut frame = testing::read_window_frame(&store, &key).unwrap();
        let last = frame.len() - 1;
        frame[last] ^= 0x01;
        testing::write_window_frame(&store, &key, Some(&frame)).unwrap();
    }

    // Each writer open refuses the store, the revert and an open with the
    // option of the check included, and names the pack tid and the
    // scrub. So does a read-only open without that option.
    let writers = [
        Options::default(),
        Options {
            pack_revert: true,
            ..Options::default()
        },
        checking(),
    ];
    for options in writers {
        match Store::open_with(dir.path(), options) {
            Err(ZoeError::Format(message)) => {
                assert!(message.contains(&pack.hex()), "{message}");
                assert!(message.contains("zoe scrub"), "{message}");
            }
            other => panic!("{:?}", other.map(|_| ())),
        }
    }
    match Store::open_read_only_repairing(dir.path(), Options::default()) {
        Err(ZoeError::Format(message)) => assert!(message.contains("zoe scrub"), "{message}"),
        other => panic!("{:?}", other.map(|_| ())),
    }

    // The open of the check opens it. The check and the scrub name the
    // header by its pack tid.
    let store = Store::open_read_only_repairing(dir.path(), checking()).unwrap();
    let check = store.verify_windows().unwrap();
    let finding = WindowFinding {
        pack: Some(pack),
        problem: "the header does not read".to_owned(),
    };
    assert_eq!(check.findings, vec![finding]);
    assert_eq!(check.windows.len(), 1, "{:?}", check.windows);
    let window = &check.windows[0];
    assert!(window.damaged && window.header.is_none() && window.rows > 0);
    assert!(matches!(store.pack_windows(), Err(ZoeError::Format(_))));
    let found = faults(&store);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].space, Space::PackWindow);
    assert_eq!(found[0].row, Row::Header { pack });
    drop(store);
    let store = Store::open_read_only_tables(dir.path(), checking()).unwrap();
    assert_eq!(store.verify_windows().unwrap().findings.len(), 1);
}

#[test]
fn the_check_refuses_a_reverting_header_and_opens_a_header_with_another_state() {
    let dir = testing::fresh_dir("window-header-states");
    let pack = packed_in(dir.path());
    let reverting = Options {
        pack_revert: true,
        ..Options::default()
    };

    // A header in the state reverting refuses the open of the check, and
    // the message names the revert.
    {
        let store = Store::open_with(dir.path(), Options::default()).unwrap();
        forge_state(&store, pack, 1);
    }
    match Store::open_read_only_repairing(dir.path(), checking()) {
        Err(ZoeError::Format(message)) => {
            assert!(message.contains("zoe pack --revert"), "{message}");
            assert!(!message.contains("zoe scrub"), "{message}");
        }
        other => panic!("{:?}", other.map(|_| ())),
    }

    // A header whose frame reads and whose state byte is 2 does not read:
    // the writer opens refuse it, the check opens the store, and the scrub
    // names the header.
    {
        let store = Store::open_with(dir.path(), reverting.clone()).unwrap();
        forge_state(&store, pack, 2);
    }
    for options in [Options::default(), reverting] {
        match Store::open_with(dir.path(), options) {
            Err(ZoeError::Format(message)) => assert!(message.contains("zoe scrub"), "{message}"),
            other => panic!("{:?}", other.map(|_| ())),
        }
    }
    let store = Store::open_read_only_repairing(dir.path(), checking()).unwrap();
    assert_eq!(store.verify_windows().unwrap().findings.len(), 1);
    let found = faults(&store);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].row, Row::Header { pack });
    assert_eq!(
        found[0].problem,
        "the payload of the header does not decode"
    );
}

#[test]
fn after_the_close_the_rows_and_the_blob_files_are_gone_and_a_revert_is_refused() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let tids = scenario(&store);
    let files = blob_files(&vfs);
    store.pack(tids[4]).unwrap();
    assert_eq!(blob_files(&vfs), files);
    let packed = reads(&store, &tids);

    // Before its close time, the window stays.
    clock.advance(DAY - Duration::from_millis(1));
    let closed = store.close_windows().unwrap();
    assert!(closed.windows.is_empty(), "{closed:?}");
    assert_eq!(closed.rows, 0);
    assert_eq!(store.pack_windows().unwrap().len(), 1);

    // At its close time, a store opened without retention closes it all
    // the same.
    clock.advance(Duration::from_millis(1));
    drop(store);
    let store = open(&vfs, &clock, 0);
    let closed = store.close_windows().unwrap();
    assert_eq!(closed.windows, vec![tids[4]]);
    assert!(closed.rows > 0, "{closed:?}");
    assert!(store.pack_windows().unwrap().is_empty());
    assert!(testing::window_keys(&store).unwrap().is_empty());
    assert_eq!(
        blob_files(&vfs).len(),
        files.len() - 1,
        "the file of b at 1 goes"
    );
    assert_eq!(reads(&store, &tids), packed);
    assert!(refused(store.pack_revert(), None));
    // A second close finds nothing.
    let closed = store.close_windows().unwrap();
    assert!(closed.windows.is_empty() && closed.rows == 0, "{closed:?}");
}

#[test]
fn a_close_that_a_stop_ends_after_its_first_batch_opens_and_the_next_close_ends_it() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let options = Options {
        pack_retention: 1,
        pack_step: 10,
        pack_pause: Duration::ZERO,
        ..Options::default()
    };
    let store = Store::open_full(vfs.clone(), clock.clone(), options.clone()).unwrap();
    // Objects that nothing refers to, before the scenario: the pack moves
    // each of them into the window.
    let garbage: Vec<Step> = (100..400)
        .map(|oid| Step::Record(Oid(oid), record("garbage", &[])))
        .collect();
    commit(&store, &garbage);
    let tids = scenario(&store);
    let files = blob_files(&vfs);
    store.pack(tids[4]).unwrap();
    let packed = reads(&store, &tids);
    let rows: u64 = store.pack_windows().unwrap().iter().map(|w| w.rows).sum();
    assert!(rows > 300, "the window holds {rows} rows");
    clock.advance(DAY);

    // The stop runs after each write: the header, then each batch of 10
    // rows. It stops the close after its first batch of rows.
    let mut writes = 0;
    let stopped = store.close_windows_until(|| {
        writes += 1;
        writes == 2
    });
    assert!(matches!(stopped, Err(ZoeError::Closed)), "{stopped:?}");
    assert_eq!(writes, 2);
    let windows = store.pack_windows().unwrap();
    assert_eq!(windows.len(), 1, "{windows:?}");
    assert_eq!(windows[0].header, None);
    assert_eq!(windows[0].rows, rows - 10);
    // What a crash right after the stop leaves.
    let image = vfs.durable_copy();
    drop(store);

    // The store opens, and reads as packed.
    let store = Store::open_full(image.clone(), clock.clone(), options).unwrap();
    assert_eq!(reads(&store, &tids), packed);
    let windows = store.pack_windows().unwrap();
    assert_eq!(windows.len(), 1, "{windows:?}");
    assert_eq!(windows[0].rows, rows - 10);
    assert!(store.verify_windows().unwrap().findings.is_empty());

    // The next close ends the work: no header is left to remove.
    let closed = store.close_windows().unwrap();
    assert!(closed.windows.is_empty(), "{closed:?}");
    assert_eq!(closed.rows, rows - 10);
    assert!(store.pack_windows().unwrap().is_empty());
    assert!(testing::window_keys(&store).unwrap().is_empty());
    assert_eq!(
        blob_files(&image).len(),
        files.len() - 1,
        "the file of b at 1 goes"
    );
    assert_eq!(reads(&store, &tids), packed);
    assert!(refused(store.pack_revert(), None));
}

#[test]
fn a_pack_closes_the_windows_that_are_due_first() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let tids = scenario(&store);
    store.pack(tids[3]).unwrap();
    assert_eq!(store.pack_windows().unwrap().len(), 1);
    clock.advance(DAY);
    // The window at the fourth tid is due: the pack closes it, then opens
    // its own.
    let report = store.pack(tids[4]).unwrap();
    assert_eq!(report.window, Some(tids[4]));
    let windows = store.pack_windows().unwrap();
    assert_eq!(windows.len(), 1, "{windows:?}");
    assert_eq!(windows[0].pack, tids[4]);
    assert_eq!(windows[0].header.unwrap().watermark, tids[3]);
    // The revert gives back the second window and sets the watermark to
    // the first pack.
    store.pack_revert().unwrap();
    assert_eq!(store.pack_watermark().unwrap(), tids[3]);
    assert!(refused(store.pack_revert(), None));
}

#[test]
fn a_change_of_the_retention_changes_no_open_window() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 3);
    let tids = scenario(&store);
    store.pack(tids[4]).unwrap();
    let close = store.pack_windows().unwrap()[0].header.unwrap().close;
    assert_eq!(close, clock.millis() + 3 * DAY_MILLIS);
    drop(store);
    let store = open(&vfs, &clock, 1);
    clock.advance(DAY);
    assert!(store.close_windows().unwrap().windows.is_empty());
    assert_eq!(
        store.pack_windows().unwrap()[0].header.unwrap().close,
        close
    );
    // A pack at the same tid moves into the open window and keeps its
    // header.
    let key = window::header_key(tids[4]);
    let header = testing::read_window_frame(&store, &key).unwrap();
    store.pack(tids[4]).unwrap();
    let after = testing::read_window_frame(&store, &key).unwrap();
    assert_eq!(after, header);
}

#[test]
fn a_store_without_pack_retention_packs_as_before_and_holds_no_window() {
    for gc in [true, false] {
        let clock = ManualClock::new();
        let plain_vfs = MemVfs::new();
        let windowed_vfs = MemVfs::new();
        let options = |days| Options {
            pack_gc: gc,
            ..options(days)
        };
        let plain = Store::open_full(plain_vfs.clone(), clock.clone(), options(0)).unwrap();
        let windowed = Store::open_full(windowed_vfs.clone(), clock.clone(), options(1)).unwrap();
        let tids = scenario(&plain);
        scenario(&windowed);
        let files = blob_files(&plain_vfs);
        plain.pack(tids[4]).unwrap();
        windowed.pack(tids[4]).unwrap();
        // No table of the window, no row of it.
        let held = plain.stored_format().unwrap().unwrap().held;
        assert!(held.is_empty(), "gc {gc}: {held:?}");
        assert!(testing::window_keys(&plain).unwrap().is_empty());
        // The pack removed the blob file of b at 1.
        assert_eq!(blob_files(&plain_vfs).len(), files.len() - 1, "gc {gc}");
        // Every other row is the row of the pack with a window.
        let plain_walk = walk(&plain, &plain_vfs);
        let windowed_walk = walk(&windowed, &windowed_vfs);
        assert_eq!(plain_walk.frames, windowed_walk.frames, "gc {gc}");
        assert_eq!(plain_walk.index, windowed_walk.index, "gc {gc}");
        assert_eq!(plain_walk.objects, windowed_walk.objects, "gc {gc}");
        assert_eq!(plain_walk.watermark, windowed_walk.watermark, "gc {gc}");
        assert!(all_frames(&plain).iter().all(|f| f.0 != WINDOW_TAG));
    }
}

#[test]
fn the_pack_of_a_fork_keeps_its_window_in_the_overlay() {
    let clock = ManualClock::new();
    let base = open(&MemVfs::new(), &clock, 0);
    commit(&base, &[Step::Record(ROOT, record("root", &[]))]);
    let base_frames = all_frames(&base);
    let fork_vfs = MemVfs::new();
    let fork = base
        .fork_in(fork_vfs.clone(), clock.clone(), options(1))
        .unwrap();
    let tids = scenario(&fork);
    let before = walk(&fork, &fork_vfs);
    let report = fork.pack(tids[4]).unwrap();
    assert_eq!(report.window, Some(tids[4]), "{report:?}");
    assert_eq!(fork.pack_windows().unwrap().len(), 1);
    assert!(base.pack_windows().unwrap().is_empty());
    assert_eq!(all_frames(&base), base_frames);
    fork.pack_revert().unwrap();
    assert_eq!(walk(&fork, &fork_vfs), before);
}

#[test]
fn every_crash_image_of_a_pack_with_a_window_packs_again_and_reverts() {
    let clock = ManualClock::new();
    let built = MemVfs::new();
    let (tids, before, packed) = {
        let store = open(&built, &clock, 1);
        let tids = scenario(&store);
        let before = walk(&store, &built);
        // The reads of the packed store, from a copy.
        let copy = built.durable_copy();
        let packed = {
            let copy = open(&copy, &clock, 1);
            copy.pack(tids[4]).unwrap();
            reads(&copy, &tids)
        };
        (tids, before, packed)
    };
    let vfs = built.durable_copy();
    {
        let store = open(&vfs, &clock, 1);
        store.pack_in_batches(tids[4], 1, || {}).unwrap();
        vfs.mark("packed");
    }
    let images = vfs.crash_images();
    assert!(images.len() > 1);
    for image in &images {
        let image_vfs = image.vfs();
        let store = Store::open_full(image_vfs.clone(), clock.clone(), options(1))
            .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
        store.pack(tids[4]).unwrap();
        assert_eq!(reads(&store, &tids), packed, "{image:?}");
        store.pack_revert().unwrap();
        assert_eq!(walk(&store, &image_vfs), before, "{image:?}");
    }
}

#[test]
fn every_crash_image_of_a_revert_reverts_again() {
    let clock = ManualClock::new();
    let built = MemVfs::new();
    let before = {
        let store = open(&built, &clock, 1);
        let tids = scenario(&store);
        commit(&store, &[Step::Keep(A, tids[0])]);
        let before = walk(&store, &built);
        store.pack(tids[4]).unwrap();
        before
    };
    let vfs = built.durable_copy();
    {
        let store = open(&vfs, &clock, 1);
        store.pack_revert_in_batches(1).unwrap();
        vfs.mark("reverted");
    }
    let images = vfs.crash_images();
    assert!(images.len() > 1);
    let mut reverting = 0;
    for image in &images {
        let image_vfs = image.vfs();
        // A store whose revert started opens only for the revert.
        let store = match Store::open_full(image_vfs.clone(), clock.clone(), options(1)) {
            Ok(store) => store,
            Err(ZoeError::Format(message)) => {
                assert!(
                    message.contains("zoe pack --revert"),
                    "{image:?}: {message}"
                );
                reverting += 1;
                open_reverting(&image_vfs, &clock)
            }
            Err(e) => panic!("{image:?} does not open: {e}"),
        };
        match store.pack_revert() {
            Ok(_) => {}
            // The revert of the image was whole: no window is left.
            Err(ZoeError::Undo { oid: None, .. }) => {
                assert!(store.pack_windows().unwrap().is_empty(), "{image:?}");
            }
            Err(e) => panic!("{image:?}: {e}"),
        }
        assert_eq!(walk(&store, &image_vfs), before, "{image:?}");
    }
    assert!(reverting > 0, "no image in the state reverting");
}

#[test]
fn every_crash_image_of_a_close_closes_again() {
    let clock = ManualClock::new();
    let built = MemVfs::new();
    let (tids, packed, files) = {
        let store = open(&built, &clock, 1);
        let tids = scenario(&store);
        let files = blob_files(&built);
        store.pack(tids[4]).unwrap();
        (tids, reads(&store, &tids), files)
    };
    clock.advance(DAY);
    let vfs = built.durable_copy();
    {
        let store = open(&vfs, &clock, 1);
        let closed = store.close_windows_in_batches(1).unwrap();
        assert_eq!(closed.windows, vec![tids[4]]);
        vfs.mark("closed");
    }
    let images = vfs.crash_images();
    assert!(images.len() > 1);
    for image in &images {
        let image_vfs = image.vfs();
        let store = Store::open_full(image_vfs.clone(), clock.clone(), options(1))
            .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
        store.close_windows().unwrap();
        assert!(store.pack_windows().unwrap().is_empty(), "{image:?}");
        assert!(
            testing::window_keys(&store).unwrap().is_empty(),
            "{image:?}"
        );
        assert_eq!(blob_files(&image_vfs).len(), files.len() - 1, "{image:?}");
        assert_eq!(reads(&store, &tids), packed, "{image:?}");
        assert!(refused(store.pack_revert(), None), "{image:?}");
    }
}

/// Commit b, a blob, then drop it from the root. Return the two tids. The
/// first commit is the last one that syncs `blobs/tmp/`.
fn dropped_blob(store: &Store) -> [Tid; 2] {
    let t1 = commit(
        store,
        &[
            Step::Record(ROOT, record("root", &[A, B])),
            Step::Record(A, record("a1", &[])),
            Step::Blob(B, FIRST),
        ],
    );
    let t2 = commit(store, &[Step::Record(ROOT, record("root", &[A]))]);
    [t1, t2]
}

/// The name of the blob file of `oid` at `tid`.
fn blob_name(oid: Oid, tid: Tid) -> String {
    let levels: String = oid.0.to_be_bytes().map(|b| format!("0x{b:02x}/")).concat();
    format!("blobs/{levels}{:#018x}.blob", tid.0)
}

/// The name of the intent file of the commit at `tid`.
fn intent_name(tid: Tid) -> String {
    format!("blobs/tmp/{:#018x}.intent", tid.0)
}

/// The files of `vfs` after a power loss now, which loses each operation
/// without a sync. The intent file of the commit of b at `tid` is back: no
/// sync covers its removal.
fn power_loss(vfs: &MemVfs, tid: Tid) -> MemVfs {
    let image = vfs.crash_now(|_| 0);
    let names = image.names();
    assert!(names.contains(&intent_name(tid)), "{names:?}");
    assert!(names.contains(&blob_name(B, tid)), "{names:?}");
    image
}

/// Check that an open of `vfs` removed the intent file of `tid` and kept
/// the blob file of b at `tid`.
fn check_kept_file(vfs: &MemVfs, tid: Tid) {
    let names = vfs.names();
    assert!(!names.contains(&intent_name(tid)), "{names:?}");
    assert!(names.contains(&blob_name(B, tid)), "{names:?}");
}

#[test]
fn the_open_after_a_power_loss_keeps_the_blob_file_of_a_window() {
    for key in [None, Some(WrappingKey::from_bytes([7; 32]))] {
        let sealed = key.is_some();
        let options = Options {
            encryption_key: key,
            ..options(1)
        };
        let clock = ManualClock::new();
        let vfs = MemVfs::new();
        let store = Store::open_full(vfs.clone(), clock.clone(), options.clone()).unwrap();
        let [t1, t2] = dropped_blob(&store);
        assert_eq!(store.pack(t2).unwrap().window, Some(t2));
        assert!(matches!(store.load_blob(B, t1), Ok(None)));
        let image = power_loss(&vfs, t1);
        drop(store);

        let store = Store::open_full(image.clone(), clock.clone(), options).unwrap();
        check_kept_file(&image, t1);
        store
            .pack_revert()
            .unwrap_or_else(|e| panic!("sealed {sealed}: {e}"));
        assert_eq!(read_blob(&store, B, t1).unwrap(), FIRST, "sealed {sealed}");
    }
}

#[test]
fn the_open_finds_the_blob_record_in_the_second_of_two_windows() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let t1 = commit(
        &store,
        &[
            Step::Record(ROOT, record("root", &[A, B])),
            Step::Record(A, record("a1", &[])),
            Step::Blob(B, FIRST),
        ],
    );
    // The first pack moves a, and the second one moves b.
    let t2 = commit(&store, &[Step::Record(ROOT, record("root", &[B]))]);
    store.pack(t2).unwrap();
    assert!(matches!(store.load_blob(B, t1), Ok(Some(_))));
    let t3 = commit(&store, &[Step::Record(ROOT, record("root", &[]))]);
    store.pack(t3).unwrap();
    assert!(matches!(store.load_blob(B, t1), Ok(None)));
    let image = power_loss(&vfs, t1);
    drop(store);

    let store = open(&image, &clock, 1);
    assert_eq!(store.pack_windows().unwrap().len(), 2);
    check_kept_file(&image, t1);
    assert_eq!(store.pack_revert().unwrap().pack, t3);
    assert_eq!(read_blob(&store, B, t1).unwrap(), FIRST);
}

#[test]
fn the_open_keeps_the_blob_file_of_a_kept_revision_in_a_window() {
    let clock = ManualClock::new();
    let vfs = MemVfs::new();
    let store = open(&vfs, &clock, 1);
    let [t1, t2] = dropped_blob(&store);
    // The first pack moves b into `pack_kept`. After the release of its
    // mark, the second pack moves the kept revision into its window.
    commit(&store, &[Step::Keep(B, t1)]);
    assert_eq!(store.pack(t2).unwrap().kept, 1);
    let released = commit(&store, &[Step::Release(B, t1)]);
    store.pack(released).unwrap();
    assert!(store.kept_revisions(None, 10).unwrap().is_empty());
    let image = power_loss(&vfs, t1);
    drop(store);

    let store = open(&image, &clock, 1);
    check_kept_file(&image, t1);
    assert_eq!(store.pack_revert().unwrap().pack, released);
    assert_eq!(store.kept_revisions(None, 10).unwrap().len(), 1);
    assert_eq!(read_blob(&store, B, t1).unwrap(), FIRST);
}

#[test]
fn the_open_of_a_fork_keeps_the_blob_file_of_its_window() {
    let clock = ManualClock::new();
    let base = open(&MemVfs::new(), &clock, 0);
    commit(&base, &[Step::Record(ROOT, record("root", &[]))]);
    let vfs = MemVfs::new();
    let fork = base
        .fork_in(vfs.clone(), clock.clone(), options(1))
        .unwrap();
    let [t1, t2] = dropped_blob(&fork);
    assert_eq!(fork.pack(t2).unwrap().window, Some(t2));
    let image = power_loss(&vfs, t1);
    drop(fork);

    let fork = base
        .fork_in(image.clone(), clock.clone(), options(1))
        .unwrap();
    check_kept_file(&image, t1);
    fork.pack_revert().unwrap();
    assert_eq!(read_blob(&fork, B, t1).unwrap(), FIRST);
}

#[test]
fn the_close_removes_the_blob_file_that_the_open_kept() {
    // A row that does not read counts as a blob record at the open, and
    // the close takes its blob file.
    for damaged in [false, true] {
        let clock = ManualClock::new();
        let vfs = MemVfs::new();
        let store = open(&vfs, &clock, 1);
        let [t1, t2] = dropped_blob(&store);
        store.pack(t2).unwrap();
        if damaged {
            let row = format::record_key(B, t1);
            let key = window::row_key(KeySpace::Records, t2, &row).unwrap();
            let mut frame = testing::read_window_frame(&store, &key).unwrap();
            let last = frame.len() - 1;
            frame[last] ^= 0x01;
            testing::write_window_frame(&store, &key, Some(&frame)).unwrap();
        }
        let image = power_loss(&vfs, t1);
        drop(store);

        let store = open(&image, &clock, 1);
        check_kept_file(&image, t1);
        clock.advance(DAY);
        assert_eq!(store.close_windows().unwrap().windows, vec![t2]);
        assert!(testing::window_keys(&store).unwrap().is_empty());
        let files = blob_files(&image);
        assert!(files.is_empty(), "damaged {damaged}: {files:?}");
    }
}

#[test]
fn the_open_removes_a_blob_file_that_no_record_and_no_window_names() {
    let clock = ManualClock::new();
    let built = MemVfs::new();
    // One commit writes b and d, two blobs. The window of the first pack
    // holds b.
    let (t1, t3) = {
        let store = open(&built, &clock, 1);
        let t1 = commit(
            &store,
            &[
                Step::Record(ROOT, record("root", &[B, D])),
                Step::Blob(B, FIRST),
                Step::Blob(D, SECOND),
            ],
        );
        let t2 = commit(&store, &[Step::Record(ROOT, record("root", &[D]))]);
        store.pack(t2).unwrap();
        let t3 = commit(&store, &[Step::Record(ROOT, record("root", &[]))]);
        (t1, t3)
    };
    // The second pack has no retention: it removes d for good.
    let vfs = built.durable_copy();
    {
        let store = open(&vfs, &clock, 0);
        assert_eq!(store.pack(t3).unwrap().window, None);
        vfs.mark("packed");
    }
    let (b, d) = (blob_name(B, t1), blob_name(D, t1));
    let mut removed = 0;
    for image in &vfs.crash_images() {
        let image_vfs = image.vfs();
        let before = image_vfs.names().contains(&d);
        let store = Store::open_full(image_vfs.clone(), clock.clone(), options(0))
            .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
        let names = image_vfs.names();
        assert!(names.contains(&b), "{image:?}");
        let recorded = store.load_blob(D, t1).unwrap().is_some();
        assert_eq!(names.contains(&d), recorded, "{image:?}");
        removed += usize::from(before && !recorded);
    }
    assert!(removed > 0, "no image with a blob file to remove");
}
