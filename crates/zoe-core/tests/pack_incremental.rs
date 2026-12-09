//! Acceptance test of the pack in steps (ADR 0066, section 8; F26).
//!
//! - On generated stores, with and without garbage collection, with blobs,
//!   text deltas, marks and a retention window, the store after a pack in
//!   steps at a tid equals, row for row, the store after a full pack at
//!   that tid: every frame of every table, the windows included, the keys
//!   of the two indexes, the blob files, the object count, the pack
//!   watermark and the last tid. The two reports are equal too. One field
//!   is left out: a transaction row moves into the window with the oid
//!   count that the batches before it left, so that count depends on the
//!   size of the batches, also in a full pack. A revert counts the records
//!   of the row again (ADR 0066), so the walk keeps the row without it.
//! - With writers that commit, link and unlink objects during a pack in
//!   steps, every object that a reader at or after the pack tid can reach
//!   still loads.
//! - A writer with a view of before the pack tid links, between two steps,
//!   objects that no reader at the pack tid reaches and that the pack has
//!   begun to remove. Each object that it linked while its newest record
//!   was there stays, with the objects that it holds: the mark of the
//!   noted finishes before each step keeps them.
//! - No step holds the commit sequencer for more rows than its bound: the
//!   test hook of the steps counts the rows of each step under the commit
//!   sequencer. The clear deltas are the one exception: the last step of
//!   the deltas holds each one, as ADR 0025 says.
//! - A pack stopped after each step, and started again, also after a
//!   reopen of the store, ends with the store of a full pack.
//! - The crash simulation at each point of a pack in steps, between the
//!   steps and inside them, leaves a store that opens, and a pack at the
//!   same tid then ends with the store of a full pack.
//!
//! The generated stores run on a `ManualClock`, so two stores of one
//! history have the same tids and the same headers of windows.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use support::Rng;
use zoe_core::testing::format::{KeySpace, decode_frame, window};
use zoe_core::testing::{self, ManualClock, StepKind};
use zoe_core::vfs::{MemVfs, Vfs};
use zoe_core::{Flavour, Oid, Options, PackReport, Store, Tid, Txn, ZoeError};

const ROOT: Oid = Oid(0);
const TEXT: &str = "SearchableText";
const TITLE: &str = "Title";
const OWNER: &str = "versions";
const DAY: Duration = Duration::from_secs(86_400);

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

/// Return the oids that a record of `record` refers to. The titles hold
/// no `C\x08`, so each one starts a reference.
fn refs_of(data: &[u8]) -> Vec<Oid> {
    let mut refs = Vec::new();
    let mut at = 0;
    while let Some(found) = data[at..].windows(2).position(|w| w == b"C\x08") {
        let start = at + found + 2;
        let bytes: [u8; 8] = data[start..start + 8].try_into().unwrap();
        refs.push(Oid(u64::from_be_bytes(bytes)));
        at = start + 8;
    }
    refs
}

/// The pickle of a blob record.
fn blob_record() -> Vec<u8> {
    let mut p = b"\x80\x03".to_vec();
    global(&mut p, "ZODB.blob", "Blob");
    p.extend_from_slice(b".\x80\x03}.");
    p
}

fn store_blob(store: &Store, txn: &mut Txn<&Store>, oid: Oid, serial: Tid, bytes: &[u8]) {
    let mut file = store.new_blob_file().unwrap();
    file.write_all(bytes).unwrap();
    txn.store_blob(oid, serial, &blob_record(), file).unwrap();
}

fn options(gc: bool, days: u64, step: usize, pause: Duration) -> Options {
    Options {
        pack_gc: gc,
        pack_retention: days,
        pack_step: step,
        pack_pause: pause,
        ..Options::default()
    }
}

/// What the generator knows of a store that it writes.
#[derive(Default)]
struct Model {
    /// The serial of each oid that has a record, a deletion included.
    serials: BTreeMap<Oid, Tid>,
    /// The objects whose newest record is not a deletion, but the root and
    /// the catalogs, with their references.
    live: BTreeMap<Oid, Vec<Oid>>,
    /// The objects that hold a blob.
    blobs: BTreeSet<Oid>,
    /// Each revision that is not a deletion, and that no pack removed.
    revisions: Vec<(Oid, Tid)>,
    /// The marks that a commit set and no commit released.
    marks: BTreeSet<(Oid, Tid)>,
    /// The rids of each catalog with a live text.
    texts: BTreeMap<Oid, BTreeSet<i32>>,
    /// The number of texts and titles so far, so each one is new.
    count: u64,
}

impl Model {
    fn serial(&self, oid: Oid) -> Tid {
        self.serials.get(&oid).copied().unwrap_or(Tid::ZERO)
    }

    fn name(&mut self, what: &str) -> String {
        self.count += 1;
        format!("{what}-{}", self.count)
    }

    /// Return up to `n` oids of the live objects, chosen by `rng`.
    fn pick(&self, rng: &mut Rng, n: usize) -> Vec<Oid> {
        let live: Vec<Oid> = self.live.keys().copied().collect();
        if live.is_empty() {
            return Vec::new();
        }
        let mut chosen: Vec<Oid> = (0..n).map(|_| live[rng.below(live.len())]).collect();
        chosen.sort();
        chosen.dedup();
        chosen
    }
}

/// The catalog that the root reaches, and one that no record reaches.
struct Catalogs {
    linked: Oid,
    orphan: Oid,
}

/// Write `commits` generated commits into `store`. The root always holds
/// the linked catalog. A commit writes records, blobs, deletions, texts,
/// unindexes, clears, marks and releases, or only a namespace row.
fn generate(store: &Store, model: &mut Model, rng: &mut Rng, cats: &Catalogs, commits: usize) {
    for _ in 0..commits {
        let before = Tid(store.last_transaction().0 + 1);
        let mut txn = store.tpc_begin(b"someone", b"generated", b"").unwrap();
        let mut stored: BTreeSet<Oid> = BTreeSet::new();
        let mut records: Vec<(Oid, Vec<Oid>)> = Vec::new();
        let mut deleted: Vec<Oid> = Vec::new();
        let mut blobs: Vec<Oid> = Vec::new();
        let mut keeps: Vec<(Oid, Tid)> = Vec::new();
        let mut releases: Vec<(Oid, Tid)> = Vec::new();
        if rng.below(10) == 0 {
            // A commit of a namespace only: its row keeps no record.
            let value = model.name("value");
            txn.kv_set(Flavour::Durable, "settings", b"key", value.as_bytes(), None)
                .unwrap();
        } else {
            // New objects, each linked from the root or from a live object.
            for _ in 0..1 + rng.below(3) {
                let oid = store.new_oid().unwrap();
                let n = rng.below(3);
                let refs = model.pick(rng, n);
                let title = model.name("new");
                txn.store(oid, Tid::ZERO, &record(&title, &refs)).unwrap();
                stored.insert(oid);
                records.push((oid, refs));
            }
            // Changes of live objects: new references, or fewer.
            let n = 1 + rng.below(3);
            for oid in model.pick(rng, n) {
                if stored.contains(&oid) || model.blobs.contains(&oid) {
                    continue;
                }
                let n = rng.below(4);
                let mut refs = model.pick(rng, n);
                refs.extend(records.iter().map(|(new, _)| *new).take(rng.below(2)));
                let title = model.name("change");
                txn.store(oid, model.serial(oid), &record(&title, &refs))
                    .unwrap();
                stored.insert(oid);
                records.push((oid, refs));
            }
            // The root links a part of the live objects, the new ones and
            // the linked catalog.
            if rng.below(3) == 0 || !model.serials.contains_key(&ROOT) {
                let n = 2 + rng.below(6);
                let mut refs = model.pick(rng, n);
                refs.extend(records.iter().map(|(new, _)| *new));
                refs.push(cats.linked);
                if !model.serials.contains_key(&cats.linked) {
                    let title = model.name("catalog");
                    txn.store(cats.linked, Tid::ZERO, &record(&title, &[]))
                        .unwrap();
                    stored.insert(cats.linked);
                    records.push((cats.linked, Vec::new()));
                }
                let title = model.name("root");
                txn.store(ROOT, model.serial(ROOT), &record(&title, &refs))
                    .unwrap();
                stored.insert(ROOT);
                records.push((ROOT, refs));
            }
            // A blob, new or changed.
            if rng.below(4) == 0 {
                let oid = match model.blobs.iter().nth(rng.below(model.blobs.len() + 1)) {
                    Some(&oid) if !stored.contains(&oid) => oid,
                    _ => store.new_oid().unwrap(),
                };
                let bytes = model.name("blob");
                store_blob(store, &mut txn, oid, model.serial(oid), bytes.as_bytes());
                stored.insert(oid);
                blobs.push(oid);
            }
            // A deletion of a live object.
            if rng.below(8) == 0
                && let Some(&oid) = model.pick(rng, 1).first()
                && !stored.contains(&oid)
            {
                txn.delete(oid, model.serial(oid)).unwrap();
                stored.insert(oid);
                deleted.push(oid);
            }
            // The texts of both catalogs.
            for catalog in [cats.linked, cats.orphan] {
                if rng.below(2) == 0 {
                    let rid = rng.below(6) as i32;
                    let index = if rng.below(3) == 0 { TITLE } else { TEXT };
                    let words = model.name("words");
                    txn.text_set(catalog, index, rid, "en", &words, before)
                        .unwrap();
                    model.texts.entry(catalog).or_default().insert(rid);
                } else if rng.below(4) == 0
                    && let Some(&rid) = model.texts.get(&catalog).and_then(|rids| rids.first())
                {
                    txn.text_unindex(catalog, TEXT, rid, before).unwrap();
                    txn.text_unindex(catalog, TITLE, rid, before).unwrap();
                    model.texts.get_mut(&catalog).unwrap().remove(&rid);
                } else if rng.below(12) == 0 {
                    txn.text_clear(catalog, TITLE).unwrap();
                }
            }
        }
        // A mark on a revision, or a release of a mark.
        if rng.below(5) == 0 && !model.revisions.is_empty() {
            let revision = model.revisions[rng.below(model.revisions.len())];
            if !stored.contains(&revision.0) {
                txn.keep(revision.0, Some(revision.1), OWNER).unwrap();
                keeps.push(revision);
            }
        }
        if rng.below(7) == 0
            && let Some(&mark) = model.marks.iter().nth(rng.below(model.marks.len().max(1)))
        {
            txn.release(mark.0, mark.1, OWNER).unwrap();
            releases.push(mark);
        }
        if let Err(error) = txn.vote() {
            let serials: Vec<_> = stored.iter().map(|&oid| (oid, model.serial(oid))).collect();
            let current: Vec<_> = stored
                .iter()
                .map(|&oid| (oid, store.load(oid).ok().map(|r| r.1)))
                .collect();
            panic!(
                "{error}: records {records:?}, deleted {deleted:?}, blobs {blobs:?}, serials {serials:?}, current {current:?}"
            );
        }
        let tid = txn.finish().unwrap();
        for (oid, refs) in records {
            model.serials.insert(oid, tid);
            model.revisions.push((oid, tid));
            if oid != ROOT && oid != cats.linked {
                model.live.insert(oid, refs);
            }
        }
        for oid in blobs {
            model.serials.insert(oid, tid);
            model.revisions.push((oid, tid));
            model.blobs.insert(oid);
            model.live.insert(oid, Vec::new());
        }
        for oid in deleted {
            model.serials.insert(oid, tid);
            model.live.remove(&oid);
            model.blobs.remove(&oid);
        }
        model.marks.extend(keeps);
        for mark in releases {
            model.marks.remove(&mark);
        }
    }
}

/// The settings of one generated store.
#[derive(Clone, Copy, Debug)]
struct Shape {
    seed: u64,
    gc: bool,
    days: u64,
    /// Close the window of the first pack before the pack under test, so
    /// that pack starts with a close.
    close_first: bool,
}

/// A generated store: its durable bytes, its clock and the pack tid.
struct Built {
    vfs: MemVfs,
    clock: ManualClock,
    tid: Tid,
    shape: Shape,
}

impl Built {
    /// Open a durable copy of the store with steps of `step` rows and a
    /// pause of `pause`. Return the store and its files.
    fn open(&self, step: usize, pause: Duration) -> (Store, MemVfs) {
        let vfs = self.vfs.durable_copy();
        let options = options(self.shape.gc, self.shape.days, step, pause);
        let store = Store::open_full(vfs.clone(), self.clock.clone(), options).unwrap();
        (store, vfs)
    }
}

/// Generate the store of `shape` with 25 commits before the first pack, 30
/// before the pack tid and 6 after it.
fn build(shape: Shape) -> Built {
    build_with(shape, [25, 30, 6])
}

/// Generate the store of `shape`: `commits[0]` commits, a first full pack,
/// which moves marked revisions into `pack_kept` and opens a window when
/// the shape has a retention, releases, `commits[1]` more commits, then the
/// pack tid and `commits[2]` commits after it.
fn build_with(shape: Shape, commits: [usize; 3]) -> Built {
    let vfs = MemVfs::new();
    let clock = ManualClock::new();
    let mut rng = Rng::new(shape.seed);
    let mut model = Model::default();
    let store = Store::open_full(
        vfs.clone(),
        clock.clone(),
        options(shape.gc, shape.days, 1000, Duration::ZERO),
    )
    .unwrap();
    let cats = Catalogs {
        linked: store.new_oid().unwrap(),
        orphan: store.new_oid().unwrap(),
    };
    generate(&store, &mut model, &mut rng, &cats, commits[0]);
    let first = store.last_transaction();
    store.pack_full(first).unwrap();
    // The objects that the first pack removed whole have no record now.
    let gone: Vec<Oid> = model
        .serials
        .keys()
        .copied()
        .filter(|&oid| !matches!(store.load_before(oid, Tid::MAX), Ok(Some(_))))
        .collect();
    for oid in gone {
        model.serials.remove(&oid);
        model.live.remove(&oid);
        model.blobs.remove(&oid);
    }
    // The records that the first pack removed cannot take a mark.
    let revisions = std::mem::take(&mut model.revisions);
    model.revisions = revisions
        .into_iter()
        .filter(|&(oid, tid)| store.load_serial(oid, tid).is_ok() && model.serial(oid) == tid)
        .collect();
    generate(&store, &mut model, &mut rng, &cats, commits[1]);
    let tid = store.last_transaction();
    generate(&store, &mut model, &mut rng, &cats, commits[2]);
    if shape.close_first {
        clock.advance(DAY * u32::try_from(shape.days + 1).unwrap());
    }
    drop(store);
    Built {
        vfs: vfs.durable_copy(),
        clock,
        tid,
        shape,
    }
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

fn file_bytes(vfs: &MemVfs, name: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    vfs.read_file(name)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

/// A walk of a store: every frame of its tables, as stored, the rows of
/// the windows included; the keys of its two indexes; the blob files with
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
    Walk {
        frames: testing::stored_frames(store)
            .unwrap()
            .into_iter()
            .map(|frame| {
                let bytes = without_oid_count(frame.space, &frame.key, frame.frame);
                (frame.space.tag(), frame.key, bytes)
            })
            .collect(),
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

/// Return the frame of a row as `walk` compares it: a transaction row of a
/// window gives its payload with an oid count of 0, and every other row its
/// frame as stored.
fn without_oid_count(space: KeySpace, key: &[u8], frame: Vec<u8>) -> Vec<u8> {
    if space != KeySpace::PackWindow {
        return frame;
    }
    let Some((KeySpace::Txns, _, inner_key)) = window::split_row_key(key) else {
        return frame;
    };
    let outer = decode_frame(space, key, &frame).unwrap();
    let inner = decode_frame(KeySpace::Txns, inner_key, &outer.data).unwrap();
    // The payload of a transaction row: the status byte, then the oid
    // count in 8 bytes.
    let mut payload = inner.data.into_owned();
    payload[1..9].fill(0);
    payload
}

/// Tell the first difference of two walks, for a message.
fn difference(a: &Walk, b: &Walk) -> String {
    let left: BTreeSet<_> = a.frames.iter().collect();
    let right: BTreeSet<_> = b.frames.iter().collect();
    let only_a: Vec<_> = left
        .difference(&right)
        .map(|f| (f.0, &f.1))
        .take(3)
        .collect();
    let only_b: Vec<_> = right
        .difference(&left)
        .map(|f| (f.0, &f.1))
        .take(3)
        .collect();
    format!(
        "frames only in the first: {only_a:?}; only in the second: {only_b:?}; \
         index equal: {}; blobs equal: {}; objects {:?} {:?}; watermark {:?} {:?}",
        a.index == b.index,
        a.blobs == b.blobs,
        a.objects,
        b.objects,
        a.watermark,
        b.watermark,
    )
}

/// The full pack of `built` at its tid: its walk and its report.
fn full_pack(built: &Built) -> (Walk, PackReport) {
    let (store, vfs) = built.open(1000, Duration::ZERO);
    let report = store.pack_full(built.tid).unwrap();
    (walk(&store, &vfs), report)
}

/// The shapes of the generated stores.
fn shapes() -> Vec<Shape> {
    let mut shapes = Vec::new();
    for seed in [1, 2, 3] {
        for gc in [true, false] {
            shapes.push(Shape {
                seed,
                gc,
                days: 0,
                close_first: false,
            });
        }
    }
    for (seed, close_first) in [(4, false), (5, true)] {
        for gc in [true, false] {
            shapes.push(Shape {
                seed,
                gc,
                days: 7,
                close_first,
            });
        }
    }
    shapes
}

#[test]
fn a_pack_in_steps_leaves_the_rows_of_a_full_pack() {
    for shape in shapes() {
        let built = build(shape);
        let (full, full_report) = full_pack(&built);
        assert!(full_report.records > 0, "{shape:?}: {full_report:?}");
        for (step, pause) in [
            (1, Duration::ZERO),
            (3, Duration::from_millis(1)),
            (100, Duration::from_millis(2)),
        ] {
            let (store, vfs) = built.open(step, pause);
            let report = store.pack(built.tid).unwrap();
            let steps = walk(&store, &vfs);
            assert_eq!(report, full_report, "{shape:?}, a step of {step}");
            assert!(
                steps == full,
                "{shape:?}, a step of {step}: {}",
                difference(&steps, &full)
            );
        }
    }
}

#[test]
fn the_generated_stores_hold_what_the_steps_must_move() {
    // The comparison above means something only when the packs remove
    // rows of each kind: records, blobs, deltas, kept revisions and rows
    // of a window, and the close of a due window.
    let mut seen = PackReport::default();
    let mut windows = 0;
    let mut closed = false;
    for shape in shapes() {
        let built = build(shape);
        let (store, _) = built.open(5, Duration::ZERO);
        let before: Vec<Tid> = store
            .pack_windows()
            .unwrap()
            .iter()
            .map(|w| w.pack)
            .collect();
        let report = store.pack(built.tid).unwrap();
        let after = store.pack_windows().unwrap();
        if shape.close_first
            && !before.is_empty()
            && after.iter().all(|w| !before.contains(&w.pack))
        {
            closed = true;
        }
        windows += after.iter().filter(|w| w.rows > 0).count();
        seen.records += report.records;
        seen.blobs += report.blobs;
        seen.objects += report.objects;
        seen.text_deltas += report.text_deltas;
        seen.clear_deltas += report.clear_deltas;
        seen.kept += report.kept;
    }
    assert!(seen.records > 0 && seen.objects > 0, "{seen:?}");
    assert!(seen.blobs > 0, "{seen:?}");
    assert!(seen.text_deltas > 0 && seen.clear_deltas > 0, "{seen:?}");
    assert!(seen.kept > 0, "{seen:?}");
    assert!(windows > 0, "no window holds rows");
    assert!(closed, "no pack started with a close");
}

/// The rows of each step that the hook of the steps counted, by kind.
#[derive(Clone, Default)]
struct Counted(Arc<Mutex<Vec<(StepKind, usize)>>>);

impl Counted {
    fn watch(&self, store: &Store) {
        let steps = Arc::clone(&self.0);
        testing::watch_pack_steps(
            store,
            Some(Arc::new(move |kind, rows| {
                steps.lock().unwrap().push((kind, rows));
            })),
        );
    }

    fn take(&self) -> Vec<(StepKind, usize)> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

/// Tell if the rows of a step of `kind` have the bound of a step. The
/// clear deltas and the headers of the due windows have none.
fn bounded(kind: StepKind) -> bool {
    !matches!(kind, StepKind::Clears | StepKind::Headers)
}

#[test]
fn no_step_holds_the_commit_sequencer_for_more_than_its_bound() {
    for shape in shapes() {
        let built = build(shape);
        for step in [1, 4, 100] {
            let (store, _) = built.open(step, Duration::ZERO);
            let counted = Counted::default();
            counted.watch(&store);
            let report = store.pack(built.tid).unwrap();
            let steps = counted.take();
            for &(kind, rows) in &steps {
                if bounded(kind) {
                    assert!(
                        rows <= step,
                        "{shape:?}: a step of {rows} {kind:?} over {step}"
                    );
                }
            }
            // The hook saw every record that the pack removed or moved, and
            // every kept revision that it swept.
            let records: usize = steps
                .iter()
                .filter(|(kind, _)| matches!(kind, StepKind::Records | StepKind::Kept))
                .map(|&(_, rows)| rows)
                .sum();
            assert_eq!(records as u64, report.records + report.kept, "{shape:?}");
            // The records go in as many steps as the bound needs.
            let total: usize = steps
                .iter()
                .filter(|(kind, _)| *kind == StepKind::Records)
                .map(|&(_, rows)| rows)
                .sum();
            let record_steps = steps
                .iter()
                .filter(|&&(kind, rows)| kind == StepKind::Records && rows > 0)
                .count();
            assert!(
                record_steps >= total.div_ceil(step),
                "{shape:?}: {record_steps} steps for {total} records"
            );
        }
    }
}

#[test]
fn the_default_steps_hold_100_rows_and_the_full_pack_1000() {
    // Garbage enough for several steps of each size.
    let vfs = MemVfs::new();
    let clock = ManualClock::new();
    let store = Store::open_full(vfs.clone(), clock.clone(), Options::default()).unwrap();
    for _ in 0..3 {
        let mut txn = store.tpc_begin(b"", b"garbage", b"").unwrap();
        for _ in 0..1_000 {
            let oid = store.new_oid().unwrap();
            txn.store(oid, Tid::ZERO, &record("garbage", &[])).unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
    }
    testing::commit(&store, ROOT, Tid::ZERO, &record("root", &[]));
    let tid = store.last_transaction();
    drop(store);

    let mut largest = BTreeMap::new();
    for full in [false, true] {
        let copy = vfs.durable_copy();
        let store = Store::open_full(copy, clock.clone(), Options::default()).unwrap();
        let counted = Counted::default();
        counted.watch(&store);
        let report = if full {
            store.pack_full(tid).unwrap()
        } else {
            store.pack(tid).unwrap()
        };
        assert_eq!(report.records, 3_000, "{report:?}");
        let steps = counted.take();
        let most = steps
            .iter()
            .filter(|(kind, _)| *kind == StepKind::Records)
            .map(|&(_, rows)| rows)
            .max()
            .unwrap();
        largest.insert(full, most);
    }
    assert_eq!(largest[&false], 100);
    assert_eq!(largest[&true], 1_000);
}

#[test]
fn a_pack_stopped_after_each_step_and_started_again_leaves_the_rows_of_a_full_pack() {
    for shape in shapes() {
        let built = build(shape);
        let (full, _) = full_pack(&built);
        let vfs = built.vfs.durable_copy();
        let open = || {
            let options = options(shape.gc, shape.days, 3, Duration::ZERO);
            Store::open_full(vfs.clone(), built.clock.clone(), options).unwrap()
        };
        let mut store = open();
        let mut packs = 0;
        loop {
            packs += 1;
            assert!(packs < 10_000, "{shape:?}: the packs make no progress");
            // Each pack stops after its first step.
            match store.pack_until(built.tid, || true) {
                Ok(_) => break,
                Err(ZoeError::Closed) => {}
                Err(error) => panic!("{shape:?}: {error}"),
            }
            // A pack keeps nothing across a restart: every third pack
            // starts on a store opened again.
            if packs % 3 == 0 {
                drop(store);
                store = open();
            }
        }
        assert!(packs > 3, "{shape:?}: {packs} packs");
        let again = walk(&store, &vfs);
        assert!(
            again == full,
            "{shape:?}, {packs} packs: {}",
            difference(&again, &full)
        );
    }
}

#[test]
fn every_crash_image_of_a_pack_in_steps_packs_again_to_the_rows_of_a_full_pack() {
    for shape in [
        Shape {
            seed: 11,
            gc: true,
            days: 0,
            close_first: false,
        },
        Shape {
            seed: 12,
            gc: false,
            days: 7,
            close_first: true,
        },
    ] {
        // A small store: each of the some 6,000 crash images of a shape
        // opens, packs and walks a store.
        let built = build_with(shape, [2, 3, 1]);
        let (full, _) = full_pack(&built);
        // The crash images cover the pack, not the commits before it.
        let vfs = built.vfs.durable_copy();
        {
            let options = options(shape.gc, shape.days, 3, Duration::ZERO);
            let store = Store::open_full(vfs.clone(), built.clock.clone(), options).unwrap();
            store.pack(built.tid).unwrap();
            vfs.mark("packed");
        }
        let images = vfs.crash_images();
        assert!(
            images.len() > 10,
            "{shape:?}: {} crash images",
            images.len()
        );
        for image in &images {
            let copy = image.vfs();
            let options = options(shape.gc, shape.days, 3, Duration::ZERO);
            let store = Store::open_full(copy.clone(), built.clock.clone(), options)
                .unwrap_or_else(|e| panic!("{shape:?}, {image:?} does not open: {e}"));
            store
                .pack(built.tid)
                .unwrap_or_else(|e| panic!("{shape:?}, {image:?} does not pack: {e}"));
            let again = walk(&store, &copy);
            assert!(
                again == full,
                "{shape:?}, {image:?}: {}",
                difference(&again, &full)
            );
        }
    }
}

/// Return each oid that a reader at `tid` reaches from the root, with the
/// record that it reads, or the error of an oid that does not load.
fn reach(store: &Store, tid: Tid) -> Result<BTreeMap<Oid, Vec<u8>>, String> {
    let before = Tid(tid.0 + 1);
    let mut seen = BTreeMap::new();
    let mut todo = vec![ROOT];
    while let Some(oid) = todo.pop() {
        if seen.contains_key(&oid) {
            continue;
        }
        let data = match store.load_before(oid, before) {
            Ok(Some(record)) => record.data,
            Ok(None) => return Err(format!("{oid:?} at {tid:?} is gone")),
            Err(error) => return Err(format!("{oid:?} at {tid:?}: {error}")),
        };
        todo.extend(refs_of(&data));
        seen.insert(oid, data);
    }
    Ok(seen)
}

/// One writer during the pack: it reads the graph as it is now, then
/// links an object that it reached into another one, unlinks one, or
/// creates a new object and links it. A conflict tries again.
fn write_once(store: &Store, rng: &mut Rng, name: &str) -> Option<Tid> {
    let reached = reach(store, store.last_transaction()).ok()?;
    let oids: Vec<Oid> = reached.keys().copied().collect();
    let holder = oids[rng.below(oids.len())];
    let (data, serial) = store.load(holder).ok()?;
    let mut refs = refs_of(&data);
    let mut txn = store.tpc_begin(b"writer", name.as_bytes(), b"").unwrap();
    match rng.below(3) {
        0 => refs.push(oids[rng.below(oids.len())]),
        1 if !refs.is_empty() => {
            refs.remove(rng.below(refs.len()));
        }
        _ => {
            let new = store.new_oid().unwrap();
            let target = oids[rng.below(oids.len())];
            txn.store(new, Tid::ZERO, &record(name, &[target])).unwrap();
            refs.push(new);
        }
    }
    txn.store(holder, serial, &record(name, &refs)).ok()?;
    txn.vote().ok()?;
    txn.finish().ok()
}

#[test]
fn writers_that_link_and_unlink_during_a_pack_in_steps_lose_no_reachable_object() {
    let vfs = MemVfs::new();
    let options = options(true, 0, 5, Duration::from_millis(1));
    let store = Store::open_full(vfs, ManualClock::new(), options).unwrap();
    // A graph of 200 objects, each changed a few times, and garbage, so
    // the pack runs many steps.
    let mut rng = Rng::new(7);
    let objects: Vec<Oid> = (0..200).map(|_| store.new_oid().unwrap()).collect();
    let mut serials: BTreeMap<Oid, Tid> = BTreeMap::new();
    for round in 0..4 {
        let mut txn = store.tpc_begin(b"", b"graph", b"").unwrap();
        for (i, &oid) in objects.iter().enumerate() {
            let refs: Vec<Oid> = (0..2).map(|_| objects[rng.below(objects.len())]).collect();
            let serial = serials.get(&oid).copied().unwrap_or(Tid::ZERO);
            txn.store(oid, serial, &record(&format!("o{i}-{round}"), &refs))
                .unwrap();
        }
        let root = &objects[..20];
        let serial = serials.get(&ROOT).copied().unwrap_or(Tid::ZERO);
        txn.store(ROOT, serial, &record(&format!("root-{round}"), root))
            .unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        for &oid in objects.iter().chain([&ROOT]) {
            serials.insert(oid, tid);
        }
        let mut garbage = store.tpc_begin(b"", b"garbage", b"").unwrap();
        for _ in 0..500 {
            let oid = store.new_oid().unwrap();
            garbage
                .store(oid, Tid::ZERO, &record("garbage", &[]))
                .unwrap();
        }
        garbage.vote().unwrap();
        garbage.finish().unwrap();
    }
    let tid = store.last_transaction();
    let at_tid = reach(&store, tid).unwrap();
    // A commit after the pack tid: each read of a writer is after it.
    let serial = serials[&ROOT];
    testing::commit(&store, ROOT, serial, &record("root-last", &objects[..20]));

    let packing = AtomicBool::new(true);
    let during = AtomicUsize::new(0);
    let written: Mutex<Vec<Tid>> = Mutex::new(Vec::new());
    let report = std::thread::scope(|scope| {
        for writer in 0..3u64 {
            let (store, packing, during, written) = (&store, &packing, &during, &written);
            scope.spawn(move || {
                let mut rng = Rng::new(100 + writer);
                let name = format!("writer-{writer}");
                let mut tids = Vec::new();
                while packing.load(Ordering::SeqCst) {
                    if let Some(tid) = write_once(store, &mut rng, &name) {
                        tids.push(tid);
                        if packing.load(Ordering::SeqCst) {
                            during.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                }
                written.lock().unwrap().extend(tids);
            });
        }
        let report = store.pack(tid);
        packing.store(false, Ordering::SeqCst);
        report
    })
    .unwrap();
    assert!(report.records >= 2_000, "{report:?}");
    assert!(
        during.load(Ordering::SeqCst) > 0,
        "no writer committed during the pack"
    );

    // A reader at the pack tid reads what it read before the pack.
    assert_eq!(reach(&store, tid).unwrap(), at_tid);
    // Every object that a reader at each later commit reaches loads.
    let mut tids = written.into_inner().unwrap();
    tids.push(store.last_transaction());
    tids.sort();
    for later in tids {
        if let Err(error) = reach(&store, later) {
            panic!("a reader at {later:?} after the pack: {error}");
        }
    }
}

/// Tell if `store` holds the record of `oid` at `tid`.
fn holds(store: &Store, oid: Oid, tid: Tid) -> bool {
    match store.load_serial(oid, tid) {
        Ok(_) => true,
        Err(ZoeError::NotFound { .. }) => false,
        Err(error) => panic!("{oid:?} at {tid:?}: {error}"),
    }
}

#[test]
fn a_writer_with_a_stale_view_that_links_during_a_pack_in_steps_keeps_what_it_links() {
    // Steps of a few records and a pause, so the writer commits between
    // two steps.
    let options = options(true, 0, 3, Duration::from_millis(5));
    let store = Store::open_full(MemVfs::new(), ManualClock::new(), options).unwrap();
    // Each a_i holds b_i, and each has four records. A holder links every
    // a_i, then drops them all: no reader at the pack tid reaches them.
    // The writer object stays reachable.
    let (holder, writer) = (store.new_oid().unwrap(), store.new_oid().unwrap());
    let pairs: Vec<(Oid, Oid)> = (0..30)
        .map(|_| (store.new_oid().unwrap(), store.new_oid().unwrap()))
        .collect();
    let all: Vec<Oid> = pairs.iter().map(|&(a, _)| a).collect();
    let mut revisions = Vec::new();
    for round in 0..4 {
        let mut txn = store.tpc_begin(b"", b"revisions", b"").unwrap();
        let serial = revisions.last().copied().unwrap_or(Tid::ZERO);
        for &(a, b) in &pairs {
            txn.store(a, serial, &record(&format!("a-{round}"), &[b]))
                .unwrap();
            txn.store(b, serial, &record(&format!("b-{round}"), &[]))
                .unwrap();
        }
        if round == 0 {
            txn.store(ROOT, Tid::ZERO, &record("root", &[holder, writer]))
                .unwrap();
            txn.store(holder, Tid::ZERO, &record("links", &all))
                .unwrap();
            txn.store(writer, Tid::ZERO, &record("writer", &[]))
                .unwrap();
        }
        txn.vote().unwrap();
        revisions.push(txn.finish().unwrap());
    }
    let (first, newest) = (revisions[0], revisions[3]);
    // The writer reads the links before the pack tid: its view is stale.
    let stale = refs_of(&store.load_serial(holder, first).unwrap());
    assert_eq!(stale, all);
    let tid = testing::commit(&store, holder, first, &record("dropped", &[]));

    let packing = AtomicBool::new(true);
    let (report, linked) = std::thread::scope(|scope| {
        let (store, packing, stale) = (&store, &packing, &stale);
        let linker = scope.spawn(move || {
            // Link each object that the pack has begun to remove: its
            // first record is gone, and its newest one is still there.
            let mut serial = first;
            let mut links = Vec::new();
            let mut linked = Vec::new();
            let mut tried = BTreeSet::new();
            while packing.load(Ordering::SeqCst) {
                let next = stale.iter().copied().find(|&a| {
                    !tried.contains(&a) && !holds(store, a, first) && holds(store, a, newest)
                });
                let Some(a) = next else {
                    std::thread::yield_now();
                    continue;
                };
                tried.insert(a);
                links.push(a);
                serial = testing::commit(store, writer, serial, &record("writer", &links));
                if holds(store, a, newest) {
                    linked.push(a);
                } else {
                    // A step removed the newest record before the link:
                    // the limit of a stale view that ZODB's pack shares.
                    // Drop the link, so every link of the writer loads.
                    links.pop();
                    serial = testing::commit(store, writer, serial, &record("writer", &links));
                }
            }
            linked
        });
        let report = store.pack(tid);
        packing.store(false, Ordering::SeqCst);
        (report, linker.join().unwrap())
    });
    let report = report.unwrap();
    assert!(report.records > 0, "{report:?}");
    assert!(
        !linked.is_empty(),
        "the writer linked nothing during the pack"
    );
    for (a, b) in pairs.iter().filter(|(a, _)| linked.contains(a)) {
        assert!(holds(&store, *a, newest), "{a:?} was linked and removed");
        assert!(
            holds(&store, *b, newest),
            "{b:?}, which {a:?} holds, was removed"
        );
    }
    // Every object that a reader at the last commit reaches loads.
    if let Err(error) = reach(&store, store.last_transaction()) {
        panic!("a reader after the pack: {error}");
    }
}

#[test]
fn a_close_in_steps_removes_at_most_a_step_of_rows_in_each_write_and_stops() {
    let shape = Shape {
        seed: 21,
        gc: true,
        days: 1,
        close_first: true,
    };
    let built = build(shape);
    let (store, _) = built.open(2, Duration::ZERO);
    let rows: u64 = store.pack_windows().unwrap().iter().map(|w| w.rows).sum();
    assert!(rows > 4, "the window holds {rows} rows");
    let counted = Counted::default();
    counted.watch(&store);

    // A stop after the first write of rows ends the close with `Closed`;
    // the next close goes on.
    let mut writes = 0;
    let stopped = store.close_windows_until(|| {
        writes += 1;
        writes == 2
    });
    assert!(matches!(stopped, Err(ZoeError::Closed)), "{stopped:?}");
    let left: u64 = store.pack_windows().unwrap().iter().map(|w| w.rows).sum();
    assert_eq!(left, rows - 2);
    assert!(
        store
            .pack_windows()
            .unwrap()
            .iter()
            .all(|w| w.header.is_none())
    );
    let closed = store.close_windows().unwrap();
    assert_eq!(closed.rows, rows - 2);
    assert!(store.pack_windows().unwrap().is_empty());
    for (kind, count) in counted.take() {
        if bounded(kind) {
            assert!(count <= 2, "a step of {count} {kind:?}");
        }
    }
}
