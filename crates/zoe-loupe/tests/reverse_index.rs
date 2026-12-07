//! Acceptance test of the reverse-reference index of Loupe (F16).
//!
//! The index maps the oid of a target to the oids of its sources: the
//! objects whose current record refers to it, from the strong references
//! of each current record. `ReverseIndex::open` reads the index from its
//! directory, `loupe-index` in the store folder, brings it to the last tid
//! of the store, or builds it again, and writes it back.
//!
//! The test writes generated stores with cycles, deletions, references
//! inside opaque nodes, weak references, references to oids without a
//! record and records whose references do not decode. For every oid,
//! `inbound` of the index equals a scan of every current record. It
//! still does after more commits and a catch-up, after a build that a
//! stop ended and that started again, after damage to the index file and
//! after a pack that removed sources. `Folder::open` makes no index.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use zoe_core::{Oid, Store, Tid, ZoeError};
use zoe_loupe::{Error, Folder, INDEX_DIR, Origin, Progress, ReverseIndex, Walk};
use zoe_pickle::testing::{record, reference, text};

use common::{files, fresh_dir};

/// The oids of the objects of a generated store: 0 to `OBJECTS - 1`.
const OBJECTS: u64 = 40;

/// The first of the oids that never have a record.
const MISSING: u64 = 1000;

/// The first oid of the objects of the first two transactions. No random
/// record writes them or refers to them.
const FIXED: u64 = 60;

/// A random generator, splitmix64, so that each seed gives one store.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// A strong reference to `oid` with the class `m.C`.
fn strong(oid: u64) -> Vec<u8> {
    reference(oid, "m", "C")
}

/// A weak reference to `oid`: `['w', (oid,)]`. It is not a strong
/// reference, so it makes no source.
fn weak(oid: u64) -> Vec<u8> {
    [
        &b"("[..],
        &text("w"),
        b"C\x08",
        &oid.to_be_bytes(),
        b"\x85lQ",
    ]
    .concat()
}

/// A plain object that holds a strong reference to `oid`. The state shows
/// it as an opaque node, and the reference is inside the node.
fn opaque(oid: u64) -> Vec<u8> {
    [&b"cm\nPlain\n)\x81}"[..], &text("x"), &strong(oid), b"sb"].concat()
}

/// A record of the class `m.C` whose state is a dict of `values`, under
/// the keys `a0`, `a1` and so on.
fn object(values: &[Vec<u8>]) -> Vec<u8> {
    let mut state = b"}".to_vec();
    for (at, value) in values.iter().enumerate() {
        state.extend(text(&format!("a{at}")));
        state.extend(value);
        state.extend(b"s");
    }
    record("m", "C", &state)
}

/// The records of one transaction by oid. `None` is a deletion.
type Records = Vec<(u64, Option<Vec<u8>>)>;

/// The transactions of a generated store.
struct Generator {
    rng: Rng,
    /// The tid of the last transaction.
    tid: u64,
    /// The oids that have a current record.
    live: BTreeSet<u64>,
    /// True when the store gets records whose references do not decode.
    bad: bool,
}

impl Generator {
    fn new(seed: u64, bad: bool) -> Self {
        Generator {
            rng: Rng(seed),
            tid: 0,
            live: BTreeSet::new(),
            bad,
        }
    }

    /// The first transaction: the root, and objects from `FIXED` on.
    /// They hold a cycle (`FIXED` and `FIXED + 1`), an object that refers
    /// to itself (`FIXED + 1`), a reference inside an opaque node and a
    /// weak reference (`FIXED + 2`), two references to an oid without a
    /// record (`FIXED + 3`), and an object (`FIXED + 5`) that the second
    /// transaction deletes.
    fn first(&mut self) -> (Tid, Records) {
        let records = vec![
            (0, Some(object(&[strong(1), strong(2)]))),
            (FIXED, Some(object(&[strong(FIXED + 1)]))),
            (FIXED + 1, Some(object(&[strong(FIXED), strong(FIXED + 1)]))),
            (
                FIXED + 2,
                Some(object(&[opaque(FIXED + 3), weak(FIXED + 4)])),
            ),
            (FIXED + 3, Some(object(&[strong(MISSING), strong(MISSING)]))),
            (FIXED + 4, Some(object(&[]))),
            (
                FIXED + 5,
                Some(object(&[strong(FIXED + 1), strong(FIXED + 4)])),
            ),
        ];
        self.txn_of(records)
    }

    /// The second transaction: it deletes `FIXED + 5`.
    fn second(&mut self) -> (Tid, Records) {
        self.txn_of(vec![(FIXED + 5, None)])
    }

    /// A random transaction: one to eight objects, each a new record or a
    /// deletion.
    fn random(&mut self) -> (Tid, Records) {
        let count = 1 + self.rng.below(8);
        let mut records = Vec::new();
        let mut seen = BTreeSet::new();
        for _ in 0..count {
            let oid = self.rng.below(OBJECTS);
            if !seen.insert(oid) {
                continue;
            }
            if oid != 0 && self.live.contains(&oid) && self.rng.below(8) == 0 {
                records.push((oid, None));
            } else {
                records.push((oid, Some(self.record())));
            }
        }
        self.txn_of(records)
    }

    /// A random record. Its values are strong references to objects, to
    /// itself and to oids without a record, references inside opaque
    /// nodes, weak references and ints. When `bad`, one record in eight
    /// also holds a reference that does not decode, or does not decode
    /// at all.
    fn record(&mut self) -> Vec<u8> {
        let mut values = Vec::new();
        for _ in 0..self.rng.below(6) {
            let target = match self.rng.below(10) {
                0 => MISSING + self.rng.below(5),
                _ => self.rng.below(OBJECTS),
            };
            values.push(match self.rng.below(6) {
                0 => opaque(target),
                1 => weak(target),
                2 => b"K\x07".to_vec(),
                _ => strong(target),
            });
        }
        if self.bad {
            match self.rng.below(16) {
                // A persistent id that is an int: `referencesf` refuses it.
                0 => values.push(b"K\x05Q".to_vec()),
                // An oid of 3 bytes.
                1 => values.push(b"C\x03abcQ".to_vec()),
                // A record that zoe-pickle refuses.
                2 => return b"not a pickle".to_vec(),
                _ => {}
            }
        }
        object(&values)
    }

    /// A transaction with the next tid and `records`.
    fn txn_of(&mut self, records: Records) -> (Tid, Records) {
        self.tid += 0x10;
        for (oid, data) in &records {
            match data {
                Some(_) => self.live.insert(*oid),
                None => self.live.remove(oid),
            };
        }
        (Tid(self.tid), records)
    }

    /// The first two transactions and `count` random ones.
    fn store(&mut self, count: usize) -> Vec<(Tid, Records)> {
        let mut txns = vec![self.first(), self.second()];
        txns.extend((0..count).map(|_| self.random()));
        txns
    }
}

/// Write `txns` to the store in `dir`, each as a restore transaction with
/// its tid, and close the store.
fn write(dir: &Path, txns: &[(Tid, Records)]) {
    let store = Store::open(dir).unwrap();
    for (tid, records) in txns {
        let mut txn = store.tpc_begin_restore(*tid, b"", b"", b"").unwrap();
        for (oid, data) in records {
            txn.restore(Oid(*oid), data.as_deref()).unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
    }
}

/// The strong references of a current record, as pack reads them with
/// `persistent_ids`: none when zoe-pickle refuses the record or one of
/// its references.
fn targets(data: &[u8]) -> BTreeSet<Oid> {
    if zoe_pickle::decode_record(data).is_err() {
        return BTreeSet::new();
    }
    let Ok(ids) = zoe_pickle::persistent_ids(data) else {
        return BTreeSet::new();
    };
    let mut targets = BTreeSet::new();
    for id in &ids {
        match id.oid_u64() {
            Some(Ok(oid)) => {
                targets.insert(Oid(oid));
            }
            Some(Err(_)) => return BTreeSet::new(),
            None => {}
        }
    }
    targets
}

/// The sources of each target, from a scan of every current record of
/// the store of `folder`. The scan also checks that the object pane
/// shows the same outbound references.
fn scan(folder: &Folder) -> BTreeMap<Oid, BTreeSet<Oid>> {
    let store = folder.store();
    let mut sources: BTreeMap<Oid, BTreeSet<Oid>> = BTreeMap::new();
    let mut next = None;
    while let Some(record) = store.record_iternext(next).unwrap() {
        let targets = targets(&record.data);
        let shown: BTreeSet<Oid> = folder
            .object(record.oid)
            .unwrap()
            .references
            .iter()
            .map(|reference| reference.oid)
            .collect();
        assert_eq!(targets, shown, "the references of {:?}", record.oid);
        for target in targets {
            sources.entry(target).or_default().insert(record.oid);
        }
        match record.next {
            Some(oid) => next = Some(oid),
            None => break,
        }
    }
    sources
}

/// Check that the index gives the sources of the scan for every oid that
/// a generated store names, and for oids that no record names.
fn check(index: &ReverseIndex, folder: &Folder) {
    assert_eq!(index.tid(), folder.last_tid());
    let scan = scan(folder);
    let named = |oid: &Oid| oid.0 < 2 * OBJECTS || (MISSING..MISSING + 10).contains(&oid.0);
    assert!(scan.keys().all(named), "{scan:?}");
    let oids = (0..2 * OBJECTS)
        .chain(MISSING..MISSING + 10)
        .chain([5000, u64::MAX - 1]);
    for oid in oids.map(Oid) {
        let expected: Vec<Oid> = scan
            .get(&oid)
            .map(|sources| sources.iter().copied().collect())
            .unwrap_or_default();
        assert_eq!(index.inbound(oid), expected, "the sources of {oid:?}");
    }
}

/// A progress function that never stops.
fn go_on(_: Progress) -> ControlFlow<()> {
    ControlFlow::Continue(())
}

/// The index directory of the store folder `dir`.
fn index_dir(dir: &Path) -> PathBuf {
    dir.join(INDEX_DIR)
}

/// The bytes of each file of the index directory of the store folder
/// `dir`, by path. A missing directory has no file.
fn index_files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let index = index_dir(dir);
    if index.exists() {
        files(&index)
    } else {
        BTreeMap::new()
    }
}

/// Open the index of `folder` in the store folder `dir` without a stop.
fn open_index(folder: &Folder, dir: &Path) -> (ReverseIndex, Origin) {
    ReverseIndex::open(folder, &index_dir(dir), go_on).unwrap()
}

#[test]
fn inbound_equals_a_scan_of_every_current_record() {
    for seed in 0..6 {
        let bad = seed % 2 == 1;
        let dir = fresh_dir(&format!("reverse-scan-{seed}"));
        let mut generator = Generator::new(seed, bad);
        write(&dir, &generator.store(12));

        let folder = Folder::open(&dir).unwrap();
        let mut walks = Vec::new();
        let (index, origin) = ReverseIndex::open(&folder, &index_dir(&dir), |progress| {
            walks.push(progress.walk);
            ControlFlow::Continue(())
        })
        .unwrap();
        assert_eq!(origin, Origin::Built, "seed {seed}");
        assert!(!walks.is_empty() && walks.iter().all(|walk| *walk == Walk::Records));
        check(&index, &folder);
        // The first two transactions give these sources.
        assert_eq!(index.inbound(Oid(FIXED)), [Oid(FIXED + 1)]);
        assert_eq!(index.inbound(Oid(FIXED + 1)), [Oid(FIXED), Oid(FIXED + 1)]);
        assert_eq!(index.inbound(Oid(FIXED + 3)), [Oid(FIXED + 2)]);
        assert_eq!(index.inbound(Oid(FIXED + 4)), Vec::<Oid>::new());
        assert!(index.inbound(Oid(MISSING)).contains(&Oid(FIXED + 3)));

        // A second open reads the index as it is.
        let (index, origin) = open_index(&folder, &dir);
        assert_eq!(origin, Origin::Read);
        check(&index, &folder);
        drop(folder);

        // More commits, then the open catches up.
        for round in 0..3 {
            let txns: Vec<_> = (0..4).map(|_| generator.random()).collect();
            write(&dir, &txns);
            let folder = Folder::open(&dir).unwrap();
            let (index, origin) = open_index(&folder, &dir);
            assert_eq!(origin, Origin::CaughtUp, "seed {seed}, round {round}");
            check(&index, &folder);
            let (index, origin) = open_index(&folder, &dir);
            assert_eq!(origin, Origin::Read);
            check(&index, &folder);
        }
    }
}

#[test]
fn a_caught_up_index_is_the_index_that_a_build_gives() {
    let dir = fresh_dir("reverse-caught-up");
    let mut generator = Generator::new(11, true);
    write(&dir, &generator.store(10));
    let folder = Folder::open(&dir).unwrap();
    open_index(&folder, &dir);
    drop(folder);
    let txns: Vec<_> = (0..8).map(|_| generator.random()).collect();
    write(&dir, &txns);

    let folder = Folder::open(&dir).unwrap();
    let (_, origin) = open_index(&folder, &dir);
    assert_eq!(origin, Origin::CaughtUp);
    let caught_up = index_files(&dir);
    std::fs::remove_dir_all(index_dir(&dir)).unwrap();
    let (_, origin) = open_index(&folder, &dir);
    assert_eq!(origin, Origin::Built);
    assert_eq!(index_files(&dir), caught_up);
}

#[test]
fn a_build_that_a_stop_ended_and_that_starts_again_ends_with_the_same_index() {
    let dir = fresh_dir("reverse-stop");
    let mut generator = Generator::new(21, true);
    write(&dir, &generator.store(16));
    let folder = Folder::open(&dir).unwrap();
    let (_, origin) = open_index(&folder, &dir);
    assert_eq!(origin, Origin::Built);
    let whole = index_files(&dir);
    let records = folder
        .space(0)
        .unwrap()
        .by_class
        .values()
        .map(|t| t.count)
        .sum::<u64>();
    std::fs::remove_dir_all(index_dir(&dir)).unwrap();

    for stop_at in [1, 2, records / 2, records] {
        let mut done = 0;
        let stopped = ReverseIndex::open(&folder, &index_dir(&dir), |_| {
            done += 1;
            if done >= stop_at {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        assert!(matches!(stopped, Err(Error::Stopped)), "stop at {stop_at}");
        // A stopped build leaves no index.
        assert!(index_files(&dir).is_empty(), "stop at {stop_at}");
    }
    let (index, origin) = open_index(&folder, &dir);
    assert_eq!(origin, Origin::Built);
    check(&index, &folder);
    assert_eq!(index_files(&dir), whole);
    drop(folder);

    // A stopped catch-up leaves the index of the earlier tid, and the
    // next open catches up from it.
    let txns: Vec<_> = (0..6).map(|_| generator.random()).collect();
    write(&dir, &txns);
    let folder = Folder::open(&dir).unwrap();
    let stopped = ReverseIndex::open(&folder, &index_dir(&dir), |_| ControlFlow::Break(()));
    assert!(matches!(stopped, Err(Error::Stopped)));
    assert_eq!(index_files(&dir), whole);
    let (index, origin) = open_index(&folder, &dir);
    assert_eq!(origin, Origin::CaughtUp);
    check(&index, &folder);
}

#[test]
fn a_damaged_index_file_is_built_again_and_never_gives_a_wrong_list() {
    let dir = fresh_dir("reverse-damage");
    let mut generator = Generator::new(31, true);
    write(&dir, &generator.store(12));
    let folder = Folder::open(&dir).unwrap();
    open_index(&folder, &dir);
    let sound = index_files(&dir);
    assert_eq!(sound.len(), 1, "{:?}", sound.keys());
    let (path, bytes) = sound.iter().next().unwrap();

    let mut damages: Vec<Vec<u8>> = Vec::new();
    // A flip of one byte: each byte of the first 64 and the last 16, and
    // one byte in 7 between them.
    let flipped = (0..bytes.len()).filter(|&at| at < 64 || at + 16 >= bytes.len() || at % 7 == 0);
    for at in flipped {
        let mut damaged = bytes.clone();
        damaged[at] ^= 1 << (at % 8);
        damages.push(damaged);
    }
    // A file cut short, a file with more bytes, an empty file.
    for length in [bytes.len() - 1, bytes.len() - 8, bytes.len() / 2, 8, 0] {
        damages.push(bytes[..length].to_vec());
    }
    damages.push([&bytes[..], b"\0"].concat());
    damages.push([&bytes[..], &bytes[..]].concat());

    for (n, damaged) in damages.iter().enumerate() {
        std::fs::write(path, damaged).unwrap();
        let (index, origin) = open_index(&folder, &dir);
        assert_eq!(origin, Origin::Unreadable, "damage {n}");
        check(&index, &folder);
        // The open wrote the index again.
        assert_eq!(index_files(&dir), sound, "damage {n}");
    }
}

#[test]
fn folder_open_makes_no_index_and_changes_none() {
    let dir = fresh_dir("reverse-none");
    let mut generator = Generator::new(41, false);
    write(&dir, &generator.store(8));
    let browse = |dir: &Path| {
        let folder = Folder::open(dir).unwrap();
        let mut next = None;
        while let Some(record) = folder.store().record_iternext(next).unwrap() {
            folder.object(record.oid).unwrap();
            folder.history(record.oid).unwrap();
            match record.next {
                Some(oid) => next = Some(oid),
                None => break,
            }
        }
        folder.space(10).unwrap();
        folder.reclaimable(folder.last_tid()).unwrap();
    };

    let before = files(&dir);
    browse(&dir);
    assert_eq!(files(&dir), before);
    assert!(!index_dir(&dir).exists());

    // With an index of an earlier tid, the other opens leave it as it is.
    let folder = Folder::open(&dir).unwrap();
    open_index(&folder, &dir);
    drop(folder);
    let txns: Vec<_> = (0..3).map(|_| generator.random()).collect();
    write(&dir, &txns);
    let before = files(&dir);
    browse(&dir);
    assert_eq!(files(&dir), before);
}

/// Open the store in `dir` for writes, run `pack` on it and close it.
fn pack(dir: &Path, pack: impl FnOnce(&Store)) {
    let store = Store::open(dir).unwrap();
    pack(&store);
}

#[test]
fn a_pack_that_removed_sources_is_followed_by_a_build() {
    let dir = fresh_dir("reverse-pack");
    let mut generator = Generator::new(51, false);
    let mut txns = generator.store(10);
    // An island: two objects that refer to each other and to 3, and that
    // no object reaches. A pack with garbage collection removes them.
    let island = (OBJECTS + 2, OBJECTS + 3);
    txns.push(generator.txn_of(vec![
        (island.0, Some(object(&[strong(island.1), strong(3)]))),
        (island.1, Some(object(&[strong(island.0)]))),
    ]));
    write(&dir, &txns);
    let folder = Folder::open(&dir).unwrap();
    let (index, _) = open_index(&folder, &dir);
    assert!(index.inbound(Oid(3)).contains(&Oid(island.0)));
    let last = folder.last_tid();
    drop(folder);

    // A pack at the tid of the index, with no commit after it.
    pack(&dir, |store| {
        store.pack(last).unwrap();
    });
    let folder = Folder::open(&dir).unwrap();
    assert!(matches!(
        folder.object(Oid(island.0)),
        Err(Error::Store(ZoeError::NotFound { .. }))
    ));
    let (index, origin) = open_index(&folder, &dir);
    assert_eq!(origin, Origin::Packed);
    check(&index, &folder);
    assert!(!index.inbound(Oid(3)).contains(&Oid(island.0)));
    drop(folder);

    // Commits, then a pack after the tid of the index.
    let mut txns: Vec<_> = (0..3).map(|_| generator.random()).collect();
    txns.push(generator.txn_of(vec![(
        island.0,
        Some(object(&[strong(3), strong(OBJECTS + 4)])),
    )]));
    txns.push(generator.random());
    write(&dir, &txns);
    let last = Tid(generator.tid);
    pack(&dir, |store| {
        store.pack(last).unwrap();
    });
    let folder = Folder::open(&dir).unwrap();
    let (index, origin) = open_index(&folder, &dir);
    assert_eq!(origin, Origin::Packed);
    check(&index, &folder);
    assert!(!index.inbound(Oid(3)).contains(&Oid(island.0)));
    drop(folder);

    // A pack that a stop ended after its first batch keeps the last
    // records that it would remove. The index of that store lists the
    // island. A later pack at the same tid removes the island and leaves
    // the pack watermark as it was.
    let garbage = (2000..3001)
        .map(|oid| (oid, Some(object(&[]))))
        .collect::<Records>();
    let island = 5000;
    let txns = vec![
        generator.txn_of(garbage),
        generator.txn_of(vec![(island, Some(object(&[strong(3)])))]),
    ];
    write(&dir, &txns);
    let last = Tid(generator.tid);
    pack(&dir, |store| {
        let stopped = store.pack_until(last, || true);
        assert!(matches!(stopped, Err(ZoeError::Closed)), "{stopped:?}");
        assert_eq!(store.pack_watermark().unwrap(), last);
    });
    let folder = Folder::open(&dir).unwrap();
    let (index, origin) = open_index(&folder, &dir);
    assert_eq!(origin, Origin::Packed);
    check(&index, &folder);
    assert!(index.inbound(Oid(3)).contains(&Oid(island)));
    drop(folder);
    pack(&dir, |store| {
        store.pack(last).unwrap();
        assert_eq!(store.pack_watermark().unwrap(), last);
    });
    let folder = Folder::open(&dir).unwrap();
    assert!(folder.object(Oid(island)).is_err());
    let (index, origin) = open_index(&folder, &dir);
    assert_eq!(origin, Origin::Packed);
    check(&index, &folder);
    assert!(!index.inbound(Oid(3)).contains(&Oid(island)));
}
