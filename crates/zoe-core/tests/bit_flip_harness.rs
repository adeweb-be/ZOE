//! The bit-flip harness: a wider search than the acceptance test
//! `bit_flips`.
//!
//! It builds a store whose tables have branch pages. Each flip damages one
//! bit. Then every read path runs: `load`, `load_before` and its next
//! serial, `load_serial`, `record_info`, `history`, the transaction
//! iterator, `record_iternext` and the blob reads. An oracle compares each
//! result with the exact answer that the committed data gives, and puts it
//! in one class:
//!
//! - ok: the exact answer;
//! - error: the read fails with an error;
//! - hidden: committed data is missing, as `NotFound`, `None`, or a
//!   missing history entry, transaction, record or current record;
//! - stale: an older record comes as the current one, or a next serial
//!   is missing or skips a record;
//! - wrong: data that the store did not commit, or committed data under
//!   another oid, tid or snapshot.
//!
//! A flip can also make the open fail, panic, abort the process or hang a
//! read. A flip that hits a stored frame or a blob file gives no wrong, no
//! stale and no hidden read. A flip in the pages of redb gives no wrong
//! read on the default seeds. Its stale and hidden reads, panics, aborts
//! and hangs are counted and printed, not asserted: redb does not check
//! its pages on a read. `crates/zoe-core/CLAUDE.md` gives the measured
//! rates and the known limits.
//!
//! The flips in the raw database file run in child processes of this test,
//! so that an abort stops only the child. The parent counts the abort and
//! starts a new child at the next flip. A new child holds the locks of the
//! stores of this process until its exec. So no child starts while the
//! cases of the declared rows open a store on disk.
//!
//! It also flips bits in a zstd payload and seals the frame again, so that
//! the decoder gets the damage past the checksum.
//!
//! The cases of the text deltas flip every bit of each frame of
//! `text_deltas`, one at a time: each read of the delta through the core,
//! `text_before` and the vote, gives `CorruptText` with the catalog, the
//! index, the rid and the tid of the delta, never another text or an absent
//! one, and `verify_text` reports it.
//!
//! The cases of the derivations flip bits in the frames of the parts of
//! the values of `derivations`: every bit of a small frame and of the
//! header of a large one, and seeded bits in the rest. Each read of the
//! damaged value gives `CorruptDerivation` with its oid, its tid, its kind
//! and its name, never an absent value or other bytes, each other value
//! reads back exactly, and `verify_derivations` reports the damaged value
//! alone. A part moved under the key of another part fails too.
//!
//! The cases of the outbox flip bits in the frames of the messages and of
//! the consumers: every bit of a small frame and of the header of a large
//! one, and seeded bits in the rest. Each read that meets a damaged message
//! gives `CorruptMessage` with its topic, its tid and its index, and each
//! read of a damaged consumer gives `CorruptConsumer` with its topic and
//! its name, never an absent message, other bytes or another position.
//! Each other read gives the exact messages, and `verify_outbox` reports
//! the damaged row alone. A row moved under the key of another row fails
//! too.
//!
//! The cases of the marks flip bits in the frames of `pack_marks` and of
//! `pack_kept`: every bit of each mark and of the header of each kept
//! revision, and seeded bits in the rest. `load_serial` of a damaged kept
//! revision gives `CorruptRecord` with its oid and its tid, and the read of
//! its blob `CorruptBlob`, never an absent revision or other bytes. A
//! damaged mark changes no read. The lists of the marks and of the kept
//! revisions and a dry run give the error of the damaged row, each other
//! kept revision reads back exactly, and `verify_marks` reports the damaged
//! row alone. A row moved under the key of another row fails too.
//!
//! The cases of the retention window flip bits in the rows of
//! `pack_window`: every bit of each header and of the frame header of each
//! row, and seeded bits in the rest. A revert gives the error of the
//! damaged row: `CorruptRecord` for a record, `CorruptTxn` for a
//! transaction row, `CorruptText` for a text delta, `Format` for a header.
//! No read gives a row of the window, and `verify_windows` reports the
//! damaged row alone.
//!
//! The cases of the scrub flip bits in the stored frames, in the blob files,
//! in the frames of the text deltas, in the parts of the derivations, in
//! the rows of the outbox, in the marks and the kept revisions and in the
//! rows of a retention window, one place at a time, and walk the store with
//! `Store::scrub` after each flip: the report lists the damaged place once,
//! with its key space and its key, and nothing else.
//!
//! The cases of the declared `meta` rows of `ZOE format 5` flip a bit of
//! the key or of the value of a row, one row at a time, with the other
//! rows of its mechanism: every open still fails with `Format` and names
//! the mechanism, or the store opens and each read gives the exact answer
//! or an error.
//!
//! The cases of the vectors flip every bit of a frame of `vectors`, the tag
//! 6 of `ZOE format 6` (ADR 0071): the read of the frame under the tag 6
//! fails, so it never gives another vector. A store whose table holds the
//! frame, sound or with a seeded flip, written by the test hook, opens: the
//! sound frame reads back, and each flip is `CorruptVector` with the key of
//! the row, never an absent vector. `zoe verify` and the scrub find each
//! flip.
//!
//! The cases of encryption at rest (ADR 0065) build the same store with a
//! wrapping key, without its blobs: an encrypted store takes no blob. A
//! flip in a sealed frame gives no wrong, no stale and no hidden read. A
//! flip under a checksum that the case writes again reaches the seal: the
//! tag of the seal refuses it, and each read of the record raises
//! `CorruptRecord`. The scrub, which opens the store without the key, lists
//! each flip in a sealed frame once and nothing else. The cases of the
//! outbox run on the sealed rows of an encrypted store too, the scrub
//! without the key.
//!
//! Every flip comes from a seeded generator, and the counts and a failure
//! give the seed and the build profile. `ZOE_FLIP_SEED` sets another seed,
//! and `ZOE_FLIPS` sets the number of flips of each run, for a longer
//! search.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::ops::ControlFlow;
use std::panic::{self, AssertUnwindSafe};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, Once, PoisonError, mpsc};
use std::thread;
use std::time::Duration;

use redb::StorageBackend;
use support::Rng;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};
use zoe_core::crypt::WrappingKey;
use zoe_core::testing::format::vectors::{self, Components, Vector};
use zoe_core::testing::format::{
    FLAG_SEALED, KeySpace, MAIN_BRANCH, declared, decode_frame, encode_frame, fork, seal, window,
};
use zoe_core::testing::{self, Key};
use zoe_core::vfs::MemVfs;
use zoe_core::{
    Codec, Compression, Migrated, Oid, Options, Row, ScrubReport, Scrubbed, Space, Store,
    SystemClock, Tid, ZoeError,
};

/// The default seed of the flips.
const SEED: u64 = 0x2545_f491_4f6c_dd1d;

/// The default number of flips of each run.
const FLIPS: usize = 150;

/// The name of the threads that run the reads of a damaged store. A panic
/// there is a refusal, so the panic hook stays silent for them.
const CHECK_THREAD: &str = "flip check";

/// The longest time that the reads of one flip take before they count as
/// a hang. It leaves room for a slow build, such as one under
/// ThreadSanitizer.
const HANG: Duration = Duration::from_secs(60);

/// The variable that makes a test run as a child: it holds the first flip
/// and the hash of the database file.
const CHILD: &str = "ZOE_FLIP_CHILD";

/// The start of each line that a child writes for its parent.
const TAG: &str = "zoe-flip";

/// The lock that keeps the spawn of a child and the opens of a store on
/// disk apart. A new child gets a copy of each descriptor of this process,
/// and keeps it until its exec. So for that time the child also holds the
/// `flock` of each store that this process has open. A store that this
/// process closes then keeps its lock, and the next open of the store
/// fails with `Locked`. The spawn returns after the exec of the child.
static SPAWNS: Mutex<()> = Mutex::new(());

/// Take the lock of the spawns. A test that panics while it holds the lock
/// poisons it. The lock keeps no data, so the other tests use it all the
/// same.
fn spawns() -> MutexGuard<'static, ()> {
    SPAWNS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The tid of the first transaction. Its high byte is not 0, as with every
/// tid that the clock gives.
const FIRST_TID: u64 = 0x03f0_0000_0000_0000;

const BLOB_PICKLE: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// Return the seed of the flips: `ZOE_FLIP_SEED`, in hex with `0x` or in
/// decimal, or `SEED`.
fn seed() -> u64 {
    let Ok(text) = std::env::var("ZOE_FLIP_SEED") else {
        return SEED;
    };
    let parsed = match text.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => text.parse(),
    };
    parsed.unwrap_or_else(|_| panic!("ZOE_FLIP_SEED {text:?} is not a number"))
}

/// Return the number of flips of each run: `ZOE_FLIPS`, or `FLIPS`.
fn flips() -> usize {
    std::env::var("ZOE_FLIPS").map_or(FLIPS, |text| {
        text.parse()
            .unwrap_or_else(|_| panic!("ZOE_FLIPS {text:?} is not a number"))
    })
}

/// Return the build profile, for the counts.
fn profile() -> &'static str {
    if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    }
}

/// Keep the panics of the check threads off the output. Other threads keep
/// the default hook.
fn quiet_check_panics() {
    static QUIET: Once = Once::new();
    QUIET.call_once(|| {
        let default = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            if thread::current().name() != Some(CHECK_THREAD) {
                default(info);
            }
        }));
    });
}

/// The metadata of a committed transaction.
#[derive(Debug, PartialEq, Eq)]
struct TxnMeta {
    user: Vec<u8>,
    description: Vec<u8>,
    extension: Vec<u8>,
}

/// What the store committed.
#[derive(Default)]
struct Model {
    /// Each record with its pickle, `None` for a deletion.
    records: BTreeMap<(Oid, Tid), Option<Vec<u8>>>,
    txns: BTreeMap<Tid, TxnMeta>,
    /// The bytes of each blob.
    blobs: BTreeMap<(Oid, Tid), Vec<u8>>,
}

/// A record of the model: its tid and its pickle, `None` for a deletion.
type Version<'a> = (Tid, &'a Option<Vec<u8>>);

impl Model {
    /// Tell if the store committed `data` for `oid` at `tid`.
    fn has(&self, oid: Oid, tid: Tid, data: &[u8]) -> bool {
        self.records.get(&(oid, tid)) == Some(&Some(data.to_vec()))
    }

    /// Return the length of the pickle of `oid` at `tid`, 0 for a deletion.
    fn len(&self, oid: Oid, tid: Tid) -> Option<u64> {
        let data = self.records.get(&(oid, tid))?;
        Some(data.as_ref().map_or(0, Vec::len) as u64)
    }

    fn oids(&self) -> BTreeSet<Oid> {
        self.records.keys().map(|&(oid, _)| oid).collect()
    }

    /// Return the records of `oid` whose tid is in `tids`, in tid order.
    fn versions(&self, oid: Oid, tids: impl std::ops::RangeBounds<Tid>) -> Vec<Version<'_>> {
        use std::ops::Bound;
        let start = match tids.start_bound() {
            Bound::Unbounded => Bound::Included((oid, Tid::ZERO)),
            bound => bound.map(|&tid| (oid, tid)),
        };
        let end = match tids.end_bound() {
            Bound::Unbounded => Bound::Included((oid, Tid::MAX)),
            bound => bound.map(|&tid| (oid, tid)),
        };
        self.records
            .range((start, end))
            .map(|(&(_, tid), data)| (tid, data))
            .collect()
    }

    /// Return the newest record of `oid`.
    fn newest(&self, oid: Oid) -> Option<Version<'_>> {
        self.versions(oid, ..).pop()
    }

    /// Return the newest record of `oid` before `tid`.
    fn before(&self, oid: Oid, tid: Tid) -> Option<Version<'_>> {
        self.versions(oid, ..tid).pop()
    }

    /// Return the tid of the oldest record of `oid` at or after `tid`.
    fn next(&self, oid: Oid, tid: Tid) -> Option<Tid> {
        self.versions(oid, tid..).first().map(|&(tid, _)| tid)
    }

    /// Return the oids whose newest record is not a deletion.
    fn live(&self) -> Vec<Oid> {
        let oids = self.oids().into_iter();
        oids.filter(|&oid| self.newest(oid).is_some_and(|(_, data)| data.is_some()))
            .collect()
    }
}

/// The class of the result of one read, from the best to the worst.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Ok,
    Error,
    Hidden,
    Stale,
    Wrong,
}

impl Class {
    const ALL: [Class; 5] = [
        Self::Ok,
        Self::Error,
        Self::Hidden,
        Self::Stale,
        Self::Wrong,
    ];

    fn index(self) -> usize {
        self as usize
    }
}

/// The classes of the reads of one flip.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Reads {
    /// The number of reads in each class, in the order of `Class::ALL`.
    counts: [usize; 5],
    /// What each wrong, stale or hidden read was, for a failure message.
    notes: Vec<String>,
}

impl Reads {
    /// Count one read of `class`. `what` names the read.
    fn add(&mut self, class: Class, what: impl FnOnce() -> String) {
        self.counts[class.index()] += 1;
        if class >= Class::Hidden && self.notes.len() < 8 {
            self.notes.push(format!("{class:?}: {}", what()));
        }
    }

    fn has(&self, class: Class) -> bool {
        self.counts[class.index()] > 0
    }
}

/// What one flip gave.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Outcome {
    /// The store opened, and the reads gave these classes.
    Read(Reads),
    /// The store refused to open.
    Refused,
    /// The open or a read panicked after the reads that it counted.
    Panic(Reads),
    /// The reads did not end in time.
    Hang,
    /// The process aborted.
    Abort,
}

impl Outcome {
    fn reads(&self) -> Option<&Reads> {
        match self {
            Self::Read(reads) | Self::Panic(reads) => Some(reads),
            _ => None,
        }
    }
}

/// The counts of a run of flips.
#[derive(Default)]
struct Tally {
    flips: usize,
    /// The flips with at least one read in each class.
    classes: [usize; 5],
    /// The reads in each class.
    reads: [usize; 5],
    refused: usize,
    panics: usize,
    hangs: usize,
    aborts: usize,
    /// The flips that gave a read in a class that the run forbids.
    failures: Vec<String>,
    /// The first flips that gave a stale or a hidden read, as examples.
    examples: Vec<String>,
}

impl Tally {
    /// Count the outcome of a flip. A read in a class of `forbidden` is a
    /// failure.
    fn add(&mut self, what: &str, outcome: &Outcome, forbidden: &[Class]) {
        self.flips += 1;
        match outcome {
            Outcome::Refused => self.refused += 1,
            Outcome::Panic(_) => self.panics += 1,
            Outcome::Hang => self.hangs += 1,
            Outcome::Abort => self.aborts += 1,
            Outcome::Read(_) => {}
        }
        let Some(reads) = outcome.reads() else {
            return;
        };
        for class in Class::ALL {
            self.reads[class.index()] += reads.counts[class.index()];
            if reads.has(class) {
                self.classes[class.index()] += 1;
            }
        }
        if forbidden.iter().any(|&class| reads.has(class)) {
            self.failures.push(format!("{what}: {:?}", reads.notes));
        } else if !reads.notes.is_empty() && self.examples.len() < 4 {
            self.examples.push(format!("{what}: {:?}", reads.notes));
        }
    }
}

impl fmt::Display for Tally {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [ok, error, hidden, stale, wrong] = self.classes;
        write!(
            f,
            "{} flips: {wrong} wrong, {stale} stale, {hidden} hidden, {error} with an error, \
             {ok} with an exact read, {} refused, {} panic, {} abort, {} hang; reads {:?} \
             as ok, error, hidden, stale, wrong",
            self.flips, self.refused, self.panics, self.aborts, self.hangs, self.reads
        )?;
        for example in &self.examples {
            write!(f, "\n  {example}")?;
        }
        Ok(())
    }
}

/// A pickle with `len` bytes of data that differ for each record.
fn pickle(oid: Oid, tid: Tid, len: usize) -> Vec<u8> {
    let mut data = b"\x80\x03capp.content\nItem\nq\x00.\x80\x03X".to_vec();
    let seed = oid.0.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ tid.0;
    data.extend((0..len).map(|i| (seed >> (i % 8 * 8)) as u8 ^ i as u8));
    data.push(b'.');
    data
}

/// A pickle that zstd shrinks, so that the store keeps it compressed.
fn compressible_record(oid: Oid, tid: Tid) -> Vec<u8> {
    let mut data = pickle(oid, tid, 8);
    for i in 0..60u32 {
        data.extend_from_slice(b"X\x0b\x00\x00\x00descriptionq\x02X\x05\x00\x00\x00title");
        data.extend_from_slice(&i.to_le_bytes());
    }
    data
}

/// The bytes of the blob of `oid` at `tid`.
fn blob_bytes(oid: Oid, tid: Tid) -> Vec<u8> {
    pickle(oid, tid, 300 + (oid.0 as usize % 7) * 100)
}

/// Open the store in `vfs` with zstd at level 3. So the store writes
/// records of both codecs.
fn open_vfs(vfs: MemVfs) -> zoe_core::Result<Store> {
    let options = Options {
        compression: Compression::Zstd { level: 3 },
        ..Options::default()
    };
    Store::open_full(vfs, SystemClock, options)
}

/// The wrapping key of the encrypted store of the harness.
fn sealed_key() -> WrappingKey {
    WrappingKey::from_bytes(std::array::from_fn(|i| 0xa0 ^ i as u8))
}

/// Open the encrypted store in `vfs` with zstd at level 3, with the key of
/// the harness, or without it for `without_key`: only a read-only open
/// takes that, so the store opens for reads only.
fn open_sealed(vfs: MemVfs, without_key: bool) -> zoe_core::Result<Store> {
    let options = Options {
        compression: Compression::Zstd { level: 3 },
        encryption_key: (!without_key).then(sealed_key),
        ..Options::default()
    };
    if without_key {
        // Tests run in parallel: each thread takes a folder of its own.
        let thread = format!("{:?}", std::thread::current().id());
        let thread: String = thread.chars().filter(char::is_ascii_digit).collect();
        let dir = support::fresh_dir(&format!("sealed-without-key-{thread}"));
        for (name, bytes) in files(&vfs) {
            let path = dir.join(&name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        }
        let store = Store::open_read_only_with(
            &dir,
            Options {
                without_key,
                ..options
            },
        );
        // The open store keeps the files it opened.
        std::mem::forget(dir);
        return store;
    }
    Store::open_full(vfs, SystemClock, options)
}

/// Commit 100 restore transactions on 40 oids in `vfs`: records in several
/// revisions, compressed records, deletions and blobs. The tables are large
/// enough to have branch pages. The tids and the
/// data depend on nothing else, so the database file is the same at each
/// run.
fn build(vfs: &MemVfs) -> Model {
    build_with(open_vfs(vfs.clone()).unwrap(), true)
}

/// Commit the transactions of `build` in `store`, with blobs when `blobs`
/// is true. Without blobs, the place of each blob takes a record.
fn build_with(store: Store, blobs: bool) -> Model {
    let mut model = Model::default();
    let mut current: BTreeMap<Oid, Tid> = BTreeMap::new();
    let mut rng = Rng::new(0x0123_4567_89ab_cdef);
    for n in 0..100u64 {
        let tid = Tid(FIRST_TID + (n + 1) * 0x100);
        let meta = TxnMeta {
            user: format!("user {}", n % 3).into_bytes(),
            description: format!("transaction {n}").into_bytes(),
            extension: format!("extension {}", n % 5).into_bytes(),
        };
        let mut txn = store
            .tpc_begin_restore(tid, &meta.user, &meta.description, &meta.extension)
            .unwrap();
        let count = 1 + rng.below(5);
        let oids: BTreeSet<Oid> = (0..count).map(|_| Oid(1 + rng.below(40) as u64)).collect();
        for oid in oids {
            let data = match rng.below(20) {
                0 if current.contains_key(&oid) => {
                    txn.restore(oid, None).unwrap();
                    None
                }
                1 if blobs => {
                    let bytes = blob_bytes(oid, tid);
                    let mut file = store.new_blob_file().unwrap();
                    file.write_all(&bytes).unwrap();
                    let serial = current.get(&oid).copied().unwrap_or(Tid::ZERO);
                    txn.store_blob(oid, serial, BLOB_PICKLE, file).unwrap();
                    model.blobs.insert((oid, tid), bytes);
                    Some(BLOB_PICKLE.to_vec())
                }
                2..=4 => {
                    let data = compressible_record(oid, tid);
                    txn.restore(oid, Some(&data)).unwrap();
                    Some(data)
                }
                _ => {
                    let data = pickle(oid, tid, 40 + rng.below(260));
                    txn.restore(oid, Some(&data)).unwrap();
                    Some(data)
                }
            };
            model.records.insert((oid, tid), data);
            current.insert(oid, tid);
        }
        txn.vote().unwrap();
        assert_eq!(txn.finish().unwrap(), tid);
        model.txns.insert(tid, meta);
    }
    assert!(model.records.values().any(Option::is_none), "no deletion");
    assert_eq!(model.blobs.is_empty(), !blobs, "the blobs");
    let (&(oid, tid), _) = model
        .records
        .iter()
        .find(|&(&(oid, tid), data)| data.as_ref() == Some(&compressible_record(oid, tid)))
        .expect("no compressed record");
    assert_eq!(store.record_info(oid, tid).unwrap().codec, Codec::Zstd);
    model
}

/// Return the stored frames of every row of `model` in the store of `vfs`.
fn frames(vfs: &MemVfs, model: &Model) -> Vec<Vec<u8>> {
    let store = open_vfs(vfs.clone()).unwrap();
    let keys = model
        .records
        .keys()
        .map(|&(oid, tid)| Key::Record(oid, tid))
        .chain(model.blobs.keys().map(|&(oid, tid)| Key::Blob(oid, tid)))
        .chain(model.txns.keys().map(|&tid| Key::Txn(tid)));
    keys.map(|key| testing::read_frame(&store, key).unwrap())
        .collect()
}

/// Return the offsets of the bytes of `file` that are inside a copy of one
/// of `frames`. The checksum of a frame, at bytes 24 to 31, finds it.
fn frame_bytes(file: &[u8], frames: &[Vec<u8>]) -> BTreeSet<usize> {
    let by_sum: BTreeMap<[u8; 8], &Vec<u8>> = frames
        .iter()
        .map(|frame| (frame[24..32].try_into().unwrap(), frame))
        .collect();
    let mut inside = BTreeSet::new();
    for at in 24..file.len().saturating_sub(8) {
        let sum: [u8; 8] = file[at..at + 8].try_into().unwrap();
        if let Some(frame) = by_sum.get(&sum) {
            let start = at - 24;
            if file[start..].starts_with(frame) {
                inside.extend(start..start + frame.len());
            }
        }
    }
    inside
}

/// Return the files of `vfs`.
fn files(vfs: &MemVfs) -> BTreeMap<String, Vec<u8>> {
    vfs.names()
        .into_iter()
        .map(|name| {
            let file = vfs.file(&name);
            let mut bytes = vec![0; file.len().unwrap() as usize];
            file.read(0, &mut bytes).unwrap();
            (name, bytes)
        })
        .collect()
}

/// Return a filesystem with `files`, the database file replaced by
/// `database`.
fn filesystem(files: &BTreeMap<String, Vec<u8>>, database: &[u8]) -> MemVfs {
    let vfs = MemVfs::new();
    for (name, bytes) in files {
        let bytes = if name == "zoe.redb" { database } else { bytes };
        let file = vfs.file(name);
        file.set_len(bytes.len() as u64).unwrap();
        file.write(0, bytes).unwrap();
    }
    vfs
}

/// Return the tid that `error` names, when it names one.
fn named_tid(error: &ZoeError) -> Option<Tid> {
    match error {
        ZoeError::CorruptTxn { tid }
        | ZoeError::CorruptRecord { tid, .. }
        | ZoeError::CorruptBlob { tid, .. } => Some(*tid),
        _ => None,
    }
}

/// Run every read path of `store`, compare each result with the exact
/// answer that `model` gives, and count its class in `reads`.
fn classify(store: &Store, model: &Model, reads: &mut Reads) {
    for oid in model.oids() {
        classify_oid(store, model, oid, reads);
    }
    for (&(oid, tid), bytes) in &model.blobs {
        let class = match store.open_blob(oid, tid) {
            Ok(mut reader) => {
                let mut read = Vec::new();
                match reader.read_to_end(&mut read) {
                    Ok(_) if read == *bytes => Class::Ok,
                    Ok(_) => Class::Wrong,
                    Err(_) => Class::Error,
                }
            }
            Err(ZoeError::NotFound { .. }) => Class::Hidden,
            Err(_) => Class::Error,
        };
        reads.add(class, || format!("the blob of {oid:?} at {tid:?}"));
    }
    reads.add(iterator_class(store, model, None, None), || {
        "the iterator".to_owned()
    });
    for &tid in model.txns.keys() {
        let class = iterator_class(store, model, Some(tid), Some(tid));
        reads.add(class, || format!("the iterator at {tid:?}"));
    }
    reads.add(iternext_class(store, model), || {
        "a walk of record_iternext".to_owned()
    });
    let live = model.live();
    for oid in model.oids() {
        let class = iternext_from_class(store, model, &live, oid);
        reads.add(class, || format!("record_iternext from {oid:?}"));
    }
}

/// Run the reads of the records of `oid` and count their classes.
fn classify_oid(store: &Store, model: &Model, oid: Oid, reads: &mut Reads) {
    let (newest, current) = model.newest(oid).expect("the oid has a record");
    let class = match store.load(oid) {
        Ok((data, serial)) if !model.has(oid, serial, &data) => Class::Wrong,
        Ok((_, serial)) if serial == newest => Class::Ok,
        Ok(_) => Class::Stale,
        Err(ZoeError::NotFound { .. }) if current.is_none() => Class::Ok,
        Err(ZoeError::NotFound { .. }) => Class::Hidden,
        Err(_) => Class::Error,
    };
    reads.add(class, || format!("load of {oid:?}"));

    let tids: Vec<Tid> = model
        .versions(oid, ..)
        .iter()
        .map(|&(tid, _)| tid)
        .collect();
    let bounds = tids.iter().flat_map(|&tid| [tid, Tid(tid.0 + 1)]);
    for bound in bounds.chain([Tid::MAX]) {
        let class = load_before_class(store, model, oid, bound);
        reads.add(class, || format!("load_before of {oid:?} before {bound:?}"));
    }
    for &tid in &tids {
        let deleted = model.records[&(oid, tid)].is_none();
        let class = match store.load_serial(oid, tid) {
            Ok(data) if model.has(oid, tid, &data) => Class::Ok,
            Ok(_) => Class::Wrong,
            Err(ZoeError::NotFound { .. }) if deleted => Class::Ok,
            Err(ZoeError::NotFound { .. }) => Class::Hidden,
            Err(_) => Class::Error,
        };
        reads.add(class, || format!("load_serial of {oid:?} at {tid:?}"));
        let class = match store.record_info(oid, tid) {
            Ok(info) if Some(info.data_len) == model.len(oid, tid) => Class::Ok,
            Ok(_) => Class::Wrong,
            Err(ZoeError::NotFound { .. }) => Class::Hidden,
            Err(_) => Class::Error,
        };
        reads.add(class, || format!("record_info of {oid:?} at {tid:?}"));
    }

    let class = match store.history(oid, 1_000) {
        Ok(history) => {
            let newest_first = history.windows(2).all(|pair| pair[0].tid > pair[1].tid);
            let committed = history.iter().all(|entry| {
                model.len(oid, entry.tid) == Some(entry.size)
                    && model.txns.get(&entry.tid).is_some_and(|meta| {
                        meta.user == entry.user && meta.description == entry.description
                    })
            });
            if !newest_first || !committed {
                Class::Wrong
            } else if history.len() < tids.len() {
                Class::Hidden
            } else {
                Class::Ok
            }
        }
        Err(ZoeError::NotFound { .. }) => Class::Hidden,
        Err(_) => Class::Error,
    };
    reads.add(class, || format!("history of {oid:?}"));
}

/// Return the class of `load_before(oid, bound)`.
fn load_before_class(store: &Store, model: &Model, oid: Oid, bound: Tid) -> Class {
    let expected = model.before(oid, bound);
    let next = model.next(oid, bound);
    match store.load_before(oid, bound) {
        Ok(Some(found)) => {
            let next_inside = found
                .next
                .is_none_or(|tid| tid >= bound && model.records.contains_key(&(oid, tid)));
            if found.serial >= bound || !model.has(oid, found.serial, &found.data) || !next_inside {
                Class::Wrong
            } else if Some(found.serial) != expected.map(|(tid, _)| tid) || found.next != next {
                // An older record as the current one, or a next serial that
                // is missing or skips a record.
                Class::Stale
            } else {
                Class::Ok
            }
        }
        Ok(None) if expected.is_none() => Class::Ok,
        Ok(None) => Class::Hidden,
        Err(ZoeError::NotFound { .. }) if expected.is_some_and(|(_, data)| data.is_none()) => {
            Class::Ok
        }
        Err(ZoeError::NotFound { .. }) => Class::Hidden,
        Err(_) => Class::Error,
    }
}

/// Return the class of the transaction iterator from `start` to `stop`.
/// It is the worst class of its items. A transaction of the range that no
/// item gives and that no error names is hidden.
fn iterator_class(store: &Store, model: &Model, start: Option<Tid>, stop: Option<Tid>) -> Class {
    let range = start.unwrap_or(Tid::ZERO)..=stop.unwrap_or(Tid::MAX);
    let Ok(txns) = store.iterator(start, stop) else {
        return Class::Error;
    };
    let mut class = Class::Ok;
    let mut given = BTreeSet::new();
    let mut last = None;
    let mut unnamed = false;
    // An iterator gives at most one item for each row and each tid of the
    // records.
    for item in txns.take(model.txns.len() + model.records.len() + 1) {
        let txn = match item {
            Ok(txn) => txn,
            Err(error) => {
                class = class.max(Class::Error);
                match named_tid(&error) {
                    Some(tid) => {
                        given.insert(tid);
                    }
                    None => unnamed = true,
                }
                continue;
            }
        };
        let expected = model.records.keys().filter(|&&(_, tid)| tid == txn.tid);
        let committed = model.txns.get(&txn.tid).is_some_and(|meta| {
            meta.user == txn.user
                && meta.description == txn.description
                && meta.extension == txn.extension
        }) && txn.records.iter().all(|record| {
            record.tid == txn.tid && model.records.get(&(record.oid, txn.tid)) == Some(&record.data)
        }) && txn.records.windows(2).all(|pair| pair[0].oid < pair[1].oid)
            && last.is_none_or(|last| txn.tid > last)
            && range.contains(&txn.tid);
        class = class.max(if !committed {
            Class::Wrong
        } else if txn.records.len() < expected.count() {
            Class::Hidden
        } else {
            Class::Ok
        });
        given.insert(txn.tid);
        last = Some(txn.tid);
    }
    if !unnamed && model.txns.range(range).any(|(tid, _)| !given.contains(tid)) {
        class = class.max(Class::Hidden);
    }
    class
}

/// Return the class of a walk of `record_iternext` over every current
/// record. A current record that the walk passes is hidden.
fn iternext_class(store: &Store, model: &Model) -> Class {
    let live = model.live();
    let mut class = Class::Ok;
    let mut walked: Vec<Oid> = Vec::new();
    let mut failed = false;
    let mut next = None;
    for _ in 0..=live.len() {
        let found = match store.record_iternext(next) {
            Ok(Some(found)) => found,
            Ok(None) => break,
            Err(_) => {
                failed = true;
                break;
            }
        };
        let in_order = walked.last().is_none_or(|&last| found.oid > last)
            && next.is_none_or(|from| found.oid >= from);
        if !model.has(found.oid, found.tid, &found.data) || !in_order {
            class = class.max(Class::Wrong);
        } else if model.newest(found.oid).map(|(tid, _)| tid) != Some(found.tid) {
            class = class.max(Class::Stale);
        }
        walked.push(found.oid);
        match found.next {
            Some(oid) if oid > found.oid => next = Some(oid),
            Some(_) => {
                class = class.max(Class::Wrong);
                break;
            }
            None => break,
        }
    }
    if failed {
        class = class.max(Class::Error);
    }
    // After an error, the walk cannot see the oids after the last one.
    let reached = walked.last().copied();
    let passed = live
        .iter()
        .any(|oid| !walked.contains(oid) && (!failed || reached.is_some_and(|last| *oid < last)));
    if passed {
        class = class.max(Class::Hidden);
    }
    class
}

/// Return the class of `record_iternext(Some(from))`. `live` holds the
/// oids whose newest record is not a deletion.
fn iternext_from_class(store: &Store, model: &Model, live: &[Oid], from: Oid) -> Class {
    let expected = live.iter().copied().find(|&oid| oid >= from);
    let found = match store.record_iternext(Some(from)) {
        Ok(Some(found)) => found,
        Ok(None) if expected.is_none() => return Class::Ok,
        Ok(None) => return Class::Hidden,
        Err(_) => return Class::Error,
    };
    let next_known = found
        .next
        .is_none_or(|next| next > found.oid && model.newest(next).is_some());
    if found.oid < from || !model.has(found.oid, found.tid, &found.data) || !next_known {
        return Class::Wrong;
    }
    let mut class = Class::Ok;
    // An older record as the current one: of a deleted oid or of a live
    // oid, or a next oid whose newest record is a deletion.
    let current = model.newest(found.oid).map(|(tid, _)| tid) == Some(found.tid);
    let next_live = found.next.is_none_or(|next| live.contains(&next));
    if !live.contains(&found.oid) || !current || !next_live {
        class = class.max(Class::Stale);
    }
    // A live oid that the read passes, as the record or as the next oid.
    let after = live.iter().copied().find(|&oid| oid > found.oid);
    let passed_next = after.is_some_and(|after| found.next.is_none_or(|next| next > after));
    if expected.is_some_and(|oid| found.oid > oid) || passed_next {
        class = class.max(Class::Hidden);
    }
    class
}

/// The store that `build` writes.
struct Fixture {
    /// The files of the store, by name.
    files: Arc<BTreeMap<String, Vec<u8>>>,
    model: Arc<Model>,
    /// The stored frame of each row.
    frames: Vec<Vec<u8>>,
}

impl Fixture {
    fn new() -> Self {
        let vfs = MemVfs::new();
        let model = build(&vfs);
        let frames = frames(&vfs, &model);
        let files = files(&vfs);
        {
            // The intact store gives the exact answer to every read.
            let store = open_vfs(filesystem(&files, &files["zoe.redb"])).unwrap();
            let mut reads = Reads::default();
            classify(&store, &model, &mut reads);
            assert_eq!(reads.counts[1..], [0; 4], "{:?}", reads.notes);
        }
        Self {
            files: Arc::new(files),
            model: Arc::new(model),
            frames,
        }
    }

    fn database(&self) -> &[u8] {
        &self.files["zoe.redb"]
    }
}

/// Return `bytes` with the bit `bit` of the byte `byte` flipped.
fn flip(bytes: &[u8], byte: usize, bit: usize) -> Vec<u8> {
    let mut flipped = bytes.to_vec();
    flipped[byte] ^= 1 << bit;
    flipped
}

/// Run `check` on a check thread. A check that does not end in time is a
/// hang, and its thread runs on until the process ends.
fn check_in_time(check: impl FnOnce() -> Outcome + Send + 'static) -> Outcome {
    quiet_check_panics();
    let (done, wait) = mpsc::channel();
    thread::Builder::new()
        .name(CHECK_THREAD.to_owned())
        .spawn(move || {
            let _ = done.send(check());
        })
        .unwrap();
    match wait.recv_timeout(HANG) {
        Ok(outcome) => outcome,
        Err(mpsc::RecvTimeoutError::Timeout) => Outcome::Hang,
        Err(mpsc::RecvTimeoutError::Disconnected) => Outcome::Panic(Reads::default()),
    }
}

/// Open the store of `fixture` with the bit `bit` of the byte `at` of its
/// database file flipped, and run every read.
fn raw_outcome(fixture: &Fixture, at: usize, bit: usize) -> Outcome {
    let flipped = flip(fixture.database(), at, bit);
    let (files, model) = (Arc::clone(&fixture.files), Arc::clone(&fixture.model));
    check_in_time(move || {
        let mut reads = Reads::default();
        let opened = panic::catch_unwind(AssertUnwindSafe(|| {
            let store = open_vfs(filesystem(&files, &flipped)).ok()?;
            classify(&store, &model, &mut reads);
            // The close of the database can panic too.
            drop(store);
            Some(())
        }));
        match opened {
            Ok(Some(())) => Outcome::Read(reads),
            Ok(None) => Outcome::Refused,
            Err(_) => Outcome::Panic(reads),
        }
    })
}

/// Write `outcome` as the words of a line of a child.
fn encode(outcome: &Outcome) -> String {
    let counts = |reads: &Reads| reads.counts.map(|count| count.to_string()).join(" ");
    match outcome {
        Outcome::Read(reads) => format!("read {}", counts(reads)),
        Outcome::Panic(reads) => format!("panic {}", counts(reads)),
        Outcome::Refused => "refused".to_owned(),
        Outcome::Hang => "hang".to_owned(),
        Outcome::Abort => "abort".to_owned(),
    }
}

/// Read the outcome that `encode` wrote, with the notes of its reads.
fn decode<'a>(mut words: impl Iterator<Item = &'a str>, notes: Vec<String>) -> Outcome {
    let kind = words.next();
    let mut counts = [0; 5];
    for (count, word) in counts.iter_mut().zip(words) {
        *count = word.parse().expect("a count");
    }
    let reads = Reads { counts, notes };
    match kind {
        Some("read") => Outcome::Read(reads),
        Some("panic") => Outcome::Panic(reads),
        Some("refused") => Outcome::Refused,
        Some("hang") => Outcome::Hang,
        Some(kind) => panic!("unknown outcome {kind}"),
        None => panic!("no outcome"),
    }
}

/// Run the flips from `from` as a child: write a line before each flip,
/// then a line for each note and one for the outcome.
fn run_child(fixture: &Fixture, flips: &[(usize, usize)], from: usize) {
    for (n, &(at, bit)) in flips.iter().enumerate().skip(from) {
        println!("{TAG} start {n}");
        let outcome = raw_outcome(fixture, at, bit);
        for note in outcome.reads().map_or(&[][..], |reads| &reads.notes) {
            println!("{TAG} note {n} {note}");
        }
        println!("{TAG} done {n} {}", encode(&outcome));
    }
}

/// What the parent reads from the lines of its children, one child after
/// the other.
struct Reader {
    outcomes: Vec<Option<Outcome>>,
    /// The flip that the current child started and did not finish.
    started: Option<usize>,
    /// The notes of the flip that the current child runs.
    notes: Vec<String>,
}

impl Reader {
    fn new(count: usize) -> Self {
        Self {
            outcomes: vec![None; count],
            started: None,
            notes: Vec::new(),
        }
    }

    /// Read one line of the current child. Text can come before the tag:
    /// libtest writes `test … ` before the first line of a child.
    fn line(&mut self, line: &str) {
        let Some(at) = line.find(TAG) else {
            return;
        };
        let mut words = line[at + TAG.len()..].split_whitespace();
        let (word, n) = (
            words.next(),
            words.next().and_then(|n| n.parse::<usize>().ok()),
        );
        match (word, n) {
            (Some("start"), Some(n)) => self.started = Some(n),
            (Some("note"), Some(_)) => self.notes.push(words.collect::<Vec<_>>().join(" ")),
            (Some("done"), Some(n)) => {
                self.outcomes[n] = Some(decode(words, std::mem::take(&mut self.notes)));
                self.started = None;
            }
            _ => panic!("a child wrote {line:?}"),
        }
    }

    /// End the current child. `success` tells if it exited with success,
    /// and `failure` describes its exit. Return the flip after the one
    /// where the child aborted, or `None` when the child did all its flips.
    fn end(&mut self, success: bool, failure: impl FnOnce() -> String) -> Option<usize> {
        self.notes.clear();
        match self.started.take() {
            Some(n) => {
                self.outcomes[n] = Some(Outcome::Abort);
                Some(n + 1)
            }
            None => {
                assert!(success, "a child failed out of a flip: {}", failure());
                None
            }
        }
    }

    fn outcomes(self) -> Vec<Outcome> {
        let outcomes = self.outcomes.into_iter().enumerate();
        outcomes
            .map(|(n, outcome)| outcome.unwrap_or_else(|| panic!("no outcome for flip {n}")))
            .collect()
    }
}

/// Run the flips of the test `test` in child processes of this test, and
/// return the outcome of each flip. A child that stops during a flip
/// aborted in it, and the next child starts at the flip after it.
fn run_children(test: &str, fixture: &Fixture, count: usize) -> Vec<Outcome> {
    let hash = xxh3_64(fixture.database());
    let mut reader = Reader::new(count);
    let mut from = 0;
    while from < count {
        let spawning = spawns();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([test, "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD, format!("{from} {hash:x}"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(spawning);
        let stderr = child.stderr.take().unwrap();
        let errors = thread::spawn(move || {
            let mut text = String::new();
            let _ = BufReader::new(stderr).read_to_string(&mut text);
            text
        });
        for line in BufReader::new(child.stdout.take().unwrap()).lines() {
            reader.line(&line.unwrap());
        }
        let status = child.wait().unwrap();
        let errors = errors.join().unwrap();
        match reader.end(status.success(), || format!("{status}\n{errors}")) {
            Some(next) => from = next,
            None => break,
        }
    }
    reader.outcomes()
}

#[test]
fn the_reader_takes_a_late_tag_and_two_aborts_in_a_row() {
    let test = "test flips_anywhere_in_the_database_file_never_return_wrong_data ...";
    let mut reader = Reader::new(4);
    // The first child aborts in flip 1, and the second child aborts in its
    // first flip, flip 2. Each first line has the text of libtest before
    // the tag.
    let children: [(&[String], bool, Option<usize>); 3] = [
        (
            &[
                "running 1 test".to_owned(),
                format!("{test} {TAG} start 0"),
                format!("{TAG} done 0 refused"),
                format!("{TAG} start 1"),
            ],
            false,
            Some(2),
        ),
        (
            &["running 1 test".to_owned(), format!("{test} {TAG} start 2")],
            false,
            Some(3),
        ),
        (
            &[
                "running 1 test".to_owned(),
                format!("{test} {TAG} start 3"),
                format!("{TAG} note 3 Hidden: a read"),
                format!("{TAG} done 3 read 1 0 1 0 0"),
                "ok".to_owned(),
            ],
            true,
            None,
        ),
    ];
    for (lines, success, next) in children {
        lines.iter().for_each(|line| reader.line(line));
        assert_eq!(reader.end(success, String::new), next);
    }
    let reads = Reads {
        counts: [1, 0, 1, 0, 0],
        notes: vec!["Hidden: a read".to_owned()],
    };
    assert_eq!(
        reader.outcomes(),
        [
            Outcome::Refused,
            Outcome::Abort,
            Outcome::Abort,
            Outcome::Read(reads),
        ]
    );
}

/// Flip seeded bits of the database file of the fixture at the offsets
/// that `places` gives, in child processes, and count the classes. A wrong
/// read fails the test. `test` is the name of the calling test.
fn raw_run(kind: &str, test: &str, places: impl Fn(&Fixture) -> Vec<usize>) {
    let fixture = Fixture::new();
    let places = places(&fixture);
    let seed = seed();
    let mut rng = Rng::new(seed);
    let flips: Vec<(usize, usize)> = (0..flips())
        .map(|_| (places[rng.below(places.len())], rng.below(8)))
        .collect();
    if let Ok(spec) = std::env::var(CHILD) {
        let (from, hash) = spec.split_once(' ').expect("a first flip and a hash");
        let built = format!("{:x}", xxh3_64(fixture.database()));
        assert_eq!(built, hash, "the child built another database file");
        run_child(&fixture, &flips, from.parse().expect("a first flip"));
        return;
    }
    let outcomes = run_children(test, &fixture, flips.len());
    let mut tally = Tally::default();
    for (n, (&(at, bit), outcome)) in flips.iter().zip(&outcomes).enumerate() {
        let what = format!("flip {n}: byte {at} bit {bit}");
        tally.add(&what, outcome, &[Class::Wrong]);
    }
    let run = format!("flips {kind}, seed {seed:#x}, {} build", profile());
    eprintln!("bit {run}: {tally}");
    assert!(
        tally.failures.is_empty(),
        "{} {run} gave wrong data. ZOE_FLIP_SEED={seed:#x} runs them again.\n{}",
        tally.failures.len(),
        tally.failures.join("\n")
    );
}

#[test]
fn flips_anywhere_in_the_database_file_never_return_wrong_data() {
    raw_run(
        "anywhere in the database file",
        "flips_anywhere_in_the_database_file_never_return_wrong_data",
        |fixture| {
            let database = fixture.database();
            (0..database.len())
                .filter(|&at| database[at] != 0)
                .collect()
        },
    );
}

/// The flips miss every stored frame, so they hit the pages and the keys
/// of redb.
#[test]
fn flips_in_the_index_of_the_database_file_never_return_wrong_data() {
    raw_run(
        "in the index of the database file",
        "flips_in_the_index_of_the_database_file_never_return_wrong_data",
        |fixture| {
            let database = fixture.database();
            let inside = frame_bytes(database, &fixture.frames);
            let index: Vec<usize> = (0..database.len())
                .filter(|&at| database[at] != 0 && !inside.contains(&at))
                .collect();
            assert!(!index.is_empty());
            index
        },
    );
}

/// Where a flip in a stored frame or a blob file goes.
enum Target {
    /// A stored frame, through the test hook.
    Frame(Key),
    /// A blob file of the filesystem.
    BlobFile(String),
}

/// Write `bytes` to `target` in `store`, whose filesystem is `vfs`.
fn write_target(store: &Store, vfs: &MemVfs, target: &Target, bytes: &[u8]) {
    match target {
        Target::Frame(key) => testing::write_frame(store, *key, bytes).unwrap(),
        Target::BlobFile(name) => {
            let file = vfs.file(name);
            file.set_len(bytes.len() as u64).unwrap();
            file.write(0, bytes).unwrap();
        }
    }
}

/// A flip in a stored frame, of a record of either codec, of a transaction
/// row or of a blob record, or in a blob file, makes the reads of it fail.
/// No read in the whole store gives wrong, stale or hidden data, and each
/// flip gives at least one error.
#[test]
fn flips_in_stored_frames_and_blob_files_are_errors_and_hide_nothing() {
    let fixture = Fixture::new();
    let model = &fixture.model;
    let vfs = filesystem(&fixture.files, fixture.database());
    let store = open_vfs(vfs.clone()).unwrap();
    let keys = model
        .records
        .keys()
        .map(|&(oid, tid)| Key::Record(oid, tid))
        .chain(model.blobs.keys().map(|&(oid, tid)| Key::Blob(oid, tid)))
        .chain(model.txns.keys().map(|&tid| Key::Txn(tid)));
    let mut targets: Vec<(Target, Vec<u8>)> = keys
        .map(|key| {
            (
                Target::Frame(key),
                testing::read_frame(&store, key).unwrap(),
            )
        })
        .collect();
    targets.extend(
        fixture
            .files
            .iter()
            .filter(|(name, _)| name.ends_with(".blob"))
            .map(|(name, bytes)| (Target::BlobFile(name.clone()), bytes.clone())),
    );
    assert_eq!(
        targets.len(),
        model.records.len() + 2 * model.blobs.len() + model.txns.len()
    );

    let seed = seed();
    let mut rng = Rng::new(seed);
    let mut tally = Tally::default();
    for n in 0..flips() {
        let (target, bytes) = &targets[rng.below(targets.len())];
        let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
        write_target(&store, &vfs, target, &flip(bytes, byte, bit));
        let mut reads = Reads::default();
        classify(&store, model, &mut reads);
        write_target(&store, &vfs, target, bytes);
        let what = match target {
            Target::Frame(key) => format!("flip {n}: byte {byte} bit {bit} of {key:?}"),
            Target::BlobFile(name) => format!("flip {n}: byte {byte} bit {bit} of {name}"),
        };
        assert!(reads.has(Class::Error), "{what} went unseen");
        tally.add(
            &what,
            &Outcome::Read(reads),
            &[Class::Wrong, Class::Stale, Class::Hidden],
        );
    }
    let run = format!(
        "flips in stored frames, seed {seed:#x}, {} build",
        profile()
    );
    eprintln!("bit {run}: {tally}");
    assert!(
        tally.failures.is_empty(),
        "{} {run} gave wrong, stale or hidden data. ZOE_FLIP_SEED={seed:#x} runs them again.\n{}",
        tally.failures.len(),
        tally.failures.join("\n")
    );
}

/// The encrypted store of the harness: the store of `build` with a
/// wrapping key and without blobs.
struct SealedFixture {
    vfs: MemVfs,
    model: Model,
}

impl SealedFixture {
    fn new() -> Self {
        let vfs = MemVfs::new();
        let model = build_with(open_sealed(vfs.clone(), false).unwrap(), false);
        let store = open_sealed(vfs.clone(), false).unwrap();
        let mut reads = Reads::default();
        classify(&store, &model, &mut reads);
        assert_eq!(reads.counts[1..], [0; 4], "{:?}", reads.notes);
        Self { vfs, model }
    }

    /// Return the key and the stored frame of each record and each
    /// transaction row, from `store`. Each frame has the flag of a seal.
    fn frames(&self, store: &Store) -> Vec<(Key, Vec<u8>)> {
        let keys = self
            .model
            .records
            .keys()
            .map(|&(oid, tid)| Key::Record(oid, tid))
            .chain(self.model.txns.keys().map(|&tid| Key::Txn(tid)));
        keys.map(|key| {
            let frame = testing::read_frame(store, key).unwrap();
            assert_eq!(frame[1], FLAG_SEALED, "{key:?}");
            (key, frame)
        })
        .collect()
    }
}

/// A flip in a sealed frame, of a record of either codec or of a
/// transaction row, makes the reads of it fail: the checksum of the frame
/// covers the stored bytes. No read in the whole store gives wrong, stale
/// or hidden data, and each flip gives at least one error.
#[test]
fn flips_in_sealed_frames_are_errors_and_hide_nothing() {
    let fixture = SealedFixture::new();
    let store = open_sealed(fixture.vfs.clone(), false).unwrap();
    let targets = fixture.frames(&store);
    let seed = seed();
    let mut rng = Rng::new(seed);
    let mut tally = Tally::default();
    for n in 0..flips() {
        let (key, bytes) = &targets[rng.below(targets.len())];
        let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
        testing::write_frame(&store, *key, &flip(bytes, byte, bit)).unwrap();
        let mut reads = Reads::default();
        classify(&store, &fixture.model, &mut reads);
        testing::write_frame(&store, *key, bytes).unwrap();
        let what = format!("flip {n}: byte {byte} bit {bit} of the sealed {key:?}");
        assert!(reads.has(Class::Error), "{what} went unseen");
        tally.add(
            &what,
            &Outcome::Read(reads),
            &[Class::Wrong, Class::Stale, Class::Hidden],
        );
    }
    let run = format!(
        "flips in sealed frames, seed {seed:#x}, {} build",
        profile()
    );
    eprintln!("bit {run}: {tally}");
    assert!(
        tally.failures.is_empty(),
        "{} {run} gave wrong, stale or hidden data. ZOE_FLIP_SEED={seed:#x} runs them again.\n{}",
        tally.failures.len(),
        tally.failures.join("\n")
    );
}

/// A flip in the previous serial, the codec, the nonce, the cipher text or
/// the tag of a sealed record, under a checksum that the case writes
/// again, passes the checksum and reaches the seal. The tag of the seal
/// refuses it: each read of the record raises `CorruptRecord` with its oid
/// and its tid, never data. Every bit of the header bytes of the seal and
/// of the nonce, and one seeded bit of each later byte, is flipped.
#[test]
fn a_flip_in_a_sealed_record_under_a_valid_checksum_fails_the_tag_of_the_seal() {
    let fixture = SealedFixture::new();
    let store = open_sealed(fixture.vfs.clone(), false).unwrap();
    let seed = seed();
    let mut rng = Rng::new(seed);
    let current: Vec<(Oid, Tid)> = fixture
        .model
        .oids()
        .into_iter()
        .filter_map(|oid| match fixture.model.newest(oid) {
            Some((tid, Some(_))) => Some((oid, tid)),
            _ => None,
        })
        .collect();
    let mut count = 0;
    for &(oid, tid) in current.iter().take(4) {
        let frame = testing::read_frame(&store, Key::Record(oid, tid)).unwrap();
        assert_eq!(
            frame[20..22],
            [0, 0],
            "a sealed frame has no typed-field slots"
        );
        let key = record_key(oid, tid);
        let mut places: Vec<(usize, usize)> = Vec::new();
        // The codec byte: its low bit turns one codec into the other.
        places.push((2, 0));
        // The previous serial and the nonce, every bit.
        for byte in (8..16).chain(32..44) {
            places.extend((0..8).map(|bit| (byte, bit)));
        }
        // The cipher text and the tag, one seeded bit of each byte.
        places.extend((44..frame.len()).map(|byte| (byte, rng.below(8))));
        for (byte, bit) in places {
            let mut damaged = frame.clone();
            damaged[byte] ^= 1 << bit;
            seal(&key, &mut damaged);
            testing::write_frame(&store, Key::Record(oid, tid), &damaged).unwrap();
            let what = format!(
                "byte {byte} bit {bit} of the sealed record of {oid:?} at {tid:?}, seed {seed:#x}, {} build",
                profile()
            );
            for (read, result) in read_current(&store, oid, tid) {
                match result {
                    Err(ZoeError::CorruptRecord { oid: o, tid: t }) if (o, t) == (oid, tid) => {}
                    other => panic!("{what}: {read} gave {other:?}"),
                }
            }
            count += 1;
        }
        testing::write_frame(&store, Key::Record(oid, tid), &frame).unwrap();
        assert!(store.load(oid).is_ok());
    }
    eprintln!(
        "flips under a valid checksum in sealed records, seed {seed:#x}, {} build: {count} flips, each refused by the tag",
        profile()
    );
}

/// The scrub opens the encrypted store without its key. A flip in a
/// sealed frame, of a record or of a transaction row, is the one fault of
/// its report, with its key space and its key.
#[test]
fn the_scrub_without_the_key_lists_each_flip_in_a_sealed_frame_and_nothing_else() {
    let fixture = SealedFixture::new();
    let store = open_sealed(fixture.vfs.clone(), false).unwrap();
    let targets = fixture.frames(&store);
    drop(store);
    let scrub = |vfs: &MemVfs| {
        let store = open_sealed(vfs.clone(), true).unwrap();
        assert!(matches!(
            store.load(fixture.model.live()[0]),
            Err(ZoeError::KeyRequired)
        ));
        scrubbed(&store)
    };
    let (report, faults) = scrub(&fixture.vfs);
    assert!(faults.is_empty(), "the intact store: {:#?}", report.faults);
    assert!(report.frames > 0);

    let seed = seed();
    let mut rng = Rng::new(seed);
    let count = flips().min(60);
    for n in 0..count {
        let (key, bytes) = &targets[rng.below(targets.len())];
        let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
        let vfs = fixture.vfs.durable_copy();
        {
            let store = open_sealed(vfs.clone(), false).unwrap();
            testing::write_frame(&store, *key, &flip(bytes, byte, bit)).unwrap();
        }
        let expected = match *key {
            Key::Record(oid, tid) => (Space::Records, Row::Record { oid, tid }),
            Key::Txn(tid) => (Space::Txns, Row::Txn { tid }),
            other => panic!("{other:?}"),
        };
        let (report, faults) = scrub(&vfs);
        assert_eq!(
            faults,
            std::slice::from_ref(&expected),
            "flip {n}: byte {byte} bit {bit} of the sealed {key:?}, seed {seed:#x}, {} build: {:#?}",
            profile(),
            report.faults
        );
    }
    eprintln!(
        "scrub without the key of flips in sealed frames, seed {seed:#x}, {} build: {count} flips, each listed once",
        profile()
    );
}

/// The tag of the key space `records`, the first byte of the checksum
/// input of a record.
const RECORDS_TAG: u8 = 1;

/// Seal `frame` again: write the checksum of its bytes as a record under
/// `key`. The frame has no typed-field slots.
fn seal(key: &[u8], frame: &mut [u8]) {
    let mut hasher = Xxh3::new();
    hasher.update(&[RECORDS_TAG]);
    hasher.update(key);
    hasher.update(&frame[..24]);
    hasher.update(&frame[32..]);
    frame[24..32].copy_from_slice(&hasher.digest().to_le_bytes());
}

/// The record key of `oid` at `tid`: both big-endian.
fn record_key(oid: Oid, tid: Tid) -> [u8; 16] {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&oid.0.to_be_bytes());
    key[8..].copy_from_slice(&tid.0.to_be_bytes());
    key
}

/// Run every read of the record of `oid` at `tid`, which is current. Each
/// result holds the data. `record_info` and `history` give only a length,
/// so their result holds that number of zero bytes.
fn read_current(
    store: &Store,
    oid: Oid,
    tid: Tid,
) -> Vec<(&'static str, Result<Vec<u8>, ZoeError>)> {
    let length = |len: u64| vec![0; len as usize];
    vec![
        ("load", store.load(oid).map(|(data, _)| data)),
        (
            "load_before",
            store
                .load_before(oid, Tid(tid.0 + 1))
                .map(|found| found.map(|found| found.data).unwrap_or_default()),
        ),
        ("load_serial", store.load_serial(oid, tid)),
        (
            "record_info",
            store
                .record_info(oid, tid)
                .map(|info| length(info.data_len)),
        ),
        (
            "history",
            store
                .history(oid, 10)
                .map(|history| length(history[0].size)),
        ),
        (
            "iterator",
            store
                .iterator(Some(tid), Some(tid))
                .and_then(|txns| txns.collect::<Result<Vec<_>, _>>())
                .map(|txns| txns[0].records[0].data.clone().unwrap_or_default()),
        ),
        (
            "record_iternext",
            store
                .record_iternext(Some(oid))
                .map(|found| found.map(|found| found.data).unwrap_or_default()),
        ),
    ]
}

/// A zstd payload with a flipped bit and a valid checksum reaches the
/// decoder. Every read then raises `CorruptRecord`, or every read gives
/// the same data: zstd frames carry no checksum of their own, so a flip in
/// a literal can decode. A read never panics and never gives another
/// error.
#[test]
fn a_damaged_zstd_payload_under_a_valid_checksum_raises_corrupt_record_or_decodes() {
    let store = open_vfs(MemVfs::new()).unwrap();
    let (oid, tid) = (Oid(1), Tid(FIRST_TID));
    let data = compressible_record(oid, tid);
    let mut txn = store.tpc_begin_restore(tid, b"", b"zstd", b"").unwrap();
    txn.restore(oid, Some(&data)).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    assert_eq!(store.record_info(oid, tid).unwrap().codec, Codec::Zstd);

    let frame = testing::read_frame(&store, Key::Record(oid, tid)).unwrap();
    assert_eq!(frame[20..22], [0, 0], "the frame has no typed-field slots");
    let key = record_key(oid, tid);
    let seed = seed();
    let mut rng = Rng::new(seed);
    // Every bit of the zstd frame header and of the first block header,
    // where the lengths are, and one seeded bit of each later byte.
    let flips = (32..frame.len()).flat_map(|byte| {
        let bits: Vec<usize> = if byte < 32 + 24 {
            (0..8).collect()
        } else {
            vec![rng.below(8)]
        };
        bits.into_iter().map(move |bit| (byte, bit))
    });
    let (mut corrupt, mut decoded) = (0, 0);
    for (byte, bit) in flips.collect::<Vec<_>>() {
        let mut damaged = frame.clone();
        damaged[byte] ^= 1 << bit;
        seal(&key, &mut damaged);
        testing::write_frame(&store, Key::Record(oid, tid), &damaged).unwrap();
        let what = format!("byte {byte} bit {bit} of the zstd frame, seed {seed:#x}");
        let reads = read_current(&store, oid, tid);
        let mut data: Option<&Vec<u8>> = None;
        for (read, result) in &reads {
            match result {
                Err(ZoeError::CorruptRecord { oid: o, tid: t }) if (*o, *t) == (oid, tid) => {}
                Ok(read_data) => {
                    let same = match (*read, data) {
                        (_, None) => true,
                        ("record_info" | "history", Some(data)) => read_data.len() == data.len(),
                        (_, Some(data)) => read_data == data,
                    };
                    assert!(same, "{what}: {read} gave other data");
                    if !matches!(*read, "record_info" | "history") {
                        data = Some(read_data);
                    }
                }
                Err(error) => panic!("{what}: {read} gave {error:?}"),
            }
        }
        let failed = reads.iter().filter(|(_, result)| result.is_err()).count();
        assert!(
            failed == 0 || failed == reads.len(),
            "{what}: some reads failed and some gave data: {reads:?}"
        );
        if failed == 0 {
            decoded += 1;
        } else {
            corrupt += 1;
        }
    }
    assert!(corrupt > 0, "no flip broke the zstd frame");
    eprintln!("zstd flips: {corrupt} raised CorruptRecord, {decoded} decoded");

    testing::write_frame(&store, Key::Record(oid, tid), &frame).unwrap();
    assert_eq!(store.load(oid).unwrap(), (data, tid));
}

/// The catalog of the cases of the text deltas.
const CATALOG: Oid = Oid(7);

/// One frame of `text_deltas` of the cases of the text deltas: its key,
/// its stored bytes, the rid of a text delta, and the tid of its commit.
struct DeltaFrame {
    key: Vec<u8>,
    bytes: Vec<u8>,
    rid: Option<i32>,
    tid: Tid,
}

/// Commit the deltas of the cases into a new store in `vfs`: a text delta
/// with codec 0, a text delta that zstd shrinks, an unindex, a clear delta
/// and a text delta after it. Return the frames of the first four.
fn delta_frames(vfs: &MemVfs) -> Vec<DeltaFrame> {
    let options = Options {
        compression: Compression::default(),
        ..Options::default()
    };
    let store = Store::open_full(vfs.clone(), SystemClock, options).unwrap();
    let mut tids = Vec::new();
    let long = "a long text of many words that zstd shrinks ".repeat(8);
    for (rid, text) in [(1, Some("short")), (2, Some(long.as_str())), (3, None)] {
        let before = Tid(store.last_transaction().0 + 1);
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        match text {
            Some(text) => txn.text_set(CATALOG, "Title", rid, "en", text, before),
            None => {
                txn.text_set(CATALOG, "Title", rid, "en", "gone", before)
                    .unwrap();
                txn.vote().unwrap();
                txn.finish().unwrap();
                let before = Tid(store.last_transaction().0 + 1);
                txn = store.tpc_begin(b"", b"", b"").unwrap();
                txn.text_unindex(CATALOG, "Title", rid, before)
            }
        }
        .unwrap();
        txn.vote().unwrap();
        tids.push((Some(rid), txn.finish().unwrap()));
    }
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_clear(CATALOG, "Body").unwrap();
    txn.vote().unwrap();
    tids.push((None, txn.finish().unwrap()));
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_set(CATALOG, "Body", 9, "", "after the clear", before)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    let frames = tids
        .into_iter()
        .map(|(rid, tid)| {
            let index = if rid.is_some() { "Title" } else { "Body" };
            let key = testing::text_delta_key(CATALOG, index, rid, tid);
            let bytes = testing::read_text_frame(&store, &key).unwrap();
            DeltaFrame {
                key,
                bytes,
                rid,
                tid,
            }
        })
        .collect::<Vec<_>>();
    // The zstd frame has codec 1.
    assert_eq!(frames[1].bytes[2], 1);
    frames
}

/// Tell if `error` is the `CorruptText` of `frame`.
fn names(error: &ZoeError, frame: &DeltaFrame, index: &str) -> bool {
    matches!(
        error,
        ZoeError::CorruptText { catalog, index: named, rid, tid }
            if *catalog == CATALOG && named == index && *rid == frame.rid && *tid == frame.tid
    )
}

#[test]
fn flips_in_the_frames_of_text_deltas_give_corrupt_text_and_hide_nothing() {
    let vfs = MemVfs::new();
    let frames = delta_frames(&vfs);
    let mut flips = 0;
    for frame in &frames {
        let clear = frame.rid.is_none();
        let index = if clear { "Body" } else { "Title" };
        for byte in 0..frame.bytes.len() {
            for bit in 0..8 {
                let what = format!("byte {byte} bit {bit} of the delta at {:?}", frame.tid);
                // A clear delta is read once and then kept in memory, so
                // each flip of one reads it in a store that opens again.
                let store = open_vfs(vfs.clone()).unwrap();
                testing::write_text_frame(&store, &frame.key, Some(&flip(&frame.bytes, byte, bit)))
                    .unwrap();
                flips += 1;
                let (rid, after) = match frame.rid {
                    Some(rid) => (rid, Tid(frame.tid.0 + 1)),
                    None => (9, Tid::MAX),
                };
                match store.text_before(CATALOG, index, rid, after) {
                    Err(error) => assert!(names(&error, frame, index), "{what}: {error}"),
                    Ok(read) => panic!("{what} went unseen: {read:?}"),
                }
                // The vote reads the same delta for a new text of its key.
                let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
                txn.text_set(CATALOG, index, rid, "en", "new", after)
                    .unwrap();
                match txn.vote() {
                    Err(error) => assert!(names(&error, frame, index), "{what}: {error}"),
                    Ok(()) => panic!("{what}: the vote passed"),
                }
                drop(txn);
                let checked = store.verify_text().unwrap();
                assert!(
                    checked
                        .findings
                        .iter()
                        .any(|finding| finding.tid == Some(frame.tid)
                            && finding.rid == frame.rid
                            && finding.index.as_deref() == Some(index)),
                    "{what}: {checked:?}"
                );
                testing::write_text_frame(&store, &frame.key, Some(&frame.bytes)).unwrap();
            }
        }
    }
    eprintln!(
        "bit flips in the frames of text deltas, {} build: {flips} flips, every one CorruptText",
        profile()
    );
    // The store reads again once the frames are back.
    let store = open_vfs(vfs).unwrap();
    assert!(store.verify_text().unwrap().findings.is_empty());
    assert_eq!(
        store
            .text_before(CATALOG, "Title", 1, Tid::MAX)
            .unwrap()
            .map(|live| live.text),
        Some("short".to_owned())
    );
}

/// Walk `store` with the scrub to its end and return the key space and the
/// row of each fault of the report.
fn scrubbed(store: &Store) -> (ScrubReport, Vec<(Space, Row)>) {
    let report = match store.scrub(&mut |_| ControlFlow::Continue(())) {
        Scrubbed::Done(report) => report,
        Scrubbed::Stopped(_) => panic!("nothing stopped the walk"),
    };
    let faults = report
        .faults
        .iter()
        .map(|fault| (fault.space, fault.row.clone()))
        .collect();
    (report, faults)
}

/// A flip in a stored frame, of a record of either codec, of a transaction
/// row or of a blob record, or in a blob file, is the one fault of the
/// report of the scrub, with its key space and its key.
#[test]
fn the_scrub_lists_each_flip_in_a_stored_frame_or_a_blob_file_and_nothing_else() {
    let fixture = Fixture::new();
    let model = &fixture.model;
    let vfs = filesystem(&fixture.files, fixture.database());
    let store = open_vfs(vfs.clone()).unwrap();
    let (report, faults) = scrubbed(&store);
    assert!(faults.is_empty(), "the intact store: {:#?}", report.faults);
    assert_eq!(report.blob_files, model.blobs.len() as u64);

    let record = |oid: Oid, tid: Tid| Row::Record { oid, tid };
    let mut targets: Vec<(Target, Vec<u8>, (Space, Row))> = Vec::new();
    for &(oid, tid) in model.records.keys() {
        let key = Key::Record(oid, tid);
        let bytes = testing::read_frame(&store, key).unwrap();
        targets.push((
            Target::Frame(key),
            bytes,
            (Space::Records, record(oid, tid)),
        ));
    }
    for &(oid, tid) in model.blobs.keys() {
        let key = Key::Blob(oid, tid);
        let bytes = testing::read_frame(&store, key).unwrap();
        targets.push((Target::Frame(key), bytes, (Space::Blobs, record(oid, tid))));
        let name = store.blob_path(oid, tid).unwrap();
        let name = name.to_str().unwrap().to_owned();
        let bytes = fixture.files[&name].clone();
        targets.push((
            Target::BlobFile(name),
            bytes,
            (Space::BlobFiles, record(oid, tid)),
        ));
    }
    for &tid in model.txns.keys() {
        let key = Key::Txn(tid);
        let bytes = testing::read_frame(&store, key).unwrap();
        targets.push((Target::Frame(key), bytes, (Space::Txns, Row::Txn { tid })));
    }

    let seed = seed();
    let mut rng = Rng::new(seed);
    let count = flips();
    for n in 0..count {
        let (target, bytes, expected) = &targets[rng.below(targets.len())];
        let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
        write_target(&store, &vfs, target, &flip(bytes, byte, bit));
        let (report, faults) = scrubbed(&store);
        write_target(&store, &vfs, target, bytes);
        assert_eq!(
            faults,
            std::slice::from_ref(expected),
            "flip {n}: byte {byte} bit {bit} of {:?}, seed {seed:#x}, {} build: {:#?}",
            expected.1,
            profile(),
            report.faults
        );
    }
    eprintln!(
        "scrub of flips in stored frames, seed {seed:#x}, {} build: {count} flips, each listed once",
        profile()
    );
    assert!(scrubbed(&store).1.is_empty());
}

/// A flip in a frame of `text_deltas`, every bit of each frame one at a
/// time, is the one fault of the report of the scrub: it names the catalog,
/// the index, the rid and the tid of the delta.
#[test]
fn the_scrub_lists_each_flip_in_a_frame_of_a_text_delta_and_nothing_else() {
    let vfs = MemVfs::new();
    let frames = delta_frames(&vfs);
    let store = open_vfs(vfs).unwrap();
    assert!(scrubbed(&store).1.is_empty());
    let mut count = 0;
    for frame in &frames {
        let index = if frame.rid.is_none() { "Body" } else { "Title" };
        let expected = (
            Space::TextDeltas,
            Row::Text {
                catalog: CATALOG,
                index: index.to_owned(),
                rid: frame.rid,
                tid: frame.tid,
            },
        );
        for byte in 0..frame.bytes.len() {
            for bit in 0..8 {
                testing::write_text_frame(&store, &frame.key, Some(&flip(&frame.bytes, byte, bit)))
                    .unwrap();
                count += 1;
                let (report, faults) = scrubbed(&store);
                assert_eq!(
                    faults,
                    std::slice::from_ref(&expected),
                    "byte {byte} bit {bit} of the delta at {:?}: {:#?}",
                    frame.tid,
                    report.faults
                );
            }
        }
        testing::write_text_frame(&store, &frame.key, Some(&frame.bytes)).unwrap();
    }
    eprintln!(
        "scrub of flips in the frames of text deltas, {} build: {count} flips, each listed once",
        profile()
    );
    assert!(scrubbed(&store).1.is_empty());
}

/// The oid of the records of the cases of the derivations.
const DERIVED: Oid = Oid(9);

/// The frames up to this length take a flip of each of their bits. A
/// longer frame takes a flip of each bit of its header, and seeded flips
/// in the rest.
const SMALL_FRAME: usize = 256;

/// One value of the cases of the derivations, with the key and the stored
/// bytes of each of its parts.
struct DerivedValue {
    tid: Tid,
    kind: &'static str,
    name: &'static str,
    value: Vec<u8>,
    parts: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Commit two records of `DERIVED` into a new store in `vfs` and put the
/// values of the cases: an empty value and a short value of the first
/// record, a value that zstd shrinks and a value of 3 parts of the second.
fn derived_values(vfs: &MemVfs) -> Vec<DerivedValue> {
    let store = open_vfs(vfs.clone()).unwrap();
    let first = testing::commit(&store, DERIVED, Tid::ZERO, b"first");
    let second = testing::commit(&store, DERIVED, first, b"second");
    let mut rng = Rng::new(0x5eed_00da_7a00);
    let large: Vec<u8> = (0..70_000).map(|_| rng.below(256) as u8).collect();
    let cases: [(Tid, &'static str, &'static str, Vec<u8>); 4] = [
        (first, "preview", "", Vec::new()),
        (first, "preview", "short", b"a short value".to_vec()),
        (
            second,
            "scale",
            "thumb",
            b"a value that zstd shrinks ".repeat(40),
        ),
        (second, "scale", "large", large),
    ];
    let values: Vec<DerivedValue> = cases
        .into_iter()
        .map(|(tid, kind, name, value)| {
            store
                .derivation_put(DERIVED, tid, kind, name, &value, None)
                .unwrap();
            let count = value.len().div_ceil(32_000).max(1) as u32;
            let parts = (0..count)
                .map(|part| {
                    let key = testing::derivation_key(DERIVED, tid, kind, name, part);
                    let bytes = testing::read_derivation_frame(&store, &key).unwrap();
                    (key, bytes)
                })
                .collect();
            DerivedValue {
                tid,
                kind,
                name,
                value,
                parts,
            }
        })
        .collect();
    // The frame of the value that zstd shrinks has codec 1.
    assert_eq!(values[2].parts[0].1[2], 1);
    assert_eq!(values[3].parts.len(), 3);
    values
}

/// One flip of a part: the value, the part, the byte and the bit.
#[derive(Clone, Copy, Debug)]
struct PartFlip {
    value: usize,
    part: usize,
    byte: usize,
    bit: usize,
}

/// Return the flips of the cases: each bit of each frame of at most
/// `SMALL_FRAME` bytes, each bit of the header of each longer frame, and
/// `count` seeded flips in the longer frames.
fn part_flips(values: &[DerivedValue], rng: &mut Rng, count: usize) -> Vec<PartFlip> {
    let mut flips = Vec::new();
    let mut large = Vec::new();
    for (value, derived) in values.iter().enumerate() {
        for (part, (_, bytes)) in derived.parts.iter().enumerate() {
            let every = if bytes.len() <= SMALL_FRAME {
                bytes.len()
            } else {
                large.push((value, part, bytes.len()));
                testing::FRAME_HEADER_LEN
            };
            for byte in 0..every {
                for bit in 0..8 {
                    flips.push(PartFlip {
                        value,
                        part,
                        byte,
                        bit,
                    });
                }
            }
        }
    }
    for _ in 0..count {
        let (value, part, len) = large[rng.below(large.len())];
        flips.push(PartFlip {
            value,
            part,
            byte: rng.below(len),
            bit: rng.below(8),
        });
    }
    flips
}

/// Tell if `error` is the `CorruptDerivation` of `value`.
fn names_value(error: &ZoeError, value: &DerivedValue) -> bool {
    matches!(
        error,
        ZoeError::CorruptDerivation { oid, tid, kind, name }
            if *oid == DERIVED && *tid == value.tid && kind == value.kind && name == value.name
    )
}

/// Return the list of `kind` that `values` give: the tid, the name and the
/// length of each, newest tid first, then in the order of the names.
fn listed_values(values: &[DerivedValue], kind: &str) -> Vec<(Tid, String, u64)> {
    let mut listed: Vec<(Tid, String, u64)> = values
        .iter()
        .filter(|derived| derived.kind == kind)
        .map(|derived| {
            (
                derived.tid,
                derived.name.to_owned(),
                derived.value.len() as u64,
            )
        })
        .collect();
    listed.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    listed
}

/// Check every read of the values of `store`: the value `damaged`, whose
/// part `part` is damaged, gives `CorruptDerivation` with its key, and
/// every other value reads back exactly. `what` names the damage for a
/// failure.
fn check_values(store: &Store, values: &[DerivedValue], damaged: usize, part: usize, what: &str) {
    let bad = &values[damaged];
    for (n, derived) in values.iter().enumerate() {
        let read = store.derivation_get(DERIVED, derived.tid, derived.kind, derived.name);
        if n == damaged {
            match read {
                Err(error) => assert!(names_value(&error, bad), "{what}: {error}"),
                Ok(read) => panic!("{what} went unseen: {:?}", read.map(|value| value.len())),
            }
        } else {
            assert_eq!(read.unwrap().as_ref(), Some(&derived.value), "{what}");
        }
    }
    for kind in ["preview", "scale"] {
        let listed = store.derivation_list(DERIVED, kind);
        // The list reads the length from part 0 alone.
        if part == 0 && bad.kind == kind {
            match listed {
                Err(error) => assert!(names_value(&error, bad), "{what}: {error}"),
                Ok(list) => panic!("{what}: the list of {kind} gave {list:?}"),
            }
            continue;
        }
        let listed: Vec<(Tid, String, u64)> = listed
            .unwrap()
            .into_iter()
            .map(|derived| (derived.tid, derived.name, derived.length))
            .collect();
        assert_eq!(listed, listed_values(values, kind), "{what}");
    }
    let checked = store.verify_derivations().unwrap();
    assert_eq!(checked.findings.len(), 1, "{what}: {:?}", checked.findings);
    let finding = &checked.findings[0];
    assert_eq!(
        (
            finding.oid,
            finding.tid,
            finding.kind.as_deref(),
            finding.name.as_deref()
        ),
        (Some(DERIVED), Some(bad.tid), Some(bad.kind), Some(bad.name)),
        "{what}"
    );
    for kind in ["preview", "scale"] {
        let counted = checked.kinds.get(kind).map_or(0, |totals| totals.values);
        let whole = values
            .iter()
            .enumerate()
            .filter(|(n, derived)| *n != damaged && derived.kind == kind)
            .count() as u64;
        assert_eq!(counted, whole, "{what}");
    }
}

/// A flip in a part of a derivation gives `CorruptDerivation` with the key
/// of its value in every read of it, never an absent value or other bytes.
/// Each other value reads back exactly, and `verify_derivations` reports
/// the damaged value alone.
#[test]
fn flips_in_the_parts_of_derivations_give_corrupt_derivation_and_hide_nothing() {
    let vfs = MemVfs::new();
    let values = derived_values(&vfs);
    let store = open_vfs(vfs).unwrap();
    let seed = seed();
    let flips = part_flips(&values, &mut Rng::new(seed), flips());
    for at in &flips {
        let (key, bytes) = &values[at.value].parts[at.part];
        let what = format!(
            "byte {} bit {} of part {} of {:?}, seed {seed:#x}",
            at.byte, at.bit, at.part, values[at.value].name
        );
        let damaged = flip(bytes, at.byte, at.bit);
        testing::write_derivation_frame(&store, key, Some(&damaged)).unwrap();
        check_values(&store, &values, at.value, at.part, &what);
        testing::write_derivation_frame(&store, key, Some(bytes)).unwrap();
    }
    eprintln!(
        "bit flips in the parts of derivations, seed {seed:#x}, {} build: {} flips, every one CorruptDerivation",
        profile(),
        flips.len()
    );
    let checked = store.verify_derivations().unwrap();
    assert!(checked.findings.is_empty(), "{checked:?}");
}

/// A part under the key of another part fails its checksum: the frame of a
/// part moved to another part of its value, or to a part of another value,
/// gives `CorruptDerivation`, never the bytes of the moved part.
#[test]
fn a_part_moved_under_the_key_of_another_part_gives_corrupt_derivation() {
    let vfs = MemVfs::new();
    let values = derived_values(&vfs);
    let store = open_vfs(vfs).unwrap();
    let moves = [
        // Part 2 of the large value in the place of its part 1.
        (3, 1, values[3].parts[2].1.clone()),
        // Part 0 of the short value in the place of part 0 of the large one.
        (3, 0, values[1].parts[0].1.clone()),
        // Part 0 of the value that zstd shrinks in the place of the empty one.
        (0, 0, values[2].parts[0].1.clone()),
    ];
    for (value, part, moved) in moves {
        let (key, bytes) = &values[value].parts[part];
        let what = format!("a frame moved to part {part} of {:?}", values[value].name);
        testing::write_derivation_frame(&store, key, Some(&moved)).unwrap();
        check_values(&store, &values, value, part, &what);
        testing::write_derivation_frame(&store, key, Some(bytes)).unwrap();
    }
    assert!(store.verify_derivations().unwrap().findings.is_empty());
}

/// A flip in a part of a derivation is the one fault of the report of the
/// scrub: it names the oid, the tid, the kind, the name and the part.
#[test]
fn the_scrub_lists_each_flip_in_a_part_of_a_derivation_and_nothing_else() {
    let vfs = MemVfs::new();
    let values = derived_values(&vfs);
    let store = open_vfs(vfs).unwrap();
    assert!(scrubbed(&store).1.is_empty());
    let seed = seed();
    let flips = part_flips(&values, &mut Rng::new(seed), flips());
    for at in &flips {
        let derived = &values[at.value];
        let (key, bytes) = &derived.parts[at.part];
        let expected = (
            Space::Derivations,
            Row::Derivation {
                oid: DERIVED,
                tid: derived.tid,
                kind: derived.kind.to_owned(),
                name: derived.name.to_owned(),
                part: at.part as u32,
            },
        );
        let damaged = flip(bytes, at.byte, at.bit);
        testing::write_derivation_frame(&store, key, Some(&damaged)).unwrap();
        let (report, faults) = scrubbed(&store);
        testing::write_derivation_frame(&store, key, Some(bytes)).unwrap();
        assert_eq!(
            faults,
            std::slice::from_ref(&expected),
            "{at:?}, seed {seed:#x}: {:#?}",
            report.faults
        );
    }
    eprintln!(
        "scrub of flips in the parts of derivations, seed {seed:#x}, {} build: {} flips, each listed once",
        profile(),
        flips.len()
    );
    assert!(scrubbed(&store).1.is_empty());
}

/// The topics of the cases of the outbox, each with the name of its
/// consumer.
const TOPICS: [(&str, &str); 2] = [("events", "indexer"), ("mail", "sender")];

/// The named consumer of the feed in the cases of the outbox.
const MIRROR: &str = "mirror";

/// One row of the outbox in the cases of the outbox, with its stored
/// bytes and what it names.
struct OutboxRow {
    /// True for a consumer, false for a message.
    consumer: bool,
    key: Vec<u8>,
    bytes: Vec<u8>,
    /// The topic. The consumer of the feed has the empty topic.
    topic: &'static str,
    /// The name of a consumer. A message has none.
    name: &'static str,
    /// The tid of the commit of a message, or 0 for a consumer.
    tid: Tid,
    /// The index of a message in its commit, or 0 for a consumer.
    index: u32,
}

/// The messages of each topic, in key order: the tid, the index and the
/// payload of each.
type Sent = BTreeMap<&'static str, Vec<(Tid, u32, Vec<u8>)>>;

/// Return the rows of the outbox of a new plain store in `vfs`, as
/// `outbox_rows_in` makes them.
fn outbox_rows(vfs: &MemVfs) -> (Vec<OutboxRow>, Sent) {
    outbox_rows_in(&open_vfs(vfs.clone()).unwrap())
}

/// Subscribe a consumer of each topic and a consumer of the feed in the
/// new `store`, then commit 3 transactions with messages: a short payload,
/// an empty payload, a payload that zstd shrinks and a payload of random
/// bytes, of more than `SMALL_FRAME` bytes. Return each row with its
/// stored bytes, and the messages of each topic.
fn outbox_rows_in(store: &Store) -> (Vec<OutboxRow>, Sent) {
    for (topic, name) in TOPICS {
        store.outbox_subscribe(topic, name).unwrap();
    }
    store.feed_subscribe(MIRROR, None).unwrap();
    let mut sent: Sent = BTreeMap::new();
    let mut rng = Rng::new(0x00a7_b0c5_5eed);
    for n in 0..3 {
        let random: Vec<u8> = (0..2_000).map(|_| rng.below(256) as u8).collect();
        let messages: [(&'static str, Vec<u8>); 4] = [
            ("events", format!("a short message {n}").into_bytes()),
            ("mail", Vec::new()),
            ("events", b"a message that zstd shrinks ".repeat(40)),
            ("mail", random),
        ];
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for (topic, payload) in &messages {
            txn.outbox_put(topic, payload).unwrap();
        }
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        for (index, (topic, payload)) in messages.into_iter().enumerate() {
            let index = index as u32;
            sent.entry(topic).or_default().push((tid, index, payload));
        }
    }
    let mut rows = Vec::new();
    for (topic, name) in TOPICS.into_iter().chain([("", MIRROR)]) {
        let key = testing::consumer_key(topic, name);
        let bytes = testing::read_outbox_frame(store, true, &key).unwrap();
        rows.push(OutboxRow {
            consumer: true,
            key,
            bytes,
            topic,
            name,
            tid: Tid::ZERO,
            index: 0,
        });
    }
    for (topic, messages) in &sent {
        for (tid, index, _) in messages {
            let key = testing::message_key(topic, *tid, *index);
            let bytes = testing::read_outbox_frame(store, false, &key).unwrap();
            rows.push(OutboxRow {
                consumer: false,
                key,
                bytes,
                topic,
                name: "",
                tid: *tid,
                index: *index,
            });
        }
    }
    // The frame of the message that zstd shrinks has codec 1.
    assert!(rows.iter().any(|row| !row.consumer && row.bytes[2] == 1));
    (rows, sent)
}

/// One flip of a row of the outbox: the row, the byte and the bit.
#[derive(Clone, Copy, Debug)]
struct OutboxFlip {
    row: usize,
    byte: usize,
    bit: usize,
}

/// Return the flips of the cases: each bit of each frame of at most
/// `SMALL_FRAME` bytes, each bit of the header of each longer frame, and
/// `count` seeded flips in the longer frames.
fn outbox_flips(rows: &[OutboxRow], rng: &mut Rng, count: usize) -> Vec<OutboxFlip> {
    let mut flips = Vec::new();
    let mut large = Vec::new();
    for (row, stored) in rows.iter().enumerate() {
        let every = if stored.bytes.len() <= SMALL_FRAME {
            stored.bytes.len()
        } else {
            large.push((row, stored.bytes.len()));
            testing::FRAME_HEADER_LEN
        };
        for byte in 0..every {
            for bit in 0..8 {
                flips.push(OutboxFlip { row, byte, bit });
            }
        }
    }
    for _ in 0..count {
        let (row, len) = large[rng.below(large.len())];
        flips.push(OutboxFlip {
            row,
            byte: rng.below(len),
            bit: rng.below(8),
        });
    }
    flips
}

/// Tell if `error` is the error of the damaged `row`: `CorruptMessage`
/// with its topic, tid and index, or `CorruptConsumer` with its topic and
/// name.
fn names_row(error: &ZoeError, row: &OutboxRow) -> bool {
    if row.consumer {
        matches!(
            error,
            ZoeError::CorruptConsumer { topic, consumer }
                if topic == row.topic && consumer == row.name
        )
    } else {
        matches!(
            error,
            ZoeError::CorruptMessage { topic, tid, index }
                if topic == row.topic && *tid == row.tid && *index == row.index
        )
    }
}

/// Return the messages of `read` as triples.
fn triples(read: Vec<zoe_core::Message>) -> Vec<(Tid, u32, Vec<u8>)> {
    read.into_iter()
        .map(|message| (message.tid, message.index, message.payload))
        .collect()
}

/// Check every read of the outbox of `store`: each read that meets the
/// row `damaged` gives its error, and every other read gives the exact
/// messages and positions. `what` names the damage for a failure.
fn check_outbox(store: &Store, rows: &[OutboxRow], sent: &Sent, damaged: usize, what: &str) {
    let bad = &rows[damaged];
    for (topic, name) in TOPICS {
        let read = store.outbox_read(topic, name, None, 1_000);
        let position = store.outbox_position(topic, name);
        if bad.topic != topic {
            assert_eq!(triples(read.unwrap()), sent[topic], "{what}");
            assert_eq!(position.unwrap(), Tid::ZERO, "{what}");
            continue;
        }
        match read {
            Err(error) => assert!(names_row(&error, bad), "{what}: {error}"),
            Ok(read) => panic!("{what} went unseen: {} messages", read.len()),
        }
        if bad.consumer {
            match position {
                Err(error) => assert!(names_row(&error, bad), "{what}: {error}"),
                Ok(position) => panic!("{what} went unseen: the position {position:?}"),
            }
            continue;
        }
        // The messages after the commit of the damaged one read whole.
        let after: Vec<(Tid, u32, Vec<u8>)> = sent[topic]
            .iter()
            .filter(|(tid, ..)| *tid > bad.tid)
            .cloned()
            .collect();
        let read = store.outbox_read(topic, name, Some(bad.tid), 1_000);
        assert_eq!(triples(read.unwrap()), after, "{what}");
    }
    match store.feed_position(MIRROR) {
        Err(error) => assert!(
            bad.topic.is_empty() && names_row(&error, bad),
            "{what}: {error}"
        ),
        Ok(position) => assert!(
            !bad.topic.is_empty() && position == Tid::ZERO,
            "{what} went unseen: the position {position:?}"
        ),
    }
    let checked = store.verify_outbox().unwrap();
    assert_eq!(checked.findings.len(), 1, "{what}: {:?}", checked.findings);
    let finding = &checked.findings[0];
    let named = if bad.consumer {
        (Some(bad.topic), None, None, Some(bad.name))
    } else {
        (Some(bad.topic), Some(bad.tid), Some(bad.index), None)
    };
    assert_eq!(
        (
            finding.topic.as_deref(),
            finding.tid,
            finding.index,
            finding.consumer.as_deref()
        ),
        named,
        "{what}"
    );
    for (topic, messages) in sent {
        let whole = messages.len() as u64 - u64::from(!bad.consumer && bad.topic == *topic);
        assert_eq!(checked.topics.get(*topic).copied(), Some(whole), "{what}");
    }
}

/// A flip in a message gives `CorruptMessage` with its topic, its tid and
/// its index in every read that meets it, and a flip in a consumer gives
/// `CorruptConsumer` with its topic and its name, never an absent message,
/// other bytes or another position. Each other read gives the exact
/// answer, and `verify_outbox` reports the damaged row alone.
#[test]
fn flips_in_the_rows_of_the_outbox_give_their_errors_and_hide_nothing() {
    let vfs = MemVfs::new();
    let (rows, sent) = outbox_rows(&vfs);
    let store = open_vfs(vfs).unwrap();
    read_outbox_flips(&store, &rows, &sent, "the rows of the outbox");
}

/// Write each flip of `outbox_flips` into its row of the outbox of
/// `store`, one at a time, and check every read of the outbox with
/// `check_outbox`. `run` names the rows in the line of the counts.
fn read_outbox_flips(store: &Store, rows: &[OutboxRow], sent: &Sent, run: &str) {
    let seed = seed();
    let flips = outbox_flips(rows, &mut Rng::new(seed), flips());
    for at in &flips {
        let row = &rows[at.row];
        let what = format!(
            "byte {} bit {} of the row {:?} {:?} {:?} {}, seed {seed:#x}",
            at.byte, at.bit, row.topic, row.name, row.tid, row.index
        );
        let damaged = flip(&row.bytes, at.byte, at.bit);
        testing::write_outbox_frame(store, row.consumer, &row.key, Some(&damaged)).unwrap();
        check_outbox(store, rows, sent, at.row, &what);
        testing::write_outbox_frame(store, row.consumer, &row.key, Some(&row.bytes)).unwrap();
    }
    eprintln!(
        "bit flips in {run}, seed {seed:#x}, {} build: {} flips, every one an error",
        profile(),
        flips.len()
    );
    let checked = store.verify_outbox().unwrap();
    assert!(checked.findings.is_empty(), "{checked:?}");
}

/// A row of the outbox under the key of another row fails its checksum: a
/// message moved to another message, of its topic or of another topic,
/// gives `CorruptMessage`, and a consumer moved to another consumer gives
/// `CorruptConsumer`, never the bytes or the position of the moved row.
#[test]
fn a_row_of_the_outbox_moved_under_the_key_of_another_row_gives_its_error() {
    let vfs = MemVfs::new();
    let (rows, sent) = outbox_rows(&vfs);
    let store = open_vfs(vfs).unwrap();
    let find = |topic: &str, name: &str, index: Option<u32>| {
        rows.iter()
            .position(|row| {
                row.topic == topic
                    && row.name == name
                    && index.is_none_or(|index| !row.consumer && row.index == index)
            })
            .unwrap()
    };
    let moves = [
        // The message 2 of a commit in the place of the message 0 of the
        // first commit of its topic.
        (find("events", "", Some(0)), find("events", "", Some(2))),
        // A message of `events` in the place of a message of `mail`.
        (find("mail", "", Some(1)), find("events", "", Some(0))),
        // The consumer of `mail` in the place of the consumer of `events`.
        (
            find("events", "indexer", None),
            find("mail", "sender", None),
        ),
        // The consumer of `events` in the place of the consumer of the feed.
        (find("", MIRROR, None), find("events", "indexer", None)),
    ];
    for (target, source) in moves {
        let row = &rows[target];
        let what = format!("the row {source} moved to the row {target}");
        let moved = &rows[source].bytes;
        testing::write_outbox_frame(&store, row.consumer, &row.key, Some(moved)).unwrap();
        check_outbox(&store, &rows, &sent, target, &what);
        testing::write_outbox_frame(&store, row.consumer, &row.key, Some(&row.bytes)).unwrap();
    }
    assert!(store.verify_outbox().unwrap().findings.is_empty());
}

/// A flip in a row of the outbox is the one fault of the report of the
/// scrub: it names the topic, the tid and the index of a message, or the
/// topic and the name of a consumer.
#[test]
fn the_scrub_lists_each_flip_in_a_row_of_the_outbox_and_nothing_else() {
    let vfs = MemVfs::new();
    let (rows, _) = outbox_rows(&vfs);
    let store = open_vfs(vfs).unwrap();
    assert!(scrubbed(&store).1.is_empty());
    let seed = seed();
    let flips = outbox_flips(&rows, &mut Rng::new(seed), flips());
    for at in &flips {
        let row = &rows[at.row];
        let expected = outbox_fault(row);
        let damaged = flip(&row.bytes, at.byte, at.bit);
        testing::write_outbox_frame(&store, row.consumer, &row.key, Some(&damaged)).unwrap();
        let (report, faults) = scrubbed(&store);
        testing::write_outbox_frame(&store, row.consumer, &row.key, Some(&row.bytes)).unwrap();
        assert_eq!(
            faults,
            std::slice::from_ref(&expected),
            "{at:?}, seed {seed:#x}: {:#?}",
            report.faults
        );
    }
    eprintln!(
        "scrub of flips in the rows of the outbox, seed {seed:#x}, {} build: {} flips, each listed once",
        profile(),
        flips.len()
    );
    assert!(scrubbed(&store).1.is_empty());
}

/// The oids of the cases of the marks: the first has a blob in a plain
/// store, and the second has records that zstd shrinks.
const KEPT: [Oid; 3] = [Oid(21), Oid(22), Oid(23)];

/// One row of `pack_marks` or of `pack_kept` in the cases of the marks,
/// with its stored bytes and the revision that it names.
struct MarkRow {
    /// True for a kept revision, false for a mark.
    kept: bool,
    key: Vec<u8>,
    bytes: Vec<u8>,
    oid: Oid,
    tid: Tid,
    /// The owner of a mark. A kept revision has none.
    owner: &'static str,
}

/// A kept revision in the cases of the marks: its pickle and the bytes of
/// its blob.
struct KeptValue {
    oid: Oid,
    tid: Tid,
    data: Vec<u8>,
    blob: Option<Vec<u8>>,
}

/// Return the rows of the marks of a new plain store in `vfs`, as
/// `mark_rows_in` makes them, with a blob.
fn mark_rows(vfs: &MemVfs) -> (Vec<MarkRow>, Vec<KeptValue>) {
    mark_rows_in(&open_vfs(vfs.clone()).unwrap(), true)
}

/// Commit 3 revisions of each oid of `KEPT` in the new `store`, the first
/// oid with a blob when `blobs` is true. Mark the first revision of each
/// under two owners and the second under one. Then pack at the last tid:
/// no reader reaches these oids, so each marked revision moves into
/// `pack_kept`, and the pack removes the third. Return each row with its
/// stored bytes, and each kept revision.
fn mark_rows_in(store: &Store, blobs: bool) -> (Vec<MarkRow>, Vec<KeptValue>) {
    let mut values = Vec::new();
    let mut marks = Vec::new();
    for (n, oid) in KEPT.into_iter().enumerate() {
        let mut serial = Tid::ZERO;
        for revision in 0..3 {
            let before = Tid(store.last_transaction().0 + 1);
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            let (data, blob) = match n {
                0 if blobs => {
                    let bytes = blob_bytes(oid, before);
                    let mut file = store.new_blob_file().unwrap();
                    file.write_all(&bytes).unwrap();
                    txn.store_blob(oid, serial, BLOB_PICKLE, file).unwrap();
                    (BLOB_PICKLE.to_vec(), Some(bytes))
                }
                1 => (compressible_record(oid, before), None),
                _ => (pickle(oid, before, 120), None),
            };
            if blob.is_none() {
                txn.store(oid, serial, &data).unwrap();
            }
            txn.vote().unwrap();
            serial = txn.finish().unwrap();
            if revision == 2 {
                continue;
            }
            marks.push((oid, serial, "reader"));
            if revision == 0 {
                marks.push((oid, serial, "backup"));
            }
            values.push(KeptValue {
                oid,
                tid: serial,
                data,
                blob,
            });
        }
    }
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for &(oid, tid, owner) in &marks {
        txn.keep(oid, Some(tid), owner).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
    store.pack(store.last_transaction()).unwrap();
    assert_eq!(store.kept_revisions(None, 100).unwrap().len(), values.len());
    let mut rows = Vec::new();
    for (oid, tid, owner) in marks {
        let key = testing::mark_key(oid, tid, owner);
        let bytes = testing::read_mark_frame(store, false, &key).unwrap();
        rows.push(MarkRow {
            kept: false,
            key,
            bytes,
            oid,
            tid,
            owner,
        });
    }
    for value in &values {
        let key = kept_key(value.oid, value.tid);
        let bytes = testing::read_mark_frame(store, true, &key).unwrap();
        rows.push(MarkRow {
            kept: true,
            key,
            bytes,
            oid: value.oid,
            tid: value.tid,
            owner: "",
        });
    }
    (rows, values)
}

/// Return the key of the kept revision of `oid` at `tid`: the key of its
/// record.
fn kept_key(oid: Oid, tid: Tid) -> Vec<u8> {
    let mut key = oid.0.to_be_bytes().to_vec();
    key.extend_from_slice(&tid.0.to_be_bytes());
    key
}

/// One flip of a row of the marks: the row, the byte and the bit.
#[derive(Clone, Copy, Debug)]
struct MarkFlip {
    row: usize,
    byte: usize,
    bit: usize,
}

/// Return the flips of the cases: each bit of each mark, each bit of the
/// header of each kept revision, and `count` seeded flips in the kept
/// revisions.
fn mark_flips(rows: &[MarkRow], rng: &mut Rng, count: usize) -> Vec<MarkFlip> {
    let mut flips = Vec::new();
    let mut kept = Vec::new();
    for (row, stored) in rows.iter().enumerate() {
        let every = if stored.kept {
            kept.push((row, stored.bytes.len()));
            testing::FRAME_HEADER_LEN
        } else {
            stored.bytes.len()
        };
        for byte in 0..every {
            for bit in 0..8 {
                flips.push(MarkFlip { row, byte, bit });
            }
        }
    }
    for _ in 0..count {
        let (row, len) = kept[rng.below(kept.len())];
        flips.push(MarkFlip {
            row,
            byte: rng.below(len),
            bit: rng.below(8),
        });
    }
    flips
}

/// Tell if `error` is the error of the damaged `row`: `CorruptMark` with
/// the revision of a mark, or `CorruptRecord` with the revision of a kept
/// revision.
fn names_mark(error: &ZoeError, row: &MarkRow) -> bool {
    match error {
        ZoeError::CorruptMark { oid, tid } => !row.kept && *oid == row.oid && *tid == row.tid,
        ZoeError::CorruptRecord { oid, tid } => row.kept && *oid == row.oid && *tid == row.tid,
        _ => false,
    }
}

/// Read the blob of `oid` at `tid` from `store` to its end.
fn read_kept_blob(store: &Store, oid: Oid, tid: Tid) -> zoe_core::Result<Vec<u8>> {
    let mut reader = store.open_blob(oid, tid)?;
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Check the reads of the marks of `store`: `load_serial` and the blob of
/// the damaged kept revision give `CorruptRecord` and `CorruptBlob` with
/// its revision, and a mark changes no read. Each other kept revision reads
/// back exactly. The lists of the marks and of the kept revisions, and a
/// dry run, give the error of the damaged row, and `verify_marks` reports
/// it alone. `what` names the damage for a failure.
fn check_marks(store: &Store, rows: &[MarkRow], values: &[KeptValue], damaged: usize, what: &str) {
    let bad = &rows[damaged];
    for value in values {
        let hit = bad.kept && bad.oid == value.oid && bad.tid == value.tid;
        match store.load_serial(value.oid, value.tid) {
            Ok(data) => {
                assert!(!hit, "{what} went unseen");
                assert_eq!(data, value.data, "{what}");
            }
            Err(error) => assert!(hit && names_mark(&error, bad), "{what}: {error}"),
        }
        let Some(blob) = &value.blob else {
            continue;
        };
        match read_kept_blob(store, value.oid, value.tid) {
            Ok(bytes) => {
                assert!(!hit, "{what} went unseen in the blob");
                assert_eq!(&bytes, blob, "{what}");
            }
            Err(error) => assert!(
                hit && matches!(
                    error,
                    ZoeError::CorruptBlob { oid, tid } if oid == value.oid && tid == value.tid
                ),
                "{what}: {error}"
            ),
        }
    }
    let marks = rows.iter().filter(|row| !row.kept).count();
    match store.marks(None, 100) {
        Ok(listed) => {
            assert!(bad.kept, "{what} went unseen in the marks");
            assert_eq!(listed.len(), marks, "{what}");
        }
        Err(error) => assert!(!bad.kept && names_mark(&error, bad), "{what}: {error}"),
    }
    match store.kept_revisions(None, 100) {
        Ok(listed) => {
            assert!(!bad.kept, "{what} went unseen in the kept revisions");
            assert_eq!(listed.len(), values.len(), "{what}");
        }
        Err(error) => assert!(bad.kept && names_mark(&error, bad), "{what}: {error}"),
    }
    match store.pack_dry_run(store.last_transaction()) {
        Ok(report) => panic!("{what} went unseen in a dry run: {report:?}"),
        Err(error) => assert!(names_mark(&error, bad), "{what}: {error}"),
    }
    let checked = store.verify_marks().unwrap();
    assert_eq!(checked.findings.len(), 1, "{what}: {:?}", checked.findings);
    let finding = &checked.findings[0];
    assert_eq!(
        (finding.oid, finding.tid),
        (Some(bad.oid), Some(bad.tid)),
        "{what}"
    );
    assert!(!finding.problem.contains(bad.owner) || bad.kept, "{what}");
    assert_eq!(
        checked.marks as usize,
        marks - usize::from(!bad.kept),
        "{what}"
    );
    assert_eq!(
        checked.kept as usize,
        values.len() - usize::from(bad.kept),
        "{what}"
    );
}

/// A flip in a mark gives `CorruptMark` with its revision in each read of
/// the marks, and a flip in a kept revision gives `CorruptRecord` with its
/// revision in `load_serial` and `CorruptBlob` in the read of its blob,
/// never an absent revision or other bytes. A mark changes no read. Each
/// other kept revision reads back exactly, a pack stops, and
/// `verify_marks` reports the damaged row alone.
#[test]
fn flips_in_the_marks_and_the_kept_revisions_give_their_errors_and_hide_nothing() {
    let vfs = MemVfs::new();
    let (rows, values) = mark_rows(&vfs);
    let store = open_vfs(vfs).unwrap();
    read_mark_flips(&store, &rows, &values, "the marks and the kept revisions");
}

/// Write each flip of `mark_flips` into its row of the marks of `store`,
/// one at a time, and check every read of the marks with `check_marks`.
/// `run` names the rows in the line of the counts.
fn read_mark_flips(store: &Store, rows: &[MarkRow], values: &[KeptValue], run: &str) {
    let seed = seed();
    let flips = mark_flips(rows, &mut Rng::new(seed), flips());
    for at in &flips {
        let row = &rows[at.row];
        let what = format!(
            "byte {} bit {} of the row {:?} {:?} {:?} {:?}, seed {seed:#x}",
            at.byte, at.bit, row.kept, row.oid, row.tid, row.owner
        );
        let damaged = flip(&row.bytes, at.byte, at.bit);
        testing::write_mark_frame(store, row.kept, &row.key, Some(&damaged)).unwrap();
        check_marks(store, rows, values, at.row, &what);
        testing::write_mark_frame(store, row.kept, &row.key, Some(&row.bytes)).unwrap();
    }
    eprintln!(
        "bit flips in {run}, seed {seed:#x}, {} build: {} flips, every one an error",
        profile(),
        flips.len()
    );
    let checked = store.verify_marks().unwrap();
    assert!(checked.findings.is_empty(), "{checked:?}");
}

/// A row of the marks under the key of another row fails its checksum: a
/// mark moved to another mark gives `CorruptMark`, and a kept revision
/// moved to another kept revision gives `CorruptRecord`, never the bytes of
/// the moved row.
#[test]
fn a_row_of_the_marks_moved_under_the_key_of_another_row_gives_its_error() {
    let vfs = MemVfs::new();
    let (rows, values) = mark_rows(&vfs);
    let store = open_vfs(vfs).unwrap();
    let marks: Vec<usize> = (0..rows.len()).filter(|&n| !rows[n].kept).collect();
    let kept: Vec<usize> = (0..rows.len()).filter(|&n| rows[n].kept).collect();
    let moves = [
        // The second owner of a revision in the place of the first.
        (marks[0], marks[1]),
        // A mark of another oid.
        (marks[0], marks[marks.len() - 1]),
        // A kept revision of the same oid, and one of another oid.
        (kept[0], kept[1]),
        (kept[kept.len() - 1], kept[0]),
    ];
    for (target, source) in moves {
        let row = &rows[target];
        let what = format!("the row {source} moved to the row {target}");
        let moved = &rows[source].bytes;
        testing::write_mark_frame(&store, row.kept, &row.key, Some(moved)).unwrap();
        check_marks(&store, &rows, &values, target, &what);
        testing::write_mark_frame(&store, row.kept, &row.key, Some(&row.bytes)).unwrap();
    }
    assert!(store.verify_marks().unwrap().findings.is_empty());
}

/// A flip in a mark or in a kept revision is the one fault of the report of
/// the scrub: it names the revision and the owner of a mark, or the
/// revision of a kept revision.
#[test]
fn the_scrub_lists_each_flip_in_a_mark_or_a_kept_revision_and_nothing_else() {
    let vfs = MemVfs::new();
    let (rows, _) = mark_rows(&vfs);
    let store = open_vfs(vfs).unwrap();
    assert!(scrubbed(&store).1.is_empty());
    let seed = seed();
    let flips = mark_flips(&rows, &mut Rng::new(seed), flips());
    for at in &flips {
        let row = &rows[at.row];
        let expected = mark_fault(row);
        let damaged = flip(&row.bytes, at.byte, at.bit);
        testing::write_mark_frame(&store, row.kept, &row.key, Some(&damaged)).unwrap();
        let (report, faults) = scrubbed(&store);
        testing::write_mark_frame(&store, row.kept, &row.key, Some(&row.bytes)).unwrap();
        assert_eq!(
            faults,
            std::slice::from_ref(&expected),
            "{at:?}, seed {seed:#x}: {:#?}",
            report.faults
        );
    }
    eprintln!(
        "scrub of flips in the marks and the kept revisions, seed {seed:#x}, {} build: {} flips, each listed once",
        profile(),
        flips.len()
    );
    assert!(scrubbed(&store).1.is_empty());
}

/// Return the fault of the scrub for a damaged `row`: the revision of a
/// kept revision, or the revision and the owner of a mark.
fn mark_fault(row: &MarkRow) -> (Space, Row) {
    if row.kept {
        (
            Space::PackKept,
            Row::Record {
                oid: row.oid,
                tid: row.tid,
            },
        )
    } else {
        (
            Space::PackMarks,
            Row::Mark {
                oid: row.oid,
                tid: row.tid,
                owner: row.owner.to_owned(),
            },
        )
    }
}

/// The oids of the cases of the retention window.
const WINDOWED: [Oid; 3] = [Oid(31), Oid(32), Oid(33)];

/// The catalog and the index of the text deltas of the cases of the
/// retention window.
const WINDOW_CATALOG: Oid = Oid(34);
const WINDOW_INDEX: &str = "SearchableText";

/// One row of `pack_window` in the cases of the window, with its stored
/// bytes.
struct WindowRow {
    key: Vec<u8>,
    bytes: Vec<u8>,
}

/// A revision that a pack moved into its window: its pickle and the bytes
/// of its blob.
struct WindowValue {
    oid: Oid,
    tid: Tid,
    data: Vec<u8>,
    blob: Option<Vec<u8>>,
}

/// Commit 2 revisions of each oid of `WINDOWED` in a new store in `vfs`
/// with a retention, the first oid with a blob, each with a text delta.
/// Then pack at the last tid: no reader reaches these oids or the catalog,
/// so the pack moves each record, blob record, transaction row and text
/// delta into its window. Return each row of the window with its stored
/// bytes, and each moved revision.
fn window_rows(vfs: &MemVfs) -> (Vec<WindowRow>, Vec<WindowValue>) {
    let options = Options {
        compression: Compression::Zstd { level: 3 },
        pack_retention: 7,
        ..Options::default()
    };
    let store = Store::open_full(vfs.clone(), SystemClock, options).unwrap();
    let mut values = Vec::new();
    for (n, oid) in WINDOWED.into_iter().enumerate() {
        let mut serial = Tid::ZERO;
        for revision in 0..2 {
            let before = Tid(store.last_transaction().0 + 1);
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            let (data, blob) = match n {
                0 => {
                    let bytes = blob_bytes(oid, before);
                    let mut file = store.new_blob_file().unwrap();
                    file.write_all(&bytes).unwrap();
                    txn.store_blob(oid, serial, BLOB_PICKLE, file).unwrap();
                    (BLOB_PICKLE.to_vec(), Some(bytes))
                }
                1 => (compressible_record(oid, before), None),
                _ => (pickle(oid, before, 120), None),
            };
            if blob.is_none() {
                txn.store(oid, serial, &data).unwrap();
            }
            let text = format!("text {n} {revision}");
            txn.text_set(WINDOW_CATALOG, WINDOW_INDEX, n as i32, "en", &text, before)
                .unwrap();
            txn.vote().unwrap();
            serial = txn.finish().unwrap();
            values.push(WindowValue {
                oid,
                tid: serial,
                data,
                blob,
            });
        }
    }
    let last = store.last_transaction();
    assert_eq!(store.pack(last).unwrap().window, Some(last));
    let rows = testing::window_keys(&store)
        .unwrap()
        .into_iter()
        .map(|key| {
            let bytes = testing::read_window_frame(&store, &key).unwrap();
            WindowRow { key, bytes }
        })
        .collect();
    (rows, values)
}

/// Return the flips of the cases of the window: each bit of each header,
/// each bit of the frame header of each row, and `count` seeded flips in
/// the rows.
fn window_flips(rows: &[WindowRow], rng: &mut Rng, count: usize) -> Vec<MarkFlip> {
    let mut flips = Vec::new();
    for (row, stored) in rows.iter().enumerate() {
        let every = if stored.key[0] == 0 {
            stored.bytes.len()
        } else {
            testing::FRAME_HEADER_LEN
        };
        for byte in 0..every {
            for bit in 0..8 {
                flips.push(MarkFlip { row, byte, bit });
            }
        }
    }
    for _ in 0..count {
        let row = rng.below(rows.len());
        flips.push(MarkFlip {
            row,
            byte: rng.below(rows[row].bytes.len()),
            bit: rng.below(8),
        });
    }
    flips
}

/// Return the fault of the scrub for a damaged row of the window under
/// `key`: a header with its pack tid, a row with its pack tid, its key
/// space and its key there.
fn window_fault(key: &[u8]) -> (Space, Row) {
    if key[0] == 0 {
        let pack = Tid(u64::from_be_bytes(key[1..9].try_into().unwrap()));
        return (Space::PackWindow, Row::Header { pack });
    }
    let (space, pack, inner) = window::split_row_key(key).unwrap();
    let tid_at = |at: usize| Tid(u64::from_be_bytes(inner[at..at + 8].try_into().unwrap()));
    let (space, row) = match space {
        KeySpace::Records => {
            let oid = Oid(u64::from_be_bytes(inner[..8].try_into().unwrap()));
            (
                Space::Records,
                Row::Record {
                    oid,
                    tid: tid_at(8),
                },
            )
        }
        KeySpace::Txns => (Space::Txns, Row::Txn { tid: tid_at(0) }),
        KeySpace::TextDeltas => {
            let at = inner.len() - 12;
            let rid = u32::from_be_bytes(inner[at..at + 4].try_into().unwrap()) ^ 0x8000_0000;
            let row = Row::Text {
                catalog: WINDOW_CATALOG,
                index: WINDOW_INDEX.to_owned(),
                rid: Some(rid as i32),
                tid: tid_at(inner.len() - 8),
            };
            (Space::TextDeltas, row)
        }
        other => panic!("the fixture moves no row of {other:?}"),
    };
    let row = Row::Window {
        pack,
        space,
        row: Box::new(row),
    };
    (Space::PackWindow, row)
}

/// Tell if `error` is the error of a revert for the damaged row of the
/// window under `key`.
fn names_window_row(error: &ZoeError, key: &[u8]) -> bool {
    match (window_fault(key).1, error) {
        (Row::Header { .. }, ZoeError::Format(text)) => text.contains("header"),
        (Row::Window { row, .. }, error) => match (*row, error) {
            (Row::Record { oid, tid }, ZoeError::CorruptRecord { oid: o, tid: t }) => {
                oid == *o && tid == *t
            }
            (Row::Txn { tid }, ZoeError::CorruptTxn { tid: t }) => tid == *t,
            (Row::Text { tid, .. }, ZoeError::CorruptText { tid: t, .. }) => tid == *t,
            _ => false,
        },
        _ => false,
    }
}

/// A flip in a row of a retention window refuses the revert with the
/// error of the row, and the revert writes nothing. No read gives a row of
/// the window, and `verify_windows` reports the damaged row alone. After
/// the flips, the revert gives back each revision exactly.
#[test]
fn flips_in_the_rows_of_a_retention_window_refuse_the_revert_and_hide_nothing() {
    let vfs = MemVfs::new();
    let (rows, values) = window_rows(&vfs);
    let options = Options {
        pack_retention: 7,
        ..Options::default()
    };
    let store = Store::open_full(vfs, SystemClock, options).unwrap();
    let seed = seed();
    let flips = window_flips(&rows, &mut Rng::new(seed), flips());
    for at in &flips {
        let row = &rows[at.row];
        let what = format!(
            "byte {} bit {} of the row {:02x?}, seed {seed:#x}",
            at.byte, at.bit, row.key
        );
        let damaged = flip(&row.bytes, at.byte, at.bit);
        testing::write_window_frame(&store, &row.key, Some(&damaged)).unwrap();
        match store.pack_revert() {
            Ok(report) => panic!("{what} went unseen in a revert: {report:?}"),
            Err(error) => assert!(names_window_row(&error, &row.key), "{what}: {error}"),
        }
        assert_eq!(
            testing::read_window_frame(&store, &row.key).unwrap(),
            damaged,
            "{what}"
        );
        for value in &values {
            match store.load_serial(value.oid, value.tid) {
                Err(ZoeError::NotFound { .. }) => {}
                other => panic!("{what}: a read gave a row of the window: {other:?}"),
            }
        }
        match store.verify_windows() {
            Ok(checked) => {
                assert_eq!(checked.findings.len(), 1, "{what}: {checked:?}");
                assert!(checked.findings[0].pack.is_some(), "{what}");
            }
            Err(error) => assert!(
                row.key[0] == 0 && matches!(error, ZoeError::Format(_)),
                "{what}: {error}"
            ),
        }
        testing::write_window_frame(&store, &row.key, Some(&row.bytes)).unwrap();
    }
    eprintln!(
        "bit flips in the rows of a retention window, seed {seed:#x}, {} build: {} flips, every one an error",
        profile(),
        flips.len()
    );
    assert!(store.verify_windows().unwrap().findings.is_empty());
    store.pack_revert().unwrap();
    for value in &values {
        let data = store.load_serial(value.oid, value.tid).unwrap();
        assert_eq!(data, value.data, "{:?} {:?}", value.oid, value.tid);
        if let Some(blob) = &value.blob {
            assert_eq!(&read_kept_blob(&store, value.oid, value.tid).unwrap(), blob);
        }
    }
}

/// A flip in a header or a row of a retention window is the one fault of
/// the report of the scrub: a header with its pack tid, a row with its
/// pack tid, its key space and its key there.
#[test]
fn the_scrub_lists_each_flip_in_a_row_of_a_retention_window_and_nothing_else() {
    let vfs = MemVfs::new();
    let (rows, _) = window_rows(&vfs);
    let store = open_vfs(vfs).unwrap();
    assert!(scrubbed(&store).1.is_empty());
    let seed = seed();
    let flips = window_flips(&rows, &mut Rng::new(seed), flips());
    for at in &flips {
        let row = &rows[at.row];
        let expected = window_fault(&row.key);
        let damaged = flip(&row.bytes, at.byte, at.bit);
        testing::write_window_frame(&store, &row.key, Some(&damaged)).unwrap();
        let (report, faults) = scrubbed(&store);
        testing::write_window_frame(&store, &row.key, Some(&row.bytes)).unwrap();
        assert_eq!(
            faults,
            std::slice::from_ref(&expected),
            "{at:?}, seed {seed:#x}: {:#?}",
            report.faults
        );
    }
    eprintln!(
        "scrub of flips in the rows of a retention window, seed {seed:#x}, {} build: {} flips, each listed once",
        profile(),
        flips.len()
    );
    assert!(scrubbed(&store).1.is_empty());
}

/// Return the rows of the marks of a new encrypted store in `vfs`, as
/// `mark_rows_in` makes them, without a blob: an encrypted store takes no
/// blob. Each row holds a sealed frame.
fn sealed_mark_rows(vfs: &MemVfs) -> (Vec<MarkRow>, Vec<KeptValue>) {
    let (rows, values) = mark_rows_in(&open_sealed(vfs.clone(), false).unwrap(), false);
    for row in &rows {
        assert_eq!(row.bytes[1], FLAG_SEALED, "{:?} {:?}", row.oid, row.owner);
    }
    (rows, values)
}

/// A flip in a sealed mark or a sealed kept revision gives the error of
/// the row in every read that meets it, as in a plain store, and each
/// other read gives the exact answer.
#[test]
fn flips_in_the_sealed_marks_and_kept_revisions_give_their_errors_and_hide_nothing() {
    let vfs = MemVfs::new();
    let (rows, values) = sealed_mark_rows(&vfs);
    let store = open_sealed(vfs, false).unwrap();
    read_mark_flips(
        &store,
        &rows,
        &values,
        "the sealed marks and kept revisions",
    );
}

/// The scrub opens the encrypted store without its key. A flip in a sealed
/// mark or a sealed kept revision is the one fault of its report.
#[test]
fn the_scrub_without_the_key_lists_each_flip_in_a_sealed_mark_or_kept_revision() {
    let vfs = MemVfs::new();
    let (rows, _) = sealed_mark_rows(&vfs);
    let scrub = |vfs: &MemVfs| scrubbed(&open_sealed(vfs.clone(), true).unwrap());
    let store = open_sealed(vfs.clone(), true).unwrap();
    let read = store.marks(None, 100);
    assert!(matches!(read, Err(ZoeError::KeyRequired)), "{read:?}");
    let (report, faults) = scrubbed(&store);
    assert!(faults.is_empty(), "the intact store: {:#?}", report.faults);
    drop(store);

    let seed = seed();
    let mut rng = Rng::new(seed);
    let all = mark_flips(&rows, &mut rng, flips());
    let count = flips().min(60);
    for n in 0..count {
        let at = all[rng.below(all.len())];
        let row = &rows[at.row];
        let vfs = vfs.durable_copy();
        {
            let store = open_sealed(vfs.clone(), false).unwrap();
            let damaged = flip(&row.bytes, at.byte, at.bit);
            testing::write_mark_frame(&store, row.kept, &row.key, Some(&damaged)).unwrap();
        }
        let (report, faults) = scrub(&vfs);
        assert_eq!(
            faults,
            [mark_fault(row)],
            "flip {n}: {at:?}, seed {seed:#x}, {} build: {:#?}",
            profile(),
            report.faults
        );
    }
    eprintln!(
        "scrub without the key of flips in the sealed marks and kept revisions, seed {seed:#x}, {} build: {count} flips, each listed once",
        profile()
    );
}

/// Return the fault of the scrub for a damaged `row`: the topic, the tid
/// and the index of a message, or the topic and the name of a consumer.
fn outbox_fault(row: &OutboxRow) -> (Space, Row) {
    if row.consumer {
        (
            Space::OutboxConsumers,
            Row::Consumer {
                topic: row.topic.to_owned(),
                consumer: row.name.to_owned(),
            },
        )
    } else {
        (
            Space::Outbox,
            Row::Message {
                topic: row.topic.to_owned(),
                tid: row.tid,
                index: row.index,
            },
        )
    }
}

/// Return the rows of the outbox of a new encrypted store in `vfs`, as
/// `outbox_rows_in` makes them. Each row holds a sealed frame.
fn sealed_outbox_rows(vfs: &MemVfs) -> (Vec<OutboxRow>, Sent) {
    let (rows, sent) = outbox_rows_in(&open_sealed(vfs.clone(), false).unwrap());
    for row in &rows {
        assert_eq!(row.bytes[1], FLAG_SEALED, "{:?} {:?}", row.topic, row.name);
    }
    (rows, sent)
}

/// A flip in a sealed row of the outbox gives the error of the row in
/// every read that meets it, as in a plain store, and each other read
/// gives the exact answer.
#[test]
fn flips_in_the_sealed_rows_of_the_outbox_give_their_errors_and_hide_nothing() {
    let vfs = MemVfs::new();
    let (rows, sent) = sealed_outbox_rows(&vfs);
    let store = open_sealed(vfs, false).unwrap();
    read_outbox_flips(&store, &rows, &sent, "the sealed rows of the outbox");
}

/// The scrub opens the encrypted store without its key. A flip in a sealed
/// row of the outbox is the one fault of its report.
#[test]
fn the_scrub_without_the_key_lists_each_flip_in_a_sealed_row_of_the_outbox() {
    let vfs = MemVfs::new();
    let (rows, _) = sealed_outbox_rows(&vfs);
    let scrub = |vfs: &MemVfs| scrubbed(&open_sealed(vfs.clone(), true).unwrap());
    let store = open_sealed(vfs.clone(), true).unwrap();
    let read = store.outbox_read(TOPICS[0].0, TOPICS[0].1, None, 1_000);
    assert!(matches!(read, Err(ZoeError::KeyRequired)), "{read:?}");
    let (report, faults) = scrubbed(&store);
    assert!(faults.is_empty(), "the intact store: {:#?}", report.faults);
    drop(store);

    let seed = seed();
    let mut rng = Rng::new(seed);
    let all = outbox_flips(&rows, &mut rng, flips());
    let count = flips().min(60);
    for n in 0..count {
        let at = all[rng.below(all.len())];
        let row = &rows[at.row];
        let vfs = vfs.durable_copy();
        {
            let store = open_sealed(vfs.clone(), false).unwrap();
            let damaged = flip(&row.bytes, at.byte, at.bit);
            testing::write_outbox_frame(&store, row.consumer, &row.key, Some(&damaged)).unwrap();
        }
        let (report, faults) = scrub(&vfs);
        assert_eq!(
            faults,
            [outbox_fault(row)],
            "flip {n}: {at:?}, seed {seed:#x}, {} build: {:#?}",
            profile(),
            report.faults
        );
    }
    eprintln!(
        "scrub without the key of flips in the sealed rows of the outbox, seed {seed:#x}, {} build: {count} flips, each listed once",
        profile()
    );
}

/// The declared `meta` rows that one mechanism writes together, each with
/// a value, and the name of the mechanism that a refusal gives.
struct Group {
    mechanism: &'static str,
    rows: Vec<(&'static str, Vec<u8>)>,
}

/// Return the declared `meta` rows of `ZOE format 5` (ADR 0067) in the
/// groups that their mechanisms write: the row `encryption` alone, and the
/// rows of a fork together, as the write that creates an overlay does.
fn declared_groups() -> Vec<Group> {
    let mut groups: Vec<Group> = Vec::new();
    for row in declared::ROWS {
        let value = match row.name {
            seal::ENCRYPTION => seal::EncryptionRow {
                key_id: [0x11; 8],
                nonce: [0x22; 12],
                sealed_key: [0x33; 32],
                tag: [0x44; 16],
            }
            .encode()
            .to_vec(),
            fork::FORK_BASE => b"../base".to_vec(),
            fork::FORK_TID => 0x03f0_0000_0000_4200u64.to_be_bytes().to_vec(),
            fork::FORK_BASE_TXN => 0x5a17_c0de_9e3b_0001u64.to_be_bytes().to_vec(),
            fork::FORK_BRANCH => fork::encode_branch(7).unwrap().to_vec(),
            fork::FORK_BASE_BLOB_DIR => b"/srv/base/blobs".to_vec(),
            other => panic!("the declared row {other} has no value in the harness"),
        };
        let mechanism = row.mechanism.name();
        match groups.iter_mut().find(|group| group.mechanism == mechanism) {
            Some(group) => group.rows.push((row.name, value)),
            None => groups.push(Group {
                mechanism,
                rows: vec![(row.name, value)],
            }),
        }
    }
    assert_eq!(groups.len(), 2, "the rows of encryption and of forks");
    groups
}

/// The part of a declared row that a flip damages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    Key,
    Value,
}

/// One flip of a declared row: the group, the row in the group, the part,
/// the byte and the bit.
#[derive(Clone, Copy, Debug)]
struct RowFlip {
    group: usize,
    row: usize,
    part: Part,
    byte: usize,
    bit: usize,
}

/// Return the flips of a run: one in the key and one in the value of each
/// declared row, then flips anywhere in the rows, `count` in all.
fn row_flips(groups: &[Group], rng: &mut Rng, count: usize) -> Vec<RowFlip> {
    let mut places = Vec::new();
    for (group, rows) in groups.iter().enumerate() {
        for (row, (name, value)) in rows.rows.iter().enumerate() {
            places.push((group, row, Part::Key, name.len()));
            places.push((group, row, Part::Value, value.len()));
        }
    }
    let bits: usize = places.iter().map(|place| place.3 * 8).sum();
    let mut flips: Vec<RowFlip> = places
        .iter()
        .map(|&(group, row, part, len)| RowFlip {
            group,
            row,
            part,
            byte: rng.below(len),
            bit: rng.below(8),
        })
        .collect();
    while flips.len() < count.max(places.len()) {
        let mut at = rng.below(bits);
        let mut place = places.iter();
        let &(group, row, part, len) = loop {
            let next = place.next().unwrap();
            if at < next.3 * 8 {
                break next;
            }
            at -= next.3 * 8;
        };
        assert!(at < len * 8);
        flips.push(RowFlip {
            group,
            row,
            part,
            byte: at / 8,
            bit: at % 8,
        });
    }
    flips
}

/// Return the files of the store of `fixture` with the rows of `group`,
/// the row `damage.row` damaged by `damage`, written with the test hook.
/// Return `None` when the damaged key is not UTF-8: the keys of `meta` are
/// text, and redb cannot store such a key (see "Known limits").
fn with_rows(fixture: &Fixture, group: &Group, damage: RowFlip) -> Option<MemVfs> {
    let mut rows = Vec::new();
    for (n, (name, value)) in group.rows.iter().enumerate() {
        let row = match (n == damage.row, damage.part) {
            (true, Part::Key) => {
                let key = flip(name.as_bytes(), damage.byte, damage.bit);
                (String::from_utf8(key).ok()?, value.clone())
            }
            (true, Part::Value) => ((*name).to_owned(), flip(value, damage.byte, damage.bit)),
            (false, _) => ((*name).to_owned(), value.clone()),
        };
        rows.push(row);
    }
    let vfs = filesystem(&fixture.files, fixture.database());
    let store = open_vfs(vfs.clone()).unwrap();
    for (key, value) in &rows {
        testing::write_meta(&store, key, value).unwrap();
    }
    drop(store);
    Some(vfs)
}

/// Tell if `error` is a refusal of `ZOE format 5` that names `mechanism`.
/// This build has forks (ADR 0063): a store with the fork rows opens as a
/// fork, and the open fails with `Fork` on a row that is missing or does
/// not decode, and on a base that is missing or is not the base. This
/// build has encryption at rest (ADR 0065): a store with the row
/// `encryption` is encrypted, and an open without its key fails with
/// `KeyRequired`.
fn refuses_for(error: &ZoeError, mechanism: &str) -> bool {
    match error {
        ZoeError::Fork(_) => mechanism == "forks",
        ZoeError::KeyRequired => mechanism == "encryption at rest",
        ZoeError::Format(text) => {
            text.contains("a declaration of ZOE format 5") && text.contains(mechanism)
        }
        _ => false,
    }
}

/// An open of a store in a directory.
type Open = fn(&Path) -> zoe_core::Result<Store>;

/// The read-only opens, which change no byte.
const READ_ONLY: [(&str, Open); 4] = [
    ("read-only", |dir| Store::open_read_only(dir)),
    ("read-only with options", |dir| {
        Store::open_read_only_with(dir, Options::default())
    }),
    ("tables", |dir| {
        Store::open_read_only_tables(dir, Options::default())
    }),
    ("repairing", |dir| {
        Store::open_read_only_repairing(dir, Options::default())
    }),
];

/// Check that every kind of open of the store of `vfs` fails with a
/// refusal that names `mechanism`, and that the read-only opens and `zoe
/// migrate` change no byte. The read-only opens read a copy of the files
/// in `dir`. `what` names the flip for a failure.
fn every_open_refuses(vfs: &MemVfs, dir: &Path, mechanism: &str, what: &str) {
    let stored = files(vfs);
    let _ = fs::remove_dir_all(dir);
    for (name, bytes) in &stored {
        let path = dir.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
    // Each open takes the lock of the store in `dir`, so no child starts
    // while they run (see `SPAWNS`).
    let spawning = spawns();
    for (kind, open) in READ_ONLY {
        match open(dir) {
            Err(error) => assert!(refuses_for(&error, mechanism), "{what}, {kind}: {error}"),
            Ok(_) => panic!("{what}: the {kind} open opened the store"),
        }
    }
    drop(spawning);
    assert!(
        fs::read(dir.join("zoe.redb")).unwrap() == stored["zoe.redb"],
        "{what}: a read-only open changed a byte"
    );
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Current,
        "{what}"
    );
    assert!(files(vfs) == stored, "{what}: zoe migrate changed a byte");
    match open_vfs(vfs.clone()) {
        Err(error) => assert!(refuses_for(&error, mechanism), "{what}, writer: {error}"),
        Ok(_) => panic!("{what}: the writer open opened the store"),
    }
}

/// A flip in a declared `meta` row of `ZOE format 5` never lets a build
/// give wrong data. A flip in the value leaves the key: a store holds a
/// row whatever its value, so every open still fails with `Format` and
/// names the mechanism. This build has forks, so the open of a store with
/// the fork rows fails with `Fork` instead: the base of the rows is
/// missing. This build has encryption at rest, so an open without a key of
/// a store with the row `encryption` fails with `KeyRequired`. A flip in
/// the key of a fork row leaves the other fork rows, so
/// every open still fails, with `Fork`: a fork row is missing. A flip in the
/// key of the row `encryption` leaves a row that no build declares: the
/// store opens, and each read gives the exact answer or an error, never
/// wrong, stale or hidden data. A key that the flip makes invalid UTF-8
/// cannot be a key of `meta`, and the run counts it apart.
#[test]
fn flips_in_the_declared_rows_of_meta_refuse_the_store_or_hide_nothing() {
    let fixture = Fixture::new();
    let groups = declared_groups();
    let seed = seed();
    let mut rng = Rng::new(seed);
    let flips = row_flips(&groups, &mut rng, flips());
    let dir = support::fresh_dir("declared-rows");
    let (mut refused, mut opened, mut not_text) = (0, 0, 0);
    for (n, &damage) in flips.iter().enumerate() {
        let group = &groups[damage.group];
        let (name, _) = &group.rows[damage.row];
        let what = format!(
            "flip {n}: byte {} bit {} of the {:?} of `{name}`, seed {seed:#x}, {} build",
            damage.byte,
            damage.bit,
            damage.part,
            profile()
        );
        let Some(vfs) = with_rows(&fixture, group, damage) else {
            assert_eq!(damage.part, Part::Key, "{what}");
            not_text += 1;
            continue;
        };
        if damage.part == Part::Value || group.rows.len() > 1 {
            every_open_refuses(&vfs, &dir, group.mechanism, &what);
            refused += 1;
            continue;
        }
        match open_vfs(vfs) {
            Err(error) => {
                assert!(refuses_for(&error, group.mechanism), "{what}: {error}");
                refused += 1;
            }
            Ok(store) => {
                let mut reads = Reads::default();
                classify(&store, &fixture.model, &mut reads);
                for class in [Class::Hidden, Class::Stale, Class::Wrong] {
                    assert!(!reads.has(class), "{what}: {:?}", reads.notes);
                }
                opened += 1;
            }
        }
    }
    eprintln!(
        "flips in the declared rows of meta, seed {seed:#x}, {} build: {} flips, \
         {refused} refused, {opened} opened with exact reads, {not_text} keys not UTF-8",
        profile(),
        flips.len()
    );
    assert!(refused > 0, "no flip refused the store");
}

/// A flip in a frame of `vectors`, the tag 6 (ADR 0071), never gives a
/// vector. Each flip of each bit of the frame fails the read of the frame
/// under the tag 6, so the frame never gives another vector or a vector of
/// another key. A store whose table holds the frame, sound or with a
/// seeded flip, written by the test hook, opens. The sound frame reads
/// back. Each flip is `CorruptVector` with the key of the row, for the read
/// of the delta and for the read of the index, never an absent vector, and
/// `zoe verify` and the scrub find it.
#[test]
fn flips_in_a_frame_of_vectors_never_give_a_vector() {
    let seed = seed();
    let mut rng = Rng::new(seed);
    let vfs = MemVfs::new();
    let store = open_vfs(vfs.clone()).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let before = Tid(store.last_transaction().0 + 1);
    txn.text_set(Oid(1), "Title", 1, "en", "a title of a page", before)
        .unwrap();
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    drop(store);
    let stored = files(&vfs);
    let delta = vectors::delta_key(Oid(1), "Title", 1, tid).unwrap();
    let key = vectors::vector_key(&delta, "model", 0).unwrap();
    let vector = Vector {
        start: 0,
        end: 7,
        components: Components::Float32(vec![0.25, -0.5, 1.0]),
    };
    let payload = vectors::encode_payload(&vector).unwrap();
    let frame = encode_frame(KeySpace::Vectors, &key, MAIN_BRANCH, Tid::ZERO, &payload);
    let read = decode_frame(KeySpace::Vectors, &key, &frame).unwrap();
    assert_eq!(vectors::decode_payload(&read.data), Ok(vector.clone()));
    let what = |bit: Option<usize>| {
        format!(
            "bit {bit:?} of a frame of vectors, seed {seed:#x}, {} build",
            profile()
        )
    };

    // Every bit of the frame: the read under the tag 6 fails.
    let bits = frame.len() * 8;
    for bit in 0..bits {
        let damaged = flip(&frame, bit / 8, bit % 8);
        let read = decode_frame(KeySpace::Vectors, &key, &damaged);
        assert!(read.is_err(), "{}: {read:?}", what(Some(bit)));
    }

    // The sound frame and seeded flips, in the table of a store: the store
    // opens, and each flip is the corrupt error of the key.
    let corrupt = |error: &ZoeError| {
        matches!(error, ZoeError::CorruptVector { catalog, index, rid, tid: at, model, number }
            if *catalog == Oid(1) && index == "Title" && *rid == 1 && *at == tid
                && model == "model" && *number == 0)
    };
    let mut runs = vec![None];
    runs.extend((0..flips()).map(|_| Some(rng.below(bits))));
    for bit in runs {
        let what = what(bit);
        let bytes = bit.map_or_else(|| frame.clone(), |bit| flip(&frame, bit / 8, bit % 8));
        let vfs = filesystem(&stored, &stored["zoe.redb"]);
        let store = open_vfs(vfs.clone()).unwrap();
        testing::write_vector_frame(&store, &key, Some(&bytes)).unwrap();
        drop(store);
        let store = open_vfs(vfs).unwrap_or_else(|e| panic!("{what}: {e}"));
        let read = store.vectors(Oid(1), "Title", 1, tid, "model");
        let mut live = Vec::new();
        let whole =
            store.vectors_as_of(Oid(1), "Title", "model", Tid::MAX, |l| live.push(l.vectors));
        let check = store.verify_vectors().unwrap();
        let Scrubbed::Done(scrub) = store.scrub(&mut |_| ControlFlow::Continue(())) else {
            panic!("{what}: the scrub stopped");
        };
        match bit {
            None => {
                assert_eq!(read.unwrap(), std::slice::from_ref(&vector), "{what}");
                assert!(whole.is_ok(), "{what}: {whole:?}");
                assert_eq!(live, [vec![vector.clone()]], "{what}");
                assert!(check.findings.is_empty(), "{what}: {:?}", check.findings);
                assert!(scrub.faults.is_empty(), "{what}: {:?}", scrub.faults);
            }
            Some(_) => {
                assert!(matches!(&read, Err(e) if corrupt(e)), "{what}: {read:?}");
                assert!(matches!(&whole, Err(e) if corrupt(e)), "{what}: {whole:?}");
                assert!(live.is_empty(), "{what}");
                assert_eq!(check.findings.len(), 1, "{what}: {:?}", check.findings);
                assert_eq!(scrub.faults.len(), 1, "{what}: {:?}", scrub.faults);
            }
        }
    }
    eprintln!(
        "flips in a frame of vectors, seed {seed:#x}, {} build: {bits} bits read, {} stores \
         read",
        profile(),
        flips() + 1
    );
}
