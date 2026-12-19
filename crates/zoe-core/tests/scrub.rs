//! Acceptance test of the scrub (N13; gate item G3).
//!
//! `Store::scrub` walks every frame of a store and every blob file, checks
//! each checksum and each blob hash, and lists every fault once, with its
//! key space and its key. On a store that holds every key space, a random
//! set of flipped bits in frames of each key space and in blob files gives
//! a report that equals the set: each fault once, nothing else. A store
//! without a fault gives an empty report. A record without its key in the
//! transaction index is a fault, and so is a key without its record. A
//! progress function that stops the walk gives `Stopped`. A walk beside
//! writers and packs reports no fault on a sound store. A damaged entry of
//! the write-ahead log after the folded tid is a fault of the log. Random
//! flips in the parts of the derivations, beside a flip in another key
//! space, give each damaged part once, with the key of its value and its
//! number. Random flips in the messages and the consumers of the outbox,
//! beside a flip in another key space, give each damaged row once, with
//! its topic and its tid and index, or its topic and its name. Random
//! flips in the marks, in the kept revisions and in their blob files,
//! beside a flip in another key space, give each damaged row or file once:
//! a mark with its revision and its owner, a kept revision with its oid and
//! its tid. Random flips in the headers and the rows of a retention
//! window, beside a flip in another key space, give each damaged row once:
//! a header with its pack tid, a row with its pack tid, its key space and
//! its key there. Random flips in the rows of the vectors, beside a flip in
//! another key space, give each damaged row once, with the key of its
//! delta, its model and its number. A row of the vectors without its delta
//! is a fault.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use redb::StorageBackend;
use support::Rng;
use xxhash_rust::xxh3::xxh3_64;
use zoe_core::testing::format::vectors::{self, Components, Vector};
use zoe_core::testing::format::{KeySpace, MAIN_BRANCH, encode_frame, window};
use zoe_core::testing::{self, Key};
use zoe_core::vfs::MemVfs;
use zoe_core::{
    Compression, Flavour, Oid, Options, Passage, Progress, Row, Scrubbed, Space, Store,
    SystemClock, Tid, VectorEncoding, WriteLog,
};

/// The seed of the flips.
const SEED: u64 = 0x5c2b_0b1e_d00d_f00d;

/// The rounds of flips of the random test.
const ROUNDS: usize = 24;

const CATALOG: Oid = Oid(7);
const INDEX: &str = "SearchableText";
const SEQUENCES: [&str; 2] = ["intids", "uids"];
const BLOB_PICKLE: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// A pickle of `len` bytes, different for each `oid` and `tid`.
fn pickle(oid: Oid, tid: Tid, len: usize) -> Vec<u8> {
    let mut data = format!("pickle {:x} {:x} ", oid.0, tid.0).into_bytes();
    data.resize(len.max(data.len()), b'p');
    data
}

/// The bytes of the blob of `oid` at `tid`.
fn blob_bytes(oid: Oid, tid: Tid) -> Vec<u8> {
    format!("blob {:x} {:x} ", oid.0, tid.0)
        .repeat(40)
        .into_bytes()
}

/// Open the store of `vfs`, with zstd so that some records have codec 1.
fn open(vfs: &MemVfs) -> Store {
    let options = Options {
        compression: Compression::Zstd { level: 3 },
        ..Options::default()
    };
    Store::open_full(vfs.clone(), SystemClock, options).unwrap()
}

/// A place where a test flips a bit, and the fault that the scrub gives
/// for it.
#[derive(Clone, Debug)]
enum Target {
    /// A frame of `records`, `blobs`, `txns` or `sequences`.
    Frame(Key),
    /// A row of a namespace: its flavour and its key.
    Kv(Flavour, Vec<u8>),
    /// A row of `text_deltas`: its key.
    Text(Vec<u8>),
    /// A part of a derivation: its key and the row of its fault.
    Derivation(Vec<u8>, Row),
    /// A row of the outbox: true for a consumer, its key and the row of
    /// its fault.
    Outbox(bool, Vec<u8>, Row),
    /// A mark: its key and the row of its fault.
    Mark(Vec<u8>, Row),
    /// A kept revision: its oid and its tid.
    Kept(Oid, Tid),
    /// A header or a row of a retention window: its key and the row of
    /// its fault.
    Window(Vec<u8>, Row),
    /// A row of the vectors: its key and the row of its fault.
    Vector(Vec<u8>, Row),
    /// A blob file of the filesystem: its name, the oid and the tid.
    BlobFile(String, Oid, Tid),
}

impl Target {
    /// Return the key space and the row of the fault of a flip here.
    fn fault(&self) -> (Space, Row) {
        match self {
            Target::Frame(Key::Record(oid, tid)) => (
                Space::Records,
                Row::Record {
                    oid: *oid,
                    tid: *tid,
                },
            ),
            Target::Frame(Key::Blob(oid, tid)) => (
                Space::Blobs,
                Row::Record {
                    oid: *oid,
                    tid: *tid,
                },
            ),
            Target::Frame(Key::Txn(tid)) => (Space::Txns, Row::Txn { tid: *tid }),
            Target::Frame(Key::Sequence(name)) => (
                Space::Sequences,
                Row::Sequence {
                    name: (*name).to_owned(),
                },
            ),
            Target::Kv(flavour, row) => {
                let space = match flavour {
                    Flavour::Ephemeral => Space::KvEphemeral,
                    Flavour::Durable => Space::KvDurable,
                };
                let (name_len, rest) = row.split_first().unwrap();
                let (name, key) = rest.split_at(usize::from(*name_len));
                let row = Row::Kv {
                    namespace: Some(String::from_utf8(name.to_vec()).unwrap()),
                    key_hash: xxh3_64(key),
                };
                (space, row)
            }
            Target::Text(key) => {
                let tid = Tid(u64::from_be_bytes(key[key.len() - 8..].try_into().unwrap()));
                // The fixture writes the clear deltas under rid 0 of the
                // list of texts, and the other keys are text deltas.
                let rid = if key[8] == 0 {
                    None
                } else {
                    let at = key.len() - 12;
                    let bytes: [u8; 4] = key[at..at + 4].try_into().unwrap();
                    Some((u32::from_be_bytes(bytes) ^ 0x8000_0000) as i32)
                };
                let row = Row::Text {
                    catalog: CATALOG,
                    index: INDEX.to_owned(),
                    rid,
                    tid,
                };
                (Space::TextDeltas, row)
            }
            Target::Derivation(_, row) => (Space::Derivations, row.clone()),
            Target::Outbox(false, _, row) => (Space::Outbox, row.clone()),
            Target::Outbox(true, _, row) => (Space::OutboxConsumers, row.clone()),
            Target::Mark(_, row) => (Space::PackMarks, row.clone()),
            Target::Kept(oid, tid) => (
                Space::PackKept,
                Row::Record {
                    oid: *oid,
                    tid: *tid,
                },
            ),
            Target::Window(_, row) => (Space::PackWindow, row.clone()),
            Target::Vector(_, row) => (Space::Vectors, row.clone()),
            Target::BlobFile(_, oid, tid) => (
                Space::BlobFiles,
                Row::Record {
                    oid: *oid,
                    tid: *tid,
                },
            ),
        }
    }

    /// Return the kind of the target, for the choice of a set with every
    /// kind.
    fn kind(&self) -> &'static str {
        match self {
            Target::Frame(Key::Record(..)) => "records",
            Target::Frame(Key::Blob(..)) => "blobs",
            Target::Frame(Key::Txn(..)) => "txns",
            Target::Frame(Key::Sequence(..)) => "sequences",
            Target::Kv(Flavour::Ephemeral, _) => "kv_ephemeral",
            Target::Kv(Flavour::Durable, _) => "kv_durable",
            Target::Text(_) => "text_deltas",
            Target::Derivation(..) => "derivations",
            Target::Outbox(false, ..) => "outbox",
            Target::Outbox(true, ..) => "outbox_consumers",
            Target::Mark(..) => "pack_marks",
            Target::Kept(..) => "pack_kept",
            Target::Window(..) => "pack_window",
            Target::Vector(..) => "vectors",
            Target::BlobFile(..) => "blob files",
        }
    }

    /// Return the stored bytes of the target.
    fn read(&self, store: &Store, vfs: &MemVfs) -> Vec<u8> {
        match self {
            Target::Frame(key) => testing::read_frame(store, *key).unwrap(),
            Target::Kv(flavour, row) => testing::read_kv_frame(store, *flavour, row).unwrap(),
            Target::Text(key) => testing::read_text_frame(store, key).unwrap(),
            Target::Derivation(key, _) => testing::read_derivation_frame(store, key).unwrap(),
            Target::Outbox(consumers, key, _) => {
                testing::read_outbox_frame(store, *consumers, key).unwrap()
            }
            Target::Mark(key, _) => testing::read_mark_frame(store, false, key).unwrap(),
            Target::Kept(oid, tid) => {
                let key = kept_key(*oid, *tid);
                testing::read_mark_frame(store, true, &key).unwrap()
            }
            Target::Window(key, _) => testing::read_window_frame(store, key).unwrap(),
            Target::Vector(key, _) => testing::read_vector_frame(store, key).unwrap(),
            Target::BlobFile(name, ..) => {
                let file = vfs.file(name);
                let mut bytes = vec![0; file.len().unwrap() as usize];
                file.read(0, &mut bytes).unwrap();
                bytes
            }
        }
    }

    /// Store `bytes` in place of the target.
    fn write(&self, store: &Store, vfs: &MemVfs, bytes: &[u8]) {
        match self {
            Target::Frame(key) => testing::write_frame(store, *key, bytes).unwrap(),
            Target::Kv(flavour, row) => {
                testing::write_kv_frame(store, *flavour, row, Some(bytes)).unwrap();
            }
            Target::Text(key) => testing::write_text_frame(store, key, Some(bytes)).unwrap(),
            Target::Derivation(key, _) => {
                testing::write_derivation_frame(store, key, Some(bytes)).unwrap();
            }
            Target::Outbox(consumers, key, _) => {
                testing::write_outbox_frame(store, *consumers, key, Some(bytes)).unwrap();
            }
            Target::Mark(key, _) => {
                testing::write_mark_frame(store, false, key, Some(bytes)).unwrap()
            }
            Target::Kept(oid, tid) => {
                let key = kept_key(*oid, *tid);
                testing::write_mark_frame(store, true, &key, Some(bytes)).unwrap();
            }
            Target::Window(key, _) => {
                testing::write_window_frame(store, key, Some(bytes)).unwrap();
            }
            Target::Vector(key, _) => {
                testing::write_vector_frame(store, key, Some(bytes)).unwrap();
            }
            Target::BlobFile(name, ..) => {
                let file = vfs.file(name);
                file.set_len(bytes.len() as u64).unwrap();
                file.write(0, bytes).unwrap();
            }
        }
    }
}

/// Commit 40 transactions in `store`: records in several revisions, some
/// compressed, deletions, blobs, rows of both flavours of namespaces, text
/// deltas, an unindex and a clear delta. Reserve the values of two
/// sequences. Return every place of a flip. Fold the log, so that the
/// tables hold every commit.
fn build(store: &Store) -> Vec<Target> {
    let mut targets = Vec::new();
    let mut current: BTreeMap<Oid, Tid> = BTreeMap::new();
    let mut live: BTreeSet<i32> = BTreeSet::new();
    let mut rng = Rng::new(0x0123_4567_89ab_cdef);
    for n in 0..40u64 {
        let before = Tid(store.last_transaction().0 + 1);
        let mut txn = store.tpc_begin(b"user", b"scrub", b"").unwrap();
        let mut blobs = Vec::new();
        let oids: BTreeSet<Oid> = (0..1 + rng.below(4))
            .map(|_| Oid(1 + rng.below(20) as u64))
            .collect();
        for &oid in &oids {
            let serial = current.get(&oid).copied().unwrap_or(Tid::ZERO);
            match rng.below(8) {
                0 if serial != Tid::ZERO => txn.delete(oid, serial).unwrap(),
                1 => {
                    let mut file = store.new_blob_file().unwrap();
                    file.write_all(&blob_bytes(oid, before)).unwrap();
                    txn.store_blob(oid, serial, BLOB_PICKLE, file).unwrap();
                    blobs.push(oid);
                }
                2 => txn.store(oid, serial, &testing::compressible()).unwrap(),
                _ => {
                    let data = pickle(oid, before, 40 + rng.below(200));
                    txn.store(oid, serial, &data).unwrap();
                }
            }
        }
        let name = if n.is_multiple_of(2) {
            "sessions"
        } else {
            "locks"
        };
        let ttl = Some(Duration::from_secs(86_400));
        txn.kv_set(Flavour::Ephemeral, name, &n.to_be_bytes(), b"e", ttl)
            .unwrap();
        txn.kv_set(Flavour::Durable, "registry", &n.to_be_bytes(), b"d", None)
            .unwrap();
        // A clear delta drops the text deltas that its transaction staged
        // before it, so it comes first. An unindex of a document without a
        // live text is dropped at the vote, so only a live text gets one.
        let clear = n == 20;
        if clear {
            txn.text_clear(CATALOG, INDEX).unwrap();
            live.clear();
        }
        let rid = (n % 7) as i32 - 3;
        if n % 11 == 10 && live.remove(&rid) {
            txn.text_unindex(CATALOG, INDEX, rid, before).unwrap();
        } else {
            txn.text_set(CATALOG, INDEX, rid, "en", &format!("text {n}"), before)
                .unwrap();
            live.insert(rid);
        }
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        for &oid in &oids {
            current.insert(oid, tid);
            targets.push(Target::Frame(Key::Record(oid, tid)));
        }
        for oid in blobs {
            targets.push(Target::Frame(Key::Blob(oid, tid)));
            let path = store.blob_path(oid, tid).unwrap();
            let name = path.to_str().unwrap().to_owned();
            targets.push(Target::BlobFile(name, oid, tid));
        }
        targets.push(Target::Frame(Key::Txn(tid)));
        let ephemeral = testing::kv_row_key(name.as_bytes(), &n.to_be_bytes());
        targets.push(Target::Kv(Flavour::Ephemeral, ephemeral));
        let durable = testing::kv_row_key(b"registry", &n.to_be_bytes());
        targets.push(Target::Kv(Flavour::Durable, durable));
        let delta = testing::text_delta_key(CATALOG, INDEX, Some(rid), tid);
        targets.push(Target::Text(delta));
        if clear {
            let key = testing::text_delta_key(CATALOG, INDEX, None, tid);
            targets.push(Target::Text(key));
        }
    }
    for name in SEQUENCES {
        store.sequence(name).next().unwrap();
        targets.push(Target::Frame(Key::Sequence(name)));
    }
    store.fold().unwrap();
    targets
}

/// Commit a record of each of 4 new oids in `store`, and put values of
/// each: an empty value, a short value, a value that zstd shrinks and a
/// value of 3 parts. Return each part as a place of a flip.
fn derive(store: &Store) -> Vec<Target> {
    let mut targets = Vec::new();
    let mut rng = Rng::new(0x0d0e_0a0d_0b0e_0e0f);
    for n in 0..4u64 {
        let oid = Oid(100 + n);
        let tid = testing::commit(store, oid, Tid::ZERO, &pickle(oid, Tid::ZERO, 64));
        let large: Vec<u8> = (0..70_000).map(|_| rng.below(256) as u8).collect();
        let values: [(&str, &str, Vec<u8>); 4] = [
            ("preview", "", Vec::new()),
            ("preview", "short", b"a short value".to_vec()),
            ("scale", "thumb", b"a value that zstd shrinks ".repeat(40)),
            ("scale", "large", large),
        ];
        for (kind, name, value) in values {
            store
                .derivation_put(oid, tid, kind, name, &value, None)
                .unwrap();
            for part in 0..value.len().div_ceil(32_000).max(1) as u32 {
                let key = testing::derivation_key(oid, tid, kind, name, part);
                let row = Row::Derivation {
                    oid,
                    tid,
                    kind: kind.to_owned(),
                    name: name.to_owned(),
                    part,
                };
                targets.push(Target::Derivation(key, row));
            }
        }
    }
    store.fold().unwrap();
    targets
}

/// The catalog and the index of the texts of the vectors.
const EMBEDDED: (Oid, &str) = (Oid(70), "Title");

/// Commit 6 texts in `store`, and put the vectors of each for two models,
/// in each encoding, with one to three passages. Return each row as a
/// place of a flip.
fn embed(store: &Store) -> Vec<Target> {
    let (catalog, index) = EMBEDDED;
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for rid in -3..3 {
        txn.text_set(catalog, index, rid, "en", "one two three four", before)
            .unwrap();
    }
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    let mut targets = Vec::new();
    let encodings = [
        VectorEncoding::Float32,
        VectorEncoding::Float16,
        VectorEncoding::Int8,
    ];
    for rid in -3..3 {
        for (at, model) in ["model-a", "model-b"].into_iter().enumerate() {
            let count = 1 + (rid + 3) as u32 % 3;
            let vectors: Vec<Vec<f32>> = (0..count)
                .map(|n| (0..8).map(|i| (i + n) as f32 / 8.0 - 0.5).collect())
                .collect();
            let passages: Vec<Passage<'_>> = vectors
                .iter()
                .enumerate()
                .map(|(n, vector)| Passage {
                    start: n as u32 * 4,
                    end: n as u32 * 4 + 3,
                    vector,
                })
                .collect();
            let encoding = encodings[((rid + 3) as usize + at) % 3];
            store
                .vector_put(catalog, index, rid, tid, model, &passages, encoding)
                .unwrap();
            let delta = vectors::delta_key(catalog, index, rid, tid).unwrap();
            for number in 0..count {
                let key = vectors::vector_key(&delta, model, number).unwrap();
                let row = Row::Vector {
                    catalog,
                    index: index.to_owned(),
                    rid,
                    tid,
                    model: model.to_owned(),
                    number,
                };
                targets.push(Target::Vector(key, row));
            }
        }
    }
    store.fold().unwrap();
    targets
}

/// Subscribe two consumers of two topics and one consumer of the feed in
/// `store`, and commit 8 transactions with messages: short payloads,
/// empty payloads and payloads that zstd shrinks. Return each message and
/// each consumer row as a place of a flip.
fn send(store: &Store) -> Vec<Target> {
    let mut targets = Vec::new();
    for (topic, name) in [("events", "indexer"), ("mail", "sender"), ("", "mirror")] {
        if topic.is_empty() {
            store.feed_subscribe(name, None).unwrap();
        } else {
            store.outbox_subscribe(topic, name).unwrap();
        }
        let row = Row::Consumer {
            topic: topic.to_owned(),
            consumer: name.to_owned(),
        };
        targets.push(Target::Outbox(
            true,
            testing::consumer_key(topic, name),
            row,
        ));
    }
    for n in 0..8u64 {
        let messages: [(&str, Vec<u8>); 3] = [
            ("events", format!("a message {n}").into_bytes()),
            ("mail", Vec::new()),
            ("events", b"a message that zstd shrinks ".repeat(40)),
        ];
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for (topic, payload) in &messages {
            txn.outbox_put(topic, payload).unwrap();
        }
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        for (index, (topic, _)) in messages.iter().enumerate() {
            let index = index as u32;
            let row = Row::Message {
                topic: (*topic).to_owned(),
                tid,
                index,
            };
            targets.push(Target::Outbox(
                false,
                testing::message_key(topic, tid, index),
                row,
            ));
        }
    }
    store.fold().unwrap();
    targets
}

/// Return the key of the kept revision of `oid` at `tid`: the key of its
/// record.
fn kept_key(oid: Oid, tid: Tid) -> Vec<u8> {
    let mut key = oid.0.to_be_bytes().to_vec();
    key.extend_from_slice(&tid.0.to_be_bytes());
    key
}

/// Commit 3 revisions of each of 6 new oids in `store`, with a blob for the
/// first 2 oids. Mark the first revision of each oid, the second revision
/// of every other oid under a second owner, and the last revision of the
/// last oid. Then pack at the last tid: no reader reaches these oids, so
/// each marked revision moves into `pack_kept`. Return each mark, each
/// kept revision and the blob file of each kept blob as a place of a flip.
fn keep(store: &Store) -> Vec<Target> {
    let mut targets = Vec::new();
    let mut tids: BTreeMap<Oid, Vec<Tid>> = BTreeMap::new();
    for _ in 0..3 {
        for n in 0..6u64 {
            let oid = Oid(200 + n);
            let serial = tids
                .get(&oid)
                .and_then(|revisions| revisions.last())
                .copied()
                .unwrap_or(Tid::ZERO);
            let before = Tid(store.last_transaction().0 + 1);
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            if n < 2 {
                let mut file = store.new_blob_file().unwrap();
                file.write_all(&blob_bytes(oid, before)).unwrap();
                txn.store_blob(oid, serial, BLOB_PICKLE, file).unwrap();
            } else {
                txn.store(oid, serial, &pickle(oid, before, 80)).unwrap();
            }
            txn.vote().unwrap();
            let tid = txn.finish().unwrap();
            tids.entry(oid).or_default().push(tid);
        }
    }
    let mut marks = Vec::new();
    for (&oid, revisions) in &tids {
        marks.push((oid, revisions[0], "reader"));
        if oid.0.is_multiple_of(2) {
            marks.push((oid, revisions[1], "backup"));
        }
    }
    marks.push((Oid(205), tids[&Oid(205)][2], "reader"));
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for &(oid, tid, owner) in &marks {
        txn.keep(oid, Some(tid), owner).unwrap();
        let row = Row::Mark {
            oid,
            tid,
            owner: owner.to_owned(),
        };
        targets.push(Target::Mark(testing::mark_key(oid, tid, owner), row));
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
    store.pack(store.last_transaction()).unwrap();
    let kept = store.kept_revisions(None, 100).unwrap();
    assert_eq!(kept.len(), marks.len(), "{kept:?}");
    for revision in kept {
        targets.push(Target::Kept(revision.oid, revision.tid));
        if revision.blob.is_some() {
            let path = store.blob_path(revision.oid, revision.tid).unwrap();
            let name = path.to_str().unwrap().to_owned();
            targets.push(Target::BlobFile(name, revision.oid, revision.tid));
        }
    }
    store.fold().unwrap();
    targets
}

/// Return the row of the fault of a flip in the row `key` of
/// `pack_window`.
fn window_row(key: &[u8]) -> Row {
    if key[0] == 0 {
        let pack = Tid(u64::from_be_bytes(key[1..9].try_into().unwrap()));
        return Row::Header { pack };
    }
    let (space, pack, inner) = window::split_row_key(key).unwrap();
    let (space, row) = match space {
        KeySpace::Records => {
            let oid = Oid(u64::from_be_bytes(inner[..8].try_into().unwrap()));
            let tid = Tid(u64::from_be_bytes(inner[8..].try_into().unwrap()));
            (Space::Records, Row::Record { oid, tid })
        }
        KeySpace::Txns => {
            let tid = Tid(u64::from_be_bytes(inner.try_into().unwrap()));
            (Space::Txns, Row::Txn { tid })
        }
        KeySpace::TextDeltas => Target::Text(inner.to_vec()).fault(),
        other => panic!("the fixture moves no row of {other:?}"),
    };
    Row::Window {
        pack,
        space,
        row: Box::new(row),
    }
}

/// Scrub `store` to the end and return the report.
fn scrub(store: &Store) -> zoe_core::ScrubReport {
    match store.scrub(&mut |_| ControlFlow::Continue(())) {
        Scrubbed::Done(report) => report,
        Scrubbed::Stopped(_) => panic!("nothing stopped the walk"),
    }
}

/// Return the key space and the row of each fault of `report`, and check
/// that each comes once.
fn faults(report: &zoe_core::ScrubReport) -> BTreeSet<(Space, Row)> {
    let set: BTreeSet<(Space, Row)> = report
        .faults
        .iter()
        .map(|fault| (fault.space, fault.row.clone()))
        .collect();
    assert_eq!(
        set.len(),
        report.faults.len(),
        "a fault comes twice: {:#?}",
        report.faults
    );
    set
}

/// Flip bit `bit` of byte `byte` of `bytes`.
fn flip(bytes: &[u8], byte: usize, bit: usize) -> Vec<u8> {
    let mut flipped = bytes.to_vec();
    flipped[byte] ^= 1 << bit;
    flipped
}

#[test]
fn a_store_without_a_fault_gives_an_empty_report() {
    let vfs = MemVfs::new();
    let store = open(&vfs);
    let targets = build(&store);
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:#?}", report.faults);
    // Each place of a flip is a frame or a blob file, and the walk reads
    // more frames than the fixture names: the generation rows, the
    // unindexes and the other rows of the store.
    let files = targets
        .iter()
        .filter(|t| matches!(t, Target::BlobFile(..)))
        .count();
    assert!(
        report.frames >= (targets.len() - files) as u64,
        "{report:?}"
    );
    assert_eq!(report.blob_files, files as u64);
    assert!(report.bytes > 0);
}

#[test]
fn random_flips_in_each_key_space_and_in_blob_files_give_exactly_that_set() {
    let vfs = MemVfs::new();
    let store = open(&vfs);
    let targets = build(&store);
    let mut kinds: BTreeMap<&str, Vec<&Target>> = BTreeMap::new();
    for target in &targets {
        kinds.entry(target.kind()).or_default().push(target);
    }
    assert_eq!(
        kinds.len(),
        8,
        "the fixture lacks a kind: {:?}",
        kinds.keys()
    );

    let mut rng = Rng::new(SEED);
    for round in 0..ROUNDS {
        // One to three places of each kind, each once. A blob file whose
        // blob record is in the set is left out: the walk cannot check a
        // file against a blob record that fails.
        let mut chosen: Vec<&Target> = Vec::new();
        for places in kinds.values() {
            for _ in 0..1 + rng.below(3) {
                let target = places[rng.below(places.len())];
                if !chosen.iter().any(|c| c.fault() == target.fault()) {
                    chosen.push(target);
                }
            }
        }
        let blob_records: BTreeSet<Row> = chosen
            .iter()
            .filter(|t| matches!(t, Target::Frame(Key::Blob(..))))
            .map(|t| t.fault().1)
            .collect();
        chosen
            .retain(|t| !matches!(t, Target::BlobFile(..)) || !blob_records.contains(&t.fault().1));

        let mut saved = Vec::new();
        for target in &chosen {
            let bytes = target.read(&store, &vfs);
            let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
            target.write(&store, &vfs, &flip(&bytes, byte, bit));
            saved.push((*target, bytes));
        }
        let expected: BTreeSet<(Space, Row)> = chosen.iter().map(|t| t.fault()).collect();
        let report = scrub(&store);
        assert_eq!(
            faults(&report),
            expected,
            "round {round}, seed {SEED:#x}: {:#?}",
            report.faults
        );
        for (target, bytes) in saved {
            target.write(&store, &vfs, &bytes);
        }
    }
    assert!(scrub(&store).faults.is_empty());
}

#[test]
fn random_flips_in_the_parts_of_the_derivations_give_exactly_that_set() {
    let vfs = MemVfs::new();
    let store = open(&vfs);
    let others = build(&store);
    let parts = derive(&store);
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:#?}", report.faults);

    let mut rng = Rng::new(SEED ^ 0x0de7_1a7e);
    for round in 0..ROUNDS {
        // One to four parts, each once, and a frame of another key space.
        let mut chosen: Vec<&Target> = Vec::new();
        for _ in 0..1 + rng.below(4) {
            let target = &parts[rng.below(parts.len())];
            if !chosen.iter().any(|c| c.fault() == target.fault()) {
                chosen.push(target);
            }
        }
        chosen.push(&others[rng.below(others.len())]);

        let mut saved = Vec::new();
        for target in &chosen {
            let bytes = target.read(&store, &vfs);
            let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
            target.write(&store, &vfs, &flip(&bytes, byte, bit));
            saved.push((*target, bytes));
        }
        let expected: BTreeSet<(Space, Row)> = chosen.iter().map(|t| t.fault()).collect();
        let report = scrub(&store);
        assert_eq!(
            faults(&report),
            expected,
            "round {round}, seed {SEED:#x}: {:#?}",
            report.faults
        );
        for (target, bytes) in saved {
            target.write(&store, &vfs, &bytes);
        }
    }
    assert!(scrub(&store).faults.is_empty());
}

#[test]
fn random_flips_in_the_rows_of_the_vectors_give_exactly_that_set() {
    let vfs = MemVfs::new();
    let store = open(&vfs);
    let others = build(&store);
    let rows = embed(&store);
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:#?}", report.faults);

    let mut rng = Rng::new(SEED ^ 0x0ec7_0a5e);
    for round in 0..ROUNDS {
        // One to four rows, each once, and a frame of another key space.
        let mut chosen: Vec<&Target> = Vec::new();
        for _ in 0..1 + rng.below(4) {
            let target = &rows[rng.below(rows.len())];
            if !chosen.iter().any(|c| c.fault() == target.fault()) {
                chosen.push(target);
            }
        }
        chosen.push(&others[rng.below(others.len())]);

        let mut saved = Vec::new();
        for target in &chosen {
            let bytes = target.read(&store, &vfs);
            let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
            target.write(&store, &vfs, &flip(&bytes, byte, bit));
            saved.push((*target, bytes));
        }
        let expected: BTreeSet<(Space, Row)> = chosen.iter().map(|t| t.fault()).collect();
        let report = scrub(&store);
        assert_eq!(
            faults(&report),
            expected,
            "round {round}, seed {SEED:#x}: {:#?}",
            report.faults
        );
        for (target, bytes) in saved {
            target.write(&store, &vfs, &bytes);
        }
    }
    assert!(scrub(&store).faults.is_empty());
}

#[test]
fn a_row_of_the_vectors_without_its_delta_is_a_fault() {
    let vfs = MemVfs::new();
    let store = open(&vfs);
    build(&store);
    embed(&store);
    // A sound frame under the key of a delta that the store does not hold.
    let (catalog, index) = EMBEDDED;
    let tid = store.last_transaction();
    let delta = vectors::delta_key(catalog, index, 9, tid).unwrap();
    let key = vectors::vector_key(&delta, "model-a", 0).unwrap();
    let payload = vectors::encode_payload(&Vector {
        start: 0,
        end: 3,
        components: Components::Float32(vec![0.25, -0.5]),
    })
    .unwrap();
    let frame = encode_frame(KeySpace::Vectors, &key, MAIN_BRANCH, Tid::ZERO, &payload);
    testing::write_vector_frame(&store, &key, Some(&frame)).unwrap();
    let report = scrub(&store);
    let row = Row::Vector {
        catalog,
        index: index.to_owned(),
        rid: 9,
        tid,
        model: "model-a".to_owned(),
        number: 0,
    };
    assert_eq!(
        faults(&report),
        BTreeSet::from([(Space::Vectors, row)]),
        "{:#?}",
        report.faults
    );
    testing::write_vector_frame(&store, &key, None).unwrap();
    assert!(scrub(&store).faults.is_empty());
}

#[test]
fn random_flips_in_the_rows_of_the_outbox_give_exactly_that_set() {
    let vfs = MemVfs::new();
    let store = open(&vfs);
    let others = build(&store);
    let rows = send(&store);
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:#?}", report.faults);

    let mut rng = Rng::new(SEED ^ 0x00a7_b0c5);
    for round in 0..ROUNDS {
        // One to four rows, each once, and a frame of another key space.
        let mut chosen: Vec<&Target> = Vec::new();
        for _ in 0..1 + rng.below(4) {
            let target = &rows[rng.below(rows.len())];
            if !chosen.iter().any(|c| c.fault() == target.fault()) {
                chosen.push(target);
            }
        }
        chosen.push(&others[rng.below(others.len())]);

        let mut saved = Vec::new();
        for target in &chosen {
            let bytes = target.read(&store, &vfs);
            let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
            target.write(&store, &vfs, &flip(&bytes, byte, bit));
            saved.push((*target, bytes));
        }
        let expected: BTreeSet<(Space, Row)> = chosen.iter().map(|t| t.fault()).collect();
        let report = scrub(&store);
        assert_eq!(
            faults(&report),
            expected,
            "round {round}, seed {SEED:#x}: {:#?}",
            report.faults
        );
        for (target, bytes) in saved {
            target.write(&store, &vfs, &bytes);
        }
    }
    assert!(scrub(&store).faults.is_empty());
}

#[test]
fn random_flips_in_the_marks_and_the_kept_revisions_give_exactly_that_set() {
    let vfs = MemVfs::new();
    let store = open(&vfs);
    // The pack of `keep` removes every record before it, so the other
    // places come after it.
    let rows = keep(&store);
    let others = build(&store);
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:#?}", report.faults);
    let files = rows
        .iter()
        .filter(|t| matches!(t, Target::BlobFile(..)))
        .count();
    assert!(files > 0, "the fixture keeps no blob");

    let mut rng = Rng::new(SEED ^ 0x0a1e_4ee9);
    for round in 0..ROUNDS {
        // One to four places of the marks, each once, and a frame of
        // another key space. A blob file whose kept revision is in the set
        // is left out: the walk cannot check a file against a blob record
        // that fails.
        let mut chosen: Vec<&Target> = Vec::new();
        for _ in 0..1 + rng.below(4) {
            let target = &rows[rng.below(rows.len())];
            if !chosen.iter().any(|c| c.fault() == target.fault()) {
                chosen.push(target);
            }
        }
        chosen.push(&others[rng.below(others.len())]);
        let kept: BTreeSet<Row> = chosen
            .iter()
            .filter(|t| matches!(t, Target::Kept(..)))
            .map(|t| t.fault().1)
            .collect();
        chosen.retain(|t| !matches!(t, Target::BlobFile(..)) || !kept.contains(&t.fault().1));

        let mut saved = Vec::new();
        for target in &chosen {
            let bytes = target.read(&store, &vfs);
            let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
            target.write(&store, &vfs, &flip(&bytes, byte, bit));
            saved.push((*target, bytes));
        }
        let expected: BTreeSet<(Space, Row)> = chosen.iter().map(|t| t.fault()).collect();
        let report = scrub(&store);
        assert_eq!(
            faults(&report),
            expected,
            "round {round}, seed {SEED:#x}: {:#?}",
            report.faults
        );
        for (target, bytes) in saved {
            target.write(&store, &vfs, &bytes);
        }
    }
    assert!(scrub(&store).faults.is_empty());
}

#[test]
fn random_flips_in_the_rows_of_a_retention_window_give_exactly_that_set() {
    let vfs = MemVfs::new();
    let options = Options {
        compression: Compression::Zstd { level: 3 },
        pack_retention: 7,
        ..Options::default()
    };
    let store = Store::open_full(vfs.clone(), SystemClock, options).unwrap();
    // No reader reaches the oids of `build`, so the pack moves every
    // record, blob record, transaction row and text delta before it into
    // its window. The other places come after it.
    build(&store);
    let report = store.pack(store.last_transaction()).unwrap();
    assert_eq!(report.window, Some(store.last_transaction()), "{report:?}");
    let rows: Vec<Target> = testing::window_keys(&store)
        .unwrap()
        .into_iter()
        .map(|key| {
            let row = window_row(&key);
            Target::Window(key, row)
        })
        .collect();
    let spaces: BTreeSet<Space> = rows
        .iter()
        .map(|target| match target.fault().1 {
            Row::Window { space, .. } => space,
            _ => Space::PackWindow,
        })
        .collect();
    let all = [
        Space::PackWindow,
        Space::Records,
        Space::Txns,
        Space::TextDeltas,
    ];
    assert_eq!(spaces, all.into_iter().collect(), "{rows:?}");
    let others = build(&store);
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:#?}", report.faults);

    let mut rng = Rng::new(SEED ^ 0x0e1d_0e1d);
    for round in 0..ROUNDS {
        let mut chosen: Vec<&Target> = Vec::new();
        for _ in 0..1 + rng.below(4) {
            let target = &rows[rng.below(rows.len())];
            if !chosen.iter().any(|c| c.fault() == target.fault()) {
                chosen.push(target);
            }
        }
        chosen.push(&others[rng.below(others.len())]);
        let mut saved = Vec::new();
        for target in &chosen {
            let bytes = target.read(&store, &vfs);
            let (byte, bit) = (rng.below(bytes.len()), rng.below(8));
            target.write(&store, &vfs, &flip(&bytes, byte, bit));
            saved.push((*target, bytes));
        }
        let expected: BTreeSet<(Space, Row)> = chosen.iter().map(|t| t.fault()).collect();
        let report = scrub(&store);
        assert_eq!(
            faults(&report),
            expected,
            "round {round}, seed {SEED:#x}: {:#?}",
            report.faults
        );
        for (target, bytes) in saved {
            target.write(&store, &vfs, &bytes);
        }
    }
    assert!(scrub(&store).faults.is_empty());
}

#[test]
fn a_record_without_its_key_in_the_transaction_index_is_a_fault() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let first = testing::commit(&store, Oid(1), Tid::ZERO, b"one");
    let second = testing::commit(&store, Oid(2), Tid::ZERO, b"two");
    store.fold().unwrap();
    store.remove_index_key_for_test(first, Oid(1)).unwrap();
    let report = scrub(&store);
    let expected = BTreeSet::from([(
        Space::TxnIndex,
        Row::Index {
            tid: first,
            oid: Oid(1),
        },
    )]);
    assert_eq!(faults(&report), expected, "{:#?}", report.faults);

    // A key of the index without its record is a fault too.
    store.remove_record_for_test(Oid(2), second).unwrap();
    let report = scrub(&store);
    let expected = BTreeSet::from([
        (
            Space::TxnIndex,
            Row::Index {
                tid: first,
                oid: Oid(1),
            },
        ),
        (
            Space::TxnIndex,
            Row::Index {
                tid: second,
                oid: Oid(2),
            },
        ),
    ]);
    assert_eq!(faults(&report), expected, "{:#?}", report.faults);
}

#[test]
fn a_walk_that_the_progress_function_stops_gives_stopped() {
    let vfs = MemVfs::new();
    let store = open(&vfs);
    build(&store);
    let mut calls = 0;
    let scrubbed = store.scrub(&mut |_| {
        calls += 1;
        ControlFlow::Break(())
    });
    assert!(matches!(scrubbed, Scrubbed::Stopped(_)), "{scrubbed:?}");
    assert_eq!(calls, 1);

    // The progress grows from call to call, and the last call of a whole
    // walk gives the frames of the report.
    let mut seen: Vec<(u64, u64)> = Vec::new();
    let scrubbed = store.scrub(&mut |progress: &Progress<'_>| {
        seen.push((progress.frames, progress.bytes));
        ControlFlow::Continue(())
    });
    let Scrubbed::Done(report) = scrubbed else {
        panic!("nothing stopped the walk");
    };
    assert!(seen.windows(2).all(|w| w[0] <= w[1]), "{seen:?}");
    assert_eq!(seen.last(), Some(&(report.frames, report.bytes)));
}

#[test]
fn the_progress_function_gets_each_fault_once() {
    let vfs = MemVfs::new();
    let store = open(&vfs);
    let targets = build(&store);
    let damaged: Vec<&Target> = targets.iter().step_by(5).collect();
    for target in &damaged {
        let bytes = target.read(&store, &vfs);
        target.write(&store, &vfs, &flip(&bytes, bytes.len() - 1, 0));
    }
    let mut found = Vec::new();
    let report = match store.scrub(&mut |progress| {
        found.extend(progress.found.iter().cloned());
        ControlFlow::Continue(())
    }) {
        Scrubbed::Done(report) => report,
        Scrubbed::Stopped(_) => panic!("nothing stopped the walk"),
    };
    assert_eq!(found, report.faults);
    let expected: BTreeSet<(Space, Row)> = damaged.iter().map(|t| t.fault()).collect();
    assert_eq!(faults(&report), expected);
}

#[test]
fn a_walk_beside_writers_and_packs_reports_no_fault_on_a_sound_store() {
    let dir = support::fresh_dir("beside-writers");
    // A pack without garbage collection keeps the newest record of each
    // oid, so the serial that a writer read stays current.
    let options = Options {
        pack_gc: false,
        ..Options::default()
    };
    let store = Arc::new(Store::open_with(dir.path(), options).unwrap());
    build(&store);
    let done = Arc::new(AtomicBool::new(false));
    let commits = Arc::new(AtomicU64::new(0));
    let packs = Arc::new(AtomicU64::new(0));
    let writers: Vec<_> = (0..3u64)
        .map(|w| {
            let (store, done) = (Arc::clone(&store), Arc::clone(&done));
            let (commits, packs) = (Arc::clone(&commits), Arc::clone(&packs));
            thread::spawn(move || {
                let mut n = 0u64;
                while !done.load(Ordering::Acquire) {
                    n += 1;
                    let oid = Oid(100 + w * 1_000 + n % 50);
                    let before = Tid(store.last_transaction().0 + 1);
                    let serial = store.load(oid).map_or(Tid::ZERO, |(_, tid)| tid);
                    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
                    if n.is_multiple_of(3) {
                        let mut file = store.new_blob_file().unwrap();
                        file.write_all(&blob_bytes(oid, before)).unwrap();
                        txn.store_blob(oid, serial, BLOB_PICKLE, file).unwrap();
                    } else {
                        txn.store(oid, serial, &pickle(oid, before, 100)).unwrap();
                    }
                    let key = (w * 1_000_000 + n).to_be_bytes();
                    txn.kv_set(Flavour::Durable, "registry", &key, b"d", None)
                        .unwrap();
                    let rid = (w * 1_000_000 + n) as i32;
                    txn.text_set(CATALOG, INDEX, rid, "en", "t", before)
                        .unwrap();
                    txn.vote().unwrap();
                    txn.finish().unwrap();
                    commits.fetch_add(1, Ordering::Release);
                    if n.is_multiple_of(40) {
                        store.sequence("intids").next().unwrap();
                        // A pack removes old revisions, their blob files and
                        // old text deltas while the walk reads.
                        store.pack(store.last_transaction()).unwrap();
                        packs.fetch_add(1, Ordering::Release);
                    }
                }
            })
        })
        .collect();
    // Walk until the writers committed and packed during the walks.
    let mut walks = 0;
    while walks < 5 || commits.load(Ordering::Acquire) < 300 || packs.load(Ordering::Acquire) < 3 {
        let report = scrub(&store);
        assert!(report.faults.is_empty(), "{:#?}", report.faults);
        walks += 1;
    }
    done.store(true, Ordering::Release);
    for writer in writers {
        writer.join().unwrap();
    }
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:#?}", report.faults);
}

#[test]
fn a_damaged_entry_of_the_log_after_the_folded_tid_is_a_fault() {
    let vfs = MemVfs::new();
    // A long fold age keeps the commits in the log alone.
    let options = Options {
        write_log: WriteLog {
            fold_age: Duration::from_secs(3_600),
            ..WriteLog::default()
        },
        ..Options::default()
    };
    let store = Store::open_full(vfs.clone(), SystemClock, options).unwrap();
    let mut tids = Vec::new();
    for n in 1..=3u64 {
        tids.push(testing::commit(
            &store,
            Oid(n),
            Tid::ZERO,
            &pickle(Oid(n), Tid(n), 64),
        ));
    }
    assert!(store.backlog_bytes() > 0, "the commits are not in the log");
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:#?}", report.faults);
    assert_eq!(report.log_entries, 3);

    // A flip in the body of the second entry.
    let (name, entry) = support::wal::find(&vfs, tids[1]).expect("the entry of the commit");
    support::wal::flip(&vfs, &name, entry.body() + 4);
    let report = scrub(&store);
    let expected = BTreeSet::from([(Space::Log, Row::Txn { tid: tids[1] })]);
    assert_eq!(faults(&report), expected, "{:#?}", report.faults);
    support::wal::flip(&vfs, &name, entry.body() + 4);

    // A flip in the header of the third entry names the tid before it.
    let (name, entry) = support::wal::find(&vfs, tids[2]).expect("the entry of the commit");
    support::wal::flip(&vfs, &name, entry.offset + 30);
    let report = scrub(&store);
    let expected = BTreeSet::from([(Space::Log, Row::Txn { tid: tids[1] })]);
    assert_eq!(faults(&report), expected, "{:#?}", report.faults);
    support::wal::flip(&vfs, &name, entry.offset + 30);

    assert!(scrub(&store).faults.is_empty());
    // The fold moves the commits into the tables. The log then holds no
    // entry after the folded tid.
    store.fold().unwrap();
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:#?}", report.faults);
    assert_eq!(report.log_entries, 0);
}
