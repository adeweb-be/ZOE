//! Acceptance test of the move from redb 4.5 to redb 5.
//!
//! redb 5 reads the files of redb 4.5. It changed the stored form of four
//! `Option` types only, and no table of ZOE holds one. So a store whose
//! database file redb 4.5 wrote opens under this build, reads every key
//! space as before, and takes a commit.
//!
//! The test fills a store with every key space under this build. Then it
//! copies each table, row for row, into a new database file that redb 4.5
//! writes, with the same name and the same key and value types. The
//! dev-dependency `redb4` is redb 4.5. That file takes the place of the
//! database file of the store. redb 5 then reads the same rows in it, and
//! the store opens read-only and as a writer, reads what it wrote, and
//! takes a commit that a reopen reads back.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::path::Path;
use std::time::Duration;

use redb::{ReadableDatabase, ReadableTable, TableHandle};
use support::fresh_dir;
use zoe_core::testing::{self, commit, new_oid};
use zoe_core::{Flavour, LiveText, Oid, Options, Passage, Store, Tid, VectorEncoding};

/// The catalog of the text deltas.
const CATALOG: Oid = Oid(0x7a7a);

/// The index of the text deltas.
const INDEX: &str = "SearchableText";

/// The kind of the derivations.
const KIND: &str = "summary";

/// The model of the vectors.
const MODEL: &str = "model";

/// The topic of the outbox.
const TOPIC: &str = "events";

/// The consumer of the topic.
const CONSUMER: &str = "audit";

/// The owner of the marks.
const OWNER: &str = "backup";

/// The database file of a store.
const DATABASE: &str = "zoe.redb";

/// The class pickle of `ZODB.blob.Blob`, then the state `None`.
const BLOB_PICKLE: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// The tables of a store of this build. The workload puts a row into each.
const TABLES: [&str; 18] = [
    "records",
    "txn_oids",
    "blobs",
    "txns",
    "sequences",
    "meta",
    "kv_ephemeral",
    "kv_durable",
    "kv_expiry",
    "text_deltas",
    "text_txn",
    "outbox",
    "outbox_consumers",
    "derivations",
    "pack_window",
    "pack_marks",
    "pack_kept",
    "vectors",
];

/// Call `$f::<K, V>($args)` with the key type `K` and the value type `V`
/// of the table `$name`. A table that the list does not know fails the
/// test: add its types here.
macro_rules! with_types {
    ($name:expr, $f:ident($($arg:expr),*)) => {
        match $name {
            "records" | "blobs" | "pack_kept" => $f::<&[u8; 16], &[u8]>($($arg),*),
            "txn_oids" => $f::<&[u8; 16], ()>($($arg),*),
            "txns" => $f::<&[u8; 8], &[u8]>($($arg),*),
            "sequences" | "meta" => $f::<&str, &[u8]>($($arg),*),
            "kv_expiry" | "text_txn" => $f::<&[u8], ()>($($arg),*),
            "kv_ephemeral" | "kv_durable" | "text_deltas" | "outbox" | "outbox_consumers"
            | "derivations" | "pack_window" | "pack_marks" | "vectors" => {
                $f::<&[u8], &[u8]>($($arg),*)
            }
            name => panic!("the test does not know the types of the table {name}"),
        }
    };
}

/// The rows of each table of a database file, by the name of the table:
/// the bytes of each key and of each value, in key order.
type Tables = BTreeMap<String, Vec<(Vec<u8>, Vec<u8>)>>;

/// Read the rows of the table `name` of `txn` with redb 5.
fn read_rows<K: redb::Key + 'static, V: redb::Value + 'static>(
    txn: &redb::ReadTransaction,
    name: &str,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let table = txn
        .open_table(redb::TableDefinition::<K, V>::new(name))
        .unwrap_or_else(|e| panic!("redb 5 opens the table {name}: {e}"));
    table
        .range(..)
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            let key = K::as_bytes(&key.value()).as_ref().to_vec();
            let value = V::as_bytes(&value.value()).as_ref().to_vec();
            (key, value)
        })
        .collect()
}

/// Write `rows` into the table `name` of `txn` with redb 4.5.
fn write_rows<K: redb4::Key + 'static, V: redb4::Value + 'static>(
    txn: &redb4::WriteTransaction,
    name: &str,
    rows: &[(Vec<u8>, Vec<u8>)],
) {
    let mut table = txn
        .open_table(redb4::TableDefinition::<K, V>::new(name))
        .unwrap();
    for (key, value) in rows {
        table
            .insert(K::from_bytes(key), V::from_bytes(value))
            .unwrap();
    }
}

/// Read every table of the database file `path` with redb 5, read-only.
fn tables(path: &Path) -> Tables {
    let db = redb::ReadOnlyDatabase::open(path).unwrap();
    let txn = db.begin_read().unwrap();
    let names: Vec<String> = txn
        .list_tables()
        .unwrap()
        .map(|table| table.name().to_owned())
        .collect();
    names
        .into_iter()
        .map(|name| {
            let rows = with_types!(name.as_str(), read_rows(&txn, &name));
            (name, rows)
        })
        .collect()
}

/// Write `tables` into a new database file `path` with redb 4.5.
fn write_with_redb_4(path: &Path, tables: &Tables) {
    let db = redb4::Database::create(path).unwrap();
    let txn = db.begin_write().unwrap();
    for (name, rows) in tables {
        with_types!(name.as_str(), write_rows(&txn, name, rows));
    }
    txn.commit().unwrap();
}

/// The options of the store: a pack keeps a retention window and makes no
/// garbage collection of blobs.
fn options() -> Options {
    Options {
        pack_gc: false,
        pack_retention: 7,
        ..Options::default()
    }
}

/// What the store holds, to check each read.
#[derive(Default)]
struct Expected {
    /// The last pickle and tid of each oid.
    records: BTreeMap<Oid, (Vec<u8>, Tid)>,
    /// The user and the description of each transaction.
    txns: BTreeMap<Tid, (Vec<u8>, Vec<u8>)>,
    /// The bytes of each blob, by its oid and tid.
    blobs: BTreeMap<(Oid, Tid), Vec<u8>>,
    /// The durable and the ephemeral values, by key.
    durable: BTreeMap<Vec<u8>, Vec<u8>>,
    ephemeral: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The live text of each rid.
    texts: BTreeMap<i32, String>,
    /// The derivation of each record.
    derived: BTreeMap<(Oid, Tid), Vec<u8>>,
    /// The components of the vector of each text delta, by its rid and
    /// its tid.
    vectors: BTreeMap<(i32, Tid), Vec<f32>>,
    /// The message of the outbox of each transaction.
    messages: BTreeMap<Tid, Vec<u8>>,
    /// The values that the sequence gave.
    sequence: Vec<u64>,
    /// The revision of each mark.
    marks: BTreeSet<(Oid, Tid)>,
    /// The pickle of each kept revision.
    kept: BTreeMap<(Oid, Tid), Vec<u8>>,
    /// The pickle of each revision that a pack moved into its window.
    windowed: BTreeMap<(Oid, Tid), Vec<u8>>,
}

/// Commit `count` transactions on `store`, each with a record, a blob, a
/// durable and an ephemeral namespace value, a text delta, a message of
/// the outbox, a user and a description, and a mark of its record. Then
/// put a derivation of each record and the vector of a passage of each
/// text delta, and take a few sequence values. The
/// consumer of the topic subscribes first, so the messages stay.
fn workload(store: &Store, expected: &mut Expected, count: usize) {
    store.outbox_subscribe(TOPIC, CONSUMER).unwrap();
    let start = expected.records.len();
    for i in start..start + count {
        let oid = new_oid(store);
        let blob_oid = new_oid(store);
        let pickle = format!("pickle {i}").into_bytes();
        let blob = format!("the bytes of blob {i}").into_bytes();
        let user = format!("user {i}").into_bytes();
        let description = format!("description {i}").into_bytes();
        let durable = format!("durable {i}").into_bytes();
        let ephemeral = format!("ephemeral {i}").into_bytes();
        let text = format!("text {i}");
        let message = format!("message {i}").into_bytes();
        let before = Tid(store.last_transaction().0 + 1);
        let mut file = store.new_blob_file().unwrap();
        file.write_all(&blob).unwrap();
        let mut txn = store.tpc_begin(&user, &description, b"").unwrap();
        txn.store(oid, Tid::ZERO, &pickle).unwrap();
        txn.store_blob(blob_oid, Tid::ZERO, BLOB_PICKLE, file)
            .unwrap();
        let row = format!("k{i}").into_bytes();
        txn.kv_set(Flavour::Durable, "registry", &row, &durable, None)
            .unwrap();
        txn.kv_set(
            Flavour::Ephemeral,
            "sessions",
            &row,
            &ephemeral,
            Some(Duration::from_secs(3600)),
        )
        .unwrap();
        let rid = i32::try_from(i).unwrap();
        txn.text_set(CATALOG, INDEX, rid, "en", &text, before)
            .unwrap();
        txn.outbox_put(TOPIC, &message).unwrap();
        txn.keep(oid, None, OWNER).unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        expected.marks.insert((oid, tid));
        expected.records.insert(oid, (pickle, tid));
        expected
            .records
            .insert(blob_oid, (BLOB_PICKLE.to_vec(), tid));
        expected.blobs.insert((blob_oid, tid), blob);
        expected.messages.insert(tid, message);
        expected.txns.insert(tid, (user, description));
        expected.durable.insert(row.clone(), durable);
        expected.ephemeral.insert(row, ephemeral);
        expected.texts.insert(rid, text);
        let derived = format!("derivation {i}").into_bytes();
        store
            .derivation_put(oid, tid, KIND, "", &derived, None)
            .unwrap();
        expected.derived.insert((oid, tid), derived);
        let vector = vec![0.25, -0.5, i as f32];
        let passage = Passage {
            start: 0,
            end: 4,
            vector: &vector,
        };
        store
            .vector_put(
                CATALOG,
                INDEX,
                rid,
                tid,
                MODEL,
                &[passage],
                VectorEncoding::Float32,
            )
            .unwrap();
        expected.vectors.insert((rid, tid), vector);
    }
    for _ in 0..3 {
        expected
            .sequence
            .push(store.sequence("ids").next().unwrap());
    }
}

/// Commit two revisions of each of `count` new oids on `store`, and mark
/// the first revision, then pack at the last tid: each marked revision
/// moves into `pack_kept`.
fn keep_revisions(store: &Store, expected: &mut Expected, count: usize) {
    for i in 0..count {
        let oid = new_oid(store);
        let old = format!("kept {i}").into_bytes();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, &old).unwrap();
        txn.keep(oid, None, OWNER).unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        commit(store, oid, tid, format!("kept current {i}").as_bytes());
        expected.marks.insert((oid, tid));
        expected.kept.insert((oid, tid), old);
    }
    let report = store.pack(store.last_transaction()).unwrap();
    assert!(report.kept >= count as u64, "{report:?}");
}

/// Commit two revisions of each of `count` new oids on `store`, then pack
/// at the last tid: the pack moves each first revision into its window.
fn window_revisions(store: &Store, expected: &mut Expected, count: usize) {
    for i in 0..count {
        let oid = new_oid(store);
        let old = format!("window {i}").into_bytes();
        let tid = commit(store, oid, Tid::ZERO, &old);
        commit(store, oid, tid, format!("window current {i}").as_bytes());
        expected.windowed.insert((oid, tid), old);
    }
    let last = store.last_transaction();
    let report = store.pack(last).unwrap();
    assert_eq!(report.window, Some(last), "{report:?}");
    assert!(report.records >= count as u64, "{report:?}");
}

/// Check that every read of `store` gives what `expected` holds.
fn check_reads(store: &Store, expected: &Expected) {
    for (&oid, (pickle, tid)) in &expected.records {
        assert_eq!(store.load(oid).unwrap(), (pickle.clone(), *tid), "{oid:?}");
        let before = store.load_before(oid, Tid(tid.0 + 1)).unwrap().unwrap();
        assert_eq!(before.data, *pickle);
    }
    for (&(oid, tid), bytes) in &expected.blobs {
        let mut read = Vec::new();
        let mut reader = store.open_blob(oid, tid).unwrap();
        reader.read_to_end(&mut read).unwrap();
        assert_eq!(&read, bytes, "{oid:?}");
    }
    let mut seen = 0;
    for txn in store.iterator(None, None).unwrap() {
        let txn = txn.unwrap();
        let Some((user, description)) = expected.txns.get(&txn.tid) else {
            continue;
        };
        assert_eq!(&txn.user, user);
        assert_eq!(&txn.description, description);
        for record in &txn.records {
            let (pickle, _) = &expected.records[&record.oid];
            assert_eq!(record.data.as_deref(), Some(&pickle[..]));
        }
        seen += 1;
    }
    assert_eq!(seen, expected.txns.len());
    for (row, value) in &expected.durable {
        let got = store.kv_get(Flavour::Durable, "registry", row).unwrap();
        assert_eq!(got.as_ref(), Some(value));
    }
    for (row, value) in &expected.ephemeral {
        let got = store.kv_get(Flavour::Ephemeral, "sessions", row).unwrap();
        assert_eq!(got.as_ref(), Some(value));
    }
    for (&rid, text) in &expected.texts {
        let live = store.text_before(CATALOG, INDEX, rid, Tid::MAX).unwrap();
        let want = LiveText {
            language: "en".to_owned(),
            text: text.clone(),
        };
        assert_eq!(live, Some(want), "{rid}");
    }
    for (&(oid, tid), value) in &expected.derived {
        let got = store.derivation_get(oid, tid, KIND, "").unwrap();
        assert_eq!(got.as_ref(), Some(value));
    }
    for (&(rid, tid), components) in &expected.vectors {
        let got = store.vectors(CATALOG, INDEX, rid, tid, MODEL).unwrap();
        assert_eq!(got.len(), 1, "{rid}");
        assert_eq!((got[0].start, got[0].end), (0, 4), "{rid}");
        assert_eq!(&got[0].components.to_f32(), components, "{rid}");
    }
    let mut live = BTreeMap::new();
    store
        .vectors_as_of(CATALOG, INDEX, MODEL, Tid::MAX, |text| {
            let components = text.vectors[0].components.to_f32();
            live.insert((text.rid, text.tid), components);
        })
        .unwrap();
    assert_eq!(live, expected.vectors);
    let last = expected.sequence.last().unwrap();
    assert!(store.sequence_end("ids").unwrap().unwrap() > *last);
    let read = store
        .outbox_read(TOPIC, CONSUMER, Some(Tid::ZERO), 1000)
        .unwrap();
    let got: BTreeMap<Tid, Vec<u8>> = read
        .into_iter()
        .map(|message| (message.tid, message.payload))
        .collect();
    assert_eq!(got, expected.messages);
    let marks: BTreeSet<(Oid, Tid)> = store
        .marks(None, 1000)
        .unwrap()
        .into_iter()
        .map(|mark| (mark.oid, mark.tid))
        .collect();
    assert_eq!(marks, expected.marks);
    for (&(oid, tid), pickle) in &expected.kept {
        assert_eq!(&store.load_serial(oid, tid).unwrap(), pickle, "{oid:?}");
    }
    let kept = store.kept_revisions(None, 1000).unwrap();
    assert_eq!(kept.len(), expected.kept.len());
    for &(oid, tid) in expected.windowed.keys() {
        assert!(store.load_serial(oid, tid).is_err(), "{oid:?}");
    }
}

/// Return the tag of the key space, the key and the bytes of every frame
/// that the tables of `store` hold.
fn stored_frames(store: &Store) -> Vec<(u8, Vec<u8>, Vec<u8>)> {
    testing::stored_frames(store)
        .unwrap()
        .into_iter()
        .map(|frame| (frame.space.tag(), frame.key, frame.frame))
        .collect()
}

#[test]
fn a_store_that_redb_4_5_wrote_opens_reads_every_key_space_and_takes_a_commit() {
    let dir = fresh_dir("redb-4-5");
    let database = dir.join(DATABASE);
    let mut expected = Expected::default();
    let store = Store::open_with(&dir, options()).unwrap();
    keep_revisions(&store, &mut expected, 2);
    window_revisions(&store, &mut expected, 2);
    workload(&store, &mut expected, 3);
    check_reads(&store, &expected);
    store.fold().unwrap();
    drop(store);
    // A read-only open changes no byte.
    let store = Store::open_read_only_with(&dir, options()).unwrap();
    let frames = stored_frames(&store);
    let indexes = testing::index_keys(&store).unwrap();
    drop(store);

    // Each table of the store holds a row.
    let written = tables(&database);
    let names: BTreeSet<&str> = written.keys().map(String::as_str).collect();
    assert_eq!(names, BTreeSet::from(TABLES));
    for (name, rows) in &written {
        assert!(!rows.is_empty(), "the table {name} holds no row");
    }

    // redb 4.5 writes the same tables into a new database file, which
    // takes the place of the file of the store. redb 5 reads the same rows
    // in it.
    let copy = dir.join("zoe.redb.4");
    write_with_redb_4(&copy, &written);
    fs::rename(&copy, &database).unwrap();
    assert_eq!(tables(&database), written);

    let store = Store::open_read_only_with(&dir, options()).unwrap();
    assert_eq!(stored_frames(&store), frames);
    assert_eq!(testing::index_keys(&store).unwrap(), indexes);
    check_reads(&store, &expected);
    drop(store);

    // The writer open reads the same, and redb 5 commits into the file.
    let store = Store::open_with(&dir, options()).unwrap();
    check_reads(&store, &expected);
    workload(&store, &mut expected, 1);
    check_reads(&store, &expected);
    drop(store);

    let store = Store::open_with(&dir, options()).unwrap();
    check_reads(&store, &expected);
}
