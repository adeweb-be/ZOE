//! Acceptance test of `ZOE format 6` (ADR 0071, section "What format 6
//! declares").
//!
//! Format 6 is format 5 with the table `vectors`, tag 6: the vector of one
//! passage of one text delta for one model. This build has the declaration
//! and the mechanism of the vectors.
//!
//! - The key and the payload of a row of `vectors` encode, then decode
//!   back to their value, byte for byte as ADR 0071 gives them. The byte
//!   order of the keys is the order that ADR 0071 states: the key of the
//!   text delta (the catalog, the index, the rid, the tid), then the
//!   model, then the number of the passage.
//! - A frame under the tag 6 fails the checksum under every other tag, and
//!   a frame under every other tag fails it under the tag 6. No two key
//!   spaces share a tag.
//! - A store that holds the table `vectors`, empty or with a row, written
//!   by the test hook, opens with every kind of open (writer, read-only,
//!   repairing, tables only), and its format names the table. The
//!   read-only opens change no byte, and `zoe migrate` reports the store
//!   as current and changes no byte.
//! - A new store of format 6 holds no table `vectors`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use redb::{ReadableDatabase, TableHandle};
use zoe_core::testing::format::vectors::{
    self, Components, Encoding, PayloadError, Vector, VectorKey,
};
use zoe_core::testing::format::{
    FORMAT_5_NAME, FORMAT_NAME, FrameError, KeySpace, MAIN_BRANCH, declared, decode_frame,
    encode_frame, outbox, window,
};
use zoe_core::testing::{self, commit, new_oid};
use zoe_core::vfs::MemVfs;
use zoe_core::{Flavour, Mechanism, Migrated, Oid, Options, Store, StoredFormat, Tid};

const PICKLE: &[u8] =
    b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x04\x00\x00\x00datag\x01s.";

/// Every key space of format 6, with its tag as ADR 0029, ADR 0067 and
/// ADR 0071 give it.
const SPACES: [(KeySpace, u8); 15] = [
    (KeySpace::Records, 1),
    (KeySpace::Blobs, 2),
    (KeySpace::Txns, 3),
    (KeySpace::Intents, 4),
    (KeySpace::Sequences, 5),
    (KeySpace::Vectors, 6),
    (KeySpace::KvEphemeral, 7),
    (KeySpace::KvDurable, 8),
    (KeySpace::TextDeltas, 9),
    (KeySpace::Outbox, 10),
    (KeySpace::OutboxConsumers, 11),
    (KeySpace::Derivations, 12),
    (KeySpace::PackWindow, 13),
    (KeySpace::PackMarks, 14),
    (KeySpace::PackKept, 15),
];

/// The format of a store that holds no declaration.
fn plain() -> Option<StoredFormat> {
    Some(StoredFormat {
        name: "ZOE format 6".to_owned(),
        held: Vec::new(),
    })
}

/// Write records, a blob, namespace rows, a sequence and a text delta into
/// `store`. Return the key of the text delta in `text_deltas`.
fn fill(store: &Store) -> Vec<u8> {
    let a = new_oid(store);
    let t1 = commit(store, a, Tid::ZERO, PICKLE);
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of a blob").unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store_blob(a, t1, PICKLE, file).unwrap();
    txn.kv_set(Flavour::Durable, "registry", b"title", b"site", None)
        .unwrap();
    txn.kv_set(
        Flavour::Ephemeral,
        "sessions",
        b"token",
        b"value",
        Some(Duration::from_secs(3600)),
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let before = Tid(store.last_transaction().0 + 1);
    txn.text_set(Oid(1), "Title", 1, "en", "a title of a page", before)
        .unwrap();
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    store.sequence("intids").next().unwrap();
    vectors::delta_key(Oid(1), "Title", 1, tid).unwrap()
}

/// Return the names of the tables of the database file of the store in
/// `dir`, which no process holds.
fn table_names(dir: &Path) -> BTreeSet<String> {
    let db = redb::Builder::new()
        .open_read_only(dir.join("zoe.redb"))
        .unwrap();
    let txn = db.begin_read().unwrap();
    txn.list_tables()
        .unwrap()
        .map(|table| table.name().to_owned())
        .collect()
}

/// Return every entry under `dir`, by path: the bytes of a file, `None`
/// for a directory.
fn tree(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path.clone());
                entries.insert(path, None);
            } else {
                entries.insert(path.clone(), Some(fs::read(&path).unwrap()));
            }
        }
    }
    entries
}

#[test]
fn a_new_store_of_format_6_holds_no_table_vectors() {
    assert_eq!(FORMAT_NAME, b"ZOE format 6");
    assert_eq!(FORMAT_5_NAME, b"ZOE format 5");
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    assert_eq!(store.stored_format().unwrap(), plain());
    fill(&store);
    assert_eq!(store.stored_format().unwrap(), plain());
    drop(store);
    let store = Store::open_vfs(vfs).unwrap();
    assert_eq!(store.stored_format().unwrap(), plain());
    drop(store);

    let dir = testing::fresh_dir("format-6-new");
    fill(&Store::open(&dir).unwrap());
    let names = table_names(&dir);
    assert!(names.contains("records"), "{names:?}");
    assert!(!names.contains(vectors::VECTORS), "{names:?}");
    let store = Store::open_read_only_tables(&dir, Options::default()).unwrap();
    assert_eq!(store.stored_format().unwrap(), plain());
    drop(store);
    assert_eq!(Store::migrate(&dir).unwrap(), Migrated::Current);
    assert!(!table_names(&dir).contains(vectors::VECTORS));
}

/// Return the key of ADR 0071, byte for byte, without the code of the
/// crate: the oid of the catalog, the length and the bytes of the index
/// id, the rid with its sign bit flipped, the tid of the delta, the length
/// and the bytes of the model id, then the number; numbers big-endian.
fn key_of_adr(catalog: u64, index: &str, rid: i32, tid: u64, model: &str, number: u32) -> Vec<u8> {
    let mut key = catalog.to_be_bytes().to_vec();
    key.push(index.len() as u8);
    key.extend_from_slice(index.as_bytes());
    key.extend_from_slice(&((rid as u32) ^ 0x8000_0000).to_be_bytes());
    key.extend_from_slice(&tid.to_be_bytes());
    key.push(model.len() as u8);
    key.extend_from_slice(model.as_bytes());
    key.extend_from_slice(&number.to_be_bytes());
    key
}

#[test]
fn a_key_round_trips_byte_for_byte() {
    let long_index = "i".repeat(255);
    let long_model = "m".repeat(255);
    let cases = [
        (1u64, "Title", 1i32, 7u64, "model-a", 0u32),
        (
            u64::MAX,
            "SearchableText",
            i32::MIN,
            u64::MAX,
            "ü",
            u32::MAX,
        ),
        (0, "a", -1, 1, "b", 5),
        (
            0x0102_0304,
            long_index.as_str(),
            i32::MAX,
            2,
            long_model.as_str(),
            1,
        ),
    ];
    for (catalog, index, rid, tid, model, number) in cases {
        let delta = vectors::delta_key(Oid(catalog), index, rid, Tid(tid)).unwrap();
        let key = vectors::vector_key(&delta, model, number).unwrap();
        assert_eq!(key, key_of_adr(catalog, index, rid, tid, model, number));
        assert!(key.starts_with(&delta));
        let prefix = vectors::model_prefix(&delta, model).unwrap();
        assert!(key.starts_with(&prefix));
        assert_eq!(prefix.len() + 4, key.len());
        assert_eq!(
            vectors::split_key(&key),
            Some(VectorKey {
                catalog: Oid(catalog),
                index,
                rid,
                tid: Tid(tid),
                model,
                number,
                delta: &delta,
            })
        );
    }

    // A model id is 1 to 255 bytes; an index id too.
    let delta = vectors::delta_key(Oid(1), "Title", 1, Tid(7)).unwrap();
    assert_eq!(vectors::vector_key(&delta, "", 0), None);
    assert_eq!(vectors::vector_key(&delta, &"m".repeat(256), 0), None);
    assert_eq!(vectors::delta_key(Oid(1), "", 1, Tid(7)), None);
    assert_eq!(
        vectors::delta_key(Oid(1), &"i".repeat(256), 1, Tid(7)),
        None
    );
    // A key that breaks the format does not read: a missing byte, an extra
    // byte, a model id of 0 bytes, a model id that is not UTF-8.
    let key = vectors::vector_key(&delta, "model", 3).unwrap();
    assert_eq!(vectors::split_key(&key[..key.len() - 1]), None);
    let mut longer = key.clone();
    longer.push(0);
    assert_eq!(vectors::split_key(&longer), None);
    let mut empty = delta.clone();
    empty.extend_from_slice(&[0, 0, 0, 0, 3]);
    assert_eq!(vectors::split_key(&empty), None);
    let mut not_text = delta.clone();
    not_text.extend_from_slice(&[1, 0xff, 0, 0, 0, 3]);
    assert_eq!(vectors::split_key(&not_text), None);
    assert_eq!(vectors::split_key(&[]), None);
}

#[test]
fn the_byte_order_of_the_keys_is_the_order_of_adr_0071() {
    let mut rows = Vec::new();
    for catalog in [1u64, 2, 0x0100] {
        for index in ["a", "b", "ab", "Title"] {
            for rid in [i32::MIN, -1, 0, 1, i32::MAX] {
                for tid in [1u64, 2, 0x0100] {
                    for model in ["m", "n", "mm"] {
                        for number in [0u32, 1, 0x0100] {
                            let delta =
                                vectors::delta_key(Oid(catalog), index, rid, Tid(tid)).unwrap();
                            let key = vectors::vector_key(&delta, model, number).unwrap();
                            let order = (
                                catalog,
                                index.len(),
                                index,
                                rid,
                                tid,
                                model.len(),
                                model,
                                number,
                            );
                            rows.push((key, order, delta));
                        }
                    }
                }
            }
        }
    }
    let mut by_key = rows.clone();
    by_key.sort_by(|left, right| left.0.cmp(&right.0));
    let mut by_order = rows.clone();
    by_order.sort_by(|left, right| left.1.cmp(&right.1));
    let keys: Vec<&Vec<u8>> = by_key.iter().map(|row| &row.0).collect();
    let ordered: Vec<&Vec<u8>> = by_order.iter().map(|row| &row.0).collect();
    assert_eq!(keys, ordered);

    // The rows of one delta are one range of keys, and the rows of one
    // delta and one model are one range inside it.
    let deltas: Vec<Vec<u8>> = by_key.iter().map(|row| row.2.clone()).collect();
    assert_eq!(ranges(&deltas), 3 * 4 * 5 * 3);
    let models: Vec<Vec<u8>> = by_key
        .iter()
        .map(|row| vectors::model_prefix(&row.2, row.1.6).unwrap())
        .collect();
    assert_eq!(ranges(&models), 3 * 4 * 5 * 3 * 3);
}

/// Return the number of groups in `groups`, the group of each key in key
/// order. Fail when the keys of one group are not one range.
fn ranges(groups: &[Vec<u8>]) -> usize {
    let mut seen = BTreeSet::new();
    let mut last: Option<&Vec<u8>> = None;
    for group in groups {
        if last != Some(group) {
            assert!(seen.insert(group.clone()), "a group is two ranges");
            last = Some(group);
        }
    }
    seen.len()
}

#[test]
fn a_payload_round_trips_byte_for_byte() {
    // Encoding 1, float32: 11 + 4d bytes.
    let vector = Vector {
        start: 3,
        end: 17,
        components: Components::Float32(vec![0.5, -1.25]),
    };
    let payload = vectors::encode_payload(&vector).unwrap();
    let mut expected = vec![1, 2, 0];
    expected.extend_from_slice(&3u32.to_le_bytes());
    expected.extend_from_slice(&17u32.to_le_bytes());
    expected.extend_from_slice(&0.5f32.to_le_bytes());
    expected.extend_from_slice(&(-1.25f32).to_le_bytes());
    assert_eq!(payload, expected);
    assert_eq!(vectors::decode_payload(&payload), Ok(vector));

    // Encoding 2, float16: 11 + 2d bytes.
    let vector = Vector {
        start: 0,
        end: 1,
        components: Components::Float16(vec![0x3c00, 0xc000, 0x7bff]),
    };
    let payload = vectors::encode_payload(&vector).unwrap();
    let mut expected = vec![2, 3, 0, 0, 0, 0, 0, 1, 0, 0, 0];
    expected.extend_from_slice(&[0x00, 0x3c, 0x00, 0xc0, 0xff, 0x7b]);
    assert_eq!(payload, expected);
    assert_eq!(vector.components.to_f32(), [1.0, -2.0, 65_504.0]);
    assert_eq!(vectors::decode_payload(&payload), Ok(vector));

    // Encoding 3, int8 with a scale: 15 + d bytes; the component i is
    // q[i] × s / 127.
    let vector = Vector {
        start: 4,
        end: 9,
        components: Components::Int8 {
            scale: 0.5,
            values: vec![127, -127, 0, -128],
        },
    };
    let payload = vectors::encode_payload(&vector).unwrap();
    let mut expected = vec![3, 4, 0];
    expected.extend_from_slice(&4u32.to_le_bytes());
    expected.extend_from_slice(&9u32.to_le_bytes());
    expected.extend_from_slice(&0.5f32.to_le_bytes());
    expected.extend_from_slice(&[0x7f, 0x81, 0x00, 0x80]);
    assert_eq!(payload, expected);
    let values = vector.components.to_f32();
    assert_eq!(values[..3], [0.5, -0.5, 0.0]);
    assert_eq!(vectors::decode_payload(&payload), Ok(vector));

    // The length of a payload, and the largest dimension.
    for dimension in [1, 768, vectors::MAX_DIMENSION] {
        assert_eq!(Encoding::Float32.payload_len(dimension), 11 + 4 * dimension);
        assert_eq!(Encoding::Float16.payload_len(dimension), 11 + 2 * dimension);
        assert_eq!(Encoding::Int8.payload_len(dimension), 15 + dimension);
    }
    let largest = Vector {
        start: 0,
        end: u32::MAX,
        components: Components::Float16(vec![0; vectors::MAX_DIMENSION]),
    };
    let payload = vectors::encode_payload(&largest).unwrap();
    assert_eq!(vectors::decode_payload(&payload), Ok(largest));
    let over = Vector {
        start: 0,
        end: 1,
        components: Components::Float16(vec![0; vectors::MAX_DIMENSION + 1]),
    };
    assert_eq!(vectors::encode_payload(&over), None);
}

#[test]
fn a_payload_that_breaks_the_format_does_not_read() {
    let good = vectors::encode_payload(&Vector {
        start: 0,
        end: 4,
        components: Components::Float32(vec![1.0, 2.0]),
    })
    .unwrap();
    // An encoding that format 6 does not declare: a newer format wrote it.
    for byte in [0u8, 4, 0xff] {
        let mut other = good.clone();
        other[0] = byte;
        assert_eq!(
            vectors::decode_payload(&other),
            Err(PayloadError::Encoding(byte))
        );
    }
    let corrupt = |payload: &[u8], what: &str| {
        assert!(
            matches!(
                vectors::decode_payload(payload),
                Err(PayloadError::Corrupt(_))
            ),
            "{what}"
        );
    };
    corrupt(&[], "an empty payload");
    corrupt(&good[..vectors::HEAD_LEN - 1], "a short head");
    corrupt(&good[..good.len() - 1], "a short payload");
    let mut longer = good.clone();
    longer.push(0);
    corrupt(&longer, "a long payload");
    let mut zero = good.clone();
    zero[1..3].copy_from_slice(&0u16.to_le_bytes());
    corrupt(&zero[..vectors::HEAD_LEN], "a dimension of 0");
    let mut backwards = good.clone();
    backwards[3..7].copy_from_slice(&4u32.to_le_bytes());
    corrupt(&backwards, "a start at the end");
    backwards[3..7].copy_from_slice(&5u32.to_le_bytes());
    corrupt(&backwards, "a start after the end");
    for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        let mut bad = good.clone();
        bad[15..19].copy_from_slice(&value.to_le_bytes());
        corrupt(&bad, "a float32 value that is not finite");
    }
    for bits in [0x7c00u16, 0xfc00, 0x7e00] {
        let payload = vectors::encode_payload(&Vector {
            start: 0,
            end: 1,
            components: Components::Float16(vec![0x3c00]),
        })
        .unwrap();
        let mut bad = payload.clone();
        bad[11..13].copy_from_slice(&bits.to_le_bytes());
        corrupt(&bad, "a float16 value that is not finite");
    }
    let int8 = vectors::encode_payload(&Vector {
        start: 0,
        end: 1,
        components: Components::Int8 {
            scale: 1.0,
            values: vec![1],
        },
    })
    .unwrap();
    for scale in [-1.0f32, f32::NAN, f32::INFINITY] {
        let mut bad = int8.clone();
        bad[11..15].copy_from_slice(&scale.to_le_bytes());
        corrupt(&bad, "a scale that is negative or not finite");
    }

    // The encoder refuses what the decoder refuses.
    let refused = [
        Vector {
            start: 0,
            end: 1,
            components: Components::Float32(Vec::new()),
        },
        Vector {
            start: 2,
            end: 2,
            components: Components::Float32(vec![1.0]),
        },
        Vector {
            start: 0,
            end: 1,
            components: Components::Float32(vec![f32::NAN]),
        },
        Vector {
            start: 0,
            end: 1,
            components: Components::Float16(vec![0x7c00]),
        },
        Vector {
            start: 0,
            end: 1,
            components: Components::Int8 {
                scale: -0.5,
                values: vec![1],
            },
        },
    ];
    for vector in refused {
        assert_eq!(vectors::encode_payload(&vector), None, "{vector:?}");
    }
}

#[test]
fn a_frame_under_the_tag_6_fails_the_checksum_under_every_other_tag() {
    let delta = vectors::delta_key(Oid(1), "Title", 1, Tid(7)).unwrap();
    let key = vectors::vector_key(&delta, "model", 0).unwrap();
    let vector = Vector {
        start: 0,
        end: 5,
        components: Components::Float32(vec![0.25, 0.5]),
    };
    let payload = vectors::encode_payload(&vector).unwrap();
    let frame = encode_frame(KeySpace::Vectors, &key, MAIN_BRANCH, Tid::ZERO, &payload);
    let read = decode_frame(KeySpace::Vectors, &key, &frame).unwrap();
    assert_eq!((read.prev, read.branch), (Tid::ZERO, MAIN_BRANCH));
    assert_eq!(vectors::decode_payload(&read.data), Ok(vector));
    for (space, _) in SPACES {
        if space == KeySpace::Vectors {
            continue;
        }
        assert_eq!(
            decode_frame(space, &key, &frame),
            Err(FrameError::Checksum),
            "a frame of vectors read as {space:?}"
        );
        let other = encode_frame(space, &key, MAIN_BRANCH, Tid::ZERO, &payload);
        assert_eq!(
            decode_frame(KeySpace::Vectors, &key, &other),
            Err(FrameError::Checksum),
            "a frame of {space:?} read as vectors"
        );
    }
    // A row moved under the key of another passage, of another model or of
    // another delta fails too.
    let others = [
        vectors::vector_key(&delta, "model", 1).unwrap(),
        vectors::vector_key(&delta, "other", 0).unwrap(),
        vectors::vector_key(
            &vectors::delta_key(Oid(1), "Title", 1, Tid(8)).unwrap(),
            "model",
            0,
        )
        .unwrap(),
    ];
    for other in others {
        assert_eq!(
            decode_frame(KeySpace::Vectors, &other, &frame),
            Err(FrameError::Checksum)
        );
    }
}

#[test]
fn no_two_key_spaces_share_a_tag() {
    let tags: Vec<u8> = SPACES.iter().map(|(space, _)| space.tag()).collect();
    let expected: Vec<u8> = SPACES.iter().map(|&(_, tag)| tag).collect();
    assert_eq!(tags, expected);
    let unique: BTreeSet<u8> = tags.iter().copied().collect();
    assert_eq!(unique.len(), SPACES.len());
    assert!(!unique.contains(&0));
    assert_eq!(unique, (1..=15).collect());
    assert_eq!(KeySpace::Vectors.tag(), 6);

    // The declared tables, in the order of the refusals: the order of
    // their tags, `vectors` first.
    let tables: Vec<(&str, u8, &str)> = declared::tables()
        .map(|(table, space)| (table.name, space.tag(), table.mechanism.name()))
        .collect();
    assert_eq!(
        tables,
        [
            ("vectors", 6, "the vectors"),
            (outbox::MESSAGES, 10, "the outbox"),
            (outbox::CONSUMERS, 11, "the outbox"),
            (outbox::DERIVATIONS, 12, "the derivations"),
            (window::WINDOW, 13, "the retention window"),
            (window::MARKS, 14, "the marks"),
            (window::KEPT, 15, "the kept revisions"),
        ]
    );
    assert_eq!(declared::VECTORS.0.name, vectors::VECTORS);
    assert_eq!(declared::VECTORS.1, KeySpace::Vectors);
    assert_eq!(Mechanism::Vectors.format(), FORMAT_NAME);
    assert!(Mechanism::Vectors.built());
}

/// An open of the store in a directory.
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

/// Tell if `format` names the table `vectors`.
fn holds_vectors(format: &Option<StoredFormat>) -> bool {
    format.as_ref().is_some_and(|format| {
        format.name.as_bytes() == FORMAT_NAME
            && format
                .held
                .iter()
                .any(|held| held.name == vectors::VECTORS && held.mechanism == Mechanism::Vectors)
    })
}

/// Check that every kind of open of the store in `dir` opens it, that its
/// format names the table `vectors`, that the read-only opens and `zoe
/// migrate` change no byte, and that `zoe migrate` reports the store as
/// current. Return the store of the writer open.
fn every_open_opens(dir: &Path, what: &str) -> Store {
    let before = tree(dir);
    for (kind, open) in READ_ONLY {
        let store = open(dir).unwrap_or_else(|e| panic!("{what}, {kind}: {e}"));
        assert!(
            holds_vectors(&store.stored_format().unwrap()),
            "{what}, {kind}"
        );
        drop(store);
        assert!(
            tree(dir) == before,
            "{what}: the {kind} open changed a byte"
        );
    }
    assert_eq!(Store::migrate(dir).unwrap(), Migrated::Current, "{what}");
    assert!(tree(dir) == before, "{what}: zoe migrate changed a byte");
    let store = Store::open(dir).unwrap_or_else(|e| panic!("{what}, writer: {e}"));
    assert!(
        holds_vectors(&store.stored_format().unwrap()),
        "{what}, writer"
    );
    store
}

/// Return the frame of a row of `vectors` under `key`.
fn vector_frame(key: &[u8], start: u32, end: u32) -> Vec<u8> {
    let payload = vectors::encode_payload(&Vector {
        start,
        end,
        components: Components::Float32(vec![0.25, -0.5, 1.0]),
    })
    .unwrap();
    encode_frame(KeySpace::Vectors, key, MAIN_BRANCH, Tid::ZERO, &payload)
}

#[test]
fn a_store_that_holds_the_table_vectors_opens_with_every_kind_of_open() {
    // The table, empty.
    let dir = testing::fresh_dir("format-6-empty-table");
    let store = Store::open(&dir).unwrap();
    fill(&store);
    testing::create_table(&store, vectors::VECTORS).unwrap();
    drop(store);
    let store = every_open_opens(&dir, "an empty table");
    assert!(store.has_vectors().unwrap());
    drop(store);

    // The table with the rows of one delta and one model: they read back.
    let dir = testing::fresh_dir("format-6-rows");
    let store = Store::open(&dir).unwrap();
    let delta = fill(&store);
    let tid = Tid(u64::from_be_bytes(
        delta[delta.len() - 8..].try_into().unwrap(),
    ));
    for (number, (start, end)) in [(0, 6), (2, 17)].into_iter().enumerate() {
        let key = vectors::vector_key(&delta, "model", number as u32).unwrap();
        testing::write_vector_frame(&store, &key, Some(&vector_frame(&key, start, end))).unwrap();
    }
    drop(store);
    let store = every_open_opens(&dir, "the rows of a delta");
    let read = store.vectors(Oid(1), "Title", 1, tid, "model").unwrap();
    let offsets: Vec<(u32, u32)> = read.iter().map(|v| (v.start, v.end)).collect();
    assert_eq!(offsets, [(0, 6), (2, 17)]);
    assert_eq!(
        read[1].components,
        Components::Float32(vec![0.25, -0.5, 1.0])
    );
    drop(store);

    // The table beside every table of format 5.
    let dir = testing::fresh_dir("format-6-every-table");
    let store = Store::open(&dir).unwrap();
    fill(&store);
    for (table, _) in declared::TABLES {
        testing::create_table(&store, table.name).unwrap();
    }
    testing::create_table(&store, vectors::VECTORS).unwrap();
    drop(store);
    drop(every_open_opens(&dir, "every table"));

    // A store in memory.
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    let delta = fill(&store);
    let key = vectors::vector_key(&delta, "model", 0).unwrap();
    testing::write_vector_frame(&store, &key, Some(&vector_frame(&key, 0, 6))).unwrap();
    drop(store);
    let store = Store::open_vfs(vfs.clone()).unwrap();
    assert!(holds_vectors(&store.stored_format().unwrap()));
    drop(store);
    assert_eq!(
        Store::migrate_in(vfs.clone(), zoe_core::SystemClock).unwrap(),
        Migrated::Current
    );
    Store::open_vfs(vfs).unwrap();
}
