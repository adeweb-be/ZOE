//! Acceptance test of `ZOE format 5` (ADR 0067).
//!
//! Format 5 declares the rows, the tables, the tags, the flag, the ops of
//! the log and the stored forms of the mechanisms of phase 7: forks (ADR
//! 0063), the outbox and the derivations (ADR 0064), encryption at rest
//! (ADR 0065), and the retention window, the marks and the kept revisions
//! (ADR 0066). Of these mechanisms, this build has each one but the
//! retention window.
//!
//! - Each declared key and payload encodes, then decodes back to its
//!   value. The byte order of the keys is the order that its record
//!   states.
//! - A frame under its tag fails the checksum under every other tag. No
//!   two key spaces share a tag, and tag 6 stays free for `vectors`.
//! - A store that holds a declared `meta` row, the ephemeral marker or a
//!   declared table, written by the test hook, fails every kind of open
//!   with `Format`, and the message names the mechanism, unless the build
//!   has the mechanism: the card of each mechanism removes its refusal
//!   (ADR 0067, section 3). A lone fork row then fails every open with
//!   `Fork`, because the open of a fork reads its rows: `tests/forks.rs`
//!   tests the open of a fork. The row `encryption` makes an encrypted
//!   store, so an open without its key fails with `KeyRequired`:
//!   `tests/encryption.rs` tests the opens with a key. The read-only
//!   opens change no byte, and `zoe migrate` reports the store as current.
//!   The order of the refusals is the order of ADR 0067, section 3.
//! - In a plain store, a frame with the encrypted flag, or with a flag
//!   that the build does not know, is `Format`. A frame whose branch id is not 0 is a damaged
//!   frame of its key space. An intent file whose branch id is not 0 is
//!   `Format`. An op 10, 11 or 12 of the log that breaks a rule of ADR
//!   0067 fails the open that reads it with `Format`.
//! - A new store of format 5 holds none of the declared tables and none of
//!   the declared rows.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use redb::StorageBackend;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};
use zoe_core::testing::format::{
    FLAG_SEALED, FORMAT_NAME, FrameError, HEADER_LEN, KeySpace, MAIN_BRANCH, declared,
    decode_frame, encode_frame, fork, kv_key, outbox, record_key, seal, txn_key, window,
};
use zoe_core::testing::{self, Key, commit, new_oid};
use zoe_core::vfs::MemVfs;
use zoe_core::{
    Declared, Flavour, Held, Mechanism, Migrated, Oid, Options, Store, StoredFormat, SystemClock,
    Tid, WriteLog, ZoeError,
};

const PICKLE: &[u8] =
    b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x04\x00\x00\x00datag\x01s.";

/// Every key space of format 5, with its tag as ADR 0029 and ADR 0067
/// give it.
const SPACES: [(KeySpace, u8); 14] = [
    (KeySpace::Records, 1),
    (KeySpace::Blobs, 2),
    (KeySpace::Txns, 3),
    (KeySpace::Intents, 4),
    (KeySpace::Sequences, 5),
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

/// Each declaration of ADR 0067, section 6, in the order of the refusals:
/// what the store holds, its name, and the mechanism that the message
/// names.
const DECLARATIONS: [(Held, &str, &str); 13] = [
    (Held::Row, "encryption", "encryption at rest"),
    (Held::Row, "fork_base", "forks"),
    (Held::Row, "fork_tid", "forks"),
    (Held::Row, "fork_base_txn", "forks"),
    (Held::Row, "fork_branch", "forks"),
    (Held::Row, "fork_base_blob_dir", "forks"),
    (Held::Marker, "marker", "forks"),
    (Held::Table, "outbox", "the outbox"),
    (Held::Table, "outbox_consumers", "the outbox"),
    (Held::Table, "derivations", "the derivations"),
    (Held::Table, "pack_window", "the retention window"),
    (Held::Table, "pack_marks", "the marks"),
    (Held::Table, "pack_kept", "the kept revisions"),
];

/// A write-ahead log that keeps its commits until the close.
fn held() -> Options {
    Options {
        write_log: WriteLog {
            fold_bytes: 1 << 40,
            fold_age: Duration::from_secs(3600),
            backlog_bytes: 1 << 41,
            ..WriteLog::default()
        },
        ..Options::default()
    }
}

/// Write the checksum of `frame`, the frame of the row `key` of `space`
/// without typed-field slots, again.
fn reseal(space: KeySpace, key: &[u8], frame: &mut [u8]) {
    let mut hasher = Xxh3::new();
    hasher.update(&[space.tag()]);
    hasher.update(key);
    hasher.update(&frame[..24]);
    hasher.update(&frame[HEADER_LEN..]);
    let checksum = hasher.digest();
    frame[24..32].copy_from_slice(&checksum.to_le_bytes());
}

/// Return `frame` with header bytes `at` set to `bytes`, sealed again.
fn with_header(space: KeySpace, key: &[u8], frame: &[u8], at: usize, bytes: &[u8]) -> Vec<u8> {
    let mut frame = frame.to_vec();
    frame[at..at + bytes.len()].copy_from_slice(bytes);
    reseal(space, key, &mut frame);
    frame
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

/// Write every file of `vfs` under `dir`.
fn write_tree(vfs: &MemVfs, dir: &Path) {
    for name in vfs.names() {
        let file = vfs.file(&name);
        let mut bytes = vec![0; file.len().unwrap() as usize];
        file.read(0, &mut bytes).unwrap();
        let path = dir.join(&name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
}

/// Write records, a blob, namespace rows, a sequence and a text delta into
/// `store`.
fn fill(store: &Store) {
    let a = new_oid(store);
    let t1 = commit(store, a, Tid::ZERO, PICKLE);
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of a blob").unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store_blob(a, t1, PICKLE, file).unwrap();
    txn.kv_set(Flavour::Durable, "registry", b"title", b"site", None)
        .unwrap();
    for name in ["aaa", "mmm", "zzz"] {
        txn.kv_set(
            Flavour::Ephemeral,
            name,
            b"token",
            b"value",
            Some(Duration::from_secs(3600)),
        )
        .unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let before = Tid(store.last_transaction().0 + 1);
    txn.text_set(Oid(1), "Title", 1, "en", "a title", before)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    store.sequence("intids").next().unwrap();
}

/// The format of a store that holds no declaration.
fn plain() -> Option<StoredFormat> {
    Some(StoredFormat {
        name: "ZOE format 5".to_owned(),
        held: Vec::new(),
    })
}

#[test]
fn a_new_store_of_format_5_holds_no_declaration() {
    assert_eq!(FORMAT_NAME, b"ZOE format 5");
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    assert_eq!(store.stored_format().unwrap(), plain());
    fill(&store);
    assert_eq!(store.stored_format().unwrap(), plain());
    drop(store);
    let store = Store::open_vfs(vfs).unwrap();
    assert_eq!(store.stored_format().unwrap(), plain());
    assert_eq!(
        store
            .kv_get(Flavour::Ephemeral, "mmm", b"token")
            .unwrap()
            .as_deref(),
        Some(&b"value"[..])
    );

    let dir = testing::fresh_dir("format-5-new");
    fill(&Store::open(&dir).unwrap());
    let store = Store::open_read_only_tables(&dir, Options::default()).unwrap();
    assert_eq!(store.stored_format().unwrap(), plain());
    drop(store);
    assert_eq!(Store::migrate(&dir).unwrap(), Migrated::Current);
}

#[test]
fn each_key_space_has_its_own_tag_and_tag_6_stays_free() {
    let tags: Vec<u8> = SPACES.iter().map(|(space, _)| space.tag()).collect();
    let expected: Vec<u8> = SPACES.iter().map(|&(_, tag)| tag).collect();
    assert_eq!(tags, expected);
    let unique: BTreeSet<u8> = tags.iter().copied().collect();
    assert_eq!(unique.len(), SPACES.len());
    assert!(!unique.contains(&0));
    assert!(!unique.contains(&6), "tag 6 is reserved for vectors");
    // The declared tables have the tags 10 to 15, in their order.
    let tables: Vec<(&str, u8)> = declared::TABLES
        .iter()
        .map(|(table, space)| (table.name, space.tag()))
        .collect();
    assert_eq!(
        tables,
        [
            ("outbox", 10),
            ("outbox_consumers", 11),
            ("derivations", 12),
            ("pack_window", 13),
            ("pack_marks", 14),
            ("pack_kept", 15),
        ]
    );
}

#[test]
fn a_frame_under_its_tag_fails_the_checksum_under_every_other_tag() {
    let key = record_key(Oid(3), Tid(7));
    for (written, _) in SPACES {
        let frame = encode_frame(written, &key, MAIN_BRANCH, Tid(5), b"payload");
        for (read, _) in SPACES {
            let decoded = decode_frame(read, &key, &frame);
            if read == written {
                let frame = decoded.unwrap();
                assert_eq!((&frame.data[..], frame.prev), (&b"payload"[..], Tid(5)));
            } else {
                assert_eq!(
                    decoded,
                    Err(FrameError::Checksum),
                    "{written:?} read as {read:?}"
                );
            }
        }
    }
}

#[test]
fn the_declarations_are_the_list_of_adr_0067() {
    let found: Vec<(Held, &str, &str)> = declared::ROWS
        .iter()
        .chain([&declared::MARKER])
        .chain(declared::TABLES.iter().map(|(table, _)| table))
        .map(|declared| (declared.held, declared.name, declared.mechanism.name()))
        .collect();
    assert_eq!(found, DECLARATIONS);
    assert_eq!(declared::op(10), Some(Mechanism::Outbox));
    assert_eq!(declared::op(11), Some(Mechanism::Marks));
    assert_eq!(declared::op(12), Some(Mechanism::Marks));
    for kind in (0..10).chain(13..=255) {
        assert_eq!(declared::op(kind), None, "{kind}");
    }
}

#[test]
fn the_rows_and_the_marker_of_a_fork_round_trip() {
    assert_eq!(
        [
            fork::FORK_BASE,
            fork::FORK_TID,
            fork::FORK_BASE_TXN,
            fork::FORK_BRANCH,
            fork::FORK_BASE_BLOB_DIR
        ],
        [
            "fork_base",
            "fork_tid",
            "fork_base_txn",
            "fork_branch",
            "fork_base_blob_dir"
        ]
    );
    // `fork_branch`: 8 bytes big-endian, 1 to 2^32 - 1.
    for branch in [1, 7, 0x0102_0304, u32::MAX] {
        let value = fork::encode_branch(branch).unwrap();
        assert_eq!(value, u64::from(branch).to_be_bytes());
        assert_eq!(fork::decode_branch(&value), Some(branch));
    }
    assert_eq!(fork::encode_branch(0), None);
    assert_eq!(fork::decode_branch(&0u64.to_be_bytes()), None);
    assert_eq!(fork::decode_branch(&(1u64 << 32).to_be_bytes()), None);
    assert_eq!(fork::decode_branch(&7u32.to_be_bytes()), None);

    // `fork_base_txn`: xxh3-64 of F, then each field after its length,
    // all big-endian.
    let fork_tid = Tid(0x03f0_0000_0000_0001);
    let mut input = fork_tid.0.to_be_bytes().to_vec();
    for field in [&b"user"[..], b"a description", b""] {
        input.extend_from_slice(&(field.len() as u64).to_be_bytes());
        input.extend_from_slice(field);
    }
    assert_eq!(
        fork::base_txn(fork_tid, b"user", b"a description", b""),
        xxh3_64(&input)
    );
    // The lengths keep the fields apart.
    assert_ne!(
        fork::base_txn(fork_tid, b"ab", b"", b""),
        fork::base_txn(fork_tid, b"a", b"b", b"")
    );
    assert_eq!(fork::base_txn(Tid::ZERO, b"user", b"", b""), 0);

    // The ephemeral marker: the empty key of its namespace, the expiry
    // `u64::MAX` and an empty value.
    let marker = fork::marker_key(b"cache");
    assert_eq!(marker, b"\x05cache");
    assert_eq!(marker, kv_key(b"cache", b""));
    assert!(fork::is_marker_key(&marker));
    assert!(!fork::is_marker_key(&kv_key(b"cache", b"k")));
    assert!(!fork::is_marker_key(b""));
    assert!(!fork::is_marker_key(b"\x00"));
    assert!(!fork::is_marker_key(b"\x05cach"));
    assert_eq!(fork::marker_payload(), u64::MAX.to_le_bytes());
    // The marker is the first key of its namespace.
    let mut keys = [
        kv_key(b"cache", b"a"),
        kv_key(b"cache", b"\x00"),
        marker.clone(),
    ];
    keys.sort();
    assert_eq!(keys[0], marker);
}

#[test]
fn the_keys_and_the_payloads_of_the_outbox_round_trip_in_their_order() {
    assert_eq!(
        (outbox::MESSAGES, outbox::CONSUMERS, outbox::DERIVATIONS),
        ("outbox", "outbox_consumers", "derivations")
    );
    // A message: the topic after its length, the tid and the index,
    // big-endian.
    let key = outbox::MessageKey {
        topic: "events",
        tid: Tid(0x0102_0304_0506_0708),
        index: 0x0a0b_0c0d,
    };
    let bytes = outbox::message_key(key).unwrap();
    assert_eq!(
        bytes,
        b"\x06events\x01\x02\x03\x04\x05\x06\x07\x08\x0a\x0b\x0c\x0d"
    );
    assert_eq!(outbox::split_message_key(&bytes), Some(key));
    assert_eq!(outbox::split_message_key(&bytes[..bytes.len() - 1]), None);
    let mut longer = bytes.clone();
    longer.push(0);
    assert_eq!(outbox::split_message_key(&longer), None);
    let long = "t".repeat(255);
    let too_long = "t".repeat(256);
    for (topic, valid) in [
        ("", false),
        (long.as_str(), true),
        (too_long.as_str(), false),
    ] {
        let key = outbox::MessageKey {
            topic,
            tid: Tid(1),
            index: 0,
        };
        assert_eq!(outbox::message_key(key).is_some(), valid, "{}", topic.len());
    }
    // The keys of one topic sort by tid, then by index.
    let mut order = Vec::new();
    for tid in [Tid(1), Tid(0x100), Tid(0x0200_0000_0000)] {
        for index in [0, 1, 0x100, u32::MAX] {
            order.push(
                outbox::message_key(outbox::MessageKey {
                    topic: "events",
                    tid,
                    index,
                })
                .unwrap(),
            );
        }
    }
    let mut sorted = order.clone();
    sorted.sort();
    assert_eq!(sorted, order);

    // A consumer: the topic after its length, then the name.
    let bytes = outbox::consumer_key("events", "indexer").unwrap();
    assert_eq!(bytes, b"\x06eventsindexer");
    assert_eq!(
        outbox::split_consumer_key(&bytes),
        Some(("events", "indexer"))
    );
    let feed = outbox::consumer_key("", "feed").unwrap();
    assert_eq!(feed, b"\x00feed");
    assert_eq!(outbox::split_consumer_key(&feed), Some(("", "feed")));
    assert_eq!(outbox::consumer_key("events", ""), None);
    assert_eq!(outbox::consumer_key("events", &too_long), None);
    assert_eq!(outbox::consumer_key(&too_long, "name"), None);
    assert!(outbox::consumer_key("events", &long).is_some());
    assert_eq!(outbox::split_consumer_key(b"\x06events"), None);
    let payload = outbox::encode_consumer(Tid(0x0102), outbox::ConsumerState::Dropped);
    assert_eq!(payload, *b"\x02\x01\x00\x00\x00\x00\x00\x00\x01");
    assert_eq!(
        outbox::decode_consumer(&payload),
        Some((Tid(0x0102), outbox::ConsumerState::Dropped))
    );
    let live = outbox::encode_consumer(Tid(9), outbox::ConsumerState::Live);
    assert_eq!(live[8], 0);
    assert_eq!(
        outbox::decode_consumer(&live),
        Some((Tid(9), outbox::ConsumerState::Live))
    );
    assert_eq!(outbox::decode_consumer(&payload[..8]), None);
    let mut other = payload;
    other[8] = 2;
    assert_eq!(outbox::decode_consumer(&other), None);

    // A part of a derivation: the oid and the tid, big-endian, the kind
    // and the name after their lengths, then the number of the part.
    let key = outbox::DerivationKey {
        oid: Oid(0x0102),
        tid: Tid(0x0304),
        kind: "text",
        name: "body",
        part: 2,
    };
    let bytes = outbox::derivation_key(key).unwrap();
    assert_eq!(
        bytes,
        b"\x00\x00\x00\x00\x00\x00\x01\x02\x00\x00\x00\x00\x00\x00\x03\x04\x04text\x04body\x00\x00\x00\x02"
    );
    assert_eq!(outbox::split_derivation_key(&bytes), Some(key));
    let unnamed = outbox::DerivationKey { name: "", ..key };
    let bytes = outbox::derivation_key(unnamed).unwrap();
    assert_eq!(outbox::split_derivation_key(&bytes), Some(unnamed));
    assert_eq!(
        outbox::derivation_key(outbox::DerivationKey { kind: "", ..key }),
        None
    );
    assert_eq!(
        outbox::derivation_key(outbox::DerivationKey {
            name: &too_long,
            ..key
        }),
        None
    );
    // The parts of a value sort by their number, after the keys of the
    // oids and the tids before them.
    let mut order = Vec::new();
    for (oid, tid) in [(Oid(1), Tid(9)), (Oid(1), Tid(0x100)), (Oid(2), Tid(1))] {
        for part in [0, 1, 0x100] {
            order.push(
                outbox::derivation_key(outbox::DerivationKey {
                    oid,
                    tid,
                    part,
                    ..key
                })
                .unwrap(),
            );
        }
    }
    let mut sorted = order.clone();
    sorted.sort();
    assert_eq!(sorted, order);
}

#[test]
fn the_parts_of_a_derivation_round_trip_and_a_missing_or_extra_part_fails() {
    let part = outbox::PART_LEN;
    assert_eq!(part, 32_000);
    assert_eq!(outbox::MAX_VALUE_LEN, 16_777_216);
    for (len, parts) in [
        (0, 1),
        (1, 1),
        (part - 1, 1),
        (part, 1),
        (part + 1, 2),
        (2 * part, 2),
        (2 * part + 5, 3),
        (outbox::MAX_VALUE_LEN, 525),
    ] {
        let value: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let payloads = outbox::derivation_parts(&value).unwrap();
        assert_eq!(payloads.len(), parts, "{len}");
        // Part 0: the length, little-endian, then the first bytes.
        assert_eq!(payloads[0][..8], (len as u64).to_le_bytes());
        assert_eq!(payloads[0][8..], value[..len.min(part)]);
        for (n, payload) in payloads.iter().enumerate().skip(1) {
            let end = ((n + 1) * part).min(len);
            assert_eq!(payload[..], value[n * part..end], "{len} {n}");
            assert!(!payload.is_empty());
        }
        let joined = outbox::join_derivation_parts(payloads.iter().map(Vec::as_slice));
        assert_eq!(joined.as_deref(), Some(&value[..]), "{len}");
        // A missing part, an extra part, and a part of another length are
        // a corruption.
        if parts > 1 {
            let missing =
                outbox::join_derivation_parts(payloads[..parts - 1].iter().map(Vec::as_slice));
            assert_eq!(missing, None, "{len}");
        }
        let extra =
            outbox::join_derivation_parts(payloads.iter().map(Vec::as_slice).chain([&b""[..]]));
        assert_eq!(extra, None, "{len}");
        let mut short = payloads.clone();
        short.last_mut().unwrap().push(0);
        assert_eq!(
            outbox::join_derivation_parts(short.iter().map(Vec::as_slice)),
            None,
            "{len}"
        );
    }
    assert_eq!(
        outbox::derivation_parts(&vec![0; outbox::MAX_VALUE_LEN + 1]),
        None
    );
    assert_eq!(outbox::join_derivation_parts([]), None);
    let over = ((outbox::MAX_VALUE_LEN + 1) as u64).to_le_bytes();
    assert_eq!(outbox::join_derivation_parts([&over[..]]), None);
}

#[test]
fn the_row_of_encryption_and_the_sealed_forms_round_trip() {
    assert_eq!(seal::ENCRYPTION, "encryption");
    assert_eq!(FLAG_SEALED, 0x01);
    let row = seal::EncryptionRow {
        key_id: *b"\x01\x02\x03\x04\x05\x06\x07\x08",
        nonce: [0x11; 12],
        sealed_key: [0x22; 32],
        tag: [0x33; 16],
    };
    let bytes = row.encode();
    assert_eq!(bytes.len(), 70);
    assert_eq!(bytes[..2], [0x01, 0x01]);
    assert_eq!(bytes[2..10], row.key_id);
    assert_eq!(bytes[10..22], row.nonce);
    assert_eq!(bytes[22..54], row.sealed_key);
    assert_eq!(bytes[54..], row.tag);
    assert_eq!(seal::EncryptionRow::decode(&bytes), Some(row));
    for (at, value) in [(0, 2), (1, 2)] {
        let mut other = bytes;
        other[at] = value;
        assert_eq!(seal::EncryptionRow::decode(&other), None);
    }
    assert_eq!(seal::EncryptionRow::decode(&bytes[..69]), None);
    // The associated data of the data key: the label, then bytes 0 to 9.
    let data = seal::row_associated_data(&bytes);
    assert_eq!(&data[..21], b"ZOE format 5 data key");
    assert_eq!(data[21..], bytes[..10]);
    assert_eq!(
        (
            seal::WRAPPING_KEY_ID_CONTEXT,
            seal::FRAME_KEY_CONTEXT,
            seal::BLOB_KEY_CONTEXT
        ),
        (
            "ZOE format 5 wrapping key id",
            "ZOE format 5 frame key",
            "ZOE format 5 blob key"
        )
    );

    // A sealed frame: a nonce of 9 bytes of prefix and a counter of 3
    // bytes, big-endian; the associated data is the tag, the key and
    // header bytes 0 to 23.
    let prefix = *b"abcdefghi";
    assert_eq!(
        seal::frame_nonce(prefix, 0x0001_0203),
        Some(*b"abcdefghi\x01\x02\x03")
    );
    assert_eq!(
        seal::frame_nonce(prefix, (1 << 24) - 1),
        Some(*b"abcdefghi\xff\xff\xff")
    );
    assert_eq!(seal::frame_nonce(prefix, 1 << 24), None);
    let key = record_key(Oid(1), Tid(2));
    let frame = encode_frame(KeySpace::Records, &key, MAIN_BRANCH, Tid::ZERO, b"data");
    let header: [u8; 24] = frame[..24].try_into().unwrap();
    let data = seal::frame_associated_data(KeySpace::Records, &key, &header);
    assert_eq!(data[0], 1);
    assert_eq!(data[1..17], key);
    assert_eq!(data[17..], header);
    assert_eq!(seal::SEAL_OVERHEAD, 28);

    // A sealed blob file: the magic, a salt, the chunks, then a hash.
    assert_eq!(seal::BLOB_MAGIC, *b"ZOEBLOB\x01");
    assert_eq!(seal::BLOB_HEAD_LEN, 40);
    assert_eq!(seal::CHUNK_LEN, 65_536);
    assert_eq!(seal::chunk_nonce(5, false), *b"\0\0\0\0\0\0\0\0\0\0\x05\0");
    assert_eq!(
        seal::chunk_nonce(0x0102_0304, true),
        *b"\0\0\0\0\0\0\0\x01\x02\x03\x04\x01"
    );
    for (size, len) in [
        (0, 88),
        (1, 89),
        (65_536, 65_624),
        (65_537, 65_641),
        (131_072, 131_176),
    ] {
        assert_eq!(seal::sealed_blob_len(size), len, "{size}");
    }
}

#[test]
fn the_keys_and_the_payloads_of_pack_safety_round_trip_in_their_order() {
    assert_eq!(
        (window::WINDOW, window::MARKS, window::KEPT),
        ("pack_window", "pack_marks", "pack_kept")
    );
    let pack = Tid(0x0102_0304_0506_0708);
    // The header of a window: the byte 0, then the tid of the pack.
    let header_key = window::header_key(pack);
    assert_eq!(header_key, *b"\x00\x01\x02\x03\x04\x05\x06\x07\x08");
    for state in [window::WindowState::Open, window::WindowState::Reverting] {
        let header = window::WindowHeader {
            time: 1_000,
            watermark: Tid(0x10),
            state,
            close: window::close_time(1_000, 7),
        };
        let bytes = header.encode();
        assert_eq!(bytes.len(), 25);
        assert_eq!(bytes[..8], 1_000u64.to_le_bytes());
        assert_eq!(bytes[8..16], 0x10u64.to_le_bytes());
        assert_eq!(bytes[16], u8::from(state == window::WindowState::Reverting));
        assert_eq!(bytes[17..], (1_000 + 7 * 86_400_000u64).to_le_bytes());
        assert_eq!(window::WindowHeader::decode(&bytes), Some(header));
        let mut other = bytes;
        other[16] = 2;
        assert_eq!(window::WindowHeader::decode(&other), None);
        assert_eq!(window::WindowHeader::decode(&bytes[..24]), None);
    }
    assert_eq!(window::close_time(u64::MAX - 1, 1), u64::MAX);
    assert_eq!(window::close_time(5, u64::MAX), u64::MAX);

    // A row of a window: the tag of its key space, the tid of the pack,
    // then the key of the row.
    let record = record_key(Oid(7), Tid(3));
    let rows = [
        (KeySpace::Records, record.to_vec()),
        (KeySpace::Txns, txn_key(Tid(3)).to_vec()),
        (KeySpace::TextDeltas, b"a delta key".to_vec()),
        (KeySpace::PackMarks, b"a mark key".to_vec()),
        (KeySpace::PackKept, record.to_vec()),
    ];
    let mut keys = vec![header_key.to_vec()];
    for (space, key) in &rows {
        let bytes = window::row_key(*space, pack, key).unwrap();
        assert_eq!(bytes[0], space.tag());
        assert_eq!(bytes[1..9], pack.0.to_be_bytes());
        assert_eq!(bytes[9..], key[..]);
        assert_eq!(
            window::split_row_key(&bytes),
            Some((*space, pack, &key[..]))
        );
        keys.push(bytes);
    }
    // The header comes first, then the rows in the order of their tags.
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(sorted, keys);
    assert_eq!(window::split_row_key(&header_key), None);
    assert_eq!(window::row_key(KeySpace::Records, pack, &record[..8]), None);
    assert_eq!(window::row_key(KeySpace::Txns, pack, &record), None);
    assert_eq!(window::row_key(KeySpace::Blobs, pack, &record), None);
    assert_eq!(window::row_key(KeySpace::Outbox, pack, b"key"), None);
    // The rows of one pack sort by their keys after the tid.
    let earlier = window::row_key(KeySpace::Records, Tid(1), &record).unwrap();
    let later = window::row_key(KeySpace::Records, Tid(2), &record).unwrap();
    assert!(earlier < later);

    // The payload of a record: the length of the record frame, the frame,
    // then the frame of its blob record or nothing.
    let frame = encode_frame(KeySpace::Records, &record, MAIN_BRANCH, Tid::ZERO, PICKLE);
    let blob = encode_frame(KeySpace::Blobs, &record, MAIN_BRANCH, Tid::ZERO, b"blob");
    for blob in [None, Some(&blob[..])] {
        let payload = window::encode_record(&frame, blob);
        assert_eq!(payload[..4], (frame.len() as u32).to_le_bytes());
        assert_eq!(payload[4..4 + frame.len()], frame[..]);
        assert_eq!(window::decode_record(&payload), Some((&frame[..], blob)));
        let kept = window::encode_kept(pack, &frame, blob);
        assert_eq!(kept[..8], pack.0.to_le_bytes());
        assert_eq!(kept[8..], payload[..]);
        assert_eq!(window::decode_kept(&kept), Some((pack, &frame[..], blob)));
    }
    let mut cut = window::encode_record(&frame, None);
    cut.pop();
    assert_eq!(window::decode_record(&cut), None);

    // A mark: the oid, the tid, the owner after its length; its payload
    // is the tid of the commit that set it.
    let mark = window::mark_key(Oid(7), Tid(3), "a reader").unwrap();
    assert_eq!(mark[..16], record);
    assert_eq!(mark[16..], *b"\x08a reader");
    assert_eq!(
        window::split_mark_key(&mark),
        Some((Oid(7), Tid(3), "a reader"))
    );
    assert_eq!(window::mark_key(Oid(7), Tid(3), ""), None);
    assert_eq!(window::mark_key(Oid(7), Tid(3), &"o".repeat(256)), None);
    assert!(window::mark_key(Oid(7), Tid(3), &"o".repeat(255)).is_some());
    assert_eq!(window::split_mark_key(&mark[..mark.len() - 1]), None);
    assert_eq!(window::encode_mark(Tid(0x0102)), 0x0102u64.to_le_bytes());
    assert_eq!(
        window::decode_mark(&window::encode_mark(Tid(9))),
        Some(Tid(9))
    );
    assert_eq!(window::decode_mark(b"short"), None);
    // The marks of one revision sort together, by owner.
    let mut marks = vec![
        window::mark_key(Oid(7), Tid(3), "a").unwrap(),
        window::mark_key(Oid(7), Tid(3), "b").unwrap(),
        window::mark_key(Oid(7), Tid(4), "a").unwrap(),
        window::mark_key(Oid(8), Tid(1), "a").unwrap(),
    ];
    let order = marks.clone();
    marks.sort();
    assert_eq!(marks, order);
    // A kept revision has the key of its record.
    assert_eq!(window::kept_key(Oid(7), Tid(3)), record);
}

/// Make a store in a new directory with records, then the declaration
/// `name` of the kind `held`. Return the directory.
fn store_with(held: Held, name: &str) -> testing::TempDir {
    stores_with(&[(held, name)], name)
}

/// Make a store in a new directory with records, then each declaration of
/// `list`. Return the directory.
fn stores_with(list: &[(Held, &str)], dir_name: &str) -> testing::TempDir {
    let dir = testing::fresh_dir(&format!("format-5-{dir_name}"));
    let store = Store::open(&dir).unwrap();
    fill(&store);
    for &(held, name) in list {
        declare(&store, held, name);
    }
    drop(store);
    dir
}

/// Write the declaration `name` of the kind `held` into `store` with the
/// test hook.
fn declare(store: &Store, held: Held, name: &str) {
    match held {
        Held::Row => {
            let value: Vec<u8> = match name {
                "encryption" => seal::EncryptionRow {
                    key_id: [1; 8],
                    nonce: [2; 12],
                    sealed_key: [3; 32],
                    tag: [4; 16],
                }
                .encode()
                .to_vec(),
                "fork_base" => b"../base".to_vec(),
                "fork_tid" | "fork_base_txn" => 0x0102u64.to_be_bytes().to_vec(),
                "fork_branch" => fork::encode_branch(7).unwrap().to_vec(),
                "fork_base_blob_dir" => b"/srv/base/blobs".to_vec(),
                other => panic!("{other}"),
            };
            testing::write_meta(store, name, &value).unwrap();
        }
        Held::Marker => {
            let key = fork::marker_key(b"mmm");
            let frame = encode_frame(
                KeySpace::KvEphemeral,
                &key,
                7,
                Tid::ZERO,
                &fork::marker_payload(),
            );
            testing::write_kv_frame(store, Flavour::Ephemeral, &key, Some(&frame)).unwrap();
        }
        Held::Table => testing::create_table(store, name).unwrap(),
    }
}

/// Tell if `error` is the refusal of a store that holds `name`, and if
/// the message names `mechanism`.
fn refused(error: &ZoeError, name: &str, mechanism: &str) -> bool {
    matches!(error, ZoeError::Format(text) if text.contains(name) && text.contains(mechanism) && text.contains("ZOE format 5"))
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

/// Check that every kind of open of the store in `dir` fails with the
/// refusal of `name` and `mechanism`, that the read-only opens and `zoe
/// migrate` change no byte, and that `zoe migrate` reports the store as
/// current.
fn every_open_refuses(dir: &Path, name: &str, mechanism: &str) {
    let before = tree(dir);
    for (kind, open) in READ_ONLY {
        match open(dir) {
            Err(error) => assert!(refused(&error, name, mechanism), "{kind}: {error}"),
            Ok(_) => panic!("the {kind} open of a store with {name} opened"),
        }
        assert!(tree(dir) == before, "the {kind} open changed a byte");
    }
    assert_eq!(Store::migrate(dir).unwrap(), Migrated::Current);
    assert!(tree(dir) == before, "zoe migrate changed a byte");
    match Store::open(dir) {
        Err(error) => assert!(refused(&error, name, mechanism), "writer: {error}"),
        Ok(_) => panic!("the writer open of a store with {name} opened"),
    }
    // The refused open wrote no row: the store is refused again.
    match Store::open_read_only_repairing(dir, Options::default()) {
        Err(error) => assert!(refused(&error, name, mechanism), "{error}"),
        Ok(_) => panic!("a store with {name} opened"),
    }
}

/// The mechanisms that this build has: their declarations refuse no open.
const BUILT: [&str; 6] = [
    "forks",
    "the derivations",
    "the outbox",
    "encryption at rest",
    "the marks",
    "the kept revisions",
];

/// Check that the declaration `name` of a mechanism that this build has
/// refuses no open of the store in `dir`. A fork row without the other
/// fork rows fails every open with `Fork`, the row `encryption` fails
/// every open without a key with `KeyRequired`, and the read-only opens
/// change no byte. Each open of a store with another declaration
/// succeeds.
fn every_open_takes(dir: &Path, held: Held, name: &str) {
    let lone_fork_row = matches!(held, Held::Row) && name.starts_with("fork_");
    let encrypted = matches!(held, Held::Row) && name == "encryption";
    let check = |kind: &str, opened: zoe_core::Result<Store>| match opened {
        Err(ZoeError::Fork(text)) if lone_fork_row => {
            assert!(text.contains("the fork row"), "the {kind} open: {text}");
        }
        Err(ZoeError::KeyRequired) if encrypted => {}
        Err(error) => panic!("the {kind} open of a store with {name}: {error}"),
        Ok(_) if lone_fork_row || encrypted => {
            panic!("the {kind} open of a store with {name} opened")
        }
        Ok(_) => {}
    };
    let before = tree(dir);
    for (kind, open) in READ_ONLY {
        check(kind, open(dir));
        if lone_fork_row || encrypted {
            assert!(tree(dir) == before, "the {kind} open changed a byte");
        }
    }
    check("writer", Store::open(dir));
}

#[test]
fn each_declaration_fails_every_kind_of_open_and_names_its_mechanism() {
    for (held, name, mechanism) in DECLARATIONS {
        let dir = store_with(held, name);
        if BUILT.contains(&mechanism) {
            every_open_takes(&dir, held, name);
            continue;
        }
        every_open_refuses(&dir, name, mechanism);
    }
}

/// The declarations that a store holds, the one that gives the refusal,
/// and its mechanism.
type Order = (&'static [(Held, &'static str)], &'static str, &'static str);

#[test]
fn the_first_declaration_in_the_order_of_the_refusals_gives_the_message() {
    // This build has forks, the outbox, the derivations, encryption at
    // rest, the marks and the kept revisions: their rows, the marker and
    // their tables give no refusal. The declarations refuse before the
    // open reads the fork rows and the key.
    let cases: [Order; 5] = [
        (
            &[
                (Held::Row, "encryption"),
                (Held::Row, "fork_base"),
                (Held::Table, "pack_kept"),
                (Held::Table, "pack_window"),
            ],
            "pack_window",
            "the retention window",
        ),
        (
            &[
                (Held::Table, "outbox"),
                (Held::Row, "fork_tid"),
                (Held::Table, "pack_kept"),
                (Held::Table, "pack_window"),
            ],
            "pack_window",
            "the retention window",
        ),
        (
            &[
                (Held::Table, "pack_window"),
                (Held::Table, "derivations"),
                (Held::Marker, "marker"),
            ],
            "pack_window",
            "the retention window",
        ),
        (
            &[
                (Held::Table, "outbox_consumers"),
                (Held::Marker, "marker"),
                (Held::Table, "pack_marks"),
                (Held::Table, "pack_window"),
            ],
            "pack_window",
            "the retention window",
        ),
        (
            &[
                (Held::Table, "pack_kept"),
                (Held::Table, "pack_marks"),
                (Held::Row, "encryption"),
                (Held::Table, "pack_window"),
            ],
            "pack_window",
            "the retention window",
        ),
    ];
    for (n, (list, name, mechanism)) in cases.into_iter().enumerate() {
        let dir = stores_with(list, &format!("order-{n}"));
        every_open_refuses(&dir, name, mechanism);
    }
}

/// The rows that the flag cases change: the target, its key space and the
/// key of its checksum.
struct Row {
    target: Target,
    space: KeySpace,
    key: Vec<u8>,
}

/// A row of a store that the test hook reads and writes.
#[derive(Clone)]
enum Target {
    Frame(Key),
    Kv(Vec<u8>),
    Text(Vec<u8>),
}

/// Fill a new store in `vfs` and return the rows of each key space with
/// frames, with the oid and the tid of the record.
fn rows(vfs: &MemVfs) -> (Vec<Row>, Oid, Tid, Tid) {
    let store = Store::open_vfs(vfs.clone()).unwrap();
    let oid = new_oid(&store);
    let first = commit(&store, oid, Tid::ZERO, PICKLE);
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of a blob").unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store_blob(oid, first, PICKLE, file).unwrap();
    txn.kv_set(Flavour::Durable, "registry", b"title", b"site", None)
        .unwrap();
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_set(Oid(1), "Title", 1, "en", "a title", Tid(tid.0 + 1))
        .unwrap();
    txn.vote().unwrap();
    let text_tid = txn.finish().unwrap();
    store.sequence("intids").next().unwrap();
    // A last commit, so the rows above are not the last transaction row.
    commit(&store, oid, tid, PICKLE);
    let kv = kv_key(b"registry", b"title");
    let text = testing::text_delta_key(Oid(1), "Title", Some(1), text_tid);
    let rows = vec![
        Row {
            target: Target::Frame(Key::Record(oid, first)),
            space: KeySpace::Records,
            key: record_key(oid, first).to_vec(),
        },
        Row {
            target: Target::Frame(Key::Blob(oid, tid)),
            space: KeySpace::Blobs,
            key: record_key(oid, tid).to_vec(),
        },
        Row {
            target: Target::Frame(Key::Txn(first)),
            space: KeySpace::Txns,
            key: txn_key(first).to_vec(),
        },
        Row {
            target: Target::Frame(Key::Sequence("intids")),
            space: KeySpace::Sequences,
            key: b"intids".to_vec(),
        },
        Row {
            target: Target::Kv(kv.clone()),
            space: KeySpace::KvDurable,
            key: kv,
        },
        Row {
            target: Target::Text(text.clone()),
            space: KeySpace::TextDeltas,
            key: text,
        },
    ];
    (rows, oid, first, tid)
}

fn read_row(store: &Store, target: &Target) -> Vec<u8> {
    match target {
        Target::Frame(key) => testing::read_frame(store, *key).unwrap(),
        Target::Kv(key) => testing::read_kv_frame(store, Flavour::Durable, key).unwrap(),
        Target::Text(key) => testing::read_text_frame(store, key).unwrap(),
    }
}

fn write_row(store: &Store, target: &Target, bytes: &[u8]) {
    match target {
        Target::Frame(key) => testing::write_frame(store, *key, bytes).unwrap(),
        Target::Kv(key) => {
            testing::write_kv_frame(store, Flavour::Durable, key, Some(bytes)).unwrap()
        }
        Target::Text(key) => testing::write_text_frame(store, key, Some(bytes)).unwrap(),
    }
}

/// Read the row `row` of `store` through the core, and return the error.
fn read_through_core(store: &Store, row: &Row, oid: Oid, blob_tid: Tid) -> ZoeError {
    let result: zoe_core::Result<()> = match &row.target {
        Target::Frame(Key::Record(oid, tid)) => store.load_serial(*oid, *tid).map(drop),
        Target::Frame(Key::Blob(..)) => store
            .open_blob(oid, blob_tid)
            .and_then(|mut blob| {
                let mut bytes = Vec::new();
                blob.read_to_end(&mut bytes).map_err(ZoeError::from)
            })
            .map(drop),
        Target::Frame(Key::Txn(_)) => store
            .iterator(None, None)
            .unwrap()
            .collect::<zoe_core::Result<Vec<_>>>()
            .map(drop),
        Target::Frame(Key::Sequence(name)) => store.sequence(name).next().map(drop),
        Target::Kv(_) => store
            .kv_get(Flavour::Durable, "registry", b"title")
            .map(drop),
        Target::Text(_) => store.text_before(Oid(1), "Title", 1, Tid::MAX).map(drop),
    };
    match result {
        Err(error) => error,
        Ok(()) => panic!("{:?} read", row.space),
    }
}

#[test]
fn a_frame_with_the_encrypted_flag_or_an_unknown_flag_is_format() {
    for flag in [FLAG_SEALED, 0x02, 0x40, 0x80, 0x81] {
        let vfs = MemVfs::new();
        let (rows, oid, _, blob_tid) = rows(&vfs);
        let store = Store::open_vfs(vfs.clone()).unwrap();
        for row in &rows {
            let frame = read_row(&store, &row.target);
            let flagged = with_header(row.space, &row.key, &frame, 1, &[flag]);
            assert_eq!(
                decode_frame(row.space, &row.key, &flagged),
                Err(FrameError::Unsupported {
                    offset: 1,
                    value: flag
                }),
                "{:?}",
                row.space
            );
            write_row(&store, &row.target, &flagged);
        }
        drop(store);
        let store = Store::open_vfs(vfs).unwrap();
        for row in &rows {
            match (row.space, read_through_core(&store, row, oid, blob_tid)) {
                (_, ZoeError::Format(_)) => {}
                // A read of a text delta gives `CorruptText` for every
                // frame that fails (ADR 0060): never data.
                (
                    KeySpace::TextDeltas,
                    ZoeError::CorruptText {
                        catalog: Oid(1), ..
                    },
                ) => {}
                (space, other) => panic!("{space:?} with the flag {flag:#04x}: {other:?}"),
            }
        }
    }
}

#[test]
fn a_frame_of_another_branch_is_a_damaged_frame_of_its_key_space() {
    let vfs = MemVfs::new();
    let (rows, oid, first, blob_tid) = rows(&vfs);
    let store = Store::open_vfs(vfs.clone()).unwrap();
    for row in &rows {
        let frame = read_row(&store, &row.target);
        let other = with_header(row.space, &row.key, &frame, 4, &7u32.to_le_bytes());
        assert_eq!(
            decode_frame(row.space, &row.key, &other),
            Err(FrameError::Branch(7)),
            "{:?}",
            row.space
        );
        write_row(&store, &row.target, &other);
    }
    drop(store);
    let store = Store::open_vfs(vfs).unwrap();
    for row in &rows {
        let error = read_through_core(&store, row, oid, blob_tid);
        let damaged = match row.space {
            KeySpace::Records => {
                matches!(error, ZoeError::CorruptRecord { oid: o, tid } if o == oid && tid == first)
            }
            KeySpace::Blobs => {
                matches!(error, ZoeError::CorruptBlob { oid: o, tid } if o == oid && tid == blob_tid)
            }
            KeySpace::Txns => matches!(error, ZoeError::CorruptTxn { tid } if tid == first),
            KeySpace::Sequences => {
                matches!(&error, ZoeError::CorruptSequence { name } if name == "intids")
            }
            KeySpace::KvDurable => {
                matches!(&error, ZoeError::CorruptKv { name, .. } if name == "registry")
            }
            KeySpace::TextDeltas => {
                matches!(error, ZoeError::CorruptText { catalog, .. } if catalog == Oid(1))
            }
            other => panic!("{other:?}"),
        };
        assert!(damaged, "{:?}: {error:?}", row.space);
    }
}

#[test]
fn an_intent_file_of_another_branch_or_with_a_flag_fails_the_writer_open() {
    for (at, bytes, text) in [
        (4, &7u32.to_le_bytes()[..], "branch id is 7"),
        (1, &[FLAG_SEALED][..], "header byte 1"),
    ] {
        let vfs = MemVfs::new();
        let store = Store::open_vfs(vfs.clone()).unwrap();
        let oid = new_oid(&store);
        let mut file = store.new_blob_file().unwrap();
        file.write_all(b"the bytes of a blob").unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store_blob(oid, Tid::ZERO, PICKLE, file).unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        drop(store);
        // The intent file of a later tid, which names the oid.
        let later = Tid(tid.0 + 1);
        let key = txn_key(later);
        let intent = encode_frame(
            KeySpace::Intents,
            &key,
            MAIN_BRANCH,
            Tid::ZERO,
            &oid.0.to_be_bytes(),
        );
        let intent = with_header(KeySpace::Intents, &key, &intent, at, bytes);
        let file = vfs.file(&format!("blobs/tmp/0x{:016x}.intent", later.0));
        file.write(0, &intent).unwrap();
        file.sync_data().unwrap();
        match Store::open_vfs(vfs.clone()) {
            Err(ZoeError::Format(message)) => assert!(message.contains(text), "{message}"),
            other => panic!("{:?}", other.err()),
        }
        // The refused open keeps the intent file.
        let names = vfs.names();
        assert!(
            names.iter().any(|name| name.ends_with(".intent")),
            "{names:?}"
        );
    }
}

#[test]
fn an_op_of_format_5_in_the_log_fails_every_open_that_reads_it() {
    let key = outbox::message_key(outbox::MessageKey {
        topic: "events",
        tid: Tid(1),
        index: 0,
    })
    .unwrap();
    let frame = encode_frame(KeySpace::Outbox, &key, MAIN_BRANCH, Tid::ZERO, b"message");
    // This build reads the ops of the marks: an op whose key does not parse
    // breaks a rule of the format.
    let mark = b"\x08a reader".to_vec();
    let mark_frame = encode_frame(
        KeySpace::PackMarks,
        &mark,
        MAIN_BRANCH,
        Tid::ZERO,
        &window::encode_mark(Tid(1)),
    );
    let ops = [
        (testing::log_op(10, &key, Some(&frame)), "the outbox"),
        (testing::log_op(11, &mark, Some(&mark_frame)), "the marks"),
        (testing::log_op(12, &mark, None), "the marks"),
    ];
    for (n, (op, mechanism)) in ops.into_iter().enumerate() {
        let vfs = MemVfs::new();
        let store = Store::open_full(vfs.clone(), SystemClock, held()).unwrap();
        let oid = new_oid(&store);
        commit(&store, oid, Tid::ZERO, PICKLE);
        assert!(store.backlog_bytes() > 0);
        // A crash: the log holds the commit, and no close folds it.
        let image = vfs.crash_now(|_| 0);
        drop(store);
        testing::add_log_op(&image, &op).unwrap();

        let dir = testing::fresh_dir(&format!("format-5-op-{n}"));
        write_tree(&image, &dir);
        match Store::open_read_only_repairing(&dir, Options::default()) {
            Err(ZoeError::Format(text)) => assert!(text.contains(mechanism), "{text}"),
            other => panic!("{:?}", other.err()),
        }
        match Store::open_vfs(image) {
            Err(ZoeError::Format(text)) => assert!(text.contains(mechanism), "{text}"),
            other => panic!("{:?}", other.err()),
        }
    }
}

#[test]
fn the_format_of_a_store_names_what_it_holds() {
    let declaration = |held: Held, name: &str| -> Declared {
        declared::ROWS
            .iter()
            .chain([&declared::MARKER])
            .chain(declared::TABLES.iter().map(|(table, _)| table))
            .copied()
            .find(|declared| declared.held == held && declared.name == name)
            .unwrap()
    };
    let refusal = declaration(Held::Row, "fork_base").refusal();
    assert_eq!(
        refusal,
        "the store holds the row `fork_base` of `meta`, a declaration of ZOE format 5, \
         and this build does not have forks"
    );
    assert!(
        declaration(Held::Table, "pack_kept")
            .refusal()
            .contains("the table `pack_kept`")
    );
    assert!(
        declaration(Held::Marker, "marker")
            .refusal()
            .contains("an ephemeral marker in `kv_ephemeral`")
    );
}
