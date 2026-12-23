//! Acceptance test of `ZOE format 7` (ADR 0075, section "What format 7
//! declares"): the identity of a store and the rows of a pair of servers.
//!
//! - The rows `identity`, `terms`, `standby` and `solo` have the bytes that
//!   ADR 0075 gives them. A value of another form does not decode.
//! - A new store holds the row `identity`, 16 random bytes, and none of the
//!   other rows. A fork gets its own identity, and so does a store whose
//!   pack is reverted. `Store::renew_identity`, the work of
//!   `zoe new-identity`, gives another one.
//! - A store without the row `identity`, a damaged value of each row, and
//!   an unknown format name fail every kind of open with `Format`. The
//!   message names the row or the format. The read-only opens change no
//!   byte.
//! - A writer open of a store with the row `standby` fails with `Standby`,
//!   and the message names the way out. `Options::open_standby` opens it,
//!   and so does each read-only open.
//! - The first copy, a promotion and a leader without its standby each
//!   change the rows in one write: a crash leaves the rows of before or
//!   the rows of after.
//! - The blob directory holds the identity in the file `.identity`, as 32
//!   hexadecimal digits. A writer open writes a missing file, keeps a file
//!   with the identity of the store, and refuses another identity with
//!   `ForeignBlobDir`: also for a store without a blob record, and for a
//!   copy of a store after `zoe new-identity`. It writes no file into a
//!   directory that the check of ADR 0023 refuses.
//! - A crash during a change of the identity leaves a store that opens for
//!   writes with its blob directory, and that takes a new identity again.
//!
//! `tests/format_migration.rs` tests the move of the older formats.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use common::blobs::{commit_blob, read_blob};
use common::files::{file_bytes, tree};
use common::pickles::PICKLE;
use common::stores::{READ_ONLY, held_options, retention};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use zoe_core::testing::format::{FORMAT_NAME, pair};
use zoe_core::testing::{self, commit, fresh_dir, new_oid};
use zoe_core::vfs::{MemVfs, Vfs};
use zoe_core::{
    Identity, Migrated, Oid, Options, Standby, Store, SystemClock, Term, Tid, ZoeError,
};

/// The file of the identity in the blob directory of a store in memory.
const IDENTITY_FILE: &str = "blobs/.identity";

const LEADER: [u8; 16] = [
    0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
];

/// Return the rows of `meta` that format 7 adds, of the store in `dir`,
/// which no process holds.
fn stored_rows(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let db = redb::Builder::new()
        .open_read_only(dir.join("zoe.redb"))
        .unwrap();
    let txn = db.begin_read().unwrap();
    let meta = txn
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .unwrap();
    [pair::IDENTITY, pair::TERMS, pair::STANDBY, pair::SOLO]
        .into_iter()
        .filter_map(|row| Some((row.to_owned(), meta.get(row).unwrap()?.value().to_vec())))
        .collect()
}

/// The options of a store with the blob directory `blobs`.
fn with_blobs(blobs: &Path) -> Options {
    Options {
        blob_dir: Some(blobs.to_path_buf()),
        ..Options::default()
    }
}

/// The options of the server that opens a standby for writes.
fn standby_options() -> Options {
    Options {
        open_standby: true,
        ..Options::default()
    }
}

/// Open the store in `dir` with the blob directory `blobs`, commit one blob
/// and close it. Return the identity and the blob.
fn write_store(dir: &Path, blobs: &Path) -> (Identity, Oid, Tid) {
    let store = Store::open_with(dir, with_blobs(blobs)).unwrap();
    let oid = new_oid(&store);
    let tid = commit_blob(&store, oid, Tid::ZERO, b"the bytes of a blob");
    (store.identity(), oid, tid)
}

/// Copy the files of `from` to the new directory `to`.
fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let target = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_tree(&path, &target);
        } else {
            fs::copy(&path, &target).unwrap();
        }
    }
}

/// Check that a writer open of the store in `dir` refuses the blob
/// directory `blobs` as the one of another store, that `check_blob_dir` of
/// a read-only open does so too, and that no byte of the directory changes.
fn refuses_blobs(dir: &Path, blobs: &Path) {
    let before = tree(blobs);
    let is_refusal = |error: ZoeError| {
        let text = error.to_string();
        assert!(text.contains(".identity"), "{text}");
        matches!(error, ZoeError::ForeignBlobDir { path } if path == blobs)
    };
    for _ in 0..2 {
        let result = Store::open_with(dir, with_blobs(blobs));
        assert!(is_refusal(result.err().expect("the open refuses it")));
    }
    let store = Store::open_read_only_with(dir, with_blobs(blobs)).unwrap();
    assert!(is_refusal(store.check_blob_dir().unwrap_err()));
    assert!(
        tree(blobs) == before,
        "a refused open changed the directory"
    );
}

/// Check that the blob directory in `vfs` holds the identity of `store`.
fn check_file(store: &Store, vfs: &MemVfs) {
    let identity = store.identity().to_string();
    assert_eq!(file_bytes(vfs, IDENTITY_FILE), identity.as_bytes());
}

#[test]
fn the_rows_have_the_bytes_of_the_decision() {
    assert_eq!(FORMAT_NAME, b"ZOE format 7");
    assert_eq!(
        [pair::IDENTITY, pair::TERMS, pair::STANDBY, pair::SOLO],
        ["identity", "terms", "standby", "solo"]
    );

    // The identity: 16 bytes, and 32 lowercase hexadecimal digits as text.
    let identity = Identity::from_bytes(LEADER);
    let text = "00112233445566778899aabbccddeeff";
    assert_eq!(identity.as_bytes(), &LEADER);
    assert_eq!(identity.to_string(), text);
    assert_eq!(text.parse::<Identity>().unwrap(), identity);
    assert_eq!(pair::decode_identity(&LEADER), Some(identity));
    for value in [&LEADER[..15], &[&LEADER[..], &[0]].concat(), &[]] {
        assert_eq!(pair::decode_identity(value), None, "{value:?}");
    }
    for text in ["", &text[1..], &format!("{text}0"), &text.replace('f', "g")] {
        let error = text.parse::<Identity>().unwrap_err();
        assert!(matches!(error, ZoeError::Format(_)), "{error}");
    }
    let signed = format!("+{}", &text[1..]);
    assert!(signed.parse::<Identity>().is_err());

    // The terms: the term, then the last tid before it, 8 bytes each,
    // big-endian.
    let term = |term, before| Term {
        term,
        before: Tid(before),
    };
    let terms = [
        term(1, 0),
        term(2, 0x0102_0304_0506_0708),
        term(300, u64::MAX),
    ];
    let value = [
        [0, 0, 0, 0, 0, 0, 0, 1],
        [0, 0, 0, 0, 0, 0, 0, 0],
        [0, 0, 0, 0, 0, 0, 0, 2],
        [1, 2, 3, 4, 5, 6, 7, 8],
        [0, 0, 0, 0, 0, 0, 1, 0x2c],
        [0xff; 8],
    ]
    .concat();
    assert_eq!(pair::encode_terms(&terms), Some(value.clone()));
    assert_eq!(pair::decode_terms(&value), Some(terms.to_vec()));
    // A store without a term has no row.
    assert_eq!(pair::encode_terms(&[]), None);
    let damaged = [
        Vec::new(),
        value[..8].to_vec(),
        value[..value.len() - 1].to_vec(),
        pair::encode_terms(&[term(0, 1)]).unwrap(),
        pair::encode_terms(&[term(2, 1), term(2, 5)]).unwrap(),
        pair::encode_terms(&[term(2, 1), term(1, 5)]).unwrap(),
        pair::encode_terms(&[term(1, 5), term(2, 4)]).unwrap(),
    ];
    for value in damaged {
        assert_eq!(pair::decode_terms(&value), None, "{value:?}");
    }

    // The standby: 1 while the first copy is not complete, 2 after it.
    for (state, value) in [(Standby::Copying, [1]), (Standby::Complete, [2])] {
        assert_eq!(pair::encode_standby(state), value);
        assert_eq!(pair::decode_standby(&value), Some(state));
    }
    for value in [&[][..], &[0], &[3], &[1, 0]] {
        assert_eq!(pair::decode_standby(value), None, "{value:?}");
    }

    // The leader without its standby: the last tid that the standby
    // confirmed.
    let value = [1, 2, 3, 4, 5, 6, 7, 8];
    assert_eq!(pair::encode_solo(Tid(0x0102_0304_0506_0708)), value);
    assert_eq!(pair::decode_solo(&value), Some(Tid(0x0102_0304_0506_0708)));
    for value in [&value[..7], &[&value[..], &[0]].concat(), &[]] {
        assert_eq!(pair::decode_solo(value), None, "{value:?}");
    }
}

#[test]
fn a_new_store_holds_its_identity_and_no_other_row() {
    let dir = fresh_dir("format-7-new");
    let store = Store::open(&dir).unwrap();
    let identity = store.identity();
    assert!(store.terms().is_empty());
    assert_eq!((store.standby(), store.solo()), (None, None));
    drop(store);
    let rows = BTreeMap::from([("identity".to_owned(), identity.as_bytes().to_vec())]);
    assert_eq!(stored_rows(&dir), rows);
    // The open of a store without a blob creates no blob directory.
    assert!(!dir.join("blobs").exists());

    // The first blob writes the identity into the blob directory.
    let store = Store::open(&dir).unwrap();
    assert_eq!(store.identity(), identity);
    let oid = new_oid(&store);
    commit_blob(&store, oid, Tid::ZERO, b"the bytes of a blob");
    let file = fs::read(dir.join("blobs/.identity")).unwrap();
    assert_eq!(file, identity.to_string().as_bytes());
    drop(store);
    for (kind, open) in READ_ONLY {
        let store = open(&dir).unwrap();
        assert_eq!(store.identity(), identity, "{kind}");
        store.check_blob_dir().unwrap();
    }

    let other = Store::open_vfs(MemVfs::new()).unwrap();
    assert_ne!(other.identity(), identity);
}

#[test]
fn a_damaged_row_fails_every_open_and_names_itself() {
    let damaged: [(&str, Option<&[u8]>); 10] = [
        (pair::IDENTITY, None),
        (pair::IDENTITY, Some(&[7; 15])),
        (pair::IDENTITY, Some(b"")),
        (pair::TERMS, Some(b"")),
        (pair::TERMS, Some(&[1; 8])),
        (pair::TERMS, Some(&[0; 16])),
        (pair::STANDBY, Some(&[0])),
        (pair::STANDBY, Some(&[1, 1])),
        (pair::SOLO, Some(b"")),
        (pair::SOLO, Some(&[0; 9])),
    ];
    let dir = fresh_dir("format-7-damaged");
    for (row, value) in damaged {
        let _ = fs::remove_dir_all(&dir);
        {
            let store = Store::open(&dir).unwrap();
            let oid = new_oid(&store);
            commit(&store, oid, Tid::ZERO, PICKLE);
            match value {
                Some(value) => testing::write_meta(&store, row, value).unwrap(),
                None => testing::remove_meta(&store, row).unwrap(),
            }
        }
        let refusal = |kind: &str, result: zoe_core::Result<Store>| match result {
            Err(ZoeError::Format(text)) => {
                assert!(text.contains(&format!("`{row}`")), "{kind}: {text}");
            }
            Err(error) => panic!("{kind}: {row} {value:?}: {error}"),
            Ok(_) => panic!("{kind}: a store with {row} {value:?} opened"),
        };
        let before = tree(&dir);
        for (kind, open) in READ_ONLY {
            refusal(kind, open(&dir));
        }
        assert!(tree(&dir) == before, "a read-only open changed a byte");
        // A refused open creates no log.
        let _ = fs::remove_dir_all(dir.join("wal"));
        refusal("writer", Store::open(&dir));
        refusal("standby", Store::open_with(&dir, standby_options()));
        assert!(!dir.join("wal").exists(), "a refused open created the log");
    }
}

#[test]
fn an_unknown_format_name_fails_every_open() {
    let dir = fresh_dir("format-7-unknown");
    let store = Store::open(&dir).unwrap();
    testing::write_meta(&store, "format", b"ZOE format 8").unwrap();
    drop(store);
    let refusal = |result: zoe_core::Result<Store>| {
        assert!(matches!(result, Err(ZoeError::Format(text)) if text == "ZOE format 8"));
    };
    for (_, open) in READ_ONLY {
        refusal(open(&dir));
    }
    refusal(Store::open(&dir));
    assert!(matches!(Store::migrate(&dir), Err(ZoeError::Format(_))));
}

#[test]
fn a_standby_opens_for_writes_only_with_its_option() {
    let dir = fresh_dir("format-7-standby");
    let leader = Identity::from_bytes(LEADER);
    let terms = [Term {
        term: 1,
        before: Tid::ZERO,
    }];
    for state in [Standby::Copying, Standby::Complete] {
        let store = Store::open_with(&dir, standby_options()).unwrap();
        store.set_standby(state, leader, &terms).unwrap();
        drop(store);
        let rows = BTreeMap::from([
            ("identity".to_owned(), LEADER.to_vec()),
            ("terms".to_owned(), pair::encode_terms(&terms).unwrap()),
            ("standby".to_owned(), vec![state as u8]),
        ]);
        assert_eq!(stored_rows(&dir), rows);

        // A refused open creates no log.
        let _ = fs::remove_dir_all(dir.join("wal"));
        for _ in 0..2 {
            let error = Store::open(&dir).err().expect("the open refuses it");
            assert!(matches!(error, ZoeError::Standby), "{error}");
            let text = error.to_string();
            assert!(text.contains("zoe admin promote"), "{text}");
            assert!(!dir.join("wal").exists(), "a refused open created the log");
        }
        for (kind, open) in READ_ONLY {
            let store = open(&dir).unwrap();
            assert_eq!(store.standby(), Some(state), "{kind}");
            assert_eq!(store.identity(), leader, "{kind}");
            assert_eq!(store.terms(), terms, "{kind}");
        }
        assert_eq!(stored_rows(&dir), rows);
        // The store has the format of this build.
        assert_eq!(Store::migrate(&dir).unwrap(), Migrated::Current);
    }

    // The option opens the standby, and the store takes commits.
    let store = Store::open_with(&dir, standby_options()).unwrap();
    let oid = new_oid(&store);
    let tid = commit(&store, oid, Tid::ZERO, PICKLE);
    // A promotion removes the row, and each open for writes takes the
    // store again.
    let second = Term {
        term: 2,
        before: tid,
    };
    assert_eq!(store.promote(2).unwrap(), second);
    drop(store);
    let store = Store::open(&dir).unwrap();
    assert_eq!(store.standby(), None);
    assert_eq!(store.identity(), leader);
    assert_eq!(store.terms(), [terms[0], second]);
    assert_eq!(store.load(oid).unwrap(), (PICKLE.to_vec(), tid));
}

/// Tell if `result` is a `Protocol` error.
fn is_protocol<T>(result: zoe_core::Result<T>) -> bool {
    matches!(result, Err(ZoeError::Protocol(_)))
}

#[test]
fn the_writes_of_the_rows_refuse_what_the_format_does_not_hold() {
    let dir = fresh_dir("format-7-writes");
    let store = Store::open(&dir).unwrap();
    let own = store.identity();
    let oid = new_oid(&store);
    let t1 = commit(&store, oid, Tid::ZERO, PICKLE);

    // A leader without its standby.
    assert!(is_protocol(store.set_solo(Some(Tid(t1.0 + 1)))));
    assert_eq!(store.solo(), None);
    store.set_solo(Some(t1)).unwrap();
    assert_eq!(store.solo(), Some(t1));
    drop(store);
    assert_eq!(stored_rows(&dir)["solo"], pair::encode_solo(t1));
    let store = Store::open(&dir).unwrap();
    assert_eq!(store.solo(), Some(t1));
    // The write waits for no fold: the log keeps its commits.
    drop(store);
    let store = Store::open_with(&dir, held_options()).unwrap();
    let t2 = commit(&store, oid, t1, PICKLE);
    let backlog = store.backlog_bytes();
    assert!(backlog > 0);
    store.set_solo(None).unwrap();
    assert_eq!(store.backlog_bytes(), backlog);
    assert_eq!(store.solo(), None);

    // The terms rise.
    assert!(is_protocol(store.promote(0)));
    let first = Term {
        term: 1,
        before: t2,
    };
    assert_eq!(store.promote(1).unwrap(), first);
    assert!(is_protocol(store.promote(1)));
    assert_eq!(store.terms(), [first]);

    // A store with transactions takes no other identity.
    let leader = Identity::from_bytes(LEADER);
    assert!(is_protocol(store.set_standby(
        Standby::Copying,
        leader,
        &[first]
    )));
    assert!(is_protocol(store.set_standby(
        Standby::Copying,
        own,
        &[first, first]
    )));
    assert_eq!(store.standby(), None);

    // A standby does not acknowledge alone, and is promoted only after its
    // first copy.
    store.set_solo(Some(t1)).unwrap();
    store.set_standby(Standby::Copying, own, &[first]).unwrap();
    assert_eq!(store.solo(), None);
    assert!(is_protocol(store.set_solo(Some(t1))));
    assert!(is_protocol(store.promote(2)));
    store.set_standby(Standby::Complete, own, &[first]).unwrap();
    store.promote(2).unwrap();
    drop(store);
    let rows = stored_rows(&dir);
    assert_eq!(rows.keys().collect::<Vec<_>>(), ["identity", "terms"]);

    // A read-only store writes no row.
    let store = Store::open_read_only(&dir).unwrap();
    assert!(matches!(store.renew_identity(), Err(ZoeError::ReadOnly)));
    assert!(matches!(store.promote(3), Err(ZoeError::ReadOnly)));
    assert!(matches!(store.set_solo(None), Err(ZoeError::ReadOnly)));
}

/// The rows of `store`, through its API.
type Rows = (Identity, Vec<Term>, Option<Standby>, Option<Tid>);

/// A call that changes the rows.
type Step = &'static dyn Fn(&Store) -> zoe_core::Result<()>;

fn rows_of(store: &Store) -> Rows {
    (
        store.identity(),
        store.terms(),
        store.standby(),
        store.solo(),
    )
}

#[test]
fn a_crash_leaves_the_rows_of_before_or_the_rows_of_after() {
    let vfs = MemVfs::new();
    let open = |vfs: &MemVfs| Store::open_full(vfs.clone(), SystemClock, standby_options());
    let store = open(&vfs).unwrap();
    let mut states = vec![rows_of(&store)];
    let steps: [Step; 6] = [
        &|store| store.set_standby(Standby::Copying, Identity::from_bytes(LEADER), &[]),
        &|store| store.set_standby(Standby::Complete, Identity::from_bytes(LEADER), &[]),
        &|store| store.promote(1).map(|_| ()),
        &|store| store.set_solo(Some(Tid::ZERO)),
        &|store| store.set_solo(None),
        &|store| store.promote(2).map(|_| ()),
    ];
    vfs.mark("0");
    for (index, step) in steps.iter().enumerate() {
        step(&store).unwrap();
        states.push(rows_of(&store));
        vfs.mark(&(index + 1).to_string());
    }
    drop(store);

    let mut seen = vec![false; states.len()];
    let images = vfs.crash_images();
    for image in images.iter().filter(|image| image.is_after("0")) {
        // The steps that returned before the crash.
        let done = (0..states.len())
            .rev()
            .find(|step| image.is_after(&step.to_string()))
            .unwrap();
        let rows = rows_of(&open(&image.vfs()).unwrap());
        let found = (done..states.len().min(done + 2))
            .find(|&step| states[step] == rows)
            .unwrap_or_else(|| panic!("{image:?}: {rows:?} after the step {done}"));
        seen[found] = true;
    }
    assert!(seen.iter().all(|&seen| seen), "{seen:?}");
}

#[test]
fn a_writer_open_writes_a_missing_identity_and_keeps_its_own() {
    let dir = fresh_dir("format-7-blobs-missing");
    let blobs = dir.join("blobs");
    let (identity, oid, tid) = write_store(&dir, &blobs);
    let file = blobs.join(".identity");
    let text = identity.to_string();
    assert_eq!(fs::read_to_string(&file).unwrap(), text);

    // The same identity.
    let before = tree(&blobs);
    drop(Store::open(&dir).unwrap());
    assert!(tree(&blobs) == before, "the open changed the directory");

    // A missing file. A read-only open writes nothing.
    fs::remove_file(&file).unwrap();
    for (kind, open) in READ_ONLY {
        open(&dir).unwrap().check_blob_dir().unwrap();
        assert!(!file.exists(), "{kind}");
    }
    let store = Store::open(&dir).unwrap();
    assert_eq!(fs::read_to_string(&file).unwrap(), text);
    assert_eq!(read_blob(&store, oid, tid), b"the bytes of a blob");
    drop(store);
    assert!(tree(&blobs) == before, "the open left another file");
}

#[test]
fn a_file_that_is_no_identity_fails_the_writer_open_and_names_the_way_out() {
    let dir = fresh_dir("format-7-blobs-malformed");
    let blobs = dir.join("blobs");
    write_store(&dir, &blobs);
    for text in ["", "bushy", "00112233445566778899aabbccddeef"] {
        fs::write(blobs.join(".identity"), text).unwrap();
        let before = tree(&blobs);
        match Store::open(&dir) {
            Err(ZoeError::Format(message)) => {
                assert!(message.contains(".identity"), "{message}");
                assert!(message.contains("remove the file"), "{message}");
            }
            Err(error) => panic!("{text:?}: {error}"),
            Ok(_) => panic!("the directory with {text:?} opened"),
        }
        assert!(tree(&blobs) == before, "the refused open changed a file");
    }
    fs::remove_file(blobs.join(".identity")).unwrap();
    Store::open(&dir).unwrap();
}

#[test]
fn a_writer_open_refuses_the_directory_of_another_identity() {
    let root = fresh_dir("format-7-blobs-foreign");
    let path = |name: &str| -> PathBuf { root.join(name) };
    write_store(&path("a"), &path("a-blobs"));
    write_store(&path("b"), &path("b-blobs"));
    refuses_blobs(&path("a"), &path("b-blobs"));

    // A store without a blob record: the check of ADR 0023 passes it.
    let store = Store::open(path("c")).unwrap();
    let oid = new_oid(&store);
    commit(&store, oid, Tid::ZERO, PICKLE);
    drop(store);
    refuses_blobs(&path("c"), &path("a-blobs"));
    // A new store.
    let before = tree(&path("a-blobs"));
    let result = Store::open_with(path("d"), with_blobs(&path("a-blobs")));
    assert!(matches!(result, Err(ZoeError::ForeignBlobDir { .. })));
    assert!(tree(&path("a-blobs")) == before);

    // Each store still opens with its own directory.
    drop(Store::open_with(path("a"), with_blobs(&path("a-blobs"))).unwrap());
    drop(Store::open_with(path("b"), with_blobs(&path("b-blobs"))).unwrap());
}

#[test]
fn a_directory_that_the_check_of_the_owner_refuses_gets_no_identity() {
    let root = fresh_dir("format-7-blobs-owner");
    let path = |name: &str| -> PathBuf { root.join(name) };
    write_store(&path("a"), &path("a-blobs"));
    let store = Store::open_with(path("b"), with_blobs(&path("b-blobs"))).unwrap();
    for _ in 0..3 {
        new_oid(&store);
    }
    let oid = new_oid(&store);
    commit_blob(&store, oid, Tid::ZERO, b"the bytes of another blob");
    drop(store);
    // A blob directory of an older format has no identity.
    fs::remove_file(path("b-blobs").join(".identity")).unwrap();
    refuses_blobs(&path("a"), &path("b-blobs"));
    assert!(!path("b-blobs").join(".identity").exists());
}

#[test]
fn a_copy_with_its_own_identity_does_not_take_the_directory_of_the_original() {
    let root = fresh_dir("format-7-blobs-copy");
    let (original, copy) = (root.join("original"), root.join("copy"));
    let (identity, oid, tid) = write_store(&original, &original.join("blobs"));
    copy_tree(&original, &copy);

    // The copy has the identity of the original.
    let store = Store::open(&copy).unwrap();
    assert_eq!(store.identity(), identity);
    let renewed = store.renew_identity().unwrap();
    assert_ne!(renewed, identity);
    assert_eq!(store.identity(), renewed);
    drop(store);
    assert_eq!(stored_rows(&copy)["identity"], renewed.as_bytes());
    let file = fs::read(copy.join("blobs/.identity")).unwrap();
    assert_eq!(file, renewed.to_string().as_bytes());

    // Neither store takes the directory of the other, and each opens with
    // its own.
    refuses_blobs(&copy, &original.join("blobs"));
    refuses_blobs(&original, &copy.join("blobs"));
    for (dir, identity) in [(&copy, renewed), (&original, identity)] {
        let store = Store::open(dir).unwrap();
        assert_eq!(store.identity(), identity);
        assert_eq!(read_blob(&store, oid, tid), b"the bytes of a blob");
    }
}

#[test]
fn a_new_identity_of_a_store_without_a_blob_directory_creates_none() {
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    let identity = store.renew_identity().unwrap();
    assert!(!Vfs::exists(&vfs, "blobs").unwrap());
    // The first blob writes the new identity.
    let oid = new_oid(&store);
    commit_blob(&store, oid, Tid::ZERO, b"the bytes of a blob");
    assert_eq!(store.identity(), identity);
    check_file(&store, &vfs);
}

#[test]
fn a_crash_during_a_change_of_the_identity_leaves_a_store_that_opens() {
    let vfs = MemVfs::new();
    let store = Store::open_vfs(vfs.clone()).unwrap();
    let oid = new_oid(&store);
    let tid = commit_blob(&store, oid, Tid::ZERO, b"the bytes of a blob");
    let old = store.identity();
    vfs.mark("changing");
    let new = store.renew_identity().unwrap();
    vfs.mark("changed");
    drop(store);

    let (mut olds, mut news, mut missing) = (0, 0, 0);
    let images = vfs.crash_images();
    for image in images.iter().filter(|image| image.is_after("changing")) {
        let image_vfs = image.vfs();
        missing += usize::from(!Vfs::exists(&image_vfs, IDENTITY_FILE).unwrap());
        let store =
            Store::open_vfs(image_vfs.clone()).unwrap_or_else(|error| panic!("{image:?}: {error}"));
        let identity = store.identity();
        assert!(identity == old || identity == new, "{image:?}");
        assert!(identity == new || !image.is_after("changed"), "{image:?}");
        olds += usize::from(identity == old);
        news += usize::from(identity == new);
        check_file(&store, &image_vfs);
        assert_eq!(read_blob(&store, oid, tid), b"the bytes of a blob");
        // A second run of the command goes through.
        let again = store.renew_identity().unwrap();
        assert!(again != old && again != new, "{image:?}");
        check_file(&store, &image_vfs);
    }
    assert!(
        olds > 0 && news > 0 && missing > 0,
        "{olds} {news} {missing}"
    );
}

#[test]
fn a_fork_gets_its_own_identity() {
    let base = Store::open_vfs(MemVfs::new()).unwrap();
    let oid = new_oid(&base);
    commit(&base, oid, Tid::ZERO, PICKLE);
    base.promote(1).unwrap();
    let vfs = MemVfs::new();
    let fork = base
        .fork_in(vfs.clone(), SystemClock, Options::default())
        .unwrap();
    assert_ne!(fork.identity(), base.identity());
    assert!(fork.terms().is_empty());
    // The blob directory of the fork is its own.
    let blob = new_oid(&fork);
    commit_blob(&fork, blob, Tid::ZERO, b"the bytes of a blob");
    check_file(&fork, &vfs);
}

/// Write a store in `vfs` with a blob and with a pack that opened a
/// retention window. Return the store and the old revision that the pack
/// moved into the window.
fn packed(vfs: &MemVfs) -> (Store, Oid, Tid) {
    let store = Store::open_full(vfs.clone(), SystemClock, retention(1)).unwrap();
    let blob = new_oid(&store);
    commit_blob(&store, blob, Tid::ZERO, b"the bytes of a blob");
    let oid = new_oid(&store);
    let t1 = commit(&store, oid, Tid::ZERO, PICKLE);
    let t2 = commit(&store, oid, t1, PICKLE);
    let identity = store.identity();
    store.pack(t2).unwrap();
    // A pack keeps the identity.
    assert_eq!(store.identity(), identity);
    assert!(store.load_serial(oid, t1).is_err());
    (store, oid, t1)
}

#[test]
fn a_revert_of_a_pack_gives_a_new_identity() {
    let vfs = MemVfs::new();
    let (store, oid, t1) = packed(&vfs);
    let identity = store.identity();
    store.pack_revert().unwrap();
    let reverted = store.identity();
    assert_ne!(reverted, identity);
    assert_eq!(store.load_serial(oid, t1).unwrap(), PICKLE);
    check_file(&store, &vfs);
    // A revert without a window changes nothing.
    assert!(store.pack_revert().is_err());
    assert_eq!(store.identity(), reverted);
    drop(store);
    let store = Store::open_vfs(vfs.clone()).unwrap();
    assert_eq!(store.identity(), reverted);
    check_file(&store, &vfs);
}

#[test]
fn a_crash_during_a_revert_leaves_the_window_or_the_new_identity() {
    let vfs = MemVfs::new();
    let (store, _, _) = packed(&vfs);
    let identity = store.identity();
    vfs.mark("reverting");
    store.pack_revert_in_batches(1).unwrap();
    vfs.mark("reverted");
    drop(store);

    let (mut open, mut done) = (0, 0);
    let images = vfs.crash_images();
    for image in images.iter().filter(|image| image.is_after("reverting")) {
        let image_vfs = image.vfs();
        // A store whose revert started opens only for the revert.
        let options = Options {
            pack_revert: true,
            ..retention(1)
        };
        let store = Store::open_full(image_vfs.clone(), SystemClock, options)
            .unwrap_or_else(|error| panic!("{image:?}: {error}"));
        check_file(&store, &image_vfs);
        if store.pack_windows().unwrap().is_empty() {
            assert_ne!(store.identity(), identity, "{image:?}");
            done += 1;
        } else {
            assert_eq!(store.identity(), identity, "{image:?}");
            assert!(!image.is_after("reverted"), "{image:?}");
            store.pack_revert().unwrap();
            assert_ne!(store.identity(), identity, "{image:?}");
            check_file(&store, &image_vfs);
            open += 1;
        }
    }
    assert!(open > 0 && done > 0, "{open} {done}");
}

#[test]
fn an_identity_with_a_line_end_opens() {
    let dir = fresh_dir("format-7-blobs-line-end");
    let blobs = dir.join("blobs");
    let (identity, _, _) = write_store(&dir, &blobs);
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(blobs.join(".identity"))
        .unwrap();
    file.write_all(b"\n").unwrap();
    drop(file);
    assert_eq!(Store::open(&dir).unwrap().identity(), identity);
}
