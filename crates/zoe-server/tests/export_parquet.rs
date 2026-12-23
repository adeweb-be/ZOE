//! Acceptance test of `zoe export --parquet` (F25).
//!
//! `zoe export --parquet FILE --path STORE --class CLASS --attribute
//! NAME...` writes one Parquet file with one row for each current record
//! of the class, as of the last tid or of `--as-of TID`, and one column
//! for each named attribute after the columns `oid` and `tid`. It reads
//! the records through zoe-pickle, with no Python.
//!
//! - `oid`, `tid` and a column of persistent references are unsigned
//!   64-bit integers. An attribute column has one type: boolean, 64-bit
//!   integer, double, text, bytes or timestamp. A naive `datetime` is a
//!   timestamp that is not adjusted to UTC; an aware `datetime` and a Zope
//!   `DateTime` are timestamps adjusted to UTC.
//! - A column whose values have several types, or a value of another kind,
//!   is text that holds the JSON of Loupe for each value.
//! - `None` and a missing attribute are null.
//! - A record that does not decode is skipped and counted, and the command
//!   exits with 1.
//! - The command refuses a file in the directory of the store or in its
//!   blob directory, also through a symbolic link, and in those of each base
//!   below a fork.
//! - The store keeps its bytes, and neither the output nor the file holds
//!   an attribute that the command did not name, or a record of another
//!   class.

use std::fs::File;
use std::io::Write;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use parquet::basic::{LogicalType, Repetition, TimeUnit, Type as Physical};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::Field;
use zoe_core::{Oid, Options, Store, Tid};
use zoe_pickle::testing;

mod common;

use common::files::files as files_of;
use common::{assert_exit, fresh_dir, open_store, s, spawn_lock, zoe};

const ITEM: &str = "fixture.items.Item";

/// The attributes that the tests name, in the order of the columns.
const NAMED: [&str; 13] = [
    "flag", "count", "ratio", "title", "data", "when", "stamp", "moment", "target", "tags",
    "mixed", "big", "missing",
];

/// The texts that only an attribute that no test names, and a record of
/// another class, hold.
const MARKS: [&str; 3] = ["secret", "SECRET-MARK", "OTHER-MARK"];

const T1: Tid = Tid(0x0100);
const T2: Tid = Tid(0x0200);
const T3: Tid = Tid(0x0300);

/// 2024-01-02 03:04:05 UTC, in microseconds since the epoch.
const INSTANT: i64 = 1_704_164_645_000_000;

// ---------------------------------------------------------------------
// The pickles of the records, written by hand.

/// A value of a state pickle: the opcodes that push it.
struct V(Vec<u8>);

fn none() -> V {
    V(b"N".to_vec())
}

fn boolean(value: bool) -> V {
    V(if value { b"\x88" } else { b"\x89" }.to_vec())
}

/// An int: BININT when it fits 32 bits, else LONG1.
fn int(value: i128) -> V {
    if let Ok(small) = i32::try_from(value) {
        let mut out = b"J".to_vec();
        out.extend_from_slice(&small.to_le_bytes());
        return V(out);
    }
    let mut bytes = value.to_le_bytes().to_vec();
    // Keep the shortest two's complement form, as Python writes it.
    while bytes.len() > 1 {
        let last = bytes[bytes.len() - 1];
        let before = bytes[bytes.len() - 2];
        if (last == 0 && before & 0x80 == 0) || (last == 0xff && before & 0x80 != 0) {
            bytes.pop();
        } else {
            break;
        }
    }
    let mut out = vec![0x8a, bytes.len() as u8];
    out.extend_from_slice(&bytes);
    V(out)
}

fn float(value: f64) -> V {
    let mut out = b"G".to_vec();
    out.extend_from_slice(&value.to_be_bytes());
    V(out)
}

fn text(value: &str) -> V {
    V(testing::text(value))
}

fn bytes(value: &[u8]) -> V {
    let mut out = vec![b'C', value.len() as u8];
    out.extend_from_slice(value);
    V(out)
}

fn global(module: &str, name: &str) -> Vec<u8> {
    format!("c{module}\n{name}\n").into_bytes()
}

/// A list of `items`.
fn list(items: Vec<V>) -> V {
    let mut out = b"](".to_vec();
    for item in items {
        out.extend_from_slice(&item.0);
    }
    out.push(b'e');
    V(out)
}

/// A persistent reference to `oid`, of the class `fixture.items.Other`.
fn reference(oid: u64) -> V {
    let mut out = b"(C\x08".to_vec();
    out.extend_from_slice(&oid.to_be_bytes());
    out.extend_from_slice(&global("fixture.items", "Other"));
    out.extend_from_slice(b"tQ");
    V(out)
}

/// The ten bytes of the state of a `datetime`.
fn datetime_state(parts: [u32; 7]) -> Vec<u8> {
    let [year, month, day, hour, minute, second, micro] = parts;
    let mut out = vec![(year >> 8) as u8, year as u8];
    out.extend([month, day, hour, minute, second].map(|part| part as u8));
    out.extend_from_slice(&micro.to_be_bytes()[1..]);
    out
}

/// A naive `datetime`, as `datetime.__reduce_ex__(3)` pickles it.
fn naive(parts: [u32; 7]) -> V {
    let mut out = global("datetime", "datetime");
    out.extend_from_slice(&bytes(&datetime_state(parts)).0);
    out.extend_from_slice(b"\x85R");
    V(out)
}

/// An aware `datetime` with the `datetime.timezone` of `offset` seconds.
fn aware(parts: [u32; 7], offset: i128) -> V {
    let mut out = global("datetime", "datetime");
    out.extend_from_slice(&bytes(&datetime_state(parts)).0);
    out.extend_from_slice(&global("datetime", "timezone"));
    out.extend_from_slice(&global("datetime", "timedelta"));
    for part in [int(0), int(offset), int(0)] {
        out.extend_from_slice(&part.0);
    }
    out.extend_from_slice(b"\x87R\x85R\x86R");
    V(out)
}

/// A Zope `DateTime`, as its `__reduce_ex__(3)` pickles it: NEWOBJ, then
/// BUILD of `(_micros, _timezone_naive, _tz)`.
fn zope_datetime(micros: i64, zone: &str) -> V {
    let mut out = global("DateTime.DateTime", "DateTime");
    out.extend_from_slice(b")\x81");
    for part in [int(i128::from(micros)), boolean(false), text(zone)] {
        out.extend_from_slice(&part.0);
    }
    out.extend_from_slice(b"\x87b");
    V(out)
}

/// A record of `fixture.items.NAME` whose state is a dict of `items`.
fn record(name: &str, items: Vec<(&str, V)>) -> Vec<u8> {
    let mut out = b"\x80\x03".to_vec();
    out.extend_from_slice(&global("fixture.items", name));
    out.extend_from_slice(b".\x80\x03}(");
    for (key, value) in items {
        out.extend_from_slice(&text(key).0);
        out.extend_from_slice(&value.0);
    }
    out.extend_from_slice(b"u.");
    out
}

/// The first item: every kind of value.
fn first(count: i128) -> Vec<u8> {
    record(
        "Item",
        vec![
            ("flag", boolean(true)),
            ("count", int(count)),
            ("ratio", float(0.5)),
            ("title", text("first")),
            ("data", bytes(b"\x00\x01")),
            ("when", naive([2024, 1, 2, 3, 4, 5, 6])),
            ("stamp", zope_datetime(INSTANT, "UTC")),
            ("moment", aware([2024, 1, 2, 4, 4, 5, 0], 3600)),
            ("target", reference(3)),
            ("tags", list(vec![int(1), text("a")])),
            ("mixed", int(1)),
            ("big", int(1 << 70)),
            ("missing", none()),
            ("secret", text("SECRET-MARK")),
        ],
    )
}

/// The second item: other values, a str in `mixed`, and no `missing`.
fn second() -> Vec<u8> {
    record(
        "Item",
        vec![
            ("flag", boolean(false)),
            ("count", int(-9)),
            ("ratio", float(-2.25)),
            ("title", text("second")),
            ("data", bytes(b"")),
            ("when", naive([1999, 12, 31, 23, 59, 59, 999_999])),
            ("stamp", zope_datetime(INSTANT + 1, "GMT+1")),
            ("moment", aware([2024, 1, 2, 3, 4, 5, 0], 0)),
            ("target", reference(1)),
            ("tags", list(Vec::new())),
            ("mixed", text("text")),
            ("big", int(1)),
            ("secret", text("SECRET-MARK")),
        ],
    )
}

/// A transaction: its tid, and each oid with its record, or `None` for a
/// deletion.
type Commit = (Tid, Vec<(u64, Option<Vec<u8>>)>);

/// A store with the items 1 and 4 and an object of another class at
/// `T1`, the item 2 and a new revision of the item 1 at `T2`, and the
/// deletion of the item 4 at `T3`.
fn corpus(dir: &Path) {
    let store = open_store(dir);
    let other = record(
        "Other",
        vec![
            ("title", text("OTHER-MARK")),
            ("secret", text("SECRET-MARK")),
        ],
    );
    let commits: [Commit; 3] = [
        (
            T1,
            vec![(1, Some(first(7))), (3, Some(other)), (4, Some(first(40)))],
        ),
        (T2, vec![(1, Some(first(8))), (2, Some(second()))]),
        (T3, vec![(4, None)]),
    ];
    for (tid, records) in commits {
        let mut txn = store.tpc_begin_restore(tid, b"", b"", b"").unwrap();
        for (oid, data) in &records {
            txn.restore(Oid(*oid), data.as_deref()).unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
    }
}

// ---------------------------------------------------------------------
// The file.

/// A column of the file: its name, physical type, logical type and
/// repetition.
type Column = (String, Physical, Option<LogicalType>, Repetition);

/// Read the columns and the rows of the Parquet file `path` with the
/// `parquet` crate.
fn read(path: &Path) -> (Vec<Column>, Vec<Vec<(String, Field)>>) {
    let reader = SerializedFileReader::new(File::open(path).unwrap()).unwrap();
    let schema = reader.metadata().file_metadata().schema_descr();
    let columns = schema
        .columns()
        .iter()
        .map(|column| {
            (
                column.name().to_owned(),
                column.physical_type(),
                column.logical_type_ref().cloned(),
                column.self_type().get_basic_info().repetition(),
            )
        })
        .collect();
    let rows = reader
        .get_row_iter(None)
        .unwrap()
        .map(|row| row.unwrap().into_columns())
        .collect();
    (columns, rows)
}

/// Return the value of `name` in `row`.
fn get<'r>(row: &'r [(String, Field)], name: &str) -> &'r Field {
    &row.iter().find(|(column, _)| column == name).unwrap().1
}

/// Return the rows by their oid, in oid order, each with its tid.
fn by_oid(rows: &[Vec<(String, Field)>]) -> Vec<(u64, u64)> {
    let mut keys: Vec<(u64, u64)> = rows
        .iter()
        .map(|row| match (get(row, "oid"), get(row, "tid")) {
            (Field::ULong(oid), Field::ULong(tid)) => (*oid, *tid),
            other => panic!("oid and tid are not unsigned: {other:?}"),
        })
        .collect();
    keys.sort();
    keys
}

/// Return the row of `oid`.
fn row_of(rows: &[Vec<(String, Field)>], oid: u64) -> &[(String, Field)] {
    rows.iter()
        .find(|row| matches!(get(row, "oid"), Field::ULong(found) if *found == oid))
        .unwrap()
}

/// Return the JSON of the text `field`.
fn json(field: &Field) -> serde_json::Value {
    match field {
        Field::Str(text) => serde_json::from_str(text).unwrap(),
        other => panic!("not text: {other:?}"),
    }
}

/// Run `zoe export` on `store` into `file` with the attributes `NAMED`
/// and `extra` arguments.
fn export(store: &Path, file: &Path, extra: &[&str]) -> std::process::Output {
    let mut args = vec![
        "export",
        "--parquet",
        s(file),
        "--path",
        s(store),
        "--class",
        ITEM,
        "--attribute",
    ];
    args.extend(NAMED);
    args.extend(extra);
    zoe(&args, &[])
}

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}

// ---------------------------------------------------------------------
// The tests.

#[test]
fn the_file_has_a_typed_column_for_each_attribute_and_a_row_for_each_current_record() {
    let dir = fresh_dir("typed");
    let (store, file) = (dir.join("store"), dir.join("items.parquet"));
    corpus(&store);
    let before = files_of(&store);

    let output = export(&store, &file, &[]);
    assert_exit(&output, 0, "export");
    assert_eq!(files_of(&store), before, "the export changed the store");

    let (columns, rows) = read(&file);
    let unsigned = Some(LogicalType::integer(64, false));
    let utc = Some(LogicalType::timestamp(true, TimeUnit::MICROS));
    let local = Some(LogicalType::timestamp(false, TimeUnit::MICROS));
    let string = Some(LogicalType::String);
    let (required, optional) = (Repetition::REQUIRED, Repetition::OPTIONAL);
    let expected: Vec<Column> = [
        ("oid", Physical::INT64, unsigned.clone(), required),
        ("tid", Physical::INT64, unsigned.clone(), required),
        ("flag", Physical::BOOLEAN, None, optional),
        ("count", Physical::INT64, None, optional),
        ("ratio", Physical::DOUBLE, None, optional),
        ("title", Physical::BYTE_ARRAY, string.clone(), optional),
        ("data", Physical::BYTE_ARRAY, None, optional),
        ("when", Physical::INT64, local, optional),
        ("stamp", Physical::INT64, utc.clone(), optional),
        ("moment", Physical::INT64, utc, optional),
        ("target", Physical::INT64, unsigned, optional),
        ("tags", Physical::BYTE_ARRAY, string.clone(), optional),
        ("mixed", Physical::BYTE_ARRAY, string.clone(), optional),
        ("big", Physical::BYTE_ARRAY, string.clone(), optional),
        ("missing", Physical::BYTE_ARRAY, string, optional),
    ]
    .into_iter()
    .map(|(name, physical, logical, repetition)| (name.to_owned(), physical, logical, repetition))
    .collect();
    assert_eq!(columns, expected);

    // One row for each current record of the class: the deleted item and
    // the object of the other class are not there.
    assert_eq!(by_oid(&rows), vec![(1, T2.0), (2, T2.0)]);

    let one = row_of(&rows, 1);
    assert_eq!(get(one, "flag"), &Field::Bool(true));
    assert_eq!(get(one, "count"), &Field::Long(8));
    assert_eq!(get(one, "ratio"), &Field::Double(0.5));
    assert_eq!(get(one, "title"), &Field::Str("first".to_owned()));
    assert_eq!(get(one, "data"), &Field::Bytes(b"\x00\x01".to_vec().into()));
    assert_eq!(get(one, "when"), &Field::TimestampMicros(INSTANT + 6));
    assert_eq!(get(one, "stamp"), &Field::TimestampMicros(INSTANT));
    assert_eq!(get(one, "moment"), &Field::TimestampMicros(INSTANT));
    assert_eq!(get(one, "target"), &Field::ULong(3));
    assert_eq!(get(one, "missing"), &Field::Null);

    let two = row_of(&rows, 2);
    assert_eq!(get(two, "flag"), &Field::Bool(false));
    assert_eq!(get(two, "count"), &Field::Long(-9));
    assert_eq!(get(two, "ratio"), &Field::Double(-2.25));
    assert_eq!(get(two, "data"), &Field::Bytes(Vec::new().into()));
    // 1999-12-31 23:59:59.999999, naive.
    assert_eq!(
        get(two, "when"),
        &Field::TimestampMicros(946_684_799_999_999)
    );
    assert_eq!(get(two, "stamp"), &Field::TimestampMicros(INSTANT + 1));
    assert_eq!(get(two, "moment"), &Field::TimestampMicros(INSTANT));
    assert_eq!(get(two, "target"), &Field::ULong(1));
    // A missing attribute is null.
    assert_eq!(get(two, "missing"), &Field::Null);

    // A list is the JSON of Loupe.
    assert_eq!(json(get(one, "tags")), serde_json::json!([1, "a"]));
    assert_eq!(json(get(two, "tags")), serde_json::json!([]));
    // An int beyond 64 bits does not fit the column: the column is JSON.
    assert!(json(get(one, "big")).get("$int").is_some());
    assert_eq!(json(get(two, "big")), serde_json::json!(1));

    // Neither the output nor the file holds the attribute that the command
    // did not name, or the record of the other class.
    let file_bytes = std::fs::read(&file).unwrap();
    for mark in MARKS {
        assert!(!contains(&file_bytes, mark), "the file holds {mark}");
        assert!(!contains(&output.stdout, mark), "stdout holds {mark}");
        assert!(!contains(&output.stderr, mark), "stderr holds {mark}");
    }
}

#[test]
fn a_column_of_values_of_several_types_is_json_text() {
    let dir = fresh_dir("mixed");
    let (store, file) = (dir.join("store"), dir.join("items.parquet"));
    corpus(&store);
    assert_exit(&export(&store, &file, &[]), 0, "export");
    let (columns, rows) = read(&file);
    let mixed = columns.iter().find(|column| column.0 == "mixed").unwrap();
    assert_eq!(
        (mixed.1, mixed.2.clone()),
        (Physical::BYTE_ARRAY, Some(LogicalType::String))
    );
    // Each value is the JSON of Loupe: an int stays a number, a str is a
    // JSON string. No value becomes another value.
    assert_eq!(json(get(row_of(&rows, 1), "mixed")), serde_json::json!(1));
    assert_eq!(
        json(get(row_of(&rows, 2), "mixed")),
        serde_json::json!("text")
    );
}

#[test]
fn as_of_gives_the_rows_as_of_that_tid() {
    let dir = fresh_dir("as-of");
    let (store, file) = (dir.join("store"), dir.join("items.parquet"));
    corpus(&store);

    // As of T1: the first revision of the item 1, and the item 4, which
    // a later transaction deleted. The item 2 does not exist yet.
    assert_exit(&export(&store, &file, &["--as-of", "0x0100"]), 0, "T1");
    let (_, rows) = read(&file);
    assert_eq!(by_oid(&rows), vec![(1, T1.0), (4, T1.0)]);
    assert_eq!(get(row_of(&rows, 1), "count"), &Field::Long(7));
    assert_eq!(get(row_of(&rows, 4), "count"), &Field::Long(40));

    // As of T2: the three items.
    assert_exit(&export(&store, &file, &["--as-of", "0x0200"]), 0, "T2");
    let (_, rows) = read(&file);
    assert_eq!(by_oid(&rows), vec![(1, T2.0), (2, T2.0), (4, T1.0)]);
    assert_eq!(get(row_of(&rows, 1), "count"), &Field::Long(8));

    // As of T3, the last tid: the deletion counts.
    assert_exit(&export(&store, &file, &["--as-of", "0x0300"]), 0, "T3");
    let (_, rows) = read(&file);
    assert_eq!(by_oid(&rows), vec![(1, T2.0), (2, T2.0)]);
}

#[test]
fn a_record_that_does_not_decode_is_skipped_counted_and_fails_the_command() {
    let dir = fresh_dir("broken");
    let (store, file) = (dir.join("store"), dir.join("items.parquet"));
    {
        let store = open_store(&store);
        // The class pickle reads, and the state pickle ends inside a str.
        let mut broken = b"\x80\x03".to_vec();
        broken.extend_from_slice(&global("fixture.items", "Item"));
        broken.extend_from_slice(b".\x80\x03}X\xff\x00\x00\x00flag");
        let mut txn = store.tpc_begin_restore(T1, b"", b"", b"").unwrap();
        txn.restore(Oid(1), Some(&first(7))).unwrap();
        txn.restore(Oid(2), Some(&broken)).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
    }

    let output = export(&store, &file, &[]);
    assert_exit(&output, 1, "a record that does not decode");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stdout
            .lines()
            .any(|line| line.trim_start().starts_with("not decoded")
                && line.trim_end().ends_with(" 1")),
        "the report does not count the record:\n{stdout}"
    );
    assert!(
        stderr.starts_with("zoe export: ") && stderr.contains("1 record"),
        "{stderr}"
    );
    // The file holds the record that decodes.
    let (_, rows) = read(&file);
    assert_eq!(by_oid(&rows), vec![(1, T1.0)]);
}

#[test]
fn the_command_writes_no_file_in_the_directories_of_the_store() {
    let dir = fresh_dir("inside");
    let store = dir.join("store");
    corpus(&store);
    let blob = {
        let store = open_store(&store);
        let mut file = store.new_blob_file().unwrap();
        file.write_all(b"blob bytes").unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        let pickle = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";
        txn.store_blob(Oid(9), Tid::ZERO, pickle, file).unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        store.blob_path(Oid(9), tid).unwrap()
    };
    assert!(blob.starts_with(store.join("blobs")), "{blob:?}");
    let link = dir.join("link.parquet");
    symlink(store.join("zoe.redb"), &link).unwrap();

    let before = files_of(&store);
    let folder = std::fs::canonicalize(&store).unwrap();
    for file in [
        store.join("zoe.redb"),
        store.join("items.parquet"),
        blob,
        store.join("blobs").join("items.parquet"),
        link.clone(),
    ] {
        let output = export(&store, &file, &[]);
        assert_exit(&output, 1, s(&file));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(s(&file)) && stderr.contains(s(&folder)),
            "{file:?}: {stderr}"
        );
        assert_eq!(files_of(&store), before, "{file:?}: the store changed");
    }
    let target = std::fs::read_link(&link).unwrap();
    assert_eq!(target, store.join("zoe.redb"), "the link changed");

    // A directory beside the store takes the file, and a second export
    // replaces it.
    let beside = dir.join("store-exports");
    std::fs::create_dir(&beside).unwrap();
    let file = beside.join("items.parquet");
    assert_exit(&export(&store, &file, &["--as-of", "0x0100"]), 0, "new");
    assert_eq!(by_oid(&read(&file).1), vec![(1, T1.0), (4, T1.0)]);
    assert_exit(&export(&store, &file, &[]), 0, "a file that exists");
    assert_eq!(by_oid(&read(&file).1), vec![(1, T2.0), (2, T2.0)]);
    assert_eq!(files_of(&store), before, "an export changed the store");
}

/// Commit a blob at a new oid `oid` in `store`. Return the path of its file.
fn commit_blob(store: &Store, oid: Oid) -> PathBuf {
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"blob bytes").unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let pickle = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";
    txn.store_blob(oid, Tid::ZERO, pickle, file).unwrap();
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    store.blob_path(oid, tid).unwrap()
}

#[test]
fn the_export_of_a_fork_writes_no_file_in_the_directories_of_its_bases() {
    let dir = fresh_dir("fork-inside");
    let (first, first_blobs) = (dir.join("first"), dir.join("first-blobs"));
    let (second, fork) = (dir.join("second"), dir.join("fork"));
    corpus(&first);
    // The first base has its blob directory elsewhere. The second base is a
    // fork of the first one, and the fork is a fork of the second one.
    let (first_blob, second_blob) = {
        let _spawn = spawn_lock();
        let options = Options {
            blob_dir: Some(first_blobs.to_path_buf()),
            ..Options::default()
        };
        let store = Store::open_with(&first, options).unwrap();
        let first_blob = commit_blob(&store, Oid(9));
        drop(store);
        Store::create_fork(&first, &second, None, Some(&first_blobs)).unwrap();
        let store = Store::open(&second).unwrap();
        let second_blob = commit_blob(&store, Oid(10));
        drop(store);
        Store::create_fork(&second, &fork, None, None).unwrap();
        (first_blob, second_blob)
    };
    assert!(first_blob.starts_with(&first_blobs), "{first_blob:?}");
    assert!(second_blob.starts_with(&second), "{second_blob:?}");

    let before = files_of(&dir);
    for (file, folder) in [
        (fork.join("zoe.redb"), &fork),
        (second.join("zoe.redb"), &second),
        (second.join("items.parquet"), &second),
        (second_blob, &second),
        (first.join("zoe.redb"), &first),
        (first.join("items.parquet"), &first),
        (first_blob, &first_blobs),
        (first_blobs.join("items.parquet"), &first_blobs),
    ] {
        let output = export(&fork, &file, &[]);
        assert_exit(&output, 1, s(&file));
        let stderr = String::from_utf8_lossy(&output.stderr);
        let folder = std::fs::canonicalize(folder).unwrap();
        assert!(
            stderr.contains(s(&file)) && stderr.contains(&format!("in {},", s(&folder))),
            "{file:?}: {stderr}"
        );
        assert!(files_of(&dir) == before, "{file:?}: a store changed");
    }

    // A path beside the stores takes the file, with the records of the
    // first base.
    let file = dir.join("items.parquet");
    assert_exit(&export(&fork, &file, &[]), 0, "a path beside the stores");
    assert_eq!(by_oid(&read(&file).1), vec![(1, T2.0), (2, T2.0)]);
    std::fs::remove_file(&file).unwrap();
    assert!(files_of(&dir) == before, "an export changed a store");
}

#[test]
fn the_command_writes_no_file_in_a_blob_directory_in_another_place() {
    let dir = fresh_dir("blobs-elsewhere");
    let (store, blobs) = (dir.join("store"), dir.join("blobstorage"));
    corpus(&store);
    let blob = {
        let _spawn = spawn_lock();
        let options = Options {
            blob_dir: Some(blobs.clone()),
            ..Options::default()
        };
        commit_blob(&Store::open_with(&store, options).unwrap(), Oid(9))
    };
    assert!(blob.starts_with(&blobs), "{blob:?}");
    let link = dir.join("link");
    symlink(&blobs, &link).unwrap();

    let before = files_of(&dir);
    let folder = std::fs::canonicalize(&blobs).unwrap();
    for file in [
        blob,
        blobs.join("items.parquet"),
        blobs.join("tmp").join("items.parquet"),
        link.join("items.parquet"),
    ] {
        let output = export(&store, &file, &[]);
        assert_exit(&output, 1, s(&file));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(s(&file)) && stderr.contains(&format!("in {},", s(&folder))),
            "{file:?}: {stderr}"
        );
        assert!(files_of(&dir) == before, "{file:?}: a file changed");
    }

    // A path beside the blob directory takes the file.
    let file = dir.join("items.parquet");
    assert_exit(&export(&store, &file, &[]), 0, "a path beside the blobs");
    assert_eq!(by_oid(&read(&file).1), vec![(1, T2.0), (2, T2.0)]);
}
