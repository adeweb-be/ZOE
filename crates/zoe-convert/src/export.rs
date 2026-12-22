//! `export_parquet`: the current records of one class as a Parquet file.
//!
//! The export reads the store as of one tid. Of each oid, the newest
//! record at or before that tid is the current record, and a deletion is
//! not one. Each current record of the class is one row: its oid, its
//! serial, and the value of each named attribute in its state.
//!
//! The walk makes two passes over the record keys, in chunks. The first
//! pass gives each column its type. The second pass writes the rows, a row
//! group at a time. So the memory holds one record and one row group,
//! whatever the size of the store. The store does not change between the
//! passes: the source holds the lock of the store, and the view has one
//! tid.
//!
//! The export reads the records with zoe-pickle. No unpickler runs. An
//! attribute is a key of the dict state of the record. A value is one of
//! these kinds:
//!
//! - `None` and a missing attribute are null;
//! - a bool, an int that fits 64 bits, a float, a str and a bytes value;
//! - a naive `datetime`, a timestamp that is not adjusted to UTC;
//! - an aware `datetime` with a `datetime.timezone` or a `pytz` offset,
//!   and a Zope `DateTime`, a timestamp adjusted to UTC;
//! - a persistent reference, `(oid, class)` or the oid alone;
//! - each other value.
//!
//! A column takes the kind of its values when they all have one kind. A
//! column whose values have several kinds, or a value of the last kind,
//! is text: the JSON of Loupe for each value. A column with no value is
//! text too. So no value becomes another value.

use std::borrow::Cow;
use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;

use parquet::basic::{LogicalType, Repetition, TimeUnit, Type as Physical};
use parquet::data_type::{BoolType, ByteArray, ByteArrayType, DoubleType, Int64Type};
use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::{
    SerializedColumnWriter, SerializedFileWriter, SerializedRowGroupWriter,
};
use parquet::schema::types::{Type, TypePtr};
use serde_json::Value as Json;
use zoe_core::{Oid, Store, Tid, ZoeError};
use zoe_pickle::python::{Heap, Made, Object, Value};
use zoe_pickle::{ByteString, Float, Limits, Node, Resolver, Tree, Unicode};

use crate::Error;
use crate::walk::OidVersions;

/// The most rows of a row group.
const GROUP_ROWS: usize = 1 << 16;

/// The most bytes of the text and bytes values of a row group.
const GROUP_BYTES: usize = 64 << 20;

/// What an export reads: a store, and the JSON of the state of an
/// object as Loupe shows it.
///
/// `zoe_loupe::Folder` implements it. Loupe depends on this crate, so the
/// export takes the trait and not the folder.
pub trait ExportSource {
    /// Return the store. It stays the same for the whole export.
    fn store(&self) -> &Store;

    /// Return the JSON of the whole state of `oid` as of `tid`, as Loupe
    /// shows it. A failed read is a store error.
    fn state(&self, oid: Oid, tid: Tid) -> Result<Json, ZoeError>;
}

/// The type of a column of the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    /// A bool: `BOOLEAN`.
    Boolean,
    /// An int that fits 64 bits: `INT64`.
    Integer,
    /// A float: `DOUBLE`.
    Double,
    /// A str: `BYTE_ARRAY` with the logical type `STRING`.
    Text,
    /// A bytes value: `BYTE_ARRAY`.
    Bytes,
    /// An aware `datetime` or a Zope `DateTime`: `INT64`, microseconds
    /// since the epoch, with the logical type `TIMESTAMP` adjusted to UTC.
    Timestamp,
    /// A naive `datetime`: `INT64`, microseconds since the epoch of its
    /// fields, with the logical type `TIMESTAMP` not adjusted to UTC.
    LocalTimestamp,
    /// A persistent reference: the oid of its target, `INT64` with the
    /// logical type of an unsigned 64-bit integer.
    Reference,
    /// The JSON of Loupe for each value: `BYTE_ARRAY` with the logical
    /// type `STRING`.
    Json,
}

impl ColumnType {
    /// Return the name of the type in the report.
    pub fn name(self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Integer => "int64",
            Self::Double => "double",
            Self::Text => "text",
            Self::Bytes => "bytes",
            Self::Timestamp => "timestamp (UTC)",
            Self::LocalTimestamp => "timestamp (naive)",
            Self::Reference => "reference (uint64)",
            Self::Json => "json (text)",
        }
    }

    /// Return the physical type and the logical type of the column.
    fn parquet(self) -> (Physical, Option<LogicalType>) {
        match self {
            Self::Boolean => (Physical::BOOLEAN, None),
            Self::Integer => (Physical::INT64, None),
            Self::Double => (Physical::DOUBLE, None),
            Self::Text | Self::Json => (Physical::BYTE_ARRAY, Some(LogicalType::String)),
            Self::Bytes => (Physical::BYTE_ARRAY, None),
            Self::Timestamp => (
                Physical::INT64,
                Some(LogicalType::timestamp(true, TimeUnit::MICROS)),
            ),
            Self::LocalTimestamp => (
                Physical::INT64,
                Some(LogicalType::timestamp(false, TimeUnit::MICROS)),
            ),
            Self::Reference => (Physical::INT64, Some(LogicalType::integer(64, false))),
        }
    }
}

/// What an export wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Exported {
    /// The tid of the view: the tid of the request, or the last tid of the
    /// store when that is earlier.
    pub tid: Tid,
    /// The rows of the file.
    pub rows: u64,
    /// The current records that the export skipped because they do not
    /// decode: the class pickle, the state, or the JSON of a value. A
    /// record whose class pickle does not decode counts, because its class
    /// is not known.
    pub not_decoded: u64,
    /// Each named attribute with the type of its column, in the order of
    /// the columns.
    pub columns: Vec<(String, ColumnType)>,
}

/// Write the current records of `class` (`module.name`) in the store of
/// `source`, as of `as_of` or the last tid, into the Parquet file `out`.
/// The file has the columns `oid` and `tid`, then one column for each of
/// `attributes`. It replaces a file that exists, and the call syncs it
/// before it returns.
///
/// An `as_of` before the pack watermark fails with `PackedAfter`: a pack
/// removed records of that view. A store error, and a failed write of the
/// file, fail the export and remove the file.
pub fn export_parquet(
    source: &dyn ExportSource,
    out: &Path,
    class: &str,
    attributes: &[String],
    as_of: Option<Tid>,
) -> Result<Exported, Error> {
    let store = source.store();
    let last = store.last_transaction();
    let tid = as_of.map_or(last, |tid| tid.min(last));
    let watermark = store.pack_watermark()?;
    if tid < watermark {
        return Err(Error::PackedAfter { tid, watermark });
    }

    // The first pass: the type of each column.
    let mut types: Vec<Option<ColumnType>> = vec![None; attributes.len()];
    each_record(source, tid, class, |_, _, tree| {
        if let Some(cells) = tree.and_then(|tree| cells(tree, attributes)) {
            for (column, cell) in types.iter_mut().zip(&cells) {
                *column = join(*column, cell.kind());
            }
        }
        Ok::<(), Error>(())
    })?;
    let types: Vec<ColumnType> = types
        .into_iter()
        .map(|kind| kind.unwrap_or(ColumnType::Json))
        .collect();

    let file = File::create(out).map_err(|source| Error::Io {
        path: out.to_path_buf(),
        source,
    })?;
    let written = write(source, file, tid, class, attributes, &types);
    let (rows, not_decoded) = match written {
        Ok(counts) => counts,
        Err(error) => {
            let _ = std::fs::remove_file(out);
            return Err(match error {
                Failed::Store(error) => error,
                Failed::Parquet(error) => Error::Io {
                    path: out.to_path_buf(),
                    source: io::Error::other(error),
                },
            });
        }
    };
    Ok(Exported {
        tid,
        rows,
        not_decoded,
        columns: attributes.iter().cloned().zip(types).collect(),
    })
}

/// Why the second pass failed.
enum Failed {
    /// The store failed.
    Store(Error),
    /// The writer failed.
    Parquet(ParquetError),
}

impl From<Error> for Failed {
    fn from(error: Error) -> Self {
        Self::Store(error)
    }
}

impl From<ParquetError> for Failed {
    fn from(error: ParquetError) -> Self {
        Self::Parquet(error)
    }
}

/// The second pass: write the rows into `file`, with the column types
/// `types`. Return the count of the rows and the count of the records
/// that do not decode.
fn write(
    source: &dyn ExportSource,
    file: File,
    tid: Tid,
    class: &str,
    attributes: &[String],
    types: &[ColumnType],
) -> Result<(u64, u64), Failed> {
    let properties = Arc::new(WriterProperties::builder().build());
    let mut writer = SerializedFileWriter::new(file, schema(attributes, types)?, properties)?;
    let mut group = Group::new(types);
    let (mut rows, mut not_decoded) = (0, 0);
    each_record(source, tid, class, |oid, serial, tree| {
        let cells = tree.and_then(|tree| cells(tree, attributes));
        let row = match cells {
            Some(cells) => {
                // Loupe gives the JSON of the whole state, so read it only
                // when a JSON column has a value.
                let needs_json = cells
                    .iter()
                    .zip(types)
                    .any(|(cell, kind)| *kind == ColumnType::Json && *cell != Cell::Null);
                let state = match needs_json {
                    true => Some(source.state(oid, tid).map_err(Error::Store)?),
                    false => None,
                };
                row(&cells, types, attributes, state.as_ref())
            }
            None => None,
        };
        let Some(row) = row else {
            not_decoded += 1;
            return Ok(());
        };
        group.push(oid, serial, row);
        rows += 1;
        if group.full() {
            group.flush(&mut writer)?;
        }
        Ok::<(), Failed>(())
    })?;
    group.flush(&mut writer)?;
    let file = writer.into_inner()?;
    file.sync_all()
        .map_err(|error| ParquetError::External(Box::new(error)))?;
    Ok((rows, not_decoded))
}

/// Give each current record of `class` as of `tid` to `each`, in oid
/// order: its oid, its serial, and its tree, or `None` when it does not
/// decode. A record whose class pickle does not decode comes with `None`
/// too. A deletion and a record of another class do not come. The first
/// error stops the walk.
fn each_record<E: From<Error>>(
    source: &dyn ExportSource,
    tid: Tid,
    class: &str,
    mut each: impl FnMut(Oid, Tid, Option<&Tree>) -> Result<(), E>,
) -> Result<(), E> {
    let store = source.store();
    let mut walk = OidVersions::new(store);
    while let Some(versions) = walk.next().map_err(Error::from)? {
        // The keys of an oid come oldest first.
        let Some(&(oid, serial)) = versions.iter().rev().find(|&&(_, at)| at <= tid) else {
            continue;
        };
        let data = match store.load_serial(oid, serial) {
            Ok(data) => data,
            // A deletion: the oid has no current record.
            Err(ZoeError::NotFound { .. }) => continue,
            Err(error) => return Err(Error::from(error).into()),
        };
        match zoe_pickle::decode_class_key(&data) {
            Ok(Some(found)) if found == class => {}
            // A persistent class, or another class.
            Ok(_) => continue,
            Err(_) => {
                each(oid, serial, None)?;
                continue;
            }
        }
        // An offline tool reads every record: the budget is the length of
        // the record, so it refuses nothing that the record can hold.
        let limits = Limits {
            node_budget: data.len(),
        };
        let tree = zoe_pickle::decode_record_with(&data, limits).ok();
        each(oid, serial, tree.as_ref())?;
    }
    Ok(())
}

/// The schema of the file: `oid`, `tid`, then one optional column for
/// each attribute.
fn schema(attributes: &[String], types: &[ColumnType]) -> Result<TypePtr, ParquetError> {
    let unsigned = Some(LogicalType::integer(64, false));
    let mut fields = Vec::with_capacity(attributes.len() + 2);
    for name in ["oid", "tid"] {
        let field = Type::primitive_type_builder(name, Physical::INT64)
            .with_repetition(Repetition::REQUIRED)
            .with_logical_type(unsigned.clone())
            .build()?;
        fields.push(Arc::new(field));
    }
    for (name, kind) in attributes.iter().zip(types) {
        let (physical, logical) = kind.parquet();
        let field = Type::primitive_type_builder(name, physical)
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(logical)
            .build()?;
        fields.push(Arc::new(field));
    }
    Ok(Arc::new(
        Type::group_type_builder("schema")
            .with_fields(fields)
            .build()?,
    ))
}

// ---------------------------------------------------------------------
// The values of a record.

/// The value of an attribute in a record.
#[derive(Debug, PartialEq)]
enum Cell<'t> {
    /// `None`, or a missing attribute.
    Null,
    Boolean(bool),
    Integer(i64),
    Double(f64),
    Text(Cow<'t, str>),
    Bytes(&'t [u8]),
    /// Microseconds since the epoch, in UTC.
    Timestamp(i64),
    /// Microseconds since the epoch of the fields of a naive `datetime`.
    LocalTimestamp(i64),
    /// The oid of the target of a persistent reference.
    Reference(u64),
    /// Each other value.
    Other,
}

impl Cell<'_> {
    /// Return the type of a column that holds this value, or `None` for
    /// null.
    fn kind(&self) -> Option<ColumnType> {
        Some(match self {
            Self::Null => return None,
            Self::Boolean(_) => ColumnType::Boolean,
            Self::Integer(_) => ColumnType::Integer,
            Self::Double(_) => ColumnType::Double,
            Self::Text(_) => ColumnType::Text,
            Self::Bytes(_) => ColumnType::Bytes,
            Self::Timestamp(_) => ColumnType::Timestamp,
            Self::LocalTimestamp(_) => ColumnType::LocalTimestamp,
            Self::Reference(_) => ColumnType::Reference,
            Self::Other => ColumnType::Json,
        })
    }
}

/// Return the type of a column of type `column` that also holds a value of
/// type `value`.
fn join(column: Option<ColumnType>, value: Option<ColumnType>) -> Option<ColumnType> {
    match (column, value) {
        (column, None) => column,
        (None, value) => value,
        (Some(column), Some(value)) if column == value => Some(column),
        _ => Some(ColumnType::Json),
    }
}

/// Return the value of each of `attributes` in the record `tree`, or
/// `None` when its state is not a dict.
fn cells<'t>(tree: &'t Tree, attributes: &[String]) -> Option<Vec<Cell<'t>>> {
    let resolver = tree.resolver();
    let Some(Node::Dict(state)) = resolver.resolve(tree.state()) else {
        return None;
    };
    // The last item of a key wins, as in a Python dict.
    let mut nodes: Vec<Option<&Node>> = vec![None; attributes.len()];
    for (key, value) in state.entries() {
        let Some(key) = resolver.resolve(key).and_then(key_text) else {
            continue;
        };
        for (name, node) in attributes.iter().zip(nodes.iter_mut()) {
            if *name == key {
                *node = Some(value);
            }
        }
    }
    // A value that the tree does not model, a `datetime` for one, needs
    // the objects of the record. The heap loads them once.
    let mut heap: Option<Option<(Heap, Vec<Option<Value>>)>> = None;
    let cells = nodes
        .iter()
        .enumerate()
        .map(|(at, node)| {
            let Some(node) = node else {
                return Cell::Null;
            };
            match resolver.resolve(node) {
                Some(Node::Opaque(_)) | None => {
                    let loaded = heap.get_or_insert_with(|| load_heap(tree, attributes));
                    match loaded {
                        Some((heap, values)) => {
                            values[at].map_or(Cell::Other, |value| timestamp(heap, value))
                        }
                        None => Cell::Other,
                    }
                }
                Some(node) => cell(&resolver, node),
            }
        })
        .collect();
    Some(cells)
}

/// Return the text of a dict key, or `None` when it is not a str.
fn key_text(key: &Node) -> Option<Cow<'_, str>> {
    match key {
        Node::Unicode(Unicode::Binary(text)) => Some(Cow::Borrowed(text)),
        Node::Unicode(Unicode::Text(raw)) => {
            Some(Cow::Owned(zoe_pickle::raw_unicode(raw, usize::MAX).0))
        }
        Node::ByteString(ByteString::Binary(bytes)) => {
            std::str::from_utf8(&bytes.data).ok().map(Cow::Borrowed)
        }
        _ => None,
    }
}

/// Return the value of `node`, a node that the tree models.
fn cell<'t>(resolver: &Resolver<'t>, node: &'t Node) -> Cell<'t> {
    match node {
        Node::None => Cell::Null,
        Node::Bool(value) => Cell::Boolean(value.value()),
        Node::Int(int) => int
            .to_i128()
            .and_then(|value| i64::try_from(value).ok())
            .map_or(Cell::Other, Cell::Integer),
        Node::Float(Float::Binary(value)) => Cell::Double(*value),
        Node::Float(Float::Text(text)) => text.trim().parse().map_or(Cell::Other, Cell::Double),
        Node::Unicode(Unicode::Binary(text)) => Cell::Text(Cow::Borrowed(text)),
        Node::Unicode(Unicode::Text(raw)) => {
            Cell::Text(Cow::Owned(zoe_pickle::raw_unicode(raw, usize::MAX).0))
        }
        Node::Bytes(bytes) => Cell::Bytes(&bytes.data),
        Node::Persistent(id) => reference(resolver, id).map_or(Cell::Other, Cell::Reference),
        _ => Cell::Other,
    }
}

/// Return the oid of the persistent id `id` when it is `(oid, class)` or
/// the oid alone, as ZODB writes a strong reference into its database.
fn reference<'t>(resolver: &Resolver<'t>, id: &'t Node) -> Option<u64> {
    let oid = match resolver.resolve(id)? {
        Node::Tuple(tuple) => match &tuple.items[..] {
            [oid, _class] => resolver.resolve(oid)?,
            _ => return None,
        },
        oid => oid,
    };
    let bytes = match oid {
        Node::Bytes(bytes) | Node::ByteString(ByteString::Binary(bytes)) => &bytes.data,
        _ => return None,
    };
    Some(u64::from_be_bytes(bytes.as_slice().try_into().ok()?))
}

/// Load the objects of the record `tree` into a heap, and return it with
/// the value of each of `attributes` in its state, or `None` when the heap
/// does not model the record.
fn load_heap(tree: &Tree, attributes: &[String]) -> Option<(Heap, Vec<Option<Value>>)> {
    let mut heap = Heap::with_instances();
    let (_, state) = heap.load(tree).ok()?;
    let mut values = vec![None; attributes.len()];
    for &(key, value) in heap.dict(state)? {
        let Some(key) = heap.str(key) else {
            continue;
        };
        for (name, slot) in attributes.iter().zip(values.iter_mut()) {
            if name == key {
                *slot = Some(value);
            }
        }
    }
    Some((heap, values))
}

/// Return the timestamp of `value`, a `datetime` or a Zope `DateTime`, or
/// `Cell::Other` for each other value.
fn timestamp(heap: &Heap, value: Value) -> Cell<'static> {
    let Some(instance) = heap.instance(value) else {
        return Cell::Other;
    };
    let args = heap.tuple(instance.args);
    let micros = match (heap.class(instance.class), instance.made, args) {
        // `DateTime.__getstate__` gives `(_micros, _timezone_naive, _tz)`,
        // and `_micros` counts from the epoch in UTC.
        (Some(("DateTime.DateTime", "DateTime")), Made::New, Some([])) => {
            let state = instance.state.and_then(|state| heap.tuple(state));
            match state {
                Some(&[Value::Int(micros), Value::Bool(_), zone]) if heap.str(zone).is_some() => {
                    i64::try_from(micros).ok().map(Cell::Timestamp)
                }
                _ => None,
            }
        }
        (Some(("datetime", "datetime")), Made::Reduce, Some(args)) if instance.state.is_none() => {
            match args {
                [fields] => local_micros(heap, *fields).map(Cell::LocalTimestamp),
                [fields, zone] => local_micros(heap, *fields)
                    .zip(offset(heap, *zone))
                    .and_then(|(local, offset)| local.checked_sub(offset))
                    .map(Cell::Timestamp),
                _ => None,
            }
        }
        _ => None,
    };
    micros.unwrap_or(Cell::Other)
}

/// Return the microseconds since the epoch of the fields of a `datetime`:
/// the ten bytes of its state, as `datetime.__reduce_ex__` gives them.
fn local_micros(heap: &Heap, fields: Value) -> Option<i64> {
    let Some(Object::Bytes(bytes)) = heap.object(fields) else {
        return None;
    };
    let &[
        year_high,
        year_low,
        month,
        day,
        hour,
        minute,
        second,
        a,
        b,
        c,
    ] = bytes.as_slice()
    else {
        return None;
    };
    let year = i64::from(u16::from_be_bytes([year_high, year_low]));
    // The high bit of the month is the fold of the time.
    let month = i64::from(month & 0x7f);
    let (day, hour, minute, second) = (
        i64::from(day),
        i64::from(hour),
        i64::from(minute),
        i64::from(second),
    );
    let micro = i64::from(u32::from_be_bytes([0, a, b, c]));
    let valid = (1..=9999).contains(&year)
        && (1..=12).contains(&month)
        && (1..=days_in_month(year, month)).contains(&day)
        && hour < 24
        && minute < 60
        && second < 60
        && micro < 1_000_000;
    if !valid {
        return None;
    }
    let seconds = days_from_civil(year, month, day) * 86_400 + hour * 3_600 + minute * 60 + second;
    Some(seconds * 1_000_000 + micro)
}

/// Return the offset from UTC of the time zone `zone` of a `datetime`, in
/// microseconds, for a `datetime.timezone` and for the zones of `pytz`.
/// Return `None` for each other zone.
fn offset(heap: &Heap, zone: Value) -> Option<i64> {
    let instance = heap.instance(zone)?;
    if instance.made != Made::Reduce || instance.state.is_some() {
        return None;
    }
    let args = heap.tuple(instance.args)?;
    match (heap.class(instance.class)?, args) {
        // `timezone.__reduce__` gives `(timedelta,)` or `(timedelta, name)`.
        (("datetime", "timezone"), [delta] | [delta, _]) => {
            let delta = heap.instance(*delta)?;
            let parts = heap.tuple(delta.args)?;
            match (heap.class(delta.class)?, parts) {
                (
                    ("datetime", "timedelta"),
                    &[Value::Int(days), Value::Int(seconds), Value::Int(micros)],
                ) => {
                    let total = (days * 86_400 + seconds) * 1_000_000 + micros;
                    i64::try_from(total).ok()
                }
                _ => None,
            }
        }
        // `pytz.utc`.
        (("pytz", "_UTC"), []) => Some(0),
        // A zone of `pytz` with its offset in seconds, as `localize` gives
        // it: `(zone, utcoffset, dst, tzname)`.
        (("pytz", "_p"), &[_, Value::Int(seconds), Value::Int(_), _]) => {
            i64::try_from(seconds).ok()?.checked_mul(1_000_000)
        }
        _ => None,
    }
}

/// Return the days from 1970-01-01 to a date of the proleptic Gregorian
/// calendar.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let of_cycle = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    era * 146_097 + of_cycle - 719_468
}

/// Return the days of `month` in `year`.
fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

// ---------------------------------------------------------------------
// The rows.

/// A value of a row, as the column stores it.
enum Out {
    Null,
    Boolean(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
}

/// Return the row of `cells`, the values of `attributes`, in columns of
/// `types`. `state` is the JSON of Loupe for the state of the record, when
/// a JSON column has a value. Return `None` when that JSON does not hold
/// the value.
fn row(
    cells: &[Cell<'_>],
    types: &[ColumnType],
    attributes: &[String],
    state: Option<&Json>,
) -> Option<Vec<Out>> {
    let mut out = Vec::with_capacity(cells.len());
    for ((cell, kind), name) in cells.iter().zip(types).zip(attributes) {
        let value = match (kind, cell) {
            (_, Cell::Null) => Out::Null,
            (ColumnType::Json, _) => {
                let value = value_in(state?, name)?;
                Out::Bytes(serde_json::to_vec(value).ok()?)
            }
            (ColumnType::Boolean, Cell::Boolean(value)) => Out::Boolean(*value),
            (ColumnType::Integer, Cell::Integer(value))
            | (ColumnType::Timestamp, Cell::Timestamp(value))
            | (ColumnType::LocalTimestamp, Cell::LocalTimestamp(value)) => Out::Int(*value),
            // The column keeps the 64 bits of the oid. Its logical type
            // makes them unsigned.
            (ColumnType::Reference, Cell::Reference(oid)) => {
                Out::Int(i64::from_ne_bytes(oid.to_ne_bytes()))
            }
            (ColumnType::Double, Cell::Double(value)) => Out::Double(*value),
            (ColumnType::Text, Cell::Text(text)) => Out::Bytes(text.as_bytes().to_vec()),
            (ColumnType::Bytes, Cell::Bytes(bytes)) => Out::Bytes(bytes.to_vec()),
            // The first pass gave the column the type of each value, and
            // the view does not change. So no other pair comes.
            _ => return None,
        };
        out.push(value);
    }
    Some(out)
}

/// Return the JSON of the attribute `name` in `state`, the JSON of Loupe
/// for a dict state: an object, or `{"$dict": [[key, value], ...]}` for a
/// dict with a key that is not text or that starts with `$`.
fn value_in<'j>(state: &'j Json, name: &str) -> Option<&'j Json> {
    let Json::Object(object) = state else {
        return None;
    };
    match object.get("$dict") {
        Some(Json::Array(items)) if object.len() == 1 => {
            items
                .iter()
                .rev()
                .find_map(|item| match item.as_array()?.as_slice() {
                    [Json::String(key), value] if key == name => Some(value),
                    _ => None,
                })
        }
        _ => object.get(name),
    }
}

/// The values of one column of a row group.
enum Values {
    Boolean(Vec<bool>),
    Int(Vec<i64>),
    Double(Vec<f64>),
    Bytes(Vec<ByteArray>),
}

/// An attribute column of a row group: the values that are not null, and
/// the definition level of each row, 0 for null.
struct Buffer {
    values: Values,
    defs: Vec<i16>,
}

/// The rows of one row group, by column.
struct Group {
    oids: Vec<i64>,
    tids: Vec<i64>,
    columns: Vec<Buffer>,
    /// The bytes of the text and bytes values.
    bytes: usize,
}

impl Group {
    /// Return an empty row group for the attribute columns `types`.
    fn new(types: &[ColumnType]) -> Self {
        let columns = types
            .iter()
            .map(|kind| Buffer {
                values: match kind {
                    ColumnType::Boolean => Values::Boolean(Vec::new()),
                    ColumnType::Double => Values::Double(Vec::new()),
                    ColumnType::Integer
                    | ColumnType::Timestamp
                    | ColumnType::LocalTimestamp
                    | ColumnType::Reference => Values::Int(Vec::new()),
                    ColumnType::Text | ColumnType::Bytes | ColumnType::Json => {
                        Values::Bytes(Vec::new())
                    }
                },
                defs: Vec::new(),
            })
            .collect();
        Self {
            oids: Vec::new(),
            tids: Vec::new(),
            columns,
            bytes: 0,
        }
    }

    /// Add the row of the record `oid` with the serial `serial`.
    fn push(&mut self, oid: Oid, serial: Tid, row: Vec<Out>) {
        self.oids.push(i64::from_ne_bytes(oid.0.to_ne_bytes()));
        self.tids.push(i64::from_ne_bytes(serial.0.to_ne_bytes()));
        for (buffer, value) in self.columns.iter_mut().zip(row) {
            let defined = match (&mut buffer.values, value) {
                (_, Out::Null) => false,
                (Values::Boolean(values), Out::Boolean(value)) => {
                    values.push(value);
                    true
                }
                (Values::Int(values), Out::Int(value)) => {
                    values.push(value);
                    true
                }
                (Values::Double(values), Out::Double(value)) => {
                    values.push(value);
                    true
                }
                (Values::Bytes(values), Out::Bytes(value)) => {
                    self.bytes += value.len();
                    values.push(ByteArray::from(value));
                    true
                }
                // `row` gives each column a value of its type.
                _ => false,
            };
            buffer.defs.push(i16::from(defined));
        }
    }

    /// Tell if the row group holds its most rows or bytes.
    fn full(&self) -> bool {
        self.oids.len() >= GROUP_ROWS || self.bytes >= GROUP_BYTES
    }

    /// Write the rows as one row group of `writer`, and empty the group. An
    /// empty group writes nothing.
    fn flush(&mut self, writer: &mut SerializedFileWriter<File>) -> Result<(), ParquetError> {
        if self.oids.is_empty() {
            return Ok(());
        }
        let mut group = writer.next_row_group()?;
        let mut column = next_column(&mut group)?;
        column
            .typed::<Int64Type>()
            .write_batch(&self.oids, None, None)?;
        column.close()?;
        let mut column = next_column(&mut group)?;
        column
            .typed::<Int64Type>()
            .write_batch(&self.tids, None, None)?;
        column.close()?;
        for buffer in &mut self.columns {
            let mut column = next_column(&mut group)?;
            let defs = Some(buffer.defs.as_slice());
            match &mut buffer.values {
                Values::Boolean(values) => {
                    column.typed::<BoolType>().write_batch(values, defs, None)?;
                    values.clear();
                }
                Values::Int(values) => {
                    column
                        .typed::<Int64Type>()
                        .write_batch(values, defs, None)?;
                    values.clear();
                }
                Values::Double(values) => {
                    column
                        .typed::<DoubleType>()
                        .write_batch(values, defs, None)?;
                    values.clear();
                }
                Values::Bytes(values) => {
                    column
                        .typed::<ByteArrayType>()
                        .write_batch(values, defs, None)?;
                    values.clear();
                }
            }
            column.close()?;
            buffer.defs.clear();
        }
        group.close()?;
        self.oids.clear();
        self.tids.clear();
        self.bytes = 0;
        Ok(())
    }
}

/// Return the writer of the next column of `group`.
fn next_column<'g>(
    group: &'g mut SerializedRowGroupWriter<'_, File>,
) -> Result<SerializedColumnWriter<'g>, ParquetError> {
    group
        .next_column()?
        .ok_or_else(|| ParquetError::General("the schema has fewer columns than the rows".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_days_count_from_the_epoch() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2024, 1, 2), 19_724);
        assert_eq!(days_from_civil(1969, 12, 31), -1);
        assert_eq!(days_from_civil(2000, 3, 1), 11_017);
        assert_eq!(days_from_civil(1, 1, 1), -719_162);
        assert_eq!(days_in_month(2000, 2), 29);
        assert_eq!(days_in_month(1900, 2), 28);
    }

    #[test]
    fn a_column_of_two_types_is_json() {
        use ColumnType::*;
        assert_eq!(join(None, None), None);
        assert_eq!(join(None, Some(Integer)), Some(Integer));
        assert_eq!(join(Some(Integer), None), Some(Integer));
        assert_eq!(join(Some(Integer), Some(Integer)), Some(Integer));
        assert_eq!(join(Some(Integer), Some(Double)), Some(Json));
        assert_eq!(join(Some(Timestamp), Some(LocalTimestamp)), Some(Json));
        assert_eq!(join(Some(Json), Some(Integer)), Some(Json));
    }

    #[test]
    fn a_value_of_a_dict_with_other_keys_is_found_in_its_pairs() {
        let state = serde_json::json!({"$dict": [["a", 1], [2, "b"], ["a", 3]]});
        assert_eq!(value_in(&state, "a"), Some(&serde_json::json!(3)));
        assert_eq!(value_in(&state, "b"), None);
        let state = serde_json::json!({"a": [1]});
        assert_eq!(value_in(&state, "a"), Some(&serde_json::json!([1])));
        assert_eq!(value_in(&serde_json::json!(null), "a"), None);
    }
}
