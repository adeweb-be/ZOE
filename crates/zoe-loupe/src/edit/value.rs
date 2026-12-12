//! The typed values of the editor, and their nodes.
//!
//! A new value becomes the nodes that the C pickler of zodbpickle writes
//! with protocol 3, without memo puts: BINUNICODE for a str,
//! SHORT_BINBYTES or BINBYTES for a bytes value, the int forms of
//! `save_long`, BINFLOAT, a tuple with TUPLE1 to TUPLE3 or MARK and TUPLE,
//! a list or a dict with APPEND or SETITEM for one item and batches of
//! 1,000 items otherwise, and a persistent reference as ZODB writes it,
//! `(oid, class)` then BINPERSID. A `datetime` and a `date` are REDUCE of
//! their class with the bytes of their state.

use serde::{Deserialize, Serialize};
use zoe_core::Oid;
use zoe_pickle::opcode::{
    BINGET, BINPUT, GET, GLOBAL, LONG_BINGET, LONG_BINPUT, PROTO, PUT, REDUCE, SHORT_BINBYTES,
    SHORT_BINSTRING, STOP, argument_len, memo_index,
};
use zoe_pickle::{
    Batch, Bool, Bytes, Dict, Float, Global, Int, List, Node, Opaque, Resolver, Tuple, Unicode,
    Width,
};

use crate::state::{dict_entries, list_items, target};
use crate::{oid_repr, parse_oid, text};

/// The most levels of a typed value.
const MAX_DEPTH: usize = 100;

/// The most items of a batch of APPENDS or SETITEMS, as the pickler of
/// Python writes them.
const BATCH: usize = 1000;

/// A value of the editor, with its Python type.
///
/// In JSON, a value is `{"type": "<type>", "value": <value>}`: `none` has
/// no value, `int` takes decimal text, `bytes` takes hex digits, `date`
/// takes an ISO date (`YYYY-MM-DD`, a `date`) or an ISO time
/// (`YYYY-MM-DDTHH:MM[:SS[.ffffff]]`, a `datetime`), `reference` takes an
/// oid in ZODB form, and `dict` takes a list of pairs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum Typed {
    /// `None`.
    None,
    /// A bool.
    Bool(bool),
    /// An int, as decimal text, or hex text after `0x`. It fits 128 bits.
    Int(String),
    /// A float.
    Float(f64),
    /// A str.
    Str(String),
    /// A bytes value, as hex digits.
    Bytes(String),
    /// A `datetime.datetime` or a `datetime.date`, as ISO text.
    Date(String),
    /// A persistent reference to an object, by its oid.
    Reference(String),
    /// A list.
    List(Vec<Typed>),
    /// A tuple.
    Tuple(Vec<Typed>),
    /// A dict, as its pairs.
    Dict(Vec<(Typed, Typed)>),
}

/// The kind of a date of the `datetime` module.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DateKind {
    /// `datetime.date`: a state of 4 bytes.
    Date,
    /// `datetime.datetime`: a state of 10 bytes.
    DateTime,
}

impl DateKind {
    fn of(module: &str, name: &str) -> Option<DateKind> {
        match (module, name) {
            ("datetime", "date") => Some(DateKind::Date),
            ("datetime", "datetime") => Some(DateKind::DateTime),
            _ => None,
        }
    }

    fn len(self) -> usize {
        match self {
            DateKind::Date => 4,
            DateKind::DateTime => 10,
        }
    }

    fn name(self) -> &'static str {
        match self {
            DateKind::Date => "date",
            DateKind::DateTime => "datetime",
        }
    }
}

/// The place of the state bytes of a `datetime` or a `date` in the bytes
/// of its opaque node: REDUCE of the class with a tuple whose first item
/// is the state, as `__reduce__` gives it.
#[derive(Debug)]
pub(crate) struct DateBytes {
    pub(crate) kind: DateKind,
    /// The offset of the state bytes in the opaque bytes.
    pub(crate) offset: usize,
}

/// The class of each memo index of a record that a GLOBAL put, or `None`
/// for an index that another value put, or that two puts share.
pub(crate) struct Classes(std::collections::HashMap<u32, Option<(String, String)>>);

impl Classes {
    /// Scan the opcodes of both pickles of `record`. The scan stops at an
    /// opcode that it cannot read.
    pub(crate) fn scan(record: &[u8]) -> Classes {
        let mut classes = std::collections::HashMap::new();
        let mut last: Option<(String, String)> = None;
        let mut pos = 0;
        while let Some(&opcode) = record.get(pos) {
            match opcode {
                PROTO => {
                    pos += 2;
                    last = None;
                    continue;
                }
                STOP => {
                    pos += 1;
                    last = None;
                    continue;
                }
                _ => {}
            }
            let rest = &record[pos + 1..];
            let Some(len) = argument_len(opcode, rest) else {
                break;
            };
            let argument = &rest[..len];
            if matches!(opcode, BINPUT | LONG_BINPUT | PUT) {
                if let Some(index) = memo_index(opcode, argument) {
                    let class = last.take();
                    classes
                        .entry(index)
                        .and_modify(|seen| *seen = None)
                        .or_insert(class);
                }
            } else {
                last = (opcode == GLOBAL).then(|| global_name(argument)).flatten();
            }
            pos += 1 + len;
        }
        Classes(classes)
    }

    fn get(&self, index: u32) -> Option<&(String, String)> {
        self.0.get(&index)?.as_ref()
    }
}

/// Read the argument of GLOBAL: `module\nname\n`.
fn global_name(argument: &[u8]) -> Option<(String, String)> {
    let text = std::str::from_utf8(argument).ok()?;
    let mut lines = text.split('\n');
    Some((lines.next()?.to_owned(), lines.next()?.to_owned()))
}

/// Find the state bytes of a `datetime` or a `date` in the bytes of an
/// opaque node: the class, by GLOBAL or by a memo get of a GLOBAL, then an
/// optional put, then SHORT_BINBYTES or SHORT_BINSTRING of the length of
/// the state. The node ends with REDUCE. Any other form gives `None`.
pub(crate) fn date_bytes(opaque: &Opaque, classes: &Classes) -> Option<DateBytes> {
    let bytes = &opaque.bytes;
    if bytes.last() != Some(&REDUCE) {
        return None;
    }
    let mut pos = 0;
    let op = |pos: usize| -> Option<(u8, &[u8], usize)> {
        let opcode = *bytes.get(pos)?;
        let len = argument_len(opcode, bytes.get(pos + 1..)?)?;
        Some((opcode, &bytes[pos + 1..pos + 1 + len], pos + 1 + len))
    };
    let (opcode, argument, next) = op(pos)?;
    let kind = match opcode {
        GLOBAL => {
            let (module, name) = global_name(argument)?;
            DateKind::of(&module, &name)?
        }
        BINGET | LONG_BINGET | GET => {
            let (module, name) = classes.get(memo_index(opcode, argument)?)?;
            DateKind::of(module, name)?
        }
        _ => return None,
    };
    pos = next;
    let (mut opcode, mut argument, next) = op(pos)?;
    if matches!(opcode, BINPUT | LONG_BINPUT | PUT) {
        pos = next;
        (opcode, argument, _) = op(pos)?;
    }
    if !matches!(opcode, SHORT_BINBYTES | SHORT_BINSTRING) || argument.len() != kind.len() + 1 {
        return None;
    }
    // The argument is the length byte, then the state.
    Some(DateBytes {
        kind,
        offset: pos + 2,
    })
}

/// Return the ISO text of the state of a date.
pub(crate) fn date_text(kind: DateKind, state: &[u8]) -> String {
    let year = u16::from_be_bytes([state[0], state[1]]);
    // The high bit of the month is the fold of protocol 4.
    let (month, day) = (state[2] & 0x7f, state[3]);
    match kind {
        DateKind::Date => format!("{year:04}-{month:02}-{day:02}"),
        DateKind::DateTime => {
            let micro = u32::from_be_bytes([0, state[7], state[8], state[9]]);
            let mut text = format!(
                "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}",
                state[4], state[5], state[6]
            );
            if micro != 0 {
                text.push_str(&format!(".{micro:06}"));
            }
            text
        }
    }
}

/// Parse ISO text into the state bytes of a date of `kind`. A `date`
/// takes `YYYY-MM-DD`. A `datetime` takes the same, or a time after `T`
/// or a space: `HH:MM`, `HH:MM:SS` or `HH:MM:SS.ffffff`.
pub(crate) fn parse_date(kind: DateKind, text: &str) -> Result<Vec<u8>, String> {
    let bad = || format!("{text}: not an ISO {}", kind.name());
    let (date, time) = match text.split_once(['T', ' ']) {
        Some((date, time)) => (date, Some(time)),
        None => (text, None),
    };
    let parts: Vec<&str> = date.split('-').collect();
    let [year, month, day] = parts[..] else {
        return Err(bad());
    };
    let number = |part: &str, digits: usize| -> Option<u32> {
        (part.len() == digits && part.bytes().all(|b| b.is_ascii_digit()))
            .then(|| part.parse().ok())
            .flatten()
    };
    let (year, month, day) = (
        number(year, 4).ok_or_else(bad)?,
        number(month, 2).ok_or_else(bad)?,
        number(day, 2).ok_or_else(bad)?,
    );
    if year == 0 || !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return Err(bad());
    }
    let mut state = vec![(year >> 8) as u8, year as u8, month as u8, day as u8];
    if kind == DateKind::Date {
        return match time {
            None => Ok(state),
            Some(_) => Err(format!("{text}: a date has no time")),
        };
    }
    let (mut hour, mut minute, mut second, mut micro) = (0, 0, 0, 0);
    if let Some(time) = time {
        let (clock, fraction) = match time.split_once('.') {
            Some((clock, fraction)) => (clock, Some(fraction)),
            None => (time, None),
        };
        let parts: Vec<&str> = clock.split(':').collect();
        match parts[..] {
            [h, m] => {
                (hour, minute) = (number(h, 2).ok_or_else(bad)?, number(m, 2).ok_or_else(bad)?)
            }
            [h, m, s] => {
                (hour, minute, second) = (
                    number(h, 2).ok_or_else(bad)?,
                    number(m, 2).ok_or_else(bad)?,
                    number(s, 2).ok_or_else(bad)?,
                )
            }
            _ => return Err(bad()),
        }
        if let Some(fraction) = fraction {
            if fraction.is_empty() || fraction.len() > 6 || parts.len() != 3 {
                return Err(bad());
            }
            let digits = number(fraction, fraction.len()).ok_or_else(bad)?;
            micro = digits * 10u32.pow(6 - fraction.len() as u32);
        }
    }
    if hour > 23 || minute > 59 || second > 59 {
        return Err(bad());
    }
    state.extend([hour as u8, minute as u8, second as u8]);
    state.extend(&micro.to_be_bytes()[1..]);
    Ok(state)
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        4 | 6 | 9 | 11 => 30,
        2 if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
            29
        }
        2 => 28,
        _ => 31,
    }
}

/// The opaque node of a new `datetime` or `date` with the state `state`:
/// `cdatetime\n<class>\n`, SHORT_BINBYTES of the state, TUPLE1, REDUCE.
pub(crate) fn date_node(kind: DateKind, state: &[u8]) -> Node {
    let mut bytes = format!("cdatetime\n{}\n", kind.name()).into_bytes();
    bytes.extend([SHORT_BINBYTES, state.len() as u8]);
    bytes.extend(state);
    bytes.extend(b"\x85R");
    Node::Opaque(Opaque {
        bytes,
        opcode: REDUCE,
    })
}

/// Parse the text of an int: decimal with an optional sign, or hex after
/// `0x`. The value must fit an `i128`.
pub(crate) fn parse_int(text: &str) -> Result<i128, String> {
    let trimmed = text.trim();
    let (negative, digits) = match trimmed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, trimmed.strip_prefix('+').unwrap_or(trimmed)),
    };
    let value = match digits
        .strip_prefix("0x")
        .or_else(|| digits.strip_prefix("0X"))
    {
        Some(hex) => u128::from_str_radix(hex, 16).ok(),
        None => digits.parse::<u128>().ok(),
    };
    let fits = |value: u128| -> Option<i128> {
        if negative {
            0i128.checked_sub_unsigned(value)
        } else {
            i128::try_from(value).ok()
        }
    };
    value
        .and_then(fits)
        .ok_or_else(|| format!("{text}: not an int of at most 128 bits"))
}

/// The node of the int `value`, in the form of `save_long`: BININT1,
/// BININT2, BININT, then LONG1 with the bytes of `encode_long`.
pub(crate) fn int_node(value: i128) -> Node {
    if let Ok(value) = u8::try_from(value) {
        return Node::Int(Int::U8(value));
    }
    if let Ok(value) = u16::try_from(value) {
        return Node::Int(Int::U16(value));
    }
    if let Ok(value) = i32::try_from(value) {
        return Node::Int(Int::I32(value));
    }
    let bits = 128
        - if value < 0 {
            (!value).leading_zeros()
        } else {
            value.leading_zeros()
        };
    let mut bytes = value.to_le_bytes()[..(bits as usize / 8) + 1].to_vec();
    // `encode_long` drops a sign byte that the byte before it repeats.
    if value < 0 && bytes.len() > 1 {
        let n = bytes.len();
        if bytes[n - 1] == 0xff && bytes[n - 2] & 0x80 != 0 {
            bytes.pop();
        }
    }
    Node::Int(Int::Long {
        bytes,
        width: Width::Short,
    })
}

/// Read hex digits.
pub(crate) fn parse_hex(text: &str) -> Result<Vec<u8>, String> {
    let digits: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !digits.len().is_multiple_of(2) {
        return Err(format!("{text}: an odd number of hex digits"));
    }
    digits
        .chunks(2)
        .map(|pair| {
            std::str::from_utf8(pair)
                .ok()
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| format!("{text}: not hex digits"))
        })
        .collect()
}

/// The node of an oid in a persistent id: 8 bytes, big-endian.
pub(crate) fn oid_node(oid: Oid) -> Node {
    Node::Bytes(Bytes {
        data: oid.0.to_be_bytes().to_vec(),
        width: Width::Short,
    })
}

/// The persistent id of a new reference to `oid`, as ZODB writes it: the
/// oid and the class of its record, or the oid alone when the class pickle
/// of the target does not name one class.
pub(crate) fn reference_node(oid: Oid, class: Option<(String, String)>) -> Node {
    let oid = oid_node(oid);
    let pid = match class {
        Some((module, name)) => Node::Tuple(Tuple {
            items: vec![oid, Node::Global(Global { module, name })],
            marked: false,
        }),
        None => oid,
    };
    Node::Persistent(Box::new(pid))
}

/// The context of a conversion of typed values to nodes.
pub(crate) struct Context<'a> {
    /// The class of the record of an oid, or `None` when its class pickle
    /// does not name one class. An oid without a record is an error.
    pub(crate) class_of: &'a dyn Fn(Oid) -> Result<Option<(String, String)>, String>,
    /// The kind of the date that the value replaces, if any.
    pub(crate) date: Option<DateKind>,
}

/// Build the nodes of `value`.
pub(crate) fn node(value: &Typed, context: &Context<'_>, depth: usize) -> Result<Node, String> {
    if depth > MAX_DEPTH {
        return Err(format!("the value has more than {MAX_DEPTH} levels"));
    }
    Ok(match value {
        Typed::None => Node::None,
        Typed::Bool(value) => Node::Bool(Bool::New(*value)),
        Typed::Int(text) => int_node(parse_int(text)?),
        Typed::Float(value) => Node::Float(Float::Binary(*value)),
        Typed::Str(text) => Node::Unicode(Unicode::Binary(text.clone())),
        Typed::Bytes(hex) => {
            let data = parse_hex(hex)?;
            let width = if data.len() < 256 {
                Width::Short
            } else {
                Width::Long
            };
            Node::Bytes(Bytes { data, width })
        }
        Typed::Date(text) => {
            let kind = context.date.unwrap_or(if text.contains(['T', ' ']) {
                DateKind::DateTime
            } else {
                DateKind::Date
            });
            date_node(kind, &parse_date(kind, text)?)
        }
        Typed::Reference(text) => {
            let oid = parse_oid(text).map_err(|error| error.to_string())?;
            reference_node(oid, (context.class_of)(oid)?)
        }
        Typed::List(items) => {
            let inner = Context {
                date: None,
                ..*context
            };
            let nodes = items
                .iter()
                .map(|item| node(item, &inner, depth + 1))
                .collect::<Result<Vec<_>, _>>()?;
            Node::List(List {
                initial: None,
                batches: batches(nodes),
            })
        }
        Typed::Tuple(items) => {
            let inner = Context {
                date: None,
                ..*context
            };
            let items = items
                .iter()
                .map(|item| node(item, &inner, depth + 1))
                .collect::<Result<Vec<_>, _>>()?;
            let marked = items.len() > 3;
            Node::Tuple(Tuple { items, marked })
        }
        Typed::Dict(pairs) => {
            let inner = Context {
                date: None,
                ..*context
            };
            let entries = pairs
                .iter()
                .map(|(key, value)| {
                    Ok((
                        node(key, &inner, depth + 1)?,
                        node(value, &inner, depth + 1)?,
                    ))
                })
                .collect::<Result<Vec<_>, String>>()?;
            Node::Dict(Dict {
                initial: None,
                batches: batches(entries),
            })
        }
    })
}

/// Cut items into the batches of the pickler of Python: APPEND or SETITEM
/// for one item, else batches of at most 1,000 items with MARK.
pub(crate) fn batches<T>(items: Vec<T>) -> Vec<Batch<T>> {
    if items.len() == 1 {
        return vec![Batch {
            items,
            marked: false,
        }];
    }
    let mut batches = Vec::new();
    let mut items = items.into_iter().peekable();
    while items.peek().is_some() {
        let chunk: Vec<T> = items.by_ref().take(BATCH).collect();
        let marked = chunk.len() > 1;
        batches.push(Batch {
            items: chunk,
            marked,
        });
    }
    batches
}

/// Tell if the node `old` holds the value `value`, with its type, so that
/// a set of `value` keeps `old` and its bytes. Look through memo puts and
/// gets. `classes` reads the classes of the record for a date.
pub(crate) fn same(
    resolver: &Resolver<'_>,
    old: &Node,
    value: &Typed,
    classes: &Classes,
    depth: usize,
) -> bool {
    if depth > MAX_DEPTH {
        return false;
    }
    let Some(old) = resolver.resolve(old) else {
        return false;
    };
    match (old, value) {
        (Node::None, Typed::None) => true,
        (Node::Bool(old), Typed::Bool(value)) => old.value() == *value,
        (Node::Int(old), Typed::Int(text)) => {
            matches!((old.to_i128(), parse_int(text)), (Some(a), Ok(b)) if a == b)
        }
        (Node::Float(old), Typed::Float(value)) => {
            let old = match old {
                Float::Binary(old) => Some(*old),
                Float::Text(text) => text.trim().parse::<f64>().ok(),
            };
            old.is_some_and(|old| {
                old.to_bits() == value.to_bits() || (old.is_nan() && value.is_nan())
            })
        }
        (Node::Unicode(old), Typed::Str(value)) => text::unicode(old) == *value,
        (Node::Bytes(old), Typed::Bytes(hex)) => parse_hex(hex).is_ok_and(|data| data == old.data),
        (Node::Opaque(opaque), Typed::Date(text)) => match date_bytes(opaque, classes) {
            Some(date) => parse_date(date.kind, text).is_ok_and(|state| {
                opaque.bytes[date.offset..date.offset + date.kind.len()] == state[..]
            }),
            None => false,
        },
        (Node::Persistent(pid), Typed::Reference(text)) => {
            match (target(resolver, pid), parse_oid(text)) {
                (Some(found), Ok(oid)) => !found.weak && found.oid == oid,
                _ => false,
            }
        }
        (Node::List(_), Typed::List(items)) => {
            let old = list_items(old);
            old.len() == items.len()
                && old
                    .iter()
                    .zip(items)
                    .all(|(old, item)| same(resolver, old, item, classes, depth + 1))
        }
        (Node::Tuple(old), Typed::Tuple(items)) => {
            old.items.len() == items.len()
                && old
                    .items
                    .iter()
                    .zip(items)
                    .all(|(old, item)| same(resolver, old, item, classes, depth + 1))
        }
        (Node::Dict(_), Typed::Dict(pairs)) => {
            let old = dict_entries(old);
            old.len() == pairs.len()
                && old.iter().zip(pairs).all(|((k, v), (key, value))| {
                    same(resolver, k, key, classes, depth + 1)
                        && same(resolver, v, value, classes, depth + 1)
                })
        }
        _ => false,
    }
}

/// Return the typed value of a node, for the editor of the window: a
/// value of a type that the editor edits, or `None`. A container gives
/// `None`: its items have their own pointers.
pub(crate) fn typed(resolver: &Resolver<'_>, node: &Node, classes: &Classes) -> Option<Typed> {
    Some(match resolver.resolve(node)? {
        Node::None => Typed::None,
        Node::Bool(value) => Typed::Bool(value.value()),
        Node::Int(value) => Typed::Int(value.to_i128()?.to_string()),
        Node::Float(Float::Binary(value)) => Typed::Float(*value),
        Node::Float(Float::Text(text)) => Typed::Float(text.trim().parse().ok()?),
        Node::Unicode(value) => Typed::Str(text::unicode(value)),
        Node::Bytes(value) => Typed::Bytes(text::hex(&value.data)),
        Node::Opaque(opaque) => {
            let date = date_bytes(opaque, classes)?;
            let state = &opaque.bytes[date.offset..date.offset + date.kind.len()];
            Typed::Date(date_text(date.kind, state))
        }
        Node::Persistent(pid) => {
            let found = target(resolver, pid)?;
            if found.weak {
                return None;
            }
            Typed::Reference(oid_repr(found.oid))
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ints_take_the_forms_of_save_long() {
        let bytes = |value: i128| match &int_node(value) {
            Node::Int(Int::Long { bytes, .. }) => bytes.clone(),
            other => panic!("{other:?}"),
        };
        assert_eq!(int_node(255), Node::Int(Int::U8(255)));
        assert_eq!(int_node(256), Node::Int(Int::U16(256)));
        assert_eq!(int_node(-1), Node::Int(Int::I32(-1)));
        // The bytes of `pickle.encode_long` of CPython.
        assert_eq!(bytes(1 << 31), [0x00, 0x00, 0x00, 0x80, 0x00]);
        assert_eq!(bytes(-(1 << 31) - 1), [0xff, 0xff, 0xff, 0x7f, 0xff]);
        assert_eq!(bytes(-(1 << 39)), [0x00, 0x00, 0x00, 0x00, 0x80]);
        assert_eq!(bytes(1 << 63), [0, 0, 0, 0, 0, 0, 0, 0x80, 0x00]);
        assert_eq!(parse_int("0x10"), Ok(16));
        assert_eq!(
            parse_int("-170141183460469231731687303715884105728"),
            Ok(i128::MIN)
        );
        assert!(parse_int("170141183460469231731687303715884105728").is_err());
    }

    #[test]
    fn dates_read_and_write_the_state_of_python() {
        // `datetime(2025, 6, 7, 8, 9, 10, 11).__reduce__()[1][0]`.
        let state = b"\x07\xe9\x06\x07\x08\x09\x0a\x00\x00\x0b";
        assert_eq!(
            parse_date(DateKind::DateTime, "2025-06-07T08:09:10.000011").unwrap(),
            state
        );
        assert_eq!(
            date_text(DateKind::DateTime, state),
            "2025-06-07T08:09:10.000011"
        );
        assert_eq!(
            parse_date(DateKind::DateTime, "2025-06-07").unwrap(),
            b"\x07\xe9\x06\x07\x00\x00\x00\x00\x00\x00"
        );
        assert_eq!(
            parse_date(DateKind::Date, "2024-02-29").unwrap(),
            b"\x07\xe8\x02\x1d"
        );
        for bad in [
            "2023-02-29",
            "2024-13-01",
            "24-01-01",
            "2024-01-01T25:00",
            "x",
        ] {
            assert!(parse_date(DateKind::DateTime, bad).is_err(), "{bad}");
        }
        assert!(parse_date(DateKind::Date, "2024-01-01T00:00").is_err());

        // A second `datetime` of a record names its class by a memo get.
        let record = b"\x80\x03cm\nC\nq\x00.\x80\x03}q\x01(X\x01\x00\x00\x00aq\x02cdatetime\ndatetime\nq\x03C\n\x07\xe9\x06\x07\x08\x09\x0a\x00\x00\x0bq\x04\x85q\x05Rq\x06X\x01\x00\x00\x00bq\x07h\x03C\n\x07\xe9\x06\x07\x08\x09\x0a\x00\x00\x0bq\x08\x85q\x09Rq\x0au.";
        let classes = Classes::scan(record);
        let tree = zoe_pickle::decode_record(record).unwrap();
        let resolver = tree.resolver();
        let values: Vec<Option<Typed>> = dict_entries(tree.state().value())
            .iter()
            .map(|(_, value)| typed(&resolver, value, &classes))
            .collect();
        let date = Some(Typed::Date("2025-06-07T08:09:10.000011".into()));
        assert_eq!(values, [date.clone(), date]);
    }
}
