//! The typed values of the editor, and their nodes.
//!
//! A new value becomes the nodes that the C pickler of zodbpickle writes
//! with protocol 3, without memo puts: BINUNICODE for a str,
//! SHORT_BINBYTES or BINBYTES for a bytes value, the int forms of
//! `save_long`, BINFLOAT, a tuple with TUPLE1 to TUPLE3 or MARK and TUPLE,
//! a list or a dict with APPEND or SETITEM for one item and batches of
//! 1,000 items otherwise, and a persistent reference as ZODB writes it,
//! `(oid, class)` then BINPERSID. A new `date`, `datetime` or `time` is
//! REDUCE of its class with the bytes of its state.
//!
//! A date of the record is the one opaque node that the editor changes:
//! `date_bytes` checks its layout, and the edit writes only its state
//! bytes, with the same length and its fold bit.

use serde::{Deserialize, Serialize};
use zoe_core::Oid;
use zoe_pickle::opcode::{
    BINGET, BINPUT, GET, GLOBAL, LONG_BINGET, LONG_BINPUT, MARK, PROTO, PUT, REDUCE,
    SHORT_BINBYTES, SHORT_BINSTRING, STOP, TUPLE1, argument_len, memo_index,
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
/// takes an ISO date (`YYYY-MM-DD`, a `date`), an ISO date and time
/// (`YYYY-MM-DDTHH:MM[:SS[.ffffff]]`, a `datetime`) or an ISO time
/// (`HH:MM[:SS[.ffffff]]`, a `time`), `reference` takes an oid in ZODB
/// form, and `dict` takes a list of pairs.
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
    /// A `datetime.date`, a `datetime.datetime` or a `datetime.time`, as
    /// ISO text.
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
    /// `datetime.time`: a state of 6 bytes.
    Time,
}

impl DateKind {
    fn of(module: &str, name: &str) -> Option<DateKind> {
        match (module, name) {
            ("datetime", "date") => Some(DateKind::Date),
            ("datetime", "datetime") => Some(DateKind::DateTime),
            ("datetime", "time") => Some(DateKind::Time),
            _ => None,
        }
    }

    fn len(self) -> usize {
        match self {
            DateKind::Date => 4,
            DateKind::DateTime => 10,
            DateKind::Time => 6,
        }
    }

    fn name(self) -> &'static str {
        match self {
            DateKind::Date => "date",
            DateKind::DateTime => "datetime",
            DateKind::Time => "time",
        }
    }

    /// The index of the state byte whose high bit is the fold: the month
    /// of a `datetime`, the hour of a `time`. A `date` has no fold.
    fn fold(self) -> Option<usize> {
        match self {
            DateKind::Date => None,
            DateKind::DateTime => Some(2),
            DateKind::Time => Some(0),
        }
    }

    /// The kind of a new date of the text `text`: a `time` without a
    /// `-`, a `datetime` with a time after `T` or a space, else a `date`.
    fn of_text(text: &str) -> DateKind {
        if !text.contains('-') {
            DateKind::Time
        } else if text.contains(['T', ' ']) {
            DateKind::DateTime
        } else {
            DateKind::Date
        }
    }
}

/// The place of the state bytes of a `date`, a `datetime` or a `time` in
/// the bytes of its opaque node, as [`date_bytes`] finds it.
#[derive(Debug)]
pub(crate) struct DateBytes {
    pub(crate) kind: DateKind,
    /// The offset of the state bytes in the opaque bytes.
    pub(crate) offset: usize,
    /// The memo indexes that the opaque bytes put on a value that holds
    /// the state: the state and the tuple of the arguments. A change of
    /// the state changes these values.
    pub(crate) changed_puts: Vec<u32>,
}

impl DateBytes {
    /// Return the state bytes in `opaque`.
    pub(crate) fn state<'o>(&self, opaque: &'o Opaque) -> &'o [u8] {
        &opaque.bytes[self.offset..self.offset + self.kind.len()]
    }

    /// Parse `text` into new state bytes, with the fold bit of the state
    /// in `opaque`.
    pub(crate) fn parse(&self, opaque: &Opaque, text: &str) -> Result<Vec<u8>, String> {
        let mut state = parse_date(self.kind, text)?;
        if let Some(i) = self.kind.fold() {
            state[i] |= self.state(opaque)[i] & 0x80;
        }
        Ok(state)
    }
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

/// Find the state bytes of a `date`, a `datetime` or a `time` in the
/// bytes of an opaque node. The layout is the one of `__reduce__`: the
/// class, by GLOBAL or by a memo get of a GLOBAL, an optional put, an
/// optional MARK, then SHORT_BINBYTES or SHORT_BINSTRING of the length of
/// the state. Then the rest of the arguments, and REDUCE at the end. The
/// check runs the opcodes on a stack of slots: the arguments must be a
/// tuple whose first item is the state, and the state must be in no other
/// value. A `datetime` or a `time` can have a time zone after the state.
/// Any other form gives `None`.
pub(crate) fn date_bytes(opaque: &Opaque, classes: &Classes) -> Option<DateBytes> {
    let bytes = &opaque.bytes;
    if bytes.last() != Some(&REDUCE) {
        return None;
    }
    let op = |pos: usize| -> Option<(u8, &[u8], usize)> {
        let opcode = *bytes.get(pos)?;
        let len = argument_len(opcode, bytes.get(pos + 1..)?)?;
        Some((opcode, &bytes[pos + 1..pos + 1 + len], pos + 1 + len))
    };
    let (opcode, argument, mut pos) = op(0)?;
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
    let (mut opcode, mut argument, mut next) = op(pos)?;
    for skipped in [&[BINPUT, LONG_BINPUT, PUT][..], &[MARK]] {
        if skipped.contains(&opcode) {
            pos = next;
            (opcode, argument, next) = op(pos)?;
        }
    }
    if !matches!(opcode, SHORT_BINBYTES | SHORT_BINSTRING) || argument.len() != kind.len() + 1 {
        return None;
    }
    // The argument is the length byte, then the state.
    let changed_puts = check_reduce(bytes, pos)?;
    Some(DateBytes {
        kind,
        offset: pos + 2,
        changed_puts,
    })
}

/// A value on the stack of [`check_reduce`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum Slot {
    Mark,
    /// The class of the date.
    Class,
    /// The state bytes.
    State,
    /// A tuple whose first item is the state, and whose other items are
    /// other values.
    Arguments,
    /// The date that the last REDUCE gives.
    Date,
    /// A value that holds neither the class nor the state.
    Other,
    /// A value that holds the class or the state at another place.
    Mixed,
}

/// The slot of a value made of `items`.
fn joined(items: &[Slot]) -> Slot {
    if items.iter().all(|item| *item == Slot::Other) {
        Slot::Other
    } else {
        Slot::Mixed
    }
}

/// The slot of a tuple of `items`.
fn tuple(items: &[Slot]) -> Slot {
    match items.split_first() {
        Some((Slot::State, rest)) if rest.iter().all(|item| *item == Slot::Other) => {
            Slot::Arguments
        }
        _ => joined(items),
    }
}

/// Run the opcodes of the opaque `bytes` of a date on a stack of slots.
/// The opcode at `state` pushes the state, and the first opcode the class.
/// Return the memo indexes that the opcodes put on the state and on the
/// arguments, when the last REDUCE takes the class and a tuple whose
/// first item is the state, and nothing else holds the state. Return
/// `None` for any other run, and for an opcode outside the set of the
/// values of a time zone.
fn check_reduce(bytes: &[u8], state: usize) -> Option<Vec<u32>> {
    use zoe_pickle::opcode::*;
    let mut stack: Vec<Slot> = Vec::new();
    let mut memo: std::collections::HashMap<u32, Slot> = std::collections::HashMap::new();
    let mut changed = Vec::new();
    let mut pos = 0;
    // Pop the slots down to the last MARK, and the MARK.
    let to_mark = |stack: &mut Vec<Slot>| -> Option<Vec<Slot>> {
        let mark = stack.iter().rposition(|slot| *slot == Slot::Mark)?;
        let items = stack.split_off(mark + 1);
        stack.pop();
        Some(items)
    };
    let pop = |stack: &mut Vec<Slot>, n: usize| -> Option<Vec<Slot>> {
        let at = stack.len().checked_sub(n)?;
        let items = stack.split_off(at);
        (!items.contains(&Slot::Mark)).then_some(items)
    };
    while pos < bytes.len() {
        let opcode = bytes[pos];
        let len = argument_len(opcode, &bytes[pos + 1..])?;
        let argument = &bytes[pos + 1..pos + 1 + len];
        match opcode {
            _ if pos == 0 => stack.push(Slot::Class),
            _ if pos == state => stack.push(Slot::State),
            MARK => stack.push(Slot::Mark),
            NONE | NEWTRUE | NEWFALSE | INT | BININT | BININT1 | BININT2 | LONG | LONG1 | LONG4
            | FLOAT | BINFLOAT | STRING | BINSTRING | SHORT_BINSTRING | BINBYTES
            | SHORT_BINBYTES | UNICODE | BINUNICODE | EMPTY_TUPLE | EMPTY_LIST | EMPTY_DICT
            | GLOBAL => stack.push(Slot::Other),
            BINGET | LONG_BINGET | GET => {
                let index = memo_index(opcode, argument)?;
                stack.push(memo.get(&index).copied().unwrap_or(Slot::Other));
            }
            BINPUT | LONG_BINPUT | PUT => {
                let index = memo_index(opcode, argument)?;
                let top = *stack.last().filter(|slot| **slot != Slot::Mark)?;
                if matches!(top, Slot::State | Slot::Arguments) {
                    changed.push(index);
                }
                memo.insert(index, top);
            }
            TUPLE1 | TUPLE2 | TUPLE3 => {
                let items = pop(&mut stack, usize::from(opcode - TUPLE1) + 1)?;
                stack.push(tuple(&items));
            }
            TUPLE => {
                let items = to_mark(&mut stack)?;
                stack.push(tuple(&items));
            }
            LIST | DICT => {
                let items = to_mark(&mut stack)?;
                stack.push(joined(&items));
            }
            APPEND | SETITEM => {
                let items = pop(&mut stack, if opcode == APPEND { 2 } else { 3 })?;
                stack.push(joined(&items));
            }
            APPENDS | SETITEMS => {
                let items = to_mark(&mut stack)?;
                let target = pop(&mut stack, 1)?;
                stack.push(joined(&[&target[..], &items[..]].concat()));
            }
            BINPERSID => {
                let items = pop(&mut stack, 1)?;
                stack.push(joined(&items));
            }
            REDUCE | NEWOBJ | BUILD => {
                let items = pop(&mut stack, 2)?;
                let date = opcode == REDUCE && items[..] == [Slot::Class, Slot::Arguments];
                stack.push(if date { Slot::Date } else { joined(&items) });
            }
            _ => return None,
        }
        pos += 1 + len;
    }
    (stack[..] == [Slot::Date]).then_some(changed)
}

/// Return the ISO text of the state of a date.
pub(crate) fn date_text(kind: DateKind, state: &[u8]) -> String {
    let clock = |clock: &[u8]| {
        let micro = u32::from_be_bytes([0, clock[3], clock[4], clock[5]]);
        let mut text = format!("{:02}:{:02}:{:02}", clock[0], clock[1], clock[2]);
        if micro != 0 {
            text.push_str(&format!(".{micro:06}"));
        }
        text
    };
    if kind == DateKind::Time {
        // The high bit of the hour is the fold of protocol 4.
        return clock(&[
            state[0] & 0x7f,
            state[1],
            state[2],
            state[3],
            state[4],
            state[5],
        ]);
    }
    let year = u16::from_be_bytes([state[0], state[1]]);
    // The high bit of the month is the fold of protocol 4.
    let (month, day) = (state[2] & 0x7f, state[3]);
    let date = format!("{year:04}-{month:02}-{day:02}");
    match kind {
        DateKind::DateTime => format!("{date}T{}", clock(&state[4..])),
        _ => date,
    }
}

/// Parse ISO text into the state bytes of a date of `kind`, without a
/// fold. A `date` takes `YYYY-MM-DD`. A `datetime` takes the same, or a
/// time after `T` or a space. A `time` takes a time. A time is `HH:MM`,
/// `HH:MM:SS` or `HH:MM:SS.ffffff`.
pub(crate) fn parse_date(kind: DateKind, text: &str) -> Result<Vec<u8>, String> {
    let bad = || format!("{text}: not an ISO {}", kind.name());
    let number = |part: &str, digits: usize| -> Result<u32, String> {
        (part.len() == digits && part.bytes().all(|b| b.is_ascii_digit()))
            .then(|| part.parse().ok())
            .flatten()
            .ok_or_else(bad)
    };
    if kind == DateKind::Time {
        return parse_clock(text, &number, &bad);
    }
    let (date, time) = match text.split_once(['T', ' ']) {
        Some((date, time)) => (date, Some(time)),
        None => (text, None),
    };
    let parts: Vec<&str> = date.split('-').collect();
    let [year, month, day] = parts[..] else {
        return Err(bad());
    };
    let (year, month, day) = (number(year, 4)?, number(month, 2)?, number(day, 2)?);
    if year == 0 || !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return Err(bad());
    }
    let mut state = vec![(year >> 8) as u8, year as u8, month as u8, day as u8];
    match (kind, time) {
        (DateKind::Date, None) => {}
        (DateKind::Date, Some(_)) => return Err(format!("{text}: a date has no time")),
        (_, None) => state.extend([0; 6]),
        (_, Some(time)) => state.extend(parse_clock(time, &number, &bad)?),
    }
    Ok(state)
}

/// Parse `HH:MM`, `HH:MM:SS` or `HH:MM:SS.ffffff` into the 6 bytes of a
/// time: the hour, the minute, the second and the microsecond.
fn parse_clock(
    time: &str,
    number: &dyn Fn(&str, usize) -> Result<u32, String>,
    bad: &dyn Fn() -> String,
) -> Result<Vec<u8>, String> {
    let (clock, fraction) = match time.split_once('.') {
        Some((clock, fraction)) => (clock, Some(fraction)),
        None => (time, None),
    };
    let parts: Vec<&str> = clock.split(':').collect();
    let (hour, minute, second) = match parts[..] {
        [h, m] => (number(h, 2)?, number(m, 2)?, 0),
        [h, m, s] => (number(h, 2)?, number(m, 2)?, number(s, 2)?),
        _ => return Err(bad()),
    };
    let mut micro = 0;
    if let Some(fraction) = fraction {
        if fraction.is_empty() || fraction.len() > 6 || parts.len() != 3 {
            return Err(bad());
        }
        micro = number(fraction, fraction.len())? * 10u32.pow(6 - fraction.len() as u32);
    }
    if hour > 23 || minute > 59 || second > 59 {
        return Err(bad());
    }
    let mut state = vec![hour as u8, minute as u8, second as u8];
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

/// The opaque node of a new date of the kind of `text`, with the state of
/// `text`: `cdatetime\n<class>\n`, SHORT_BINBYTES of the state, TUPLE1,
/// REDUCE.
pub(crate) fn date_node(text: &str) -> Result<Node, String> {
    let kind = DateKind::of_text(text);
    let state = parse_date(kind, text)?;
    let mut bytes = format!("cdatetime\n{}\n", kind.name()).into_bytes();
    bytes.extend([SHORT_BINBYTES, state.len() as u8]);
    bytes.extend(state);
    bytes.extend([TUPLE1, REDUCE]);
    Ok(Node::Opaque(Opaque {
        bytes,
        opcode: REDUCE,
    }))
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

/// The class of the record of an oid, or `None` when its class pickle does
/// not name one class. An oid without a record is an error.
pub(crate) type ClassOf<'a> = dyn Fn(Oid) -> Result<Option<(String, String)>, String> + 'a;

/// Build the nodes of `value`. `class_of` gives the class of the target
/// of a new reference.
pub(crate) fn node(value: &Typed, class_of: &ClassOf<'_>, depth: usize) -> Result<Node, String> {
    if depth > MAX_DEPTH {
        return Err(format!("the value has more than {MAX_DEPTH} levels"));
    }
    let nodes = |items: &[Typed]| -> Result<Vec<Node>, String> {
        items
            .iter()
            .map(|item| node(item, class_of, depth + 1))
            .collect()
    };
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
        Typed::Date(text) => date_node(text)?,
        Typed::Reference(text) => {
            let oid = parse_oid(text).map_err(|error| error.to_string())?;
            reference_node(oid, class_of(oid)?)
        }
        Typed::List(items) => Node::List(List {
            initial: None,
            batches: batches(nodes(items)?),
        }),
        Typed::Tuple(items) => {
            let items = nodes(items)?;
            let marked = items.len() > 3;
            Node::Tuple(Tuple { items, marked })
        }
        Typed::Dict(pairs) => {
            let entries = pairs
                .iter()
                .map(|(key, value)| {
                    Ok((
                        node(key, class_of, depth + 1)?,
                        node(value, class_of, depth + 1)?,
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
            Some(date) => date
                .parse(opaque, text)
                .is_ok_and(|state| date.state(opaque) == state),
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
            Typed::Date(date_text(date.kind, date.state(opaque)))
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

    #[test]
    fn a_time_reads_and_writes_the_state_of_python() {
        // `time(8, 9, 10, 11).__reduce__()[1][0]`.
        let state = b"\x08\x09\x0a\x00\x00\x0b";
        assert_eq!(
            parse_date(DateKind::Time, "08:09:10.000011").unwrap(),
            state
        );
        assert_eq!(date_text(DateKind::Time, state), "08:09:10.000011");
        // The high bit of the hour is the fold.
        assert_eq!(
            date_text(DateKind::Time, b"\x88\x09\x0a\x00\x00\x00"),
            "08:09:10"
        );
        for bad in ["24:00", "08", "08:09:10.", "2024-01-01"] {
            assert!(parse_date(DateKind::Time, bad).is_err(), "{bad}");
        }
        assert_eq!(DateKind::of_text("08:09"), DateKind::Time);
        assert_eq!(DateKind::of_text("2024-01-01 08:09"), DateKind::DateTime);
        assert_eq!(DateKind::of_text("2024-01-01"), DateKind::Date);
    }

    fn opaque(bytes: &[u8]) -> Opaque {
        Opaque {
            bytes: bytes.to_vec(),
            opcode: REDUCE,
        }
    }

    #[test]
    fn the_layout_of_a_date_is_checked_to_its_reduce() {
        let classes = Classes::scan(b"");
        // A `datetime` with the time zone of pytz after its state.
        let aware = opaque(
            b"cdatetime\ndatetime\nq\x01C\n\x07\xe9\x86\x07\x08\x09\x0a\x00\x00\x00q\x02cpytz\n_UTC\nq\x03)Rq\x04\x86q\x05R",
        );
        let date = date_bytes(&aware, &classes).unwrap();
        assert_eq!(date.kind, DateKind::DateTime);
        assert_eq!(date.offset, 23);
        assert_eq!(date.changed_puts, [2, 5]);
        // The new state keeps the fold bit of the old one.
        assert_eq!(
            date.parse(&aware, "2025-06-07T08:09:10").unwrap(),
            b"\x07\xe9\x86\x07\x08\x09\x0a\x00\x00\x00"
        );
        // A `time` with `datetime.timezone.utc`.
        let utc = opaque(
            b"cdatetime\ntime\nq\x01C\x06\x88\x09\x0a\x00\x00\x00q\x02cdatetime\ntimezone\nq\x03cdatetime\ntimedelta\nq\x04K\x00K\x00K\x00\x87q\x05Rq\x06\x85q\x07Rq\x08\x86q\x09R",
        );
        let date = date_bytes(&utc, &classes).unwrap();
        assert_eq!(date.kind, DateKind::Time);
        assert_eq!(date.changed_puts, [2, 9]);
        assert_eq!(
            date.parse(&utc, "10:11").unwrap(),
            b"\x8a\x0b\x00\x00\x00\x00"
        );
        // Protocol 1: MARK, SHORT_BINSTRING and TUPLE.
        let marked = opaque(b"cdatetime\ndate\nq\x01(U\x04\x07\xe9\x06\x07q\x02tq\x03R");
        let date = date_bytes(&marked, &classes).unwrap();
        assert_eq!((date.kind, date.offset), (DateKind::Date, 20));
        assert_eq!(date.changed_puts, [2, 3]);
        for refused in [
            // The arguments hold the state twice.
            &b"cdatetime\ndate\nC\x04\x07\xe9\x06\x07q\x10h\x10\x86R"[..],
            // The arguments are a tuple of the tuple of the state.
            b"cdatetime\ndate\nC\x04\x07\xe9\x06\x07\x85\x85R",
            // A POP takes the state away.
            b"cdatetime\ndate\nC\x04\x07\xe9\x06\x070N\x85R",
            // A REDUCE after the date.
            b"cdatetime\ndate\nC\x04\x07\xe9\x06\x07\x85RN\x86R",
            // A state of another length.
            b"cdatetime\ndate\nC\x03\x07\xe9\x06\x85R",
            // Another class.
            b"cdatetime\ntimedelta\nC\x04\x07\xe9\x06\x07\x85R",
        ] {
            assert!(
                date_bytes(&opaque(refused), &classes).is_none(),
                "{refused:?}"
            );
        }
    }
}
