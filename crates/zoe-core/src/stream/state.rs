//! The state of a stream: the rows that have no history, from one snapshot
//! of the tables.

use std::collections::VecDeque;
use std::ops::Bound::{Excluded, Unbounded};

use super::{Item, Out, Rows, RowsOf, Streamed, Touched};
use crate::backend::Backend;
use crate::error::{Result, ZoeError};
use crate::format::{self, KeySpace, outbox::MessageKey};
use crate::kv::{self, DurableRow, Flavour};
use crate::types::Tid;
use crate::{mark, outbox};

/// The most rows of one read of a table.
const MOST_ROWS: usize = 256;

/// A read of more bytes than this makes the next read shorter.
const LARGE_READ: usize = 1 << 20;

/// A table, or a part of it, that a state gives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Section {
    /// The end of each sequence.
    Sequences,
    /// The rows of the namespaces of a flavour, or of one namespace.
    Namespaces(Flavour, Option<Vec<u8>>),
    /// The messages after a tid.
    Outbox(Tid),
    Consumers,
    Marks,
    Kept,
    /// The pack watermark, the last row of each state.
    Watermark,
}

impl Section {
    /// Return the sections of the whole state.
    pub(super) fn whole() -> VecDeque<Self> {
        VecDeque::from([
            Self::Sequences,
            Self::Namespaces(Flavour::Ephemeral, None),
            Self::Namespaces(Flavour::Durable, None),
            Self::Outbox(Tid::ZERO),
            Self::Consumers,
            Self::Marks,
            Self::Kept,
            Self::Watermark,
        ])
    }

    /// Return the sections of what the commits after `from` wrote, where
    /// `written` tells what each of them wrote.
    pub(super) fn touched(written: impl Iterator<Item = Touched>, from: Tid) -> VecDeque<Self> {
        let mut all = Touched::default();
        for commit in written {
            all.names.extend(commit.names);
            all.messages |= commit.messages;
            all.marks |= commit.marks;
        }
        let names = all.names.into_iter();
        let mut sections: VecDeque<Self> = names
            .map(|(flavour, name)| Self::Namespaces(flavour, Some(name)))
            .collect();
        if all.messages {
            sections.push_back(Self::Outbox(from));
        }
        if all.marks {
            sections.push_back(Self::Marks);
        }
        sections.push_back(Self::Watermark);
        sections
    }
}

/// The state of a store in one snapshot of its tables.
pub(super) struct State {
    tables: Box<dyn Backend>,
    /// The tid of the consumers (`consumers`).
    published: Tid,
    sections: VecDeque<Section>,
    /// The last key that the first section gave, or `None` before its
    /// first row.
    after: Option<Vec<u8>>,
    /// True before the first rows of the first section.
    first: bool,
    /// The rows of the next read. Large rows make it small, so a read does
    /// not hold many large rows.
    chunk: usize,
}

impl State {
    /// Return the state of `tables`, a frozen backend, with `sections`.
    /// `published` is the last published tid. The caller read it and opened
    /// `tables` under the mutex of the outbox.
    pub(super) fn new(
        tables: Box<dyn Backend>,
        published: Tid,
        sections: VecDeque<Section>,
    ) -> Self {
        Self {
            published: published.min(tables.last_tid()),
            tables,
            sections,
            after: None,
            first: true,
            chunk: 1,
        }
    }

    /// Return the tid that the state is as of.
    pub(super) fn tid(&self) -> Tid {
        self.tables.last_tid()
    }

    /// Give the next rows into `out`, until it is full. Return false at the
    /// end of the state.
    pub(super) fn next(&mut self, out: &mut Out) -> Result<bool> {
        while !out.full() {
            let Some(section) = self.sections.front().cloned() else {
                return Ok(false);
            };
            if !self.rows(&section, out)? {
                self.sections.pop_front();
                self.after = None;
                self.first = true;
            }
        }
        Ok(!self.sections.is_empty())
    }

    /// Give the next rows of `section`. Return false at its end.
    fn rows(&mut self, section: &Section, out: &mut Out) -> Result<bool> {
        let (of, name) = match section {
            Section::Sequences => {
                for name in self.tables.sequence_names()? {
                    if let Some(end) = self.tables.sequence_end(&name)? {
                        out.push(name.len() + 64, Streamed::Sequence { name, end });
                    }
                }
                return Ok(false);
            }
            Section::Namespaces(flavour, name) => {
                let of = match flavour {
                    Flavour::Ephemeral => RowsOf::Ephemeral,
                    Flavour::Durable => RowsOf::Durable,
                };
                (of, name.as_deref())
            }
            Section::Outbox(_) => (RowsOf::Outbox, None),
            Section::Consumers => {
                let rows = consumers(&*self.tables, self.published)?;
                out.rows(rows);
                return Ok(false);
            }
            Section::Marks => (RowsOf::Marks, None),
            Section::Kept => (RowsOf::Kept, None),
            Section::Watermark => (RowsOf::Watermark, None),
        };
        let name = name.map(utf8).transpose()?;
        let (items, more) = self.read(section)?;
        let size = items.iter().map(Item::size).sum::<usize>();
        self.chunk = if size > LARGE_READ {
            (self.chunk / 2).max(1)
        } else {
            (self.chunk * 2).min(MOST_ROWS)
        };
        // The first rows replace those of the reader, also when there are
        // none. The messages after a tid add to them.
        let adds = matches!(section, Section::Outbox(after) if *after != Tid::ZERO);
        if self.first || !items.is_empty() {
            let rows = Rows {
                of,
                name,
                replace: self.first && !adds,
                tid: self.tid(),
                items,
            };
            self.first = false;
            out.push(size + 64, Streamed::Rows(rows));
        }
        Ok(more)
    }

    /// Read the next rows of `section`, and tell if more can follow.
    fn read(&mut self, section: &Section) -> Result<(Vec<Item>, bool)> {
        let tables = &*self.tables;
        let frames = tables.frames();
        let from = self.after.as_deref().map_or(Unbounded, Excluded);
        let mut items = Vec::new();
        let mut last = None;
        let read = match section {
            Section::Namespaces(flavour, name) => {
                let end = match name {
                    Some(name) => kv::namespace_end(name),
                    None => Unbounded,
                };
                let start = name.as_ref().map(|name| format::kv_key(name, b""));
                let from = match (&self.after, &start) {
                    (None, Some(start)) => std::ops::Bound::Included(start.as_slice()),
                    _ => from,
                };
                let to = end.as_ref().map(Vec::as_slice);
                let rows = tables.kv_rows(*flavour, from, to, self.chunk)?;
                let read = rows.len();
                for (row, bytes) in rows {
                    items.push(namespace_row(*flavour, &row, Some(&bytes), frames)?);
                    last = Some(row);
                }
                read
            }
            Section::Outbox(after) => {
                let rows = tables.outbox_rows(from, Unbounded, self.chunk, true)?;
                let read = rows.len();
                for (key, bytes) in rows {
                    self.after(&key, &last, || outbox::corrupt_message(&key))?;
                    let parsed = format::outbox::split_message_key(&key)
                        .ok_or_else(|| outbox::corrupt_message(&key))?;
                    if parsed.tid > *after {
                        items.push(message(&key, &parsed, &bytes, frames)?);
                    }
                    last = Some(key);
                }
                read
            }
            Section::Marks => {
                let rows = tables.mark_rows(from, Unbounded, self.chunk)?;
                let read = rows.len();
                for (key, bytes) in rows {
                    self.after(&key, &last, || mark::corrupt_mark(&key))?;
                    items.push(Item::Mark(mark::decode_mark(&key, &bytes, frames)?));
                    last = Some(key);
                }
                read
            }
            Section::Kept => {
                let from: Option<[u8; 16]> = self
                    .after
                    .as_ref()
                    .and_then(|key| key.as_slice().try_into().ok());
                let from = from.as_ref().map_or(Unbounded, Excluded);
                let rows = tables.kept_rows(from, Unbounded, self.chunk)?;
                let read = rows.len();
                for (key, bytes) in rows {
                    let (oid, tid) = format::split_record_key(&key);
                    self.after(&key, &last, || ZoeError::CorruptRecord { oid, tid })?;
                    let kept = mark::decode_kept(oid, tid, &bytes, frames)?;
                    items.push(Item::Kept {
                        oid,
                        tid,
                        pack: kept.pack,
                        data: kept.data,
                        blob: kept.blob,
                    });
                    last = Some(key.to_vec());
                }
                read
            }
            Section::Watermark => {
                items.push(Item::Watermark(tables.pack_watermark()?));
                return Ok((items, false));
            }
            Section::Sequences | Section::Consumers => return Ok((items, false)),
        };
        if last.is_some() {
            self.after = last;
        }
        Ok((items, read == self.chunk))
    }

    /// Check that `key` is after the key before it: `last` of this read, or
    /// the last one of the read before.
    fn after(
        &self,
        key: &[u8],
        last: &Option<Vec<u8>>,
        corrupt: impl FnOnce() -> ZoeError,
    ) -> Result<()> {
        match last.as_ref().or(self.after.as_ref()) {
            Some(last) if key <= last.as_slice() => Err(corrupt()),
            _ => Ok(()),
        }
    }
}

/// Return `name` as text.
fn utf8(name: &[u8]) -> Result<String> {
    String::from_utf8(name.to_vec())
        .map_err(|_| ZoeError::Format("the name of a namespace is not UTF-8".to_owned()))
}

/// Return the row `row` of `flavour` with its stored frame `bytes`, or its
/// removal for `None`.
pub(crate) fn namespace_row(
    flavour: Flavour,
    row: &[u8],
    bytes: Option<&[u8]>,
    frames: &format::Frames,
) -> Result<Item> {
    let corrupt = || kv::corrupt(flavour, row);
    let (name, key) = format::split_kv_key(row).ok_or_else(corrupt)?;
    let name = std::str::from_utf8(name).map_err(|_| corrupt())?.to_owned();
    let key = key.to_vec();
    let Some(bytes) = bytes else {
        return Ok(Item::Removed { flavour, name, key });
    };
    let kv::Row { expiry, value } = kv::decode_row(flavour, row, bytes, frames)?;
    Ok(match expiry {
        Some(expiry) => Item::Ephemeral {
            name,
            key,
            expiry,
            value,
        },
        None => Item::Durable(DurableRow {
            name,
            key,
            payload: value,
        }),
    })
}

/// Return the message `parsed`, the parts of `key`, with its frame `bytes`.
pub(crate) fn message(
    key: &[u8],
    parsed: &MessageKey<'_>,
    bytes: &[u8],
    frames: &format::Frames,
) -> Result<Item> {
    let payload = outbox::decode(KeySpace::Outbox, key, bytes, frames, || {
        outbox::corrupt_message(key)
    })?;
    Ok(Item::Message {
        topic: parsed.topic.to_owned(),
        tid: parsed.tid,
        index: parsed.index,
        payload,
    })
}

/// Return every consumer of `tables`, as of `most`: the last published tid,
/// or the last tid of the reader when that one is before it.
///
/// The caller holds the mutex of the outbox over the read of the last
/// published tid and of the rows. So each subscription with a position
/// before `most` is in the rows, and a later one starts at `most` or after
/// it. The sweep of a standby needs this.
///
/// A position after `most` is `most`: the reader does not hold the
/// transactions after it, and a consumer that goes back reads some of them
/// twice and loses none.
pub(super) fn consumers(tables: &dyn Backend, most: Tid) -> Result<Rows> {
    let mut items = Vec::new();
    let mut last: Option<Vec<u8>> = None;
    for (key, bytes) in tables.consumer_rows(Unbounded, Unbounded, usize::MAX)? {
        let corrupt = || outbox::corrupt_consumer(&key);
        if last.as_ref().is_some_and(|last| key <= *last) {
            return Err(corrupt());
        }
        let (topic, name) = format::outbox::split_consumer_key(&key).ok_or_else(corrupt)?;
        let (position, state) = outbox::decode_row(&key, &bytes, tables.frames())?;
        items.push(Item::Consumer {
            topic: topic.to_owned(),
            name: name.to_owned(),
            position: position.min(most),
            state,
        });
        last = Some(key);
    }
    Ok(Rows {
        of: RowsOf::Consumers,
        name: None,
        replace: true,
        tid: most,
        items,
    })
}
