//! The read of whole commits from the unfolded table, for the live part of
//! a stream (ADR 0075, section 2).
//!
//! The table holds each write of its commits, so one commit comes whole
//! from it. The read takes the lock of the table for a short time and
//! decodes the frames after it, so it stops no commit.

use std::collections::BTreeMap;

use crate::error::{Result, ZoeError};
use crate::format::wal::OpKind;
use crate::format::{self, Frames};
use crate::kv::Flavour;
use crate::stream::{Commit, Item, message, namespace_row};
use crate::text::{LiveText, TextDelta};
use crate::types::{Oid, Tid};
use crate::{mark, outbox, text};

use super::Logged;
use super::read::{blob, record, txn_row};
use super::table::Picked;

impl Logged {
    /// Return the commits after `after` and at or before `to`, as
    /// `Backend::logged_commits` tells.
    pub(super) fn commits_after(
        &self,
        after: Tid,
        to: Tid,
        bytes: u64,
    ) -> Result<Option<Vec<Commit>>> {
        let core = &self.core;
        let picked = {
            let table = core.read_table();
            // The backlog has no gap, and a direct batch waits until it is
            // empty. The fold removes a commit under the write lock of the
            // table, after the tables hold it.
            let held = table.front().is_some_and(|front| front <= after)
                || crate::backend::Backend::last_tid(&core.redb) <= after;
            if !held {
                return Ok(None);
            }
            table.commit_refs(Tid(after.0.saturating_add(1)), to, core.published())
        };
        let frames = core.redb.frames();
        let mut commits = Vec::new();
        let mut size = 0;
        for commit in &picked {
            if size >= bytes {
                break;
            }
            size += commit.bytes;
            commits.push(decode(commit, frames)?);
        }
        Ok(Some(commits))
    }
}

/// Decode each op of `commit`.
fn decode(commit: &Picked, frames: &Frames) -> Result<Commit> {
    let (tid, entry) = (commit.tid, &*commit.entry);
    let row = txn_row(entry, &commit.ops, tid, frames)?;
    let mut items = Vec::with_capacity(commit.ops.len());
    // The place of the record of each oid: the blob records come after the
    // records.
    let mut records: BTreeMap<Oid, usize> = BTreeMap::new();
    for op in &entry.ops[commit.ops.clone()] {
        let (key, bytes) = (entry.key(op), entry.frame(op));
        match op.kind {
            // The key of an expiry comes with its row.
            OpKind::Txn | OpKind::Expiry => {}
            OpKind::Record => {
                let data = record(op.oid, tid, bytes, frames)?.data;
                records.insert(op.oid, items.len());
                items.push(Item::Record {
                    oid: op.oid,
                    data: (!data.is_empty()).then_some(data),
                    blob: None,
                });
            }
            OpKind::Blob => {
                let found = records.get(&op.oid).and_then(|&at| items.get_mut(at));
                let Some(Item::Record { blob: slot, .. }) = found else {
                    return Err(ZoeError::CorruptBlob { oid: op.oid, tid });
                };
                *slot = Some(blob(op.oid, tid, bytes, frames)?);
            }
            OpKind::Ephemeral => {
                items.push(namespace_row(Flavour::Ephemeral, key, Some(bytes), frames)?);
            }
            OpKind::Durable => {
                items.push(namespace_row(Flavour::Durable, key, Some(bytes), frames)?);
            }
            OpKind::RemoveEphemeral => {
                items.push(namespace_row(Flavour::Ephemeral, key, None, frames)?);
            }
            OpKind::RemoveDurable => {
                items.push(namespace_row(Flavour::Durable, key, None, frames)?);
            }
            OpKind::Text => items.push(Item::Text(delta(key, bytes, frames)?)),
            OpKind::Message => {
                let parsed = format::outbox::split_message_key(key)
                    .ok_or_else(|| outbox::corrupt_message(key))?;
                items.push(message(key, &parsed, bytes, frames)?);
            }
            OpKind::Mark => items.push(Item::Mark(mark::decode_mark(key, bytes, frames)?)),
            OpKind::Unmark => {
                let (oid, tid, owner) =
                    format::window::split_mark_key(key).ok_or_else(|| mark::corrupt_mark(key))?;
                items.push(Item::Unmark {
                    oid,
                    tid,
                    owner: owner.to_owned(),
                });
            }
        }
    }
    Ok(Commit {
        tid,
        user: row.user,
        description: row.description,
        extension: row.extension,
        items,
    })
}

/// Decode the delta `key` with its frame `bytes`.
fn delta(key: &[u8], bytes: &[u8], frames: &Frames) -> Result<TextDelta> {
    let (parts, prefix, _) = format::text::split_key(key).ok_or_else(|| text::corrupt_key(key))?;
    let (_, payload) = text::decode_in(prefix, key, bytes, frames)?;
    let live = format::text::decode_payload(&payload)
        .map_err(|()| text::corrupt(prefix, key))?
        .filter(|_| parts.rid.is_some());
    Ok(TextDelta {
        catalog: parts.catalog,
        index: parts.index.to_owned(),
        rid: parts.rid,
        text: live.map(|(language, text)| LiveText {
            language: language.to_owned(),
            text: text.to_owned(),
        }),
    })
}
