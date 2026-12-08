//! The scrub of the log: a read of the entries after the folded tid from
//! the disk, with the check of their checksums (N13).
//!
//! The scrub takes the uses of the segments whose entries the tables may
//! not hold yet, under the mutex of the segments, and reads their files
//! without it. Within one use, the leader writes each entry once, at an
//! offset after the entry before, and nobody writes over it. So the bytes
//! of an entry stay the same while its use lasts. A fault in a use counts
//! only when the segment still holds that use after the read: else the
//! fold retired the use, and a new use can have written over it.

use std::ops::ControlFlow;
use std::sync::Arc;

use crate::backend::Backend;
use crate::format::Frames;
use crate::format::wal::{self, ENTRY_HEADER_LEN, EntryHeader, OpKind, SEGMENT_HEADER_LEN};
use crate::scrub::LogItem;
use crate::types::Tid;

use super::Logged;
use super::fold;
use super::segments::Use;
use super::table::{LogEntry, Picked};

impl Logged {
    /// Check the entries of the log after the folded tid, as
    /// `Backend::scrub_log` tells.
    pub(super) fn scrub(
        &self,
        each: &mut dyn FnMut(LogItem) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        let core = &self.core;
        let folded = core.redb.last_tid();
        let frames = core.redb.frames();
        let mut before = Tid::ZERO;
        for used in core.segments.uses() {
            if used.last > folded {
                let mut faults = Vec::new();
                read_use(&used, folded, before, frames, each, &mut faults)?;
                if core.segments.holds(used.seg.number, used.epoch) {
                    for (tid, problem) in faults {
                        each(LogItem::Fault { tid, problem })?;
                    }
                }
            }
            before = used.last;
        }
        ControlFlow::Continue(())
    }
}

/// Read the entries of `used` from the disk, and give each entry after
/// `folded` that passes to `each`. Put each fault in `faults`, with the tid
/// that it names: the last tid of an entry whose body fails, or the tid
/// before an entry whose header fails. `before` is the last tid of the use
/// before. A header that fails ends the read of the use: it gives the
/// length of its entry. `own` gives the frames of the store.
fn read_use(
    used: &Use,
    folded: Tid,
    mut before: Tid,
    own: &Frames,
    each: &mut dyn FnMut(LogItem) -> ControlFlow<()>,
    faults: &mut Vec<(Tid, String)>,
) -> ControlFlow<()> {
    let seg = &used.seg;
    let mut offset = SEGMENT_HEADER_LEN;
    loop {
        let done = match used.end {
            Some(end) => offset >= end,
            None => before == used.last && offset > SEGMENT_HEADER_LEN,
        };
        if done {
            return ControlFlow::Continue(());
        }
        let mut head = [0; ENTRY_HEADER_LEN];
        let header = match seg.read(offset, &mut head) {
            Ok(()) => EntryHeader::decode(&head).filter(|header| header.epoch == used.epoch),
            Err(error) => {
                faults.push((
                    before,
                    format!("the entry after this tid does not read: {error}"),
                ));
                return ControlFlow::Continue(());
            }
        };
        let Some(header) = header else {
            faults.push((
                before,
                "the header of the entry after this tid fails its checksum".to_owned(),
            ));
            return ControlFlow::Continue(());
        };
        let Some(len) = header.len() else {
            faults.push((
                before,
                "the entry after this tid has a length past the end".to_owned(),
            ));
            return ControlFlow::Continue(());
        };
        let next = offset.saturating_add(len);
        if header.last > folded {
            match read_entry(seg, offset, len, &header, own) {
                Ok(frames) => each(LogItem::Entry { bytes: len, frames })?,
                Err(problem) => faults.push((header.last, problem)),
            }
        }
        before = header.last;
        offset = next;
    }
}

/// Read the entry of `len` bytes at `offset` of `seg`, whose header is
/// `header`, and check its body and each of its frames with `own`, the
/// frames of the store: the checksum, the flag and the branch id. Return
/// the number of its frames, or the text of a fault.
fn read_entry(
    seg: &super::Seg,
    offset: u64,
    len: u64,
    header: &EntryHeader,
    own: &Frames,
) -> Result<u64, String> {
    let len = usize::try_from(len).map_err(|_| "the entry is longer than the memory".to_owned())?;
    let mut bytes = vec![0; len];
    seg.read(offset, &mut bytes)
        .map_err(|error| format!("the entry does not read: {error}"))?;
    let body_end = ENTRY_HEADER_LEN + header.body_len as usize;
    let body = bytes
        .get(ENTRY_HEADER_LEN..body_end)
        .ok_or_else(|| "the body of the entry fails its checksum".to_owned())?;
    if !header.body_passes(&bytes[..ENTRY_HEADER_LEN], body) {
        return Err("the body of the entry fails its checksum".to_owned());
    }
    let (ops, _) = wal::parse(&bytes, header)
        .map_err(|rule| format!("the entry breaks a rule of its format: {rule}"))?;
    let frames = ops
        .iter()
        .filter(|op| {
            !matches!(
                op.kind,
                OpKind::RemoveEphemeral | OpKind::RemoveDurable | OpKind::Expiry | OpKind::Unmark
            )
        })
        .count() as u64;
    let count = ops.len();
    let picked = Picked {
        tid: header.last,
        entry: Arc::new(LogEntry { bytes, ops }),
        ops: 0..count,
        bytes: 0,
    };
    fold::check(std::slice::from_ref(&picked), own)
        .map_err(|error| format!("a frame of the entry fails its checksum: {error}"))?;
    Ok(frames)
}
