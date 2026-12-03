//! Pack safety (spike): the retention window, its revert and its close,
//! the marks and the kept revisions.
//!
//! With `Options::pack_retention`, a pack moves each row that it removes
//! into `pack_window`, under its pack tid P: the stored frame of the row,
//! byte for byte. A header row at P holds the time of the pack, the
//! watermark before the pack and the state of the window. The readers never
//! read the window.
//!
//! The revert gives back the window at the pack watermark W, and sets the
//! watermark before the pack again. The close removes the windows that the
//! retention no longer keeps: first the header, then the rows, in batches.
//!
//! A mark keeps one revision. A pack that would remove a marked revision
//! moves it into `pack_kept`, so `records` keeps the newest records of each
//! object only. `Store::load_serial` and `Store::load_blob` read
//! `pack_kept` when `records` has no row.

use std::collections::{BTreeMap, HashSet};
use std::time::UNIX_EPOCH;

use super::{BATCH, Pack, lock, put_framed};
use crate::backend::{BlobRecord, RawTable, TxnMeta, WriteTxn};
use crate::error::{Result, ZoeError};
use crate::format::pack as moved;
use crate::format::{self, KeySpace};
use crate::store::Store;
use crate::types::{Oid, Tid};

/// What a revert gave back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackRevert {
    /// The pack tid of the window.
    pub pack: Tid,
    /// The records that went back into `records`.
    pub records: u64,
    /// The transaction rows that went back into `txns`.
    pub txns: u64,
    /// The text deltas that went back into `text_deltas`.
    pub deltas: u64,
    /// The rows that went back into `pack_kept` and `pack_marks`.
    pub kept: u64,
}

/// A record that a revert puts back: its key, the payload of the moved
/// record, and the window key to remove, or `None` for a kept row.
type Back = (Vec<u8>, Vec<u8>, Option<Vec<u8>>);

/// The tags of the rows of a window, in the order of the close.
const ROW_TAGS: [u8; 5] = [
    KeySpace::Records as u8,
    KeySpace::Txns as u8,
    KeySpace::TextDeltas as u8,
    KeySpace::PackMarks as u8,
    KeySpace::PackKept as u8,
];

fn bad(what: &str, error: impl std::fmt::Debug) -> ZoeError {
    ZoeError::Format(format!("{what}: {error:?}"))
}

/// Return the key just after `key`.
fn after(key: &[u8]) -> Vec<u8> {
    let mut next = key.to_vec();
    next.push(0);
    next
}

/// Decode the frame of the window row `key`, and return its payload.
fn window_payload(key: &[u8], frame: &[u8]) -> Result<Vec<u8>> {
    let frame =
        format::decode_frame(KeySpace::PackWindow, key, frame).map_err(|e| bad("window row", e))?;
    Ok(frame.data.into_owned())
}

/// Decode the frame of the kept row `key`, and return the pack tid that
/// moved it and the payload of a moved record.
fn kept_payload(key: &[u8], frame: &[u8]) -> Result<(Tid, Vec<u8>)> {
    let frame =
        format::decode_frame(KeySpace::PackKept, key, frame).map_err(|e| bad("kept row", e))?;
    let data = frame.data;
    let pack = data
        .get(..8)
        .and_then(|b| b.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| bad("kept row", "short payload"))?;
    Ok((Tid(pack), data[8..].to_vec()))
}

impl Store {
    /// Return the time of the store clock, in milliseconds since the Unix
    /// epoch.
    pub(crate) fn now_ms(&self) -> u64 {
        self.clock
            .now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }

    /// Return the window that a pack at `tid` moves rows into: the window
    /// of `tid` when the store keeps windows and the pack sets the
    /// watermark, or when that window is open already.
    pub(crate) fn window_for(&self, tid: Tid, watermark: Tid) -> Result<Option<Tid>> {
        if self.pack_retention.is_none() {
            return Ok(None);
        }
        if tid > watermark {
            return Ok(Some(tid));
        }
        Ok(self.window_header(tid)?.map(|_| tid))
    }

    /// Return the header of the window of `pack`, if it has one.
    fn window_header(&self, pack: Tid) -> Result<Option<moved::Header>> {
        let key = moved::header_key(pack);
        let Some(frame) = self.backend.raw_get(RawTable::Window, &key)? else {
            return Ok(None);
        };
        let payload = window_payload(&key, &frame)?;
        moved::decode_header(&payload)
            .map(Some)
            .ok_or_else(|| bad("window header", "bad payload"))
    }

    /// Return the windows that have a header, oldest first.
    pub fn pack_windows(&self) -> Result<Vec<(Tid, moved::Header)>> {
        let rows =
            self.backend
                .raw_range(RawTable::Window, &[moved::HEADER], Some(&[1]), usize::MAX)?;
        let mut out = Vec::new();
        for (key, frame) in rows {
            let (_, pack, _) =
                moved::split_window_key(&key).ok_or_else(|| bad("window key", "short"))?;
            let header = moved::decode_header(&window_payload(&key, &frame)?)
                .ok_or_else(|| bad("window header", "bad payload"))?;
            out.push((pack, header));
        }
        Ok(out)
    }

    /// Run `stage` in one backend write under the commit sequencer, with
    /// the last tid. An error of the write halts the store, as an error of
    /// a pack batch does.
    fn spike_write(
        &self,
        stage: impl FnOnce(&mut (dyn WriteTxn + '_), Tid) -> Result<()>,
    ) -> Result<()> {
        let mut sequencer = self.lock_sequencer();
        let last = (*sequencer).ok_or(ZoeError::Halted)?;
        let written = (|| {
            let mut write = self.backend.begin_write()?;
            stage(&mut *write, last)?;
            write.commit()
        })();
        if written.is_err() {
            *sequencer = None;
        }
        written
    }

    /// Close the windows that the retention no longer keeps, now. Return
    /// the number of rows that the close removed.
    pub fn pack_close(&self) -> Result<u64> {
        self.writable()?;
        let _running = lock(&self.packing.running);
        self.close_windows(self.now_ms())
    }

    /// Close every open window, whatever its age (spike probe).
    pub fn pack_close_all(&self) -> Result<u64> {
        self.writable()?;
        let _running = lock(&self.packing.running);
        self.close_windows(u64::MAX)
    }

    /// Close each open window older than the retention at `now_ms`, and
    /// each window of a store without retention. The close removes the
    /// header first: from then on the window cannot be reverted. Then it
    /// removes the rows of each window without a header, in batches, with
    /// their blob files after an intent file, as a pack removes them.
    pub(crate) fn close_windows(&self, now_ms: u64) -> Result<u64> {
        let mut open = HashSet::new();
        for (pack, header) in self.pack_windows()? {
            let due = header.state == moved::OPEN
                && self.pack_retention.is_none_or(|retention| {
                    let retention = u64::try_from(retention.as_millis()).unwrap_or(u64::MAX);
                    header.time_ms.saturating_add(retention) <= now_ms
                });
            if due {
                self.spike_write(|write, _| {
                    write.raw_remove(RawTable::Window, &moved::header_key(pack))?;
                    Ok(())
                })?;
            } else {
                open.insert(pack);
            }
        }
        let blobs = self.blobs();
        let mut removed = 0;
        for tag in ROW_TAGS {
            let mut from = vec![tag];
            let to = [tag + 1];
            loop {
                let rows = self
                    .backend
                    .raw_range(RawTable::Window, &from, Some(&to), BATCH)?;
                let Some((last, _)) = rows.last() else {
                    break;
                };
                from = after(last);
                let mut gone = Vec::new();
                let mut by_tid: BTreeMap<Tid, Vec<Oid>> = BTreeMap::new();
                let mut files = Vec::new();
                for (key, frame) in rows {
                    let (_, pack, inner) =
                        moved::split_window_key(&key).ok_or_else(|| bad("window key", "short"))?;
                    if open.contains(&pack) {
                        continue;
                    }
                    let has_blob = match tag {
                        t if t == KeySpace::Records as u8 => {
                            let payload = window_payload(&key, &frame)?;
                            moved::decode_moved(&payload).is_some_and(|(_, b)| b.is_some())
                        }
                        t if t == KeySpace::PackKept as u8 => {
                            let payload = window_payload(&key, &frame)?;
                            let (_, payload) = kept_payload(inner, &payload)?;
                            moved::decode_moved(&payload).is_some_and(|(_, b)| b.is_some())
                        }
                        _ => false,
                    };
                    if has_blob {
                        let (oid, tid) = moved::split_revision(inner)
                            .ok_or_else(|| bad("window key", "short revision"))?;
                        by_tid.entry(tid).or_default().push(oid);
                        files.push((oid, tid));
                    }
                    gone.push(key);
                }
                if gone.is_empty() {
                    continue;
                }
                let mut intents = Vec::new();
                for (tid, oids) in &by_tid {
                    intents.push(blobs.intend_removal(*tid, oids)?);
                }
                self.spike_write(|write, _| {
                    for key in &gone {
                        write.raw_remove(RawTable::Window, key)?;
                    }
                    Ok(())
                })?;
                blobs.remove_files(&files)?;
                for intent in intents {
                    blobs.finished(Some(intent));
                }
                removed += gone.len() as u64;
            }
        }
        Ok(removed)
    }

    /// Give back the window at the pack watermark W: the records, the
    /// blob records, the transaction rows and the text deltas that the
    /// pack at W removed, the kept revisions that it moved, and the kept
    /// rows and the marks that it removed. Then set the watermark before
    /// the pack again. Later commits stay.
    ///
    /// Before it writes, the revert checks that each object of the window
    /// was not written again since the pack, and that each blob file of
    /// the window is there. A failed check refuses the revert with `Undo`
    /// and changes nothing. A store with no window at W refuses it too.
    ///
    /// The revert writes in batches. The first batch sets the state of the
    /// window to reverting; the last one removes the header and sets the
    /// watermark. A revert that stops goes on at the next call, with no
    /// check.
    pub fn pack_revert(&self) -> Result<PackRevert> {
        self.writable()?;
        let _running = lock(&self.packing.running);
        // The tables hold each commit before the checks read them.
        let last = (*self.lock_sequencer()).ok_or(ZoeError::Halted)?;
        self.backend.fold(last)?;
        let pack = self.backend.pack_watermark()?;
        let refused = |reason| ZoeError::Undo { oid: None, reason };
        let header = self
            .window_header(pack)?
            .ok_or(refused("no open window at the pack watermark"))?;
        if header.state == moved::OPEN {
            self.check_revert(pack)?;
            let reverting = moved::Header {
                state: moved::REVERTING,
                ..header
            };
            self.spike_write(|write, _| {
                let key = moved::header_key(pack);
                let payload = moved::encode_header(&reverting);
                put_framed(
                    write,
                    RawTable::Window,
                    KeySpace::PackWindow,
                    &key,
                    &payload,
                )
            })?;
        }
        let mut report = PackRevert {
            pack,
            records: 0,
            txns: 0,
            deltas: 0,
            kept: 0,
        };

        // The transaction rows first, with an oid count of 0. Each record
        // that comes back counts in its row.
        report.txns = self.revert_rows(pack, KeySpace::Txns as u8, |write, key, frame| {
            write.raw_put(RawTable::Txns, key, frame)?;
            let tid = Tid(u64::from_be_bytes(
                key.try_into().map_err(|_| bad("txn key", "length"))?,
            ));
            let data = format::decode_frame(KeySpace::Txns, key, frame)
                .map_err(|e| bad("txn row", e))?
                .data;
            let meta = format::decode_txn(tid, &data).map_err(|e| bad("txn row", e))?;
            write.replace_txn(&TxnMeta {
                oid_count: 0,
                ..meta
            })
        })?;

        // The records of the window, then the kept revisions that the pack
        // moved.
        loop {
            let from = moved::window_key(KeySpace::Records as u8, pack, &[]);
            let to = moved::window_key(KeySpace::Records as u8, Tid(pack.0 + 1), &[]);
            let rows = self
                .backend
                .raw_range(RawTable::Window, &from, Some(&to), BATCH)?;
            if rows.is_empty() {
                break;
            }
            let mut back = Vec::new();
            for (key, frame) in &rows {
                let (_, _, inner) =
                    moved::split_window_key(key).ok_or_else(|| bad("window key", "short"))?;
                back.push((
                    inner.to_vec(),
                    window_payload(key, frame)?,
                    Some(key.clone()),
                ));
            }
            report.records += self.put_back(back)?;
        }
        let mut from = Vec::new();
        loop {
            let rows = self.backend.raw_range(RawTable::Kept, &from, None, BATCH)?;
            let Some((last, _)) = rows.last() else {
                break;
            };
            from = after(last);
            let mut back = Vec::new();
            for (key, frame) in &rows {
                let (moved_by, payload) = kept_payload(key, frame)?;
                if moved_by == pack {
                    back.push((key.clone(), payload, None));
                }
            }
            report.records += self.put_back(back)?;
        }

        report.deltas =
            self.revert_rows(pack, KeySpace::TextDeltas as u8, |write, key, frame| {
                write.raw_put(RawTable::TextDeltas, key, frame)
            })?;
        report.kept = self.revert_rows(pack, KeySpace::PackKept as u8, |write, key, frame| {
            write.raw_put(RawTable::Kept, key, frame)
        })?;
        report.kept += self.revert_rows(pack, KeySpace::PackMarks as u8, |write, key, frame| {
            write.raw_put(RawTable::Marks, key, frame)
        })?;

        self.spike_write(|write, _| {
            write.raw_remove(RawTable::Window, &moved::header_key(pack))?;
            write.set_pack_watermark(header.previous)
        })?;
        Ok(report)
    }

    /// Check that the window at `pack` can be reverted: no object of the
    /// window was written again, and each blob file is there.
    fn check_revert(&self, pack: Tid) -> Result<()> {
        let refused = |oid, reason| ZoeError::Undo {
            oid: Some(oid),
            reason,
        };
        // The newest revision that the pack moved, of each oid.
        let mut newest: BTreeMap<Oid, Tid> = BTreeMap::new();
        let mut files = Vec::new();
        let mut note = |key: &[u8], payload: &[u8]| -> Result<()> {
            let (oid, tid) =
                moved::split_revision(key).ok_or_else(|| bad("window key", "short revision"))?;
            let entry = newest.entry(oid).or_insert(tid);
            *entry = (*entry).max(tid);
            if moved::decode_moved(payload).is_some_and(|(_, b)| b.is_some()) {
                files.push((oid, tid));
            }
            Ok(())
        };
        let mut from = moved::window_key(KeySpace::Records as u8, pack, &[]);
        let to = moved::window_key(KeySpace::Records as u8, Tid(pack.0 + 1), &[]);
        loop {
            let rows = self
                .backend
                .raw_range(RawTable::Window, &from, Some(&to), BATCH)?;
            let Some((last, _)) = rows.last() else {
                break;
            };
            from = after(last);
            for (key, frame) in &rows {
                note(&key[9..], &window_payload(key, frame)?)?;
            }
        }
        let mut from = Vec::new();
        loop {
            let rows = self.backend.raw_range(RawTable::Kept, &from, None, BATCH)?;
            let Some((last, _)) = rows.last() else {
                break;
            };
            from = after(last);
            for (key, frame) in &rows {
                let (moved_by, payload) = kept_payload(key, frame)?;
                if moved_by == pack {
                    note(key, &payload)?;
                }
            }
        }
        for (&oid, &moved_tid) in &newest {
            // The oldest record of the oid that the pack left must follow
            // the newest record that it moved.
            let keys = self.backend.record_keys(oid, 1)?;
            if let Some(&(first, tid)) = keys.first()
                && first == oid
            {
                let frame = self
                    .backend
                    .raw_get(RawTable::Records, &format::record_key(oid, tid))?
                    .ok_or(ZoeError::NotFound { oid })?;
                if tid <= moved_tid || format::frame_prev(&frame) != moved_tid {
                    return Err(refused(oid, "the object was written again after the pack"));
                }
            }
        }
        for (oid, tid) in files {
            if !self.blobs().has_file(oid, tid)? {
                return Err(refused(oid, "a blob file of the window is missing"));
            }
        }
        Ok(())
    }

    /// Give back the rows of the window of `pack` with the tag `tag`, in
    /// batches: `put` stages each row under its key in its key space, and
    /// the batch removes the window row. Return the number of rows.
    fn revert_rows(
        &self,
        pack: Tid,
        tag: u8,
        mut put: impl FnMut(&mut (dyn WriteTxn + '_), &[u8], &[u8]) -> Result<()>,
    ) -> Result<u64> {
        let from = moved::window_key(tag, pack, &[]);
        let to = moved::window_key(tag, Tid(pack.0 + 1), &[]);
        let mut count = 0;
        loop {
            let rows = self
                .backend
                .raw_range(RawTable::Window, &from, Some(&to), BATCH)?;
            if rows.is_empty() {
                return Ok(count);
            }
            let mut decoded = Vec::with_capacity(rows.len());
            for (key, frame) in &rows {
                decoded.push((key, window_payload(key, frame)?));
            }
            self.spike_write(|write, _| {
                for (key, payload) in &decoded {
                    put(write, &key[9..], payload)?;
                    write.raw_remove(RawTable::Window, key)?;
                }
                Ok(())
            })?;
            count += rows.len() as u64;
        }
    }

    /// Put back the moved records of `back`, in one backend write: each is
    /// the record key, the payload of a moved record, and the window key
    /// to remove, or `None` to remove the kept row. Each record counts in
    /// its transaction row.
    fn put_back(&self, back: Vec<Back>) -> Result<u64> {
        if back.is_empty() {
            return Ok(0);
        }
        let mut counts: BTreeMap<Tid, u64> = BTreeMap::new();
        for (key, _, _) in &back {
            let (_, tid) = moved::split_revision(key).ok_or_else(|| bad("record key", "short"))?;
            *counts.entry(tid).or_default() += 1;
        }
        let mut rows = Vec::new();
        for (&tid, &count) in &counts {
            let row = self
                .backend
                .iter_txns(tid, tid)
                .next()
                .unwrap_or(Err(ZoeError::CorruptTxn { tid }))?;
            rows.push(TxnMeta {
                oid_count: row.oid_count + count,
                ..row
            });
        }
        let n = back.len() as u64;
        self.spike_write(|write, _| {
            for (key, payload, window) in &back {
                let (oid, tid) =
                    moved::split_revision(key).ok_or_else(|| bad("record key", "short"))?;
                let (record, blob) =
                    moved::decode_moved(payload).ok_or_else(|| bad("moved record", "short"))?;
                write.put_record_back(oid, tid, record)?;
                if let Some(blob) = blob {
                    write.raw_put(RawTable::Blobs, key, blob)?;
                }
                match window {
                    Some(window) => write.raw_remove(RawTable::Window, window)?,
                    None => write.raw_remove(RawTable::Kept, key)?,
                };
            }
            for row in &rows {
                write.replace_txn(row)?;
            }
            Ok(())
        })?;
        Ok(n)
    }

    /// Keep the revision of `oid` at `tid` for `owner`: a pack does not
    /// remove it. The spike writes the mark out of a transaction, under the
    /// commit sequencer.
    pub fn keep_revision(&self, oid: Oid, tid: Tid, owner: &[u8]) -> Result<()> {
        self.writable()?;
        let key = moved::mark_key(oid, tid, owner);
        self.spike_write(|write, last| {
            put_framed(
                write,
                RawTable::Marks,
                KeySpace::PackMarks,
                &key,
                &last.0.to_le_bytes(),
            )
        })
    }

    /// Release the mark of `owner` on the revision of `oid` at `tid`.
    pub fn release_revision(&self, oid: Oid, tid: Tid, owner: &[u8]) -> Result<()> {
        self.writable()?;
        let key = moved::mark_key(oid, tid, owner);
        self.spike_write(|write, _| {
            write.raw_remove(RawTable::Marks, &key)?;
            Ok(())
        })
    }

    /// Return the kept revision of `oid` at `tid`: its data and its blob
    /// record.
    pub(crate) fn kept_record(
        &self,
        oid: Oid,
        tid: Tid,
    ) -> Result<Option<(Vec<u8>, Option<BlobRecord>)>> {
        let key = format::record_key(oid, tid);
        let Some(frame) = self.backend.raw_get(RawTable::Kept, &key)? else {
            return Ok(None);
        };
        let (_, payload) = kept_payload(&key, &frame)?;
        let (record, blob) =
            moved::decode_moved(&payload).ok_or_else(|| bad("kept row", "short"))?;
        let data = format::decode_frame(KeySpace::Records, &key, record)
            .map_err(|e| bad("kept record", e))?
            .data
            .into_owned();
        let blob = match blob {
            Some(blob) => Some(
                format::decode_frame(KeySpace::Blobs, &key, blob)
                    .and_then(|frame| format::blob::decode_blob(&frame.data))
                    .map_err(|e| bad("kept blob", e))?,
            ),
            None => None,
        };
        Ok(Some((data, blob)))
    }
}

impl Pack<'_> {
    /// Remove the kept revisions that no mark keeps, and, when the pack
    /// does not keep marked revisions, every kept revision and every mark:
    /// into the window, or for good with their blob files.
    pub(super) fn sweep_kept(&mut self, batch: usize) -> Result<()> {
        let store = self.store;
        let backend = &store.backend;
        let blobs = store.blobs();
        let mut from = Vec::new();
        loop {
            let rows = backend.raw_range(RawTable::Kept, &from, None, batch)?;
            let Some((last, _)) = rows.last() else {
                break;
            };
            from = after(last);
            let mut gone = Vec::new();
            let mut by_tid: BTreeMap<Tid, Vec<Oid>> = BTreeMap::new();
            let mut files = Vec::new();
            for (key, frame) in rows {
                let (oid, tid) =
                    moved::split_revision(&key).ok_or_else(|| bad("kept key", "short"))?;
                let to = format::record_key(oid, Tid(tid.0.saturating_add(1)));
                let held = self.keep
                    && !backend
                        .raw_range(RawTable::Marks, &key, Some(&to), 1)?
                        .is_empty();
                if held {
                    continue;
                }
                if self.window.is_none() {
                    let (_, payload) = kept_payload(&key, &frame)?;
                    if moved::decode_moved(&payload).is_some_and(|(_, b)| b.is_some()) {
                        by_tid.entry(tid).or_default().push(oid);
                        files.push((oid, tid));
                    }
                }
                gone.push((key, frame));
            }
            if gone.is_empty() {
                continue;
            }
            let mut intents = Vec::new();
            for (tid, oids) in &by_tid {
                intents.push(blobs.intend_removal(*tid, oids)?);
            }
            let window = self.window;
            store.spike_write(|write, _| {
                for (key, frame) in &gone {
                    if let Some(pack) = window {
                        let key = moved::window_key(KeySpace::PackKept as u8, pack, key);
                        put_framed(write, RawTable::Window, KeySpace::PackWindow, &key, frame)?;
                    }
                    write.raw_remove(RawTable::Kept, key)?;
                }
                Ok(())
            })?;
            blobs.remove_files(&files)?;
            for intent in intents {
                blobs.finished(Some(intent));
            }
            self.report.released += gone.len() as u64;
        }
        if self.keep {
            return Ok(());
        }
        loop {
            let rows = backend.raw_range(RawTable::Marks, &[], None, batch)?;
            if rows.is_empty() {
                return Ok(());
            }
            let window = self.window;
            store.spike_write(|write, _| {
                for (key, frame) in &rows {
                    if let Some(pack) = window {
                        let key = moved::window_key(KeySpace::PackMarks as u8, pack, key);
                        put_framed(write, RawTable::Window, KeySpace::PackWindow, &key, frame)?;
                    }
                    write.raw_remove(RawTable::Marks, key)?;
                }
                Ok(())
            })?;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::clock::SystemClock;
    use crate::store::Options;
    use crate::vfs::MemVfs;

    const ROOT: Oid = Oid(0);
    const DAY: Duration = Duration::from_secs(86_400);

    fn record(refs: &[Oid]) -> Vec<u8> {
        let mut p = b"\x80\x03cm\nC\nq\x00.\x80\x03}".to_vec();
        if !refs.is_empty() {
            p.push(b'(');
            for (i, oid) in refs.iter().enumerate() {
                p.extend_from_slice(b"K");
                p.push(u8::try_from(i).unwrap());
                p.extend_from_slice(b"C\x08");
                p.extend_from_slice(&oid.0.to_be_bytes());
                p.extend_from_slice(b"h\x00\x86Q");
            }
            p.push(b'u');
        }
        p.push(b'.');
        p
    }

    fn commit(store: &Store, writes: &[(Oid, Vec<u8>)]) -> Tid {
        let mut txn = store.tpc_begin(b"user", b"", b"").unwrap();
        for (oid, data) in writes {
            let serial = store.load(*oid).map_or(Tid::ZERO, |(_, serial)| serial);
            txn.store(*oid, serial, data).unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap()
    }

    fn options(retention: Option<Duration>) -> Options {
        Options {
            pack_retention: retention,
            ..Options::default()
        }
    }

    fn open(vfs: MemVfs, retention: Option<Duration>) -> Store {
        Store::open_full(vfs, SystemClock, options(retention)).unwrap()
    }

    /// Root links A and B at t1. A links C at t2. Root drops B at t3, A
    /// drops C. A changes at t4. A pack at t4 removes old revisions of
    /// root and A, and the objects B and C.
    fn build(store: &Store) -> Vec<Tid> {
        let (a, b, c) = (Oid(1), Oid(2), Oid(3));
        vec![
            commit(
                store,
                &[(ROOT, record(&[a, b])), (a, record(&[])), (b, record(&[]))],
            ),
            commit(store, &[(a, record(&[c])), (c, record(&[]))]),
            commit(store, &[(ROOT, record(&[a])), (a, record(&[]))]),
            commit(store, &[(a, record(&[a]))]),
        ]
    }

    #[derive(Debug, PartialEq)]
    struct Snapshot {
        records: Vec<(Oid, Tid, Vec<u8>)>,
        txns: Vec<(Tid, u64, String)>,
        count: Option<u64>,
        watermark: Tid,
        kept: Vec<Vec<u8>>,
        marks: Vec<Vec<u8>>,
    }

    fn snapshot(store: &Store) -> Snapshot {
        let backend = &store.backend;
        let mut records = Vec::new();
        let mut from = Some(Oid(0));
        while let Some(start) = from {
            let keys = backend.record_keys(start, 4096).unwrap();
            let Some(&(end, _)) = keys.last() else {
                break;
            };
            for (oid, tid) in keys {
                records.push((oid, tid, backend.load_serial(oid, tid).unwrap().unwrap()));
            }
            from = end.0.checked_add(1).map(Oid);
        }
        let txns = backend
            .iter_txns(Tid::ZERO, Tid(u64::MAX))
            .map(|row| {
                let row = row.unwrap();
                (row.tid, row.oid_count, format!("{row:?}"))
            })
            .collect();
        let keys = |table| {
            backend
                .raw_range(table, &[], None, usize::MAX)
                .unwrap()
                .into_iter()
                .map(|(k, _)| k)
                .collect()
        };
        Snapshot {
            records,
            txns,
            count: store.object_count(),
            watermark: store.pack_watermark().unwrap(),
            kept: keys(RawTable::Kept),
            marks: keys(RawTable::Marks),
        }
    }

    type Shape = (Vec<(Oid, usize, Vec<u8>)>, Vec<(usize, u64)>);

    /// The records and the rows of `s`, with each tid as its position in
    /// `tids`, so that two stores with the same commits compare.
    fn shape(s: &Snapshot, tids: &[Tid]) -> Shape {
        let at = |tid: Tid| tids.iter().position(|&t| t == tid).unwrap();
        (
            s.records
                .iter()
                .map(|(o, t, d)| (*o, at(*t), d.clone()))
                .collect(),
            s.txns.iter().map(|(t, n, _)| (at(*t), *n)).collect(),
        )
    }

    fn window_rows(store: &Store) -> usize {
        store
            .backend
            .raw_range(RawTable::Window, &[], None, usize::MAX)
            .unwrap()
            .len()
    }

    #[test]
    fn the_window_changes_nothing_that_a_reader_sees() {
        let plain = open(MemVfs::new(), None);
        let plain_tids = build(&plain);
        let windowed = open(MemVfs::new(), Some(DAY));
        let tids = build(&windowed);
        let a = plain.pack(plain_tids[3]).unwrap();
        let b = windowed.pack(tids[3]).unwrap();
        assert_eq!((a.records, a.objects), (b.records, b.objects));
        assert_eq!(a.windowed, 0);
        // Six records, two transaction rows.
        assert_eq!(b.windowed, 8, "{b:?}");
        assert_eq!(
            shape(&snapshot(&plain), &plain_tids),
            shape(&snapshot(&windowed), &tids)
        );
        assert_eq!(plain.object_count(), windowed.object_count());
        assert_eq!(window_rows(&windowed), 9);
    }

    #[test]
    fn a_revert_gives_back_the_store_before_the_pack() {
        let store = open(MemVfs::new(), Some(DAY));
        let tids = build(&store);
        let before = snapshot(&store);
        store.pack(tids[3]).unwrap();
        assert_ne!(snapshot(&store), before);
        let revert = store.pack_revert().unwrap();
        assert_eq!((revert.records, revert.txns), (6, 2), "{revert:?}");
        assert_eq!(snapshot(&store), before);
        assert_eq!(window_rows(&store), 0);
        // A second revert has no window at the watermark.
        assert!(matches!(
            store.pack_revert(),
            Err(ZoeError::Undo { oid: None, .. })
        ));
    }

    #[test]
    fn a_revert_keeps_the_commits_after_the_pack() {
        let store = open(MemVfs::new(), Some(DAY));
        let tids = build(&store);
        let before = snapshot(&store);
        store.pack(tids[3]).unwrap();
        let (a, d) = (Oid(1), Oid(4));
        let t5 = commit(&store, &[(ROOT, record(&[a, d])), (d, record(&[]))]);
        let t6 = commit(&store, &[(a, record(&[d]))]);
        let later: Vec<_> = snapshot(&store)
            .records
            .into_iter()
            .filter(|r| r.1 >= t5)
            .collect();
        assert_eq!(later.len(), 3);
        store.pack_revert().unwrap();
        let reverted = snapshot(&store);
        let mut expected = before.records.clone();
        expected.extend(later);
        expected.sort_by_key(|r| (r.0, r.1));
        assert_eq!(reverted.records, expected);
        assert_eq!(reverted.watermark, Tid::ZERO);
        assert_eq!(reverted.count, before.count.map(|n| n + 1));
        assert_eq!(store.load(a).unwrap().1, t6);
    }

    #[test]
    fn a_revert_refuses_an_object_created_again_and_changes_nothing() {
        let store = open(MemVfs::new(), Some(DAY));
        let tids = build(&store);
        store.pack(tids[3]).unwrap();
        // B went with the pack. A commit stores it again as a new object.
        let b = Oid(2);
        commit(&store, &[(b, record(&[]))]);
        let packed = snapshot(&store);
        let refused = store.pack_revert();
        assert!(
            matches!(refused, Err(ZoeError::Undo { oid: Some(oid), .. }) if oid == b),
            "{refused:?}"
        );
        assert_eq!(snapshot(&store), packed);
        assert_eq!(store.pack_windows().unwrap()[0].1.state, moved::OPEN);
    }

    #[test]
    fn a_closed_window_cannot_be_reverted() {
        let store = open(MemVfs::new(), Some(DAY));
        let tids = build(&store);
        store.pack(tids[3]).unwrap();
        let packed = snapshot(&store);
        let now = store.now_ms();
        assert_eq!(store.close_windows(now).unwrap(), 0);
        assert_eq!(store.pack_windows().unwrap().len(), 1);
        assert_eq!(store.close_windows(now + 2 * 86_400_000).unwrap(), 8);
        assert!(store.pack_windows().unwrap().is_empty());
        assert_eq!(window_rows(&store), 0);
        assert_eq!(snapshot(&store), packed);
        assert!(matches!(
            store.pack_revert(),
            Err(ZoeError::Undo { oid: None, .. })
        ));
    }

    #[test]
    fn a_pack_without_retention_closes_every_window() {
        let vfs = MemVfs::new();
        let tids = {
            let store = open(vfs.clone(), Some(DAY));
            let tids = build(&store);
            store.pack(tids[2]).unwrap();
            assert_eq!(store.pack_windows().unwrap().len(), 1);
            tids
        };
        let store = open(vfs, None);
        store.pack(tids[3]).unwrap();
        assert!(store.pack_windows().unwrap().is_empty());
        assert_eq!(window_rows(&store), 0);
    }

    #[test]
    fn only_the_window_at_the_watermark_reverts_newest_first() {
        let store = open(MemVfs::new(), Some(DAY));
        let tids = build(&store);
        let before = snapshot(&store);
        store.pack(tids[2]).unwrap();
        let middle = snapshot(&store);
        store.pack(tids[3]).unwrap();
        assert_eq!(store.pack_windows().unwrap().len(), 2);
        assert_eq!(store.pack_revert().unwrap().pack, tids[3]);
        assert_eq!(snapshot(&store), middle);
        assert_eq!(store.pack_revert().unwrap().pack, tids[2]);
        assert_eq!(snapshot(&store), before);
    }

    #[test]
    fn a_mark_keeps_an_old_revision_for_load_serial_only() {
        let store = open(MemVfs::new(), None);
        let tids = build(&store);
        let a = Oid(1);
        store.keep_revision(a, tids[1], b"versions").unwrap();
        let report = store.pack(tids[3]).unwrap();
        assert_eq!((report.kept, report.records), (1, 6), "{report:?}");
        assert_eq!(store.load_serial(a, tids[1]).unwrap(), record(&[Oid(3)]));
        assert!(matches!(
            store.load_serial(a, tids[0]),
            Err(ZoeError::NotFound { .. })
        ));
        // `records` holds the newest record of A only, so a read before t4
        // finds nothing, as after a pack without the mark.
        assert!(store.load_before(a, tids[3]).unwrap().is_none());
        assert_eq!(store.history(a, 10).unwrap().len(), 1);
        // The release lets the next pack remove the kept revision.
        store.release_revision(a, tids[1], b"versions").unwrap();
        let report = store.pack(tids[3]).unwrap();
        assert_eq!(report.released, 1, "{report:?}");
        assert!(matches!(
            store.load_serial(a, tids[1]),
            Err(ZoeError::NotFound { .. })
        ));
    }

    #[test]
    fn a_mark_keeps_a_revision_of_an_unreachable_object() {
        let store = open(MemVfs::new(), None);
        let tids = build(&store);
        let b = Oid(2);
        store.keep_revision(b, tids[0], b"versions").unwrap();
        store.pack(tids[3]).unwrap();
        assert!(matches!(store.load(b), Err(ZoeError::NotFound { .. })));
        assert_eq!(store.load_serial(b, tids[0]).unwrap(), record(&[]));
    }

    #[test]
    fn a_pack_that_does_not_keep_ignores_and_removes_the_marks() {
        let vfs = MemVfs::new();
        let tids = {
            let store = open(vfs.clone(), None);
            let tids = build(&store);
            store.keep_revision(Oid(1), tids[1], b"versions").unwrap();
            store.keep_revision(Oid(1), tids[0], b"versions").unwrap();
            store.pack(tids[2]).unwrap();
            tids
        };
        let store = Store::open_full(
            vfs,
            SystemClock,
            Options {
                pack_keep: false,
                ..Options::default()
            },
        )
        .unwrap();
        let report = store.pack(tids[3]).unwrap();
        assert_eq!(report.released, 2, "{report:?}");
        let s = snapshot(&store);
        assert!(s.kept.is_empty() && s.marks.is_empty());
    }

    #[test]
    fn a_revert_gives_back_a_kept_revision_and_a_released_one() {
        let store = open(MemVfs::new(), Some(DAY));
        let tids = build(&store);
        store.keep_revision(Oid(1), tids[1], b"versions").unwrap();
        let before = snapshot(&store);
        let report = store.pack(tids[3]).unwrap();
        assert_eq!(report.kept, 1);
        store.pack_revert().unwrap();
        assert_eq!(snapshot(&store), before);

        // A pack after a release moves the kept row into its window.
        store.pack(tids[2]).unwrap();
        let middle = snapshot(&store);
        assert_eq!(middle.kept.len(), 1);
        store
            .release_revision(Oid(1), tids[1], b"versions")
            .unwrap();
        let middle = snapshot(&store);
        store.pack(tids[3]).unwrap();
        assert!(snapshot(&store).kept.is_empty());
        store.pack_revert().unwrap();
        assert_eq!(snapshot(&store), middle);
    }

    #[test]
    fn a_paced_pack_removes_what_a_full_pack_removes() {
        let full = open(MemVfs::new(), None);
        let full_tids = build(&full);
        let paced = open(MemVfs::new(), None);
        let tids = build(&paced);
        let a = full.pack(full_tids[3]).unwrap();
        let mut pauses = 0;
        let b = paced
            .pack_paced(tids[3], 1, || {
                pauses += 1;
                false
            })
            .unwrap();
        assert_eq!(a, b);
        assert!(pauses >= 6, "{pauses}");
        assert_eq!(
            shape(&snapshot(&full), &full_tids),
            shape(&snapshot(&paced), &tids)
        );
    }

    #[test]
    fn every_crash_image_of_a_pack_and_its_revert_reverts_to_the_store_before() {
        let built = MemVfs::new();
        let tids = build(&open(built.clone(), Some(DAY)));
        let vfs = built.durable_copy();
        let before = {
            let store = open(vfs.clone(), Some(DAY));
            store.keep_revision(Oid(1), tids[1], b"versions").unwrap();
            let before = snapshot(&store);
            vfs.mark("marked");
            store.pack_in_batches(tids[3], 1, || {}).unwrap();
            vfs.mark("packed");
            store.pack_revert().unwrap();
            vfs.mark("reverted");
            before
        };
        let images = vfs.crash_images();
        assert!(images.len() > 10, "{}", images.len());
        for image in &images {
            if !image.is_after("marked") {
                continue;
            }
            let what = format!("{image:?}");
            let store = open(image.vfs(), Some(DAY));
            if !store.pack_windows().unwrap().is_empty() {
                store
                    .pack_revert()
                    .unwrap_or_else(|e| panic!("{what}: {e}"));
            }
            assert_eq!(snapshot(&store), before, "{what}");
        }
    }
}
