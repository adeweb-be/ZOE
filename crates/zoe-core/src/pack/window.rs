//! The retention window of a pack (ADR 0066, sections 1 to 6).
//!
//! With `Options::pack_retention` above 0, a pack at a tid P after the
//! pack watermark W moves each row that it removes into `pack_window`,
//! under P, byte for byte: a record with its blob record, a transaction
//! row, a text delta, a mark and a kept revision. The blob files stay in
//! place. The batch that writes the watermark writes the header of the
//! window: the time of the pack, W, the state open and the close time. A
//! pack at the tid of an open window moves its rows into that window and
//! leaves its header as it is.
//!
//! `Store::restore_pack_watermark` can raise the watermark to a tid at or
//! before P after the start of the pack. The header then holds that tid
//! in the place of W, so a revert never sets the watermark below a tid
//! that a copy or a restore raised it to. After a raise past P, the window
//! is not at the watermark, and no revert gives it back.
//!
//! No read path opens the window. `Store::pack_revert` gives back the
//! window at W, and only that one: it checks the window and writes
//! nothing, then sets the state of the header to reverting, puts the rows
//! back in batches, and in its last batch removes the header and sets W
//! to the watermark before the pack. A stopped revert leaves the state
//! reverting: every open but the one of the revert then fails with
//! `Format` (`crate::redb`), and the next revert goes on with no check.
//!
//! The close removes each window whose close time is due. It removes the
//! header of each such window in a write of its own, then the rows of
//! each window without a header, in steps, with their blob files behind
//! an intent file. A pack runs the close before its mark, in the steps of
//! the pack, and the sweep of the skins runs it once a minute, when no
//! pack runs, in steps of `Options::pack_step` rows with a pause of
//! `Options::pack_pause` after each. A stop between two steps ends it.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::time::Duration;

use crate::backend::{Back, Backend, Bytes, TxnMeta, WriteTxn};
use crate::error::{Result, ZoeError};
use crate::format::pair::{IDENTITY, Identity};
use crate::format::window::{self, HEADER_LEN, WindowHeader, WindowState};
use crate::format::{self, Frames, KeySpace};
use crate::kv::millis;
use crate::store::Store;
use crate::types::{Oid, Tid};

use super::{BATCH, StepKind, Steps, lock};

/// The tags of the rows of a window, in the order in which a revert puts
/// them back: the transaction rows, the records, the text deltas, the
/// kept revisions and the marks.
const TAGS: [KeySpace; 5] = [
    KeySpace::Txns,
    KeySpace::Records,
    KeySpace::TextDeltas,
    KeySpace::PackKept,
    KeySpace::PackMarks,
];

/// A retention window of a store, as `Store::pack_windows` gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackWindow {
    /// The pack tid P of the window.
    pub pack: Tid,
    /// The header of the window. A window without a header is a close
    /// that a crash or a stop left: the next close goes on.
    pub header: Option<WindowHeader>,
    /// The window has a header that does not read, and `header` is `None`.
    /// Only `Store::verify_windows` gives such a window, with a finding.
    pub damaged: bool,
    /// The rows that the pack moved and that are left, the header not
    /// counted.
    pub rows: u64,
    /// The bytes of the keys and the frames of these rows.
    pub bytes: u64,
}

/// What a close removed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WindowsClosed {
    /// The pack tid of each window whose header the close removed.
    pub windows: Vec<Tid>,
    /// The rows of the windows without a header that the close removed.
    pub rows: u64,
}

/// What a revert gave back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackRevert {
    /// The pack tid of the window.
    pub pack: Tid,
    /// The records that came back into `records`, with their blob records.
    pub records: u64,
    /// The transaction rows that came back.
    pub txns: u64,
    /// The text deltas and the clear deltas that came back.
    pub text_deltas: u64,
    /// The kept revisions that came back into `pack_kept`.
    pub kept: u64,
    /// The marks that came back.
    pub marks: u64,
}

/// A problem that `Store::verify_windows` found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowFinding {
    /// The pack tid of the window, when the key gives it.
    pub pack: Option<Tid>,
    /// What is wrong. It names the row by its key space and the error of
    /// its frame, never by a payload.
    pub problem: String,
}

/// The report of `Store::verify_windows`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WindowCheck {
    /// Each window, in the order of the pack tids.
    pub windows: Vec<PackWindow>,
    /// The findings, in key order.
    pub findings: Vec<WindowFinding>,
}

/// Return the first key of the rows of `space` in the window of the pack
/// at `pack`.
fn rows_start(space: KeySpace, pack: Tid) -> Vec<u8> {
    let mut key = vec![space.tag()];
    key.extend_from_slice(&pack.0.to_be_bytes());
    key
}

/// Return the first key after the rows of `space` in the window of the
/// pack at `pack`.
fn rows_end(space: KeySpace, pack: Tid) -> Vec<u8> {
    match pack.0.checked_add(1) {
        Some(next) => rows_start(space, Tid(next)),
        None => vec![space.tag() + 1],
    }
}

/// Return the error of the row `key` of the key space `space` of a window
/// whose frame does not read: the corruption error of the row that it
/// holds (ADR 0066, section 3).
fn damaged(space: KeySpace, key: &[u8]) -> ZoeError {
    match space {
        KeySpace::Records | KeySpace::PackKept => {
            let (oid, tid) = format::split_record_key(key.try_into().unwrap_or(&[0; 16]));
            ZoeError::CorruptRecord { oid, tid }
        }
        KeySpace::Txns => ZoeError::CorruptTxn {
            tid: Tid(u64::from_be_bytes(key.try_into().unwrap_or([0; 8]))),
        },
        KeySpace::TextDeltas => crate::text::corrupt_key(key),
        _ => ZoeError::Format(format!(
            "a mark of `{}` in a retention window does not read",
            window::MARKS
        )),
    }
}

/// Return the error of a key of `pack_window` that does not parse.
fn bad_key() -> ZoeError {
    ZoeError::Format(format!("a key of `{}` does not parse", window::WINDOW))
}

/// Return the error of a header of `pack_window` that does not read.
fn bad_header(pack: Tid) -> ZoeError {
    ZoeError::Format(format!(
        "the header of the retention window of the pack at {pack:?} does not read"
    ))
}

/// Decode the header `bytes` of the window of the pack at `pack`, as
/// `frames` read it.
fn decode_header(pack: Tid, bytes: &[u8], frames: &Frames) -> Result<WindowHeader> {
    let key = window::header_key(pack);
    let frame = frames
        .decode(KeySpace::PackWindow, &key, bytes)
        .map_err(|e| e.or_damaged("a header of a retention window", bad_header(pack)))?;
    WindowHeader::decode(&frame.data).ok_or_else(|| bad_header(pack))
}

/// A row of a window that decodes: the frames that it holds.
enum Row<'a> {
    /// A record: its frame and the frame of its blob record.
    Record(Oid, Tid, &'a [u8], Option<&'a [u8]>),
    /// A transaction row: its frame and its decoded row.
    Txn(&'a [u8], TxnMeta),
    /// A delta: its frame.
    Text(&'a [u8]),
    /// A kept revision: its frame, and the pack tid, the record frame and
    /// the blob frame inside it.
    Kept(&'a [u8], Tid, Bytes, Option<Bytes>),
    /// A mark: its frame.
    Mark(&'a [u8]),
}

/// The payload of a row of a window, decoded from its outer frame.
struct Payload {
    space: KeySpace,
    key: Bytes,
    data: Bytes,
}

/// Decode the outer frame `bytes` of the row `key` of `pack_window`, as
/// `frames` read it.
fn decode_outer(key: &[u8], bytes: &[u8], frames: &Frames) -> Result<Payload> {
    let (space, _, row) = window::split_row_key(key).ok_or_else(bad_key)?;
    let frame = frames
        .decode(KeySpace::PackWindow, key, bytes)
        .map_err(|e| e.or_damaged("a row of a retention window", damaged(space, row)))?;
    Ok(Payload {
        space,
        key: row.to_vec(),
        data: frame.data.into_owned(),
    })
}

/// Decode the frames that the payload `payload` of a window holds, as
/// `frames` read them. A frame that fails gives the corruption error of
/// its row.
fn decode_inner<'a>(payload: &'a Payload, frames: &Frames) -> Result<Row<'a>> {
    let (space, key) = (payload.space, payload.key.as_slice());
    let check = |inner: KeySpace, bytes: &[u8], error: ZoeError| -> Result<Bytes> {
        frames
            .decode(inner, key, bytes)
            .map(|frame| frame.data.into_owned())
            .map_err(|e| e.or_damaged("a row of a retention window", error))
    };
    match space {
        KeySpace::Records => {
            let (oid, tid) = format::split_record_key(key.try_into().map_err(|_| bad_key())?);
            let (record, blob) =
                window::decode_record(&payload.data).ok_or_else(|| damaged(space, key))?;
            check(KeySpace::Records, record, damaged(space, key))?;
            if let Some(blob) = blob {
                let data = check(KeySpace::Blobs, blob, ZoeError::CorruptBlob { oid, tid })?;
                format::blob::decode_blob(&data).map_err(|_| ZoeError::CorruptBlob { oid, tid })?;
            }
            Ok(Row::Record(oid, tid, record, blob))
        }
        KeySpace::Txns => {
            let data = check(KeySpace::Txns, &payload.data, damaged(space, key))?;
            let tid = Tid(u64::from_be_bytes(key.try_into().map_err(|_| bad_key())?));
            let meta = format::decode_txn(tid, &data).map_err(|_| damaged(space, key))?;
            Ok(Row::Txn(&payload.data, meta))
        }
        KeySpace::TextDeltas => {
            check(KeySpace::TextDeltas, &payload.data, damaged(space, key))?;
            Ok(Row::Text(&payload.data))
        }
        KeySpace::PackMarks => {
            let data = check(KeySpace::PackMarks, &payload.data, damaged(space, key))?;
            window::split_mark_key(key).ok_or_else(|| damaged(space, key))?;
            window::decode_mark(&data).ok_or_else(|| damaged(space, key))?;
            Ok(Row::Mark(&payload.data))
        }
        _ => {
            let (oid, tid) = format::split_record_key(key.try_into().map_err(|_| bad_key())?);
            // The decode checks each frame inside; the split gives them as
            // stored.
            crate::mark::decode_kept(oid, tid, &payload.data, frames)?;
            let (pack, record, blob) = crate::redb::marks::split_kept(
                oid,
                tid,
                &payload.data,
                frames,
                ZoeError::CorruptRecord { oid, tid },
            )?;
            Ok(Row::Kept(&payload.data, pack, record, blob))
        }
    }
}

/// Return the oid and the tid of a key of `records` or `pack_kept`.
fn revision(key: &[u8]) -> Result<(Oid, Tid)> {
    Ok(format::split_record_key(
        key.try_into().map_err(|_| bad_key())?,
    ))
}

impl Store {
    /// Return the backend that holds the windows of the store: the overlay
    /// of a fork, else the store (ADR 0066, section 4).
    pub(crate) fn own_rows(&self) -> &dyn Backend {
        self.backend.overlay().unwrap_or(&**self.backend)
    }

    /// Return the header of the window of the pack at `pack`, or `None`.
    pub(super) fn window_header(&self, pack: Tid) -> Result<Option<WindowHeader>> {
        let key = window::header_key(pack);
        let rows = self
            .own_rows()
            .window_rows(Included(&key[..]), Included(&key[..]), 1)?;
        rows.first()
            .map(|(_, bytes)| decode_header(pack, bytes, self.own_rows().frames()))
            .transpose()
    }

    /// Return the headers that a raise of the pack watermark to `tid`
    /// writes, each with the pack tid of its window. A revert of a window at
    /// `tid` or after it, whose header holds a lower watermark, would lower
    /// the watermark below `tid`. The header returned holds `tid`.
    pub(crate) fn headers_raised_to(&self, tid: Tid) -> Result<Vec<(Tid, WindowHeader)>> {
        let rows = self.own_rows();
        let from = window::header_key(tid);
        let mut raised = Vec::new();
        // The key of a header starts with the byte 0, and no key of a row
        // does.
        for (key, bytes) in
            rows.window_rows(Included(&from[..]), Excluded(&[1u8][..]), usize::MAX)?
        {
            let pack = key
                .get(1..)
                .and_then(|tid| <[u8; 8]>::try_from(tid).ok())
                .map(|tid| Tid(u64::from_be_bytes(tid)))
                .ok_or_else(bad_key)?;
            let header = decode_header(pack, &bytes, rows.frames())?;
            if header.watermark < tid {
                let watermark = tid;
                raised.push((
                    pack,
                    WindowHeader {
                        watermark,
                        ..header
                    },
                ));
            }
        }
        Ok(raised)
    }

    /// Return the window that a pack at `tid` moves its rows into, and
    /// the header that the pack writes with the watermark, when it opens
    /// that window. `watermark` is the pack watermark of the rows of the
    /// store, and `now` the time of the start of the pack, in milliseconds
    /// since the Unix epoch.
    ///
    /// An open window at `tid` that is not due takes the rows, and its
    /// header stays. Else a pack after the watermark with a retention above
    /// 0 opens a window. Else the pack moves nothing. A window at the
    /// watermark whose revert started refuses the pack with `Format`.
    pub(super) fn window_of_pack(
        &self,
        tid: Tid,
        watermark: Tid,
        now: u64,
    ) -> Result<(Option<Tid>, Option<WindowHeader>)> {
        if watermark != Tid::ZERO
            && let Some(header) = self.window_header(watermark)?
            && header.state == WindowState::Reverting
        {
            return Err(ZoeError::Format(format!(
                "the revert of the pack at {watermark:?} did not end: run `zoe pack --revert --path STORE`"
            )));
        }
        if let Some(header) = self.window_header(tid)?
            && header.close > now
        {
            return Ok((Some(tid), None));
        }
        if tid > watermark && self.pack_retention > 0 {
            let header = WindowHeader {
                time: now,
                watermark,
                state: WindowState::Open,
                close: window::close_time(now, self.pack_retention),
            };
            return Ok((Some(tid), Some(header)));
        }
        Ok((None, None))
    }

    /// Return the windows of the store, in the order of their pack tids:
    /// the header of each and the number and the bytes of its rows. A
    /// header that does not read is `Format`. A fork gives the windows of
    /// its overlay.
    pub fn pack_windows(&self) -> Result<Vec<PackWindow>> {
        self.pack_windows_until(|| false)
    }

    /// Return the windows of the store, as `pack_windows` does, or fail with
    /// `Closed` soon after `stop` returns true. The walk reads each row of
    /// each window, and calls `stop` each 1,000 rows.
    pub fn pack_windows_until(&self, stop: impl Fn() -> bool) -> Result<Vec<PackWindow>> {
        Ok(self.walk_windows(false, &stop)?.windows)
    }

    /// Tell whether the store holds a row of a retention window: a header,
    /// or a row of a close that a crash stopped. It reads one row.
    pub fn has_pack_windows(&self) -> Result<bool> {
        Ok(!self
            .own_rows()
            .window_rows(Unbounded, Unbounded, 1)?
            .is_empty())
    }

    /// Check every row of every window for `zoe verify` (ADR 0066, section
    /// 10): each frame, and each frame inside it. A window without a header
    /// is no finding: it is a close that a crash stopped. A header that
    /// does not read is a finding with its pack tid, and its window is
    /// damaged (ADR 0066, section 3).
    pub fn verify_windows(&self) -> Result<WindowCheck> {
        self.walk_windows(true, &|| false)
    }

    /// Walk every row of the windows. With `deep`, decode each frame and
    /// each frame inside it, and give a finding for each one that fails, a
    /// header included. Without it, a header that does not read fails the
    /// walk. The walk fails with `Closed` when `stop` returns true.
    fn walk_windows(&self, deep: bool, stop: &dyn Fn() -> bool) -> Result<WindowCheck> {
        let rows = self.own_rows();
        let frames = rows.frames();
        let mut windows: BTreeMap<Tid, PackWindow> = BTreeMap::new();
        let mut findings = Vec::new();
        let mut after: Option<Bytes> = None;
        loop {
            let from = after.as_deref().map_or(Unbounded, Excluded);
            let chunk = rows.window_rows(from, Unbounded, BATCH)?;
            if stop() {
                return Err(ZoeError::Closed);
            }
            for (key, bytes) in &chunk {
                if key.first() == Some(&0) {
                    let pack = key
                        .get(1..)
                        .and_then(|tid| <[u8; 8]>::try_from(tid).ok())
                        .map(|tid| Tid(u64::from_be_bytes(tid)));
                    let Some(pack) = pack else {
                        if !deep {
                            return Err(bad_key());
                        }
                        findings.push(WindowFinding {
                            pack: None,
                            problem: "a key that does not parse".to_owned(),
                        });
                        continue;
                    };
                    let header = match decode_header(pack, bytes, frames) {
                        Ok(header) => Some(header),
                        Err(_) if deep => {
                            findings.push(WindowFinding {
                                pack: Some(pack),
                                problem: "the header does not read".to_owned(),
                            });
                            None
                        }
                        Err(error) => return Err(error),
                    };
                    let window = windows.entry(pack).or_insert_with(|| PackWindow {
                        pack,
                        header: None,
                        damaged: false,
                        rows: 0,
                        bytes: 0,
                    });
                    window.header = header;
                    window.damaged = header.is_none();
                    continue;
                }
                let Some((_, pack, _)) = window::split_row_key(key) else {
                    findings.push(WindowFinding {
                        pack: None,
                        problem: "a key that does not parse".to_owned(),
                    });
                    continue;
                };
                let entry = windows.entry(pack).or_insert_with(|| PackWindow {
                    pack,
                    header: None,
                    damaged: false,
                    rows: 0,
                    bytes: 0,
                });
                entry.rows += 1;
                entry.bytes += (key.len() + bytes.len()) as u64;
                if deep
                    && let Err(error) = decode_outer(key, bytes, frames)
                        .and_then(|payload| decode_inner(&payload, frames).map(drop))
                {
                    findings.push(WindowFinding {
                        pack: Some(pack),
                        problem: format!("a row does not read: {error}"),
                    });
                }
            }
            match chunk.last() {
                Some((last, _)) if chunk.len() == BATCH => after = Some(last.clone()),
                _ => break,
            }
        }
        Ok(WindowCheck {
            windows: windows.into_values().collect(),
            findings,
        })
    }

    /// Close the windows that are due, in steps, as `close_windows_until`
    /// does, with no stop.
    pub fn close_windows(&self) -> Result<WindowsClosed> {
        self.close_windows_until(|| false)
    }

    /// Close each window that is due (ADR 0066, section 6): an open window
    /// whose close time is at or before the time of the store clock. First
    /// remove the header of each due window in a backend write of its own,
    /// then the rows of each window without a header, at most
    /// `Options::pack_step` rows in each backend write under the commit
    /// sequencer, with a pause of `Options::pack_pause` after each write.
    /// Before each write, an intent file names the blob files of its rows.
    /// After the write, remove the files and the intent.
    ///
    /// `stop` runs after the pause of each write. When it returns true,
    /// the close ends with `Closed`. A wake of `Store::pack_waker` ends the
    /// pause at once, so the caller that sets the stop calls it too. A
    /// stopped close leaves the store
    /// of a crash between two writes: the windows without a header stay,
    /// and the next close goes on.
    ///
    /// The close holds the lock of a pack. While a pack runs, it does
    /// nothing: the pack runs its own close. A read-only store refuses it
    /// with `ReadOnly`, and a halted store with `Halted`.
    pub fn close_windows_until(&self, stop: impl FnMut() -> bool) -> Result<WindowsClosed> {
        self.writable()?;
        let Ok(_running) = self.packing.running.try_lock() else {
            return Ok(WindowsClosed::default());
        };
        let mut steps = Steps::new(self, self.pack_step, self.pack_pause, stop);
        self.close_due(millis(self.clock.now()), &mut steps)
    }

    /// Close the windows that are due, as `close_windows_until` does, in
    /// batches of at most `batch` rows, with no pause and no stop. A batch
    /// of 0 is a batch of 1.
    pub fn close_windows_in_batches(&self, batch: usize) -> Result<WindowsClosed> {
        self.writable()?;
        let Ok(_running) = self.packing.running.try_lock() else {
            return Ok(WindowsClosed::default());
        };
        let mut steps = Steps::new(self, batch, Duration::ZERO, || false);
        self.close_due(millis(self.clock.now()), &mut steps)
    }

    /// Close the windows that are due at `now`, in milliseconds, in
    /// `steps`: at most `steps.size` rows in each write, and the stop and
    /// the pause of `steps` after each write. The caller holds the lock of
    /// a pack.
    pub(super) fn close_due(
        &self,
        now: u64,
        steps: &mut Steps<'_, impl FnMut() -> bool>,
    ) -> Result<WindowsClosed> {
        let batch = steps.size;
        let rows = self.own_rows();
        let frames = rows.frames();
        let mut closed = WindowsClosed::default();
        // The headers: the keys of the range from the byte 0 to the byte 1.
        let mut headers = BTreeSet::new();
        let mut after: Option<Bytes> = None;
        loop {
            let from = after.as_deref().map_or(Included(&[0u8][..]), Excluded);
            let chunk = rows.window_rows(from, Excluded(&[1u8][..]), BATCH)?;
            for (key, bytes) in &chunk {
                let pack = key
                    .get(1..)
                    .and_then(|tid| <[u8; 8]>::try_from(tid).ok())
                    .map(|tid| Tid(u64::from_be_bytes(tid)))
                    .ok_or_else(bad_key)?;
                let header = decode_header(pack, bytes, frames)?;
                if header.state == WindowState::Open && header.close <= now {
                    closed.windows.push(pack);
                } else {
                    headers.insert(pack);
                }
            }
            match chunk.last() {
                Some((last, _)) if chunk.len() == BATCH => after = Some(last.clone()),
                _ => break,
            }
        }
        if !closed.windows.is_empty() {
            self.write_window(|write| {
                self.packing.step(StepKind::Headers, closed.windows.len());
                for &pack in &closed.windows {
                    write.remove_window_row(&window::header_key(pack))?;
                }
                Ok(())
            })?;
            steps.ended()?;
        }
        // The rows of each window without a header, in key order. The scan
        // jumps over the rows of a window that keeps its header.
        let mut from = vec![1u8];
        loop {
            let mut doomed = Vec::new();
            while doomed.len() < batch {
                let chunk = rows.window_rows(Included(&from[..]), Unbounded, batch)?;
                let Some((last, _)) = chunk.last() else {
                    break;
                };
                let mut next = last.clone();
                next.push(0);
                for (key, bytes) in chunk {
                    let Some((space, pack, row)) = window::split_row_key(&key) else {
                        // A key that does not parse belongs to no window
                        // that a header keeps.
                        doomed.push((key, None));
                        continue;
                    };
                    if headers.contains(&pack) {
                        next = rows_end(space, pack);
                        break;
                    }
                    let file = match space {
                        KeySpace::Records | KeySpace::PackKept => {
                            Some((revision(row)?, self.has_window_blob(&key, &bytes, frames)))
                        }
                        _ => None,
                    };
                    doomed.push((key, file));
                    if doomed.len() == batch {
                        let mut after = doomed.last().unwrap().0.clone();
                        after.push(0);
                        next = after;
                        break;
                    }
                }
                from = next;
            }
            if doomed.is_empty() {
                return Ok(closed);
            }
            closed.rows += doomed.len() as u64;
            self.remove_window_rows(&doomed)?;
            steps.ended()?;
        }
    }

    /// Tell if the row `key` of a window, whose frame is `bytes`, names a
    /// blob file: a record or a kept revision with a blob record. A row
    /// that does not read names its file when the file is there and no
    /// blob record names it.
    fn has_window_blob(&self, key: &[u8], bytes: &[u8], frames: &Frames) -> Option<bool> {
        let decoded = decode_outer(key, bytes, frames).and_then(|payload| {
            Ok(match decode_inner(&payload, frames)? {
                Row::Record(_, _, _, blob) => blob.is_some(),
                Row::Kept(_, _, _, blob) => blob.is_some(),
                _ => false,
            })
        });
        decoded.ok()
    }

    /// Remove the rows `doomed` of the windows in one backend write under
    /// the commit sequencer, with the blob file of each row that names
    /// one, behind an intent file.
    #[allow(clippy::type_complexity)]
    fn remove_window_rows(
        &self,
        doomed: &[(Bytes, Option<((Oid, Tid), Option<bool>)>)],
    ) -> Result<()> {
        let blobs = self.blobs();
        let mut files = Vec::new();
        for (_, file) in doomed {
            let Some(((oid, tid), named)) = *file else {
                continue;
            };
            let named = match named {
                Some(named) => named,
                None => blobs.has_file(oid, tid)? && self.backend.load_blob(oid, tid)?.is_none(),
            };
            if named {
                files.push((oid, tid));
            }
        }
        let mut by_tid: BTreeMap<Tid, Vec<Oid>> = BTreeMap::new();
        for &(oid, tid) in &files {
            by_tid.entry(tid).or_default().push(oid);
        }
        let mut intents = Vec::new();
        for (tid, oids) in &by_tid {
            intents.push(blobs.intend_removal(*tid, oids)?);
        }
        self.write_window(|write| {
            self.packing.step(StepKind::Window, doomed.len());
            for (key, _) in doomed {
                write.remove_window_row(key)?;
            }
            Ok(())
        })?;
        blobs.remove_files(&files)?;
        for intent in intents {
            blobs.finished(Some(intent));
        }
        Ok(())
    }

    /// Run `stage` in one backend write under the commit sequencer, and
    /// commit it. An error of the write leaves its outcome unknown, so it
    /// halts the store, as a pack batch does.
    fn write_window(&self, stage: impl FnOnce(&mut dyn WriteTxn) -> Result<()>) -> Result<()> {
        let mut sequencer = self.lock_sequencer();
        if sequencer.is_none() {
            return Err(ZoeError::Halted);
        }
        let written = (|| {
            let mut write = self.backend.begin_write()?;
            stage(&mut *write)?;
            write.commit()
        })();
        if let Err(error) = written {
            *sequencer = None;
            return Err(error);
        }
        Ok(())
    }

    /// Give back the window of the pack at the pack watermark W, as
    /// `pack_revert_in_batches` does, in batches of 1,000 rows.
    pub fn pack_revert(&self) -> Result<PackRevert> {
        self.pack_revert_in_batches(BATCH)
    }

    /// Give back the window of the pack at the pack watermark W (ADR 0066,
    /// sections 3 and 4), in batches of at most `batch` rows. `zoe pack
    /// --revert` calls it on a store that no other process holds.
    ///
    /// The revert folds the log. Then it checks, and writes nothing: the
    /// header at W is open, each row of the window and each frame inside it
    /// reads, each row of `pack_kept` reads, and each frame inside a kept
    /// revision that the pack at W moved. A frame that fails refuses the
    /// revert with the corruption error of its row. No object of the window
    /// was written again: the oldest record of each oid that the pack left
    /// follows the newest record that it moved. Each blob file of the
    /// window is in place. A failed check refuses the revert with `Undo`.
    /// A store without an open window at W refuses it with `Undo` too.
    ///
    /// Then the first batch sets the state of the header to reverting. The
    /// batches put back the transaction rows with an oid count of 0, the
    /// records with their blob records and their keys in `txn_oids`, which
    /// raise the oid counts, the kept revisions that the pack moved into
    /// `pack_kept`, the text deltas, the kept revisions and the marks of
    /// the window. Each batch is one backend write under the commit
    /// sequencer, removes the rows of the window that it puts back, and
    /// counts the objects as a commit does. The last batch removes the
    /// header and sets W to the watermark that the header holds, or removes
    /// W when that is 0: the watermark before the pack, or a higher tid of
    /// `Store::restore_pack_watermark`. It also gives the store a new
    /// identity (ADR 0075): a standby of the store does not follow a
    /// revert. A revert of a window whose revert started goes on with no
    /// check.
    ///
    /// A read-only store refuses it with `ReadOnly`, and a halted store
    /// with `Halted`. A batch of 0 is a batch of 1.
    pub fn pack_revert_in_batches(&self, batch: usize) -> Result<PackRevert> {
        self.writable()?;
        let batch = batch.max(1);
        let _running = lock(&self.packing.running);
        let last = (*self.lock_sequencer()).ok_or(ZoeError::Halted)?;
        self.backend.fold(last)?;
        let rows = self.own_rows();
        let pack = rows.pack_watermark()?;
        let refused = |reason| ZoeError::Undo { oid: None, reason };
        let no_window = "no open retention window at the pack watermark";
        if pack == Tid::ZERO {
            return Err(refused(no_window));
        }
        let header = self
            .window_header(pack)?
            .ok_or_else(|| refused(no_window))?;
        if header.state == WindowState::Open {
            self.check_revert(pack)?;
            let reverting = WindowHeader {
                state: WindowState::Reverting,
                ..header
            };
            let payload: [u8; HEADER_LEN] = reverting.encode();
            self.write_window(|write| write.put_window_header(pack, &payload))?;
        }
        let mut report = PackRevert {
            pack,
            records: 0,
            txns: 0,
            text_deltas: 0,
            kept: 0,
            marks: 0,
        };
        for space in TAGS {
            self.revert_rows(pack, space, batch, &mut report)?;
            if space == KeySpace::Records {
                self.revert_kept(pack, batch, &mut report)?;
            }
        }
        let identity = Identity::random()?;
        let mut held = None;
        self.write_window(|write| {
            write.remove_window_row(&window::header_key(pack))?;
            match header.watermark {
                Tid::ZERO => write.remove_pack_watermark()?,
                before => write.put_pack_watermark(before)?,
            }
            let pair = lock(&self.pair);
            held = Some((pair, self.blobs().change_identity(identity)?));
            write.put_pair_row(IDENTITY, Some(identity.as_bytes()))
        })?;
        if let Some((mut pair, change)) = held {
            pair.identity = identity;
            change.finish()?;
        }
        Ok(report)
    }

    /// Check that the window of the pack at `pack` can be reverted, and
    /// write nothing (ADR 0066, sections 3 and 4).
    fn check_revert(&self, pack: Tid) -> Result<()> {
        let rows = self.own_rows();
        let frames = rows.frames();
        // The newest revision that the pack moved, of each oid, and the
        // blob files of the window.
        let mut newest: BTreeMap<Oid, Tid> = BTreeMap::new();
        let mut files = Vec::new();
        let mut moved = |oid: Oid, tid: Tid, blob: bool, record: bool| {
            if record {
                let entry = newest.entry(oid).or_insert(tid);
                *entry = (*entry).max(tid);
            }
            if blob {
                files.push((oid, tid));
            }
        };
        for space in TAGS {
            let end = rows_end(space, pack);
            let mut from = rows_start(space, pack);
            loop {
                let chunk = rows.window_rows(Included(&from[..]), Excluded(&end[..]), BATCH)?;
                for (key, bytes) in &chunk {
                    let payload = decode_outer(key, bytes, frames)?;
                    match decode_inner(&payload, frames)? {
                        Row::Record(oid, tid, _, blob) => moved(oid, tid, blob.is_some(), true),
                        Row::Kept(_, by, _, blob) => {
                            let (oid, tid) = revision(&payload.key)?;
                            moved(oid, tid, blob.is_some(), by == pack);
                        }
                        _ => {}
                    }
                }
                match chunk.last() {
                    Some((last, _)) if chunk.len() == BATCH => {
                        from = last.clone();
                        from.push(0);
                    }
                    _ => break,
                }
            }
        }
        let mut after: Option<[u8; 16]> = None;
        loop {
            let from = after.as_ref().map_or(Unbounded, Excluded);
            let chunk = rows.kept_rows(from, Unbounded, BATCH)?;
            for (key, bytes) in &chunk {
                let (oid, tid) = format::split_record_key(key);
                let corrupt = ZoeError::CorruptRecord { oid, tid };
                let (by, _, blob) =
                    crate::redb::marks::split_kept(oid, tid, bytes, frames, corrupt)?;
                if by == pack {
                    crate::mark::decode_kept(oid, tid, bytes, frames)?;
                    moved(oid, tid, blob.is_some(), true);
                }
            }
            match chunk.last() {
                Some((last, _)) if chunk.len() == BATCH => after = Some(*last),
                _ => break,
            }
        }
        for (&oid, &moved) in &newest {
            // The oldest record of the oid that the pack left must follow
            // the newest record that it moved.
            let keys = rows.record_keys(oid, 1)?;
            let Some(&(_, oldest)) = keys.iter().find(|(found, _)| *found == oid) else {
                continue;
            };
            let record = rows
                .load_before(oid, Tid(oldest.0.saturating_add(1)))?
                .ok_or(ZoeError::CorruptRecord { oid, tid: oldest })?;
            if oldest <= moved || record.prev != moved {
                return Err(ZoeError::Undo {
                    oid: Some(oid),
                    reason: "a commit wrote the object again after the pack",
                });
            }
        }
        let blobs = self.blobs();
        for (oid, tid) in files {
            if !blobs.has_file(oid, tid)? {
                return Err(ZoeError::Undo {
                    oid: Some(oid),
                    reason: "a blob file of the retention window is missing",
                });
            }
        }
        Ok(())
    }

    /// Put back the rows of `space` of the window of the pack at `pack`,
    /// in batches of at most `batch` rows, and add them to `report`.
    fn revert_rows(
        &self,
        pack: Tid,
        space: KeySpace,
        batch: usize,
        report: &mut PackRevert,
    ) -> Result<()> {
        let rows = self.own_rows();
        let frames = rows.frames();
        let start = rows_start(space, pack);
        let end = rows_end(space, pack);
        loop {
            let chunk = rows.window_rows(Included(&start[..]), Excluded(&end[..]), batch)?;
            if chunk.is_empty() {
                return Ok(());
            }
            let mut payloads = Vec::with_capacity(chunk.len());
            for (key, bytes) in &chunk {
                payloads.push(decode_outer(key, bytes, frames)?);
            }
            let mut back = Vec::with_capacity(payloads.len());
            for payload in &payloads {
                back.push(decode_inner(payload, frames)?);
            }
            let mut records: Vec<Returned<'_>> = Vec::new();
            let mut others = Vec::new();
            for (row, ((key, _), payload)) in back.iter().zip(chunk.iter().zip(&payloads)) {
                match row {
                    Row::Record(oid, tid, record, blob) => {
                        records.push((*oid, *tid, *record, *blob, Taken::Window(key)));
                    }
                    // A kept revision that the same pack moved goes back
                    // into `records`.
                    Row::Kept(_, by, record, blob) if *by == pack => {
                        let (oid, tid) = revision(&payload.key)?;
                        let blob = blob.as_deref();
                        records.push((oid, tid, record.as_slice(), blob, Taken::Window(key)));
                    }
                    _ => others.push((key, payload, row)),
                }
            }
            report.records += records.len() as u64;
            let counts = self.counts_after(&records)?;
            self.write_window(|write| {
                put_records(write, &records, &counts)?;
                for (key, payload, row) in &others {
                    match row {
                        Row::Txn(frame, meta) => {
                            let meta = TxnMeta {
                                oid_count: 0,
                                ..meta.clone()
                            };
                            write.window_back(Back::Txn(frame, &meta))?;
                        }
                        Row::Text(frame) => write.window_back(Back::Text(&payload.key, frame))?,
                        Row::Mark(frame) => write.window_back(Back::Mark(&payload.key, frame))?,
                        Row::Kept(frame, ..) => {
                            let key: &[u8; 16] =
                                payload.key.as_slice().try_into().map_err(|_| bad_key())?;
                            write.window_back(Back::Kept(key, frame))?;
                        }
                        Row::Record(..) => {}
                    }
                    write.remove_window_row(key)?;
                }
                Ok(())
            })?;
            for (_, _, row) in &others {
                match row {
                    Row::Txn(..) => report.txns += 1,
                    Row::Text(..) => report.text_deltas += 1,
                    Row::Mark(..) => report.marks += 1,
                    Row::Kept(..) => report.kept += 1,
                    Row::Record(..) => {}
                }
            }
        }
    }

    /// Put back into `records` the kept revisions that the pack at `pack`
    /// moved into `pack_kept`, in batches of at most `batch`, and add them
    /// to `report`.
    fn revert_kept(&self, pack: Tid, batch: usize, report: &mut PackRevert) -> Result<()> {
        let rows = self.own_rows();
        let frames = rows.frames();
        let mut after: Option<[u8; 16]> = None;
        loop {
            let from = after.as_ref().map_or(Unbounded, Excluded);
            let chunk = rows.kept_rows(from, Unbounded, batch)?;
            let Some((last, _)) = chunk.last() else {
                return Ok(());
            };
            after = Some(*last);
            let mut parts = Vec::new();
            for (key, bytes) in &chunk {
                let (oid, tid) = format::split_record_key(key);
                let corrupt = ZoeError::CorruptRecord { oid, tid };
                let (by, record, blob) =
                    crate::redb::marks::split_kept(oid, tid, bytes, frames, corrupt)?;
                if by == pack {
                    parts.push((oid, tid, record, blob));
                }
            }
            let records: Vec<_> = parts
                .iter()
                .map(|(oid, tid, record, blob)| {
                    (*oid, *tid, record.as_slice(), blob.as_deref(), Taken::Kept)
                })
                .collect();
            if records.is_empty() {
                continue;
            }
            report.records += records.len() as u64;
            let counts = self.counts_after(&records)?;
            self.write_window(|write| put_records(write, &records, &counts))?;
        }
    }

    /// Return the transaction rows of the records `records` with their oid
    /// counts raised by the records. A row that is missing is `CorruptTxn`.
    fn counts_after(&self, records: &[Returned<'_>]) -> Result<Vec<TxnMeta>> {
        let mut counts: BTreeMap<Tid, u64> = BTreeMap::new();
        for (_, tid, ..) in records {
            *counts.entry(*tid).or_default() += 1;
        }
        let mut rows = Vec::with_capacity(counts.len());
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
        Ok(rows)
    }
}

/// Where a revert takes a record from.
#[derive(Clone, Copy)]
enum Taken<'a> {
    /// The row of the window under this key.
    Window(&'a [u8]),
    /// The row of `pack_kept` under the key of the record.
    Kept,
}

/// A record that a revert puts back: the oid, the tid, the record frame,
/// the blob frame and where it comes from.
type Returned<'a> = (Oid, Tid, &'a [u8], Option<&'a [u8]>, Taken<'a>);

/// Stage the records `records` in `write`, with the rows `counts` of
/// their transactions, and remove the rows that held them.
fn put_records(
    write: &mut dyn WriteTxn,
    records: &[Returned<'_>],
    counts: &[TxnMeta],
) -> Result<()> {
    for &(oid, tid, record, blob, taken) in records {
        write.window_back(Back::Record(oid, tid, record, blob))?;
        match taken {
            Taken::Window(key) => write.remove_window_row(key)?,
            Taken::Kept => write.remove_kept(oid, tid)?,
        }
    }
    for row in counts {
        write.replace_txn(row)?;
    }
    Ok(())
}
