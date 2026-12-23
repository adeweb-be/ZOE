//! Vectors: the embedding of each passage of a text delta by one model, in
//! the key space `vectors` (ADR 0071, sections 3 to 5, 7 and 9).
//!
//! A passage is two byte offsets into the text of its delta. A row of
//! `vectors` holds the offsets and the components of one passage for one
//! model, under the key of the delta, the model and the number of the
//! passage (`format::vectors`). The first put creates the table.
//!
//! A put and a drop are each one backend write of their own, outside the
//! commit sequencer, with no sync, as a put of a derivation. They write no
//! record and no transaction row, take no per-OID lock, raise no conflict
//! and send no invalidation. The next synced write of the store makes them
//! durable. A crash before it loses a put whole.
//!
//! A read gives a vector only under its own key. A read as of a tid reads
//! only under the key of the live delta of each rid, so it never gives a
//! vector of a text that is not live at that tid. A row that fails its
//! checksum or does not decode raises `CorruptVector`, never an absent
//! vector.
//!
//! Pack removes the vectors of each delta that it removes, in the same
//! write (`WriteTxn::remove_text`). An encrypted store takes no vector.
//!
//! A fork reads the vectors of a delta at or before its fork tid from its
//! base when its overlay has no row of the delta and the model, and writes
//! its vectors into its overlay (`fork`).

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use xxhash_rust::xxh3::xxh3_64;

use crate::backend::{Backend, Bytes, VectorWrite};
use crate::error::{Result, ZoeError};
use crate::format::vectors::{
    self as stored, Components, Encoding, MAX_DIMENSION, MAX_MODEL_LEN, PayloadError, Vector,
};
use crate::format::{Codec, Compression, Frames, KeySpace, text};
use crate::store::Store;
use crate::stream::Derived;
use crate::types::{Oid, Tid};

/// The most rows that one read of a scan holds.
const SCAN_CHUNK: usize = 1_024;

/// The text deltas that one read of `vectors_as_of` asks for. A chunk ends
/// after the last rid of these deltas.
#[cfg(not(test))]
const AS_OF_CHUNK: usize = 256;
#[cfg(test)]
const AS_OF_CHUNK: usize = 2;

/// The most rows that one call of `vector_drop` reads, when its limit is
/// smaller.
const DROP_READ: usize = 4_096;

/// The largest finite binary16 value.
const F16_MAX: f32 = 65_504.0;

/// The length of the number of a passage at the end of a key.
const NUMBER_LEN: usize = 4;

/// The length of a rid in a key of a text delta.
const RID_LEN: usize = 4;

/// One passage of a put: its offsets into the text of the delta and the
/// components of its vector.
#[derive(Clone, Copy, Debug)]
pub struct Passage<'a> {
    /// The byte offset of the start of the passage in the UTF-8 text of
    /// the delta.
    pub start: u32,
    /// The byte offset of the end of the passage, after its last byte.
    pub end: u32,
    /// The components, which the put stores in the encoding of the put.
    pub vector: &'a [f32],
}

/// The vectors of one live text that `Store::vectors_as_of` gives.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveVectors {
    /// The rid.
    pub rid: i32,
    /// The tid of the live delta.
    pub tid: Tid,
    /// The text of the live delta. The offsets of each vector are byte
    /// offsets into it.
    pub text: String,
    /// The vectors of the delta for the model, in the order of their
    /// numbers.
    pub vectors: Vec<Vector>,
}

/// One row of `vectors` as the store holds it: the offsets and the
/// encoding of its passage, and its payload byte for byte.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredVector {
    /// The byte offset of the start of the passage.
    pub start: u32,
    /// The byte offset of the end of the passage.
    pub end: u32,
    /// The encoding of the components.
    pub encoding: Encoding,
    /// The payload of the row, as the row stores it.
    pub payload: Vec<u8>,
}

/// The rows of one text delta for one model that `Store::delta_vectors`
/// gives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeltaVectors {
    /// The model id.
    pub model: String,
    /// The rows, in the order of their numbers from 0.
    pub rows: Vec<StoredVector>,
}

/// What one call of `Store::vector_drop` did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VectorsDropped {
    /// The rows that the call removed.
    pub rows: u64,
    /// The key of the last row that the call read: the `after` of the next
    /// call. `None` when the call read no row, at the end of the range of
    /// the catalog.
    pub last: Option<Vec<u8>>,
}

/// The rows of one catalog and one model that `Store::verify_vectors`
/// read whole, with their delta.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VectorTotals {
    /// The texts: the deltas that have rows of the model.
    pub texts: u64,
    /// The passages: the rows.
    pub passages: u64,
    /// The bytes of the stored frames of the rows.
    pub bytes: u64,
    /// The dimension of the vectors.
    pub dimension: u16,
    /// The encodings of the rows, in the order of their bytes.
    pub encodings: Vec<Encoding>,
}

/// One finding of `Store::verify_vectors`. It names the row by its key,
/// never by its text or a component.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VectorFinding {
    /// The oid of the catalog, when the key gives it.
    pub catalog: Option<Oid>,
    /// The index id, when the key gives it.
    pub index: Option<String>,
    /// The rid, when the key gives it.
    pub rid: Option<i32>,
    /// The tid of the delta, when the key gives it.
    pub tid: Option<Tid>,
    /// The model id, when the key gives it.
    pub model: Option<String>,
    /// The number of the passage, when the problem is in one row.
    pub number: Option<u32>,
    /// What is wrong.
    pub problem: String,
}

/// The report of `Store::verify_vectors`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VectorCheck {
    /// The rows that read whole, by catalog and model.
    pub totals: BTreeMap<(Oid, String), VectorTotals>,
    /// The findings, in key order.
    pub findings: Vec<VectorFinding>,
}

/// Return the name of `encoding` in a policy and in a report: `f32`,
/// `f16` or `i8`.
pub fn encoding_name(encoding: Encoding) -> &'static str {
    match encoding {
        Encoding::Float32 => "f32",
        Encoding::Float16 => "f16",
        Encoding::Int8 => "i8",
    }
}

/// Check an index id: 1 to 255 bytes.
fn check_index(index: &str) -> Result<()> {
    if index.is_empty() || index.len() > text::MAX_INDEX_LEN {
        return Err(ZoeError::InvalidVector(
            "an index id is empty or longer than 255 bytes",
        ));
    }
    Ok(())
}

/// Check a model id: 1 to 255 bytes.
fn check_model(model: &str) -> Result<()> {
    if model.is_empty() || model.len() > MAX_MODEL_LEN {
        return Err(ZoeError::InvalidVector(
            "a model id is empty or longer than 255 bytes",
        ));
    }
    Ok(())
}

/// Return the key of the delta and the first part of the keys of its rows
/// for `model`. A bad index id or model id is `InvalidVector`.
fn keys_of(
    catalog: Oid,
    index: &str,
    rid: i32,
    tid: Tid,
    model: &str,
) -> Result<(Vec<u8>, Vec<u8>)> {
    check_index(index)?;
    check_model(model)?;
    let delta = stored::delta_key(catalog, index, rid, tid)
        .ok_or(ZoeError::InvalidVector("a key does not encode"))?;
    let prefix = stored::model_prefix(&delta, model)
        .ok_or(ZoeError::InvalidVector("a key does not encode"))?;
    Ok((delta, prefix))
}

/// Return the key of the passage `number` of the rows whose first part is
/// `prefix`.
fn with_number(prefix: &[u8], number: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + NUMBER_LEN);
    key.extend_from_slice(prefix);
    key.extend_from_slice(&number.to_be_bytes());
    key
}

/// Return the first key after every key that starts with `prefix`, or
/// `None` when no key comes after them.
pub(crate) fn after(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut next = prefix.to_vec();
    while let Some(last) = next.pop() {
        if last < u8::MAX {
            next.push(last + 1);
            return Some(next);
        }
    }
    None
}

/// Return the borrowed bounds of `from` and `to`.
fn bounds<'a>(
    from: &'a Bound<Vec<u8>>,
    to: &'a Bound<Vec<u8>>,
) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    (
        from.as_ref().map(Vec::as_slice),
        to.as_ref().map(Vec::as_slice),
    )
}

/// Return the error of a damaged row of the delta `delta` and `model`, of
/// the passage `number`.
fn corrupt(delta: &[u8], model: &str, number: u32) -> ZoeError {
    match text::split_key(delta) {
        Some((parts, _, tid)) => ZoeError::CorruptVector {
            catalog: parts.catalog,
            index: parts.index.to_owned(),
            rid: parts.rid.unwrap_or(0),
            tid,
            model: model.to_owned(),
            number,
        },
        None => crate::text::corrupt_key(delta),
    }
}

/// Return the error of a put whose delta the store does not hold.
pub(crate) fn no_delta(delta: &[u8]) -> ZoeError {
    match text::split_key(delta) {
        Some((parts, _, tid)) => ZoeError::NoDelta {
            catalog: parts.catalog,
            index: parts.index.to_owned(),
            rid: parts.rid.unwrap_or(0),
            tid,
        },
        None => crate::text::corrupt_key(delta),
    }
}

/// Return the text of the delta `delta`, from its stored frame `frame` of
/// the store whose frames are `frames`. A frame that fails, and a payload
/// that does not decode, are `CorruptText`. An unindex is `InvalidVector`.
pub(crate) fn delta_text(delta: &[u8], frame: &[u8], frames: &Frames) -> Result<String> {
    let prefix = &delta[..delta.len().saturating_sub(8)];
    let (_, payload) = crate::text::decode_in(prefix, delta, frame, frames)?;
    match text::decode_payload(&payload) {
        Ok(Some((_, text))) => Ok(text.to_owned()),
        Ok(None) => Err(ZoeError::InvalidVector("the delta is an unindex")),
        Err(()) => Err(crate::text::corrupt(prefix, delta)),
    }
}

/// Check the offsets of the passages of a put against the text of its
/// delta: each end is at most the length of the text, and both offsets
/// fall on characters. Else fail with `InvalidVector`.
pub(crate) fn check_offsets(text: &str, offsets: &[(u32, u32)]) -> Result<()> {
    for &(start, end) in offsets {
        let (start, end) = (start as usize, end as usize);
        if end > text.len() {
            return Err(ZoeError::InvalidVector(
                "a passage ends after the end of the text",
            ));
        }
        if !text.is_char_boundary(start) || !text.is_char_boundary(end) {
            return Err(ZoeError::InvalidVector(
                "a passage does not start and end on characters",
            ));
        }
    }
    Ok(())
}

/// Return the binary16 bits of `value`, rounded to the nearest value, ties
/// to even. `value` is finite, and its magnitude is at most 65,504.
pub(crate) fn f32_to_f16(value: f32) -> u16 {
    let bits = value.to_bits();
    let sign = ((bits >> 16) & 0x8000) as u16;
    let exponent = ((bits >> 23) & 0xff) as i32;
    let mantissa = bits & 0x7f_ffff;
    // The exponent of the value in binary16.
    let e = exponent - 127 + 15;
    if e <= 0 {
        // A subnormal binary16 value, or zero. A value below 2^-25 rounds
        // to zero.
        if e < -10 {
            return sign;
        }
        let m = mantissa | 0x80_0000;
        let shift = (14 - e) as u32;
        let half = 1u32 << (shift - 1);
        let mut h = m >> shift;
        let rest = m & ((1u32 << shift) - 1);
        if rest > half || (rest == half && h & 1 == 1) {
            h += 1;
        }
        return sign | h as u16;
    }
    let mut h = ((e as u32) << 10) | (mantissa >> 13);
    let rest = mantissa & 0x1fff;
    if rest > 0x1000 || (rest == 0x1000 && h & 1 == 1) {
        // A carry goes into the exponent, which is the next value.
        h += 1;
    }
    sign | h as u16
}

/// Return the components of `vector` in `encoding`. A value that is not
/// finite in the encoding is `InvalidVector`.
///
/// The scale s of int8 is the largest absolute component. The stored value
/// of a component x is x × 127 / s, rounded to the nearest integer, or 0
/// when s is 0.
fn encode_components(vector: &[f32], encoding: Encoding) -> Result<Components> {
    if !vector.iter().all(|value| value.is_finite()) {
        return Err(ZoeError::InvalidVector("a component is not finite"));
    }
    Ok(match encoding {
        Encoding::Float32 => Components::Float32(vector.to_vec()),
        Encoding::Float16 => {
            if vector.iter().any(|value| value.abs() > F16_MAX) {
                return Err(ZoeError::InvalidVector(
                    "a component is over 65,504, the largest float16 value",
                ));
            }
            Components::Float16(vector.iter().map(|&value| f32_to_f16(value)).collect())
        }
        Encoding::Int8 => {
            let scale = vector.iter().fold(0f32, |max, value| max.max(value.abs()));
            let values = vector
                .iter()
                .map(|&value| {
                    if scale == 0.0 {
                        0
                    } else {
                        (value / scale * 127.0).round().clamp(-127.0, 127.0) as i8
                    }
                })
                .collect();
            Components::Int8 { scale, values }
        }
    })
}

/// Check the passages of a put: one dimension from 1 to 65,535 for every
/// passage, each start before its end and after the start of the passage
/// before it. Return the offsets. Else fail with `InvalidVector`.
fn check_passages(passages: &[Passage<'_>]) -> Result<Vec<(u32, u32)>> {
    let mut offsets = Vec::with_capacity(passages.len());
    let dimension = passages.first().map(|passage| passage.vector.len());
    for passage in passages {
        let length = passage.vector.len();
        if length == 0 || length > MAX_DIMENSION {
            return Err(ZoeError::InvalidVector("a dimension is 0 or over 65,535"));
        }
        if Some(length) != dimension {
            return Err(ZoeError::InvalidVector(
                "the passages of a put have different dimensions",
            ));
        }
        if passage.start >= passage.end {
            return Err(ZoeError::InvalidVector(
                "a passage does not start before its end",
            ));
        }
        if offsets
            .last()
            .is_some_and(|&(start, _)| passage.start <= start)
        {
            return Err(ZoeError::InvalidVector(
                "the starts of the passages do not increase",
            ));
        }
        offsets.push((passage.start, passage.end));
    }
    Ok(offsets)
}

/// Decode the rows `rows` of one delta and one model, whose keys start
/// with `prefix`, with `frames`. The keys must be the keys of the numbers
/// 0 to n − 1. A key out of its place, a frame that fails and a payload
/// that does not decode are the error that `damaged` gives for the number.
/// An encoding that this build cannot read is `Format`.
fn decode_rows(
    frames: &Frames,
    prefix: &[u8],
    rows: &[(Bytes, Bytes)],
    damaged: impl Fn(u32) -> ZoeError,
) -> Result<Vec<Vector>> {
    let mut vectors = Vec::with_capacity(rows.len());
    for ((key, bytes), number) in rows.iter().zip(0u32..) {
        // A missing row, or a key outside the scan that a damaged page
        // gives, is not the key of the next number.
        if *key != with_number(prefix, number) {
            return Err(damaged(number));
        }
        let frame = frames
            .decode(KeySpace::Vectors, key, bytes)
            .map_err(|e| e.or_damaged("a vector", damaged(number)))?;
        match stored::decode_payload(&frame.data) {
            Ok(vector) => vectors.push(vector),
            Err(PayloadError::Encoding(byte)) => {
                return Err(ZoeError::Format(format!(
                    "a vector: the encoding {byte} is one that this build cannot read"
                )));
            }
            Err(PayloadError::Corrupt(_)) => return Err(damaged(number)),
        }
    }
    Ok(vectors)
}

/// Return the number of rows of `vectors` of the delta `delta` in `table`,
/// and the bytes of their stored frames. Pack counts them for each delta
/// that it removes.
pub(crate) fn rows_of_delta(table: &dyn Backend, delta: &[u8]) -> Result<(u64, u64)> {
    let to: Bound<Vec<u8>> = after(delta).map_or(Unbounded, Excluded);
    let mut from: Bound<Vec<u8>> = Included(delta.to_vec());
    let (mut rows, mut bytes) = (0, 0);
    loop {
        let (start, end) = bounds(&from, &to);
        let page = table.vector_rows(start, end, SCAN_CHUNK)?;
        let full = page.len() == SCAN_CHUNK;
        for (key, frame) in &page {
            if key.starts_with(delta) {
                rows += 1;
                bytes += frame.len() as u64;
            }
        }
        match page.last() {
            Some((key, _)) if full => from = Excluded(key.clone()),
            _ => return Ok((rows, bytes)),
        }
    }
}

/// The rows of the vectors of one text delta for one model
/// (`Store::stored_vectors`).
pub(crate) struct StoredRows {
    /// The key of the delta.
    delta: Vec<u8>,
    /// The first bytes of the key of each row.
    prefix: Vec<u8>,
    /// The start and the end of each passage.
    offsets: Vec<(u32, u32)>,
    /// The key and the frame of each row.
    rows: Vec<(Vec<u8>, Vec<u8>)>,
}

impl StoredRows {
    /// Return the put of the vectors.
    pub(crate) fn write(&self) -> VectorWrite<'_> {
        VectorWrite::Put {
            delta: &self.delta,
            prefix: &self.prefix,
            offsets: &self.offsets,
            rows: &self.rows,
            before_commit: None,
        }
    }
}

impl Store {
    /// Put the vectors of the text delta of `rid` in `index` of `catalog`
    /// at `tid`, for `model`, in place of the vectors of the delta and the
    /// model (ADR 0071, section 4). `passages` gives the offsets and the
    /// vector of each passage, in order. The put stores the components in
    /// `encoding`.
    ///
    /// The put is one backend write of its own, outside the commit
    /// sequencer. It writes no record and no transaction row, takes no
    /// per-OID lock, raises no conflict, sends no invalidation and makes no
    /// vote fail. In the same write it reads the delta, in the tables or
    /// in the backlog of the log. No delta is `NoDelta`. A delta that fails
    /// its checksum or does not decode is `CorruptText`. An unindex is
    /// `InvalidVector`. The put removes every row of the delta and the
    /// model, then writes the rows 0 to n − 1. A put with no passage
    /// removes the rows and writes none.
    ///
    /// Each passage must fall inside the text of the delta, on characters,
    /// with its start before its end and after the start of the passage
    /// before it. Every vector has the same dimension, from 1 to 65,535,
    /// and finite values in `encoding`: float16 holds at most 65,504. The
    /// model id has 1 to 255 bytes. Else the put fails with
    /// `InvalidVector` and writes nothing.
    ///
    /// The write has no sync: the next synced write of the store makes it
    /// durable, and a crash before it loses the put whole. A read-only
    /// store fails with `ReadOnly`, an encrypted store with `Unsupported`,
    /// and a store at its quota with `QuotaExceeded`, before any read. A
    /// fork puts the vectors into its overlay, also for a delta of its
    /// base.
    #[allow(clippy::too_many_arguments)]
    pub fn vector_put(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        tid: Tid,
        model: &str,
        passages: &[Passage<'_>],
        encoding: Encoding,
    ) -> Result<()> {
        self.writable()?;
        if self.is_encrypted() {
            return Err(ZoeError::Unsupported("an encrypted store takes no vector"));
        }
        self.check_quota()?;
        let (delta, prefix) = keys_of(catalog, index, rid, tid, model)?;
        let offsets = check_passages(passages)?;
        let frames = self.backend.frames();
        let mut rows = Vec::with_capacity(passages.len());
        for (passage, number) in passages.iter().zip(0u32..) {
            let vector = Vector {
                start: passage.start,
                end: passage.end,
                components: encode_components(passage.vector, encoding)?,
            };
            let payload = stored::encode_payload(&vector).ok_or(ZoeError::InvalidVector(
                "a vector breaks a rule of format 6",
            ))?;
            let key = with_number(&prefix, number);
            let frame = frames.encode(
                KeySpace::Vectors,
                &key,
                Tid::ZERO,
                &payload,
                Compression::None,
            );
            rows.push((key, frame));
        }
        #[cfg(feature = "testing")]
        let hook = self.derivations.hook();
        #[cfg(not(feature = "testing"))]
        let hook: Option<std::sync::Arc<dyn Fn() + Send + Sync>> = None;
        self.backend.write_vectors(&VectorWrite::Put {
            delta: &delta,
            prefix: &prefix,
            offsets: &offsets,
            rows: &rows,
            before_commit: hook.as_deref(),
        })?;
        self.derivations.mark();
        self.note_vectors(catalog, index, rid, tid, model);
        Ok(())
    }

    /// Return the vectors of the text delta of `rid` in `index` of
    /// `catalog` at `tid`, for `model`, in the order of their numbers
    /// (ADR 0071, section 5). The call reads the rows in one snapshot. A
    /// delta after the last tid has none.
    ///
    /// A row that fails its checksum, a payload that does not decode, a
    /// value that is not finite, a missing number and a key out of its
    /// range raise `CorruptVector`, never an absent vector. An encoding, a
    /// codec or a flag that format 6 does not declare is `Format`. A bad
    /// index id or model id is `InvalidVector`.
    pub fn vectors(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        tid: Tid,
        model: &str,
    ) -> Result<Vec<Vector>> {
        let (delta, prefix) = keys_of(catalog, index, rid, tid, model)?;
        if tid > self.last_transaction() {
            return Ok(Vec::new());
        }
        let to = after(&prefix).map_or(Unbounded, Excluded);
        let rows = self.backend.vector_rows(
            Included(&prefix),
            to.as_ref().map(Vec::as_slice),
            usize::MAX,
        )?;
        decode_rows(self.backend.frames(), &prefix, &rows, |number| {
            corrupt(&delta, model, number)
        })
    }

    /// Give to `each` the vectors for `model` of each live text of `index`
    /// of `catalog` before `before`, in the order of the rids (ADR 0071,
    /// section 5). A text whose delta has no row of the model is not
    /// given.
    ///
    /// The call scans the deltas of the index in key order and keeps the
    /// live delta of each rid before `before`: the newest delta of the rid,
    /// unless it is an unindex or a clear delta of the index comes after
    /// it. Then it reads the rows of that delta and the model. It reads in
    /// chunks of whole rids, each chunk in one snapshot of the deltas and
    /// the vectors, so the rows of one text come from one put. A fork reads
    /// the deltas of a chunk, then its vectors, in snapshots of their own.
    /// The call never reads past the last tid. A live delta that fails is
    /// `CorruptText`, a damaged row `CorruptVector`.
    pub fn vectors_as_of(
        &self,
        catalog: Oid,
        index: &str,
        model: &str,
        before: Tid,
        mut each: impl FnMut(LiveVectors),
    ) -> Result<()> {
        check_index(index)?;
        check_model(model)?;
        let snapshot = self.text_snapshot(before);
        let clear =
            self.text_clears
                .newest_before(self, &text::clear_prefix(catalog, index), snapshot)?;
        let mut index_prefix = text::text_prefix(catalog, index, 0);
        index_prefix.truncate(index_prefix.len() - RID_LEN);
        let end = after(&index_prefix);
        let end_bound = || end.as_deref().map_or(Unbounded, Excluded);
        let mut from = index_prefix.clone();
        loop {
            let page = self
                .backend
                .text_rows(Included(&from), end_bound(), AS_OF_CHUNK)?;
            let Some((last, _)) = page.last() else {
                return Ok(());
            };
            let rid_len = index_prefix.len() + RID_LEN;
            if !last.starts_with(&index_prefix) || last.len() < rid_len {
                return Err(crate::text::corrupt_key(last));
            }
            // A chunk ends after the last rid of the page, so it holds
            // every delta of each of its rids.
            let upper = if page.len() < AS_OF_CHUNK {
                end.clone()
            } else {
                after(&last[..rid_len])
            };
            let to = upper.as_deref().map_or(Unbounded, Excluded);
            let (deltas, rows) = self.backend.text_and_vector_rows(Included(&from), to)?;
            let live = Live {
                model,
                snapshot,
                clear,
                rid_len,
                frames: self.backend.frames(),
            };
            live.give(&deltas, &rows, &mut each)?;
            match upper {
                Some(upper) if end.as_ref().is_none_or(|end| upper < *end) => from = upper,
                _ => return Ok(()),
            }
        }
    }

    /// Remove at most `limit` rows of `vectors` of `catalog` after the key
    /// `after`, whose model is not in `models` or whose index is not in
    /// `indexes` (ADR 0071, section 7). Empty lists remove every row of the
    /// catalog. `None` starts at the first row of the catalog.
    ///
    /// The call is one backend write of its own with no sync, as a put. It
    /// reads at most a bounded number of rows. It returns the rows that it
    /// removed and the key of the last row that it read: the `after` of
    /// the next call. The caller calls it again until it reads no row. A
    /// key that does not parse stays, as evidence. A limit of 0 is
    /// `InvalidVector`. A read-only store fails with `ReadOnly`. A fork
    /// removes the rows of its overlay: the rows of its base stay.
    pub fn vector_drop(
        &self,
        catalog: Oid,
        models: &[&str],
        indexes: &[&str],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<VectorsDropped> {
        self.writable()?;
        if limit == 0 {
            return Err(ZoeError::InvalidVector("the limit of a drop is 0"));
        }
        let (rows, last) = self.backend.write_vectors(&VectorWrite::Drop {
            catalog,
            models,
            indexes,
            after,
            limit,
            read: limit.max(DROP_READ),
        })?;
        if rows > 0 {
            self.derivations.mark();
        }
        Ok(VectorsDropped { rows, last })
    }

    /// Tell if the store has the table `vectors`: a put wrote it once. A
    /// fork tells it of its overlay.
    pub fn has_vectors(&self) -> Result<bool> {
        self.backend.has_vectors()
    }

    /// Return the rows of the text delta of `rid` in `index` of `catalog`
    /// at `tid` for each model, in the key order of `vectors`: by model,
    /// then by number (ADR 0071, section 10). Each row gives its payload
    /// byte for byte. A dump reads the vectors of a delta with it.
    ///
    /// The call reads every row of the delta in one snapshot, so the rows
    /// of one model always come from one put. A delta after the last tid
    /// has none. It checks each row as `vectors` does: a frame that fails
    /// its checksum, a payload that does not decode, a value that is not
    /// finite, a missing number and a key out of its range raise
    /// `CorruptVector`. An encoding that format 6 does not declare is
    /// `Format`. A bad index id is `InvalidVector`.
    pub fn delta_vectors(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        tid: Tid,
    ) -> Result<Vec<DeltaVectors>> {
        check_index(index)?;
        let delta = stored::delta_key(catalog, index, rid, tid)
            .ok_or(ZoeError::InvalidVector("a key does not encode"))?;
        if tid > self.last_transaction() {
            return Ok(Vec::new());
        }
        let to = after(&delta).map_or(Unbounded, Excluded);
        let rows = self.backend.vector_rows(
            Included(&delta),
            to.as_ref().map(Vec::as_slice),
            usize::MAX,
        )?;
        let frames = self.backend.frames();
        let mut models: Vec<DeltaVectors> = Vec::new();
        for (key, bytes) in &rows {
            let Some(parsed) = stored::split_key(key).filter(|parsed| parsed.delta == delta) else {
                // A key outside the scan, which a damaged page gives.
                let (model, number) = models.last().map_or(("", 0), |last| {
                    (last.model.as_str(), last.rows.len() as u32)
                });
                return Err(corrupt(&delta, model, number));
            };
            let model = parsed.model;
            if models.last().is_none_or(|last| last.model != model) {
                models.push(DeltaVectors {
                    model: model.to_owned(),
                    rows: Vec::new(),
                });
            }
            let group = models.last_mut().expect("a model is open");
            let number = group.rows.len() as u32;
            // A missing row is not the key of the next number.
            if parsed.number != number {
                return Err(corrupt(&delta, model, number));
            }
            let frame = frames
                .decode(KeySpace::Vectors, key, bytes)
                .map_err(|e| e.or_damaged("a vector", corrupt(&delta, model, number)))?;
            let vector = match stored::decode_payload(&frame.data) {
                Ok(vector) => vector,
                Err(PayloadError::Encoding(byte)) => {
                    return Err(ZoeError::Format(format!(
                        "a vector: the encoding {byte} is one that this build cannot read"
                    )));
                }
                Err(PayloadError::Corrupt(_)) => return Err(corrupt(&delta, model, number)),
            };
            group.rows.push(StoredVector {
                start: vector.start,
                end: vector.end,
                encoding: vector.components.encoding(),
                payload: frame.data.into_owned(),
            });
        }
        Ok(models)
    }

    /// Put the stored payloads `payloads` as the rows of the text delta of
    /// `rid` in `index` of `catalog` at `tid` for `model`, in place of its
    /// rows of the delta and the model (ADR 0071, section 10). `zoe
    /// restore` gives back the rows of a dump with it.
    ///
    /// The call is the put of `vector_put` with stored payloads: it writes
    /// each payload byte for byte as the row with the next number from 0,
    /// and encodes no component again. It checks each payload as a read
    /// does: a payload that does not decode, a value that is not finite and
    /// an encoding that format 6 does not declare are `InvalidVector`. The
    /// rows must have one encoding, one dimension and starts that
    /// increase, else the call fails with `InvalidVector`. Then the write
    /// checks the delta and the offsets as a put does. Every other rule of
    /// `vector_put` holds: one backend write with no sync, `ReadOnly`,
    /// `Unsupported` on an encrypted store and `QuotaExceeded` before any
    /// read, `NoDelta`, `CorruptText`, and a model id of 1 to 255 bytes.
    pub fn vector_restore(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        tid: Tid,
        model: &str,
        payloads: &[Vec<u8>],
    ) -> Result<()> {
        self.writable()?;
        if self.is_encrypted() {
            return Err(ZoeError::Unsupported("an encrypted store takes no vector"));
        }
        self.check_quota()?;
        let put = self.stored_vectors(catalog, index, rid, tid, model, payloads)?;
        self.backend.write_vectors(&put.write())?;
        self.derivations.mark();
        self.note_vectors(catalog, index, rid, tid, model);
        Ok(())
    }

    /// Return the rows of the vectors of a text delta for `model`, from
    /// their stored payloads, ready for a write. Payloads that no put
    /// writes are `InvalidVector`.
    pub(crate) fn stored_vectors(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        tid: Tid,
        model: &str,
        payloads: &[Vec<u8>],
    ) -> Result<StoredRows> {
        let (delta, prefix) = keys_of(catalog, index, rid, tid, model)?;
        let mut offsets = Vec::with_capacity(payloads.len());
        let mut shape = None;
        for payload in payloads {
            let vector = stored::decode_payload(payload).map_err(|error| match error {
                PayloadError::Encoding(_) => ZoeError::InvalidVector(
                    "a payload has an encoding that format 6 does not declare",
                ),
                PayloadError::Corrupt(_) => {
                    ZoeError::InvalidVector("a payload breaks a rule of format 6")
                }
            })?;
            let this = (vector.components.encoding(), vector.components.dimension());
            if *shape.get_or_insert(this) != this {
                return Err(ZoeError::InvalidVector(
                    "the rows of a put have different encodings or dimensions",
                ));
            }
            if offsets
                .last()
                .is_some_and(|&(start, _)| vector.start <= start)
            {
                return Err(ZoeError::InvalidVector(
                    "the starts of the passages do not increase",
                ));
            }
            offsets.push((vector.start, vector.end));
        }
        let frames = self.backend.frames();
        let rows = payloads
            .iter()
            .zip(0u32..)
            .map(|(payload, number)| {
                let key = with_number(&prefix, number);
                let frame = frames.encode(
                    KeySpace::Vectors,
                    &key,
                    Tid::ZERO,
                    payload,
                    Compression::None,
                );
                (key, frame)
            })
            .collect();
        Ok(StoredRows {
            delta,
            prefix,
            offsets,
            rows,
        })
    }

    /// Note a put of the vectors of a delta for the streams of the store.
    fn note_vectors(&self, catalog: Oid, index: &str, rid: i32, tid: Tid, model: &str) {
        self.notes.derived(|| Derived::Vectors {
            catalog,
            index: index.to_owned(),
            rid,
            tid,
            model: Some(model.to_owned()),
        });
    }

    /// Check every row of `vectors`, for `zoe verify` (ADR 0071, section
    /// 9).
    ///
    /// The check reads the frame of each row, with the codec 0 and the
    /// previous serial 0, its key, and its payload, with finite values. For
    /// the rows of each delta and model it checks the numbers 0 to n − 1,
    /// starts that increase, one encoding and one dimension. It checks that
    /// the delta exists and is a text delta with a text, and that each
    /// passage falls inside that text, on characters. It checks one
    /// dimension for each model in the store.
    ///
    /// A finding names the catalog, the index, the rid, the tid, the model
    /// and the number, never the text or a component. A key that does not
    /// parse is a finding by the xxh3-64 hash of the key. A scan that fails
    /// or gives a key out of order gives one finding and ends the check.
    /// The rows that read whole count by catalog and model.
    ///
    /// A fork checks the rows of its overlay alone, and their deltas
    /// through the fork: `zoe verify` on the base checks the base.
    pub fn verify_vectors(&self) -> Result<VectorCheck> {
        let mut check = VectorCheck::default();
        let table = self.backend.overlay().unwrap_or(&**self.backend);
        if !table.has_vectors()? {
            return Ok(check);
        }
        let mut dimensions: HashMap<String, u16> = HashMap::new();
        let mut group: Option<Group> = None;
        let mut from: Bound<Vec<u8>> = Unbounded;
        let mut last: Option<Vec<u8>> = None;
        'scan: loop {
            let (start, end) = bounds(&from, &Unbounded);
            let rows = match table.vector_rows(start, end, SCAN_CHUNK) {
                Ok(rows) => rows,
                Err(error) => {
                    check.findings.push(VectorFinding::of_scan(format!(
                        "the scan of the vectors failed: {error}"
                    )));
                    break;
                }
            };
            let full = rows.len() == SCAN_CHUNK;
            for (key, bytes) in rows {
                if last.as_ref().is_some_and(|last| key <= *last) {
                    check.findings.push(VectorFinding::of_scan(format!(
                        "a key out of order, of hash {:#018x}",
                        xxh3_64(&key)
                    )));
                    break 'scan;
                }
                let Some(parsed) = stored::split_key(&key) else {
                    self.close_group(group.take(), &mut dimensions, &mut check);
                    check.findings.push(VectorFinding::of_scan(format!(
                        "a key that does not parse, of hash {:#018x}",
                        xxh3_64(&key)
                    )));
                    last = Some(key);
                    continue;
                };
                let prefix = &key[..key.len() - NUMBER_LEN];
                if group.as_ref().is_none_or(|group| group.prefix != prefix) {
                    self.close_group(group.take(), &mut dimensions, &mut check);
                    group = Some(Group::new(prefix, &parsed));
                }
                let current = group.as_mut().expect("a group is open");
                current.row(self.backend.frames(), &key, &bytes, parsed.number);
                last = Some(key);
            }
            match &last {
                Some(key) if full => from = Excluded(key.clone()),
                _ => break,
            }
        }
        self.close_group(group, &mut dimensions, &mut check);
        Ok(check)
    }

    /// End the check of `group`: its rows, then its delta, then the
    /// dimension of its model.
    fn close_group(
        &self,
        group: Option<Group>,
        dimensions: &mut HashMap<String, u16>,
        check: &mut VectorCheck,
    ) {
        let Some(group) = group else {
            return;
        };
        let problem = group
            .problem
            .clone()
            .or_else(|| self.delta_problem(&group).map(|problem| (None, problem)))
            .or_else(|| {
                let dimension = group.dimension?;
                let first = *dimensions.entry(group.model.clone()).or_insert(dimension);
                (first != dimension).then(|| {
                    (
                        None,
                        format!(
                            "the model has vectors of the dimension {first} and of the \
                             dimension {dimension}"
                        ),
                    )
                })
            });
        match problem {
            Some((number, problem)) => check.findings.push(VectorFinding {
                catalog: Some(group.catalog),
                index: Some(group.index),
                rid: Some(group.rid),
                tid: Some(group.tid),
                model: Some(group.model),
                number,
                problem,
            }),
            None => {
                let totals = check
                    .totals
                    .entry((group.catalog, group.model))
                    .or_default();
                totals.texts += 1;
                totals.passages += u64::from(group.next);
                totals.bytes += group.bytes;
                totals.dimension = group.dimension.unwrap_or(0);
                if let Some(encoding) = group.encoding
                    && !totals.encodings.contains(&encoding)
                {
                    totals.encodings.push(encoding);
                    totals.encodings.sort_by_key(|encoding| encoding.byte());
                }
            }
        }
    }

    /// Return the problem of the delta of `group`, through the store: no
    /// delta, a delta that does not read, an unindex, or a passage outside
    /// its text. A row that a pack removed with its delta after the scan
    /// read it is no problem.
    fn delta_problem(&self, group: &Group) -> Option<String> {
        let rows = match self
            .backend
            .text_rows(Included(&group.delta), Included(&group.delta), 1)
        {
            Ok(rows) => rows,
            Err(error) => return Some(format!("the delta does not read: {error}")),
        };
        let Some((_, frame)) = rows.first() else {
            let first = with_number(&group.prefix, 0);
            return match self
                .backend
                .vector_rows(Included(&first), Included(&first), 1)
            {
                Ok(rows) if rows.is_empty() => None,
                _ => Some("a vector without its delta".to_owned()),
            };
        };
        match delta_text(&group.delta, frame, self.backend.frames()) {
            Ok(text) => check_offsets(&text, &group.offsets)
                .err()
                .map(|_| "a passage does not fall inside the text of its delta".to_owned()),
            Err(ZoeError::InvalidVector(_)) => Some("the delta is an unindex".to_owned()),
            Err(error) => Some(format!("the delta does not read: {error}")),
        }
    }
}

/// The reads of one chunk of `vectors_as_of`.
struct Live<'a> {
    model: &'a str,
    snapshot: Tid,
    clear: Option<Tid>,
    /// The length of the key of a delta without its tid.
    rid_len: usize,
    frames: &'a Frames,
}

impl Live<'_> {
    /// Give to `each` the vectors of each live delta of `deltas`, from the
    /// rows `rows`. Both are in key order.
    fn give(
        &self,
        deltas: &[(Bytes, Bytes)],
        rows: &[(Bytes, Bytes)],
        each: &mut impl FnMut(LiveVectors),
    ) -> Result<()> {
        let mut at = 0;
        while let Some((first, _)) = deltas.get(at) {
            let Some(rid_key) = first.get(..self.rid_len) else {
                return Err(crate::text::corrupt_key(first));
            };
            let mut newest: Option<&(Bytes, Bytes)> = None;
            while let Some(row) = deltas.get(at)
                && row.0.get(..self.rid_len) == Some(rid_key)
            {
                let tid = text::key_tid(&row.0).ok_or_else(|| crate::text::corrupt_key(&row.0))?;
                if tid < self.snapshot {
                    newest = Some(row);
                }
                at += 1;
            }
            if let Some((key, frame)) = newest {
                self.give_delta(key, frame, rows, each)?;
            }
        }
        Ok(())
    }

    /// Give the vectors of the delta `key`, the newest delta of its rid
    /// before the snapshot, when it is live and has rows of the model.
    fn give_delta(
        &self,
        key: &[u8],
        frame: &[u8],
        rows: &[(Bytes, Bytes)],
        each: &mut impl FnMut(LiveVectors),
    ) -> Result<()> {
        let Some((parts, prefix, tid)) = text::split_key(key) else {
            return Err(crate::text::corrupt_key(key));
        };
        let Some(rid) = parts.rid else {
            return Err(crate::text::corrupt_key(key));
        };
        if self.clear.is_some_and(|clear| tid < clear) {
            return Ok(());
        }
        let (_, payload) = crate::text::decode_in(prefix, key, frame, self.frames)?;
        let text = match text::decode_payload(&payload) {
            Ok(Some((_, text))) => text,
            Ok(None) => return Ok(()),
            Err(()) => return Err(crate::text::corrupt(prefix, key)),
        };
        let model_prefix =
            stored::model_prefix(key, self.model).ok_or_else(|| crate::text::corrupt_key(key))?;
        let first = rows.partition_point(|(row, _)| *row < model_prefix);
        let count = rows[first..]
            .iter()
            .take_while(|(row, _)| row.starts_with(&model_prefix))
            .count();
        if count == 0 {
            return Ok(());
        }
        let vectors = decode_rows(
            self.frames,
            &model_prefix,
            &rows[first..first + count],
            |number| corrupt(key, self.model, number),
        )?;
        each(LiveVectors {
            rid,
            tid,
            text: text.to_owned(),
            vectors,
        });
        Ok(())
    }
}

impl VectorFinding {
    /// Return a finding that names no row.
    fn of_scan(problem: String) -> Self {
        Self {
            problem,
            ..Self::default()
        }
    }
}

/// The check of the rows of one delta and one model in progress.
struct Group {
    prefix: Bytes,
    delta: Bytes,
    catalog: Oid,
    index: String,
    rid: i32,
    tid: Tid,
    model: String,
    /// The number of the next row.
    next: u32,
    encoding: Option<Encoding>,
    dimension: Option<u16>,
    /// The offsets of the rows read so far.
    offsets: Vec<(u32, u32)>,
    /// The bytes of the stored frames of the rows.
    bytes: u64,
    /// The first problem of the rows, with the number of its row.
    problem: Option<(Option<u32>, String)>,
}

impl Group {
    fn new(prefix: &[u8], key: &stored::VectorKey<'_>) -> Self {
        Self {
            prefix: prefix.to_vec(),
            delta: key.delta.to_vec(),
            catalog: key.catalog,
            index: key.index.to_owned(),
            rid: key.rid,
            tid: key.tid,
            model: key.model.to_owned(),
            next: 0,
            encoding: None,
            dimension: None,
            offsets: Vec::new(),
            bytes: 0,
            problem: None,
        }
    }

    /// Check the row `key` of the passage `number`, with the frame `bytes`
    /// of the store whose frames are `frames`.
    fn row(&mut self, frames: &Frames, key: &[u8], bytes: &[u8], number: u32) {
        if self.problem.is_some() {
            return;
        }
        if let Some(problem) = self.row_problem(frames, key, bytes, number) {
            self.problem = Some(problem);
        }
    }

    /// Return the problem of the row `key`, with the number of the row
    /// that it names.
    fn row_problem(
        &mut self,
        frames: &Frames,
        key: &[u8],
        bytes: &[u8],
        number: u32,
    ) -> Option<(Option<u32>, String)> {
        let at = |problem: String| Some((Some(number), problem));
        if number != self.next {
            return Some((Some(self.next), format!("passage {} is missing", self.next)));
        }
        self.next += 1;
        self.bytes += bytes.len() as u64;
        let frame = match frames.decode(KeySpace::Vectors, key, bytes) {
            Ok(frame) => frame,
            Err(error) => return at(format!("the frame does not read: {error:?}")),
        };
        if frame.codec != Codec::None || frame.prev != Tid::ZERO {
            return at("the frame has a codec or a previous serial other than 0".to_owned());
        }
        let vector = match stored::decode_payload(&frame.data) {
            Ok(vector) => vector,
            Err(PayloadError::Encoding(byte)) => {
                return at(format!(
                    "the encoding {byte} is one that format 6 does not declare"
                ));
            }
            Err(PayloadError::Corrupt(rule)) => {
                return at(format!("the payload breaks a rule: {rule}"));
            }
        };
        let encoding = vector.components.encoding();
        let dimension = vector.components.dimension() as u16;
        if *self.encoding.get_or_insert(encoding) != encoding {
            return at("the rows of the delta and the model have two encodings".to_owned());
        }
        if *self.dimension.get_or_insert(dimension) != dimension {
            return at("the rows of the delta and the model have two dimensions".to_owned());
        }
        if self
            .offsets
            .last()
            .is_some_and(|&(start, _)| vector.start <= start)
        {
            return at("the starts of the passages do not increase".to_owned());
        }
        self.offsets.push((vector.start, vector.end));
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::vectors::f16_to_f32;

    #[test]
    fn a_float16_rounds_to_the_nearest_value() {
        for (value, bits) in [
            (0.0f32, 0x0000u16),
            (-0.0, 0x8000),
            (1.0, 0x3c00),
            (-2.0, 0xc000),
            (0.1, 0x2e66),
            (65_504.0, 0x7bff),
            (6.103_515_6e-5, 0x0400),
            (5.960_464_5e-8, 0x0001),
            (2.980_232_2e-8, 0x0000),
            (1.0e-9, 0x0000),
        ] {
            assert_eq!(f32_to_f16(value), bits, "{value}");
        }
        for bits in (0..0x7c00u16).step_by(7) {
            assert_eq!(f32_to_f16(f16_to_f32(bits)), bits);
            assert_eq!(f32_to_f16(-f16_to_f32(bits)), bits | 0x8000);
        }
    }

    #[test]
    fn an_int8_vector_keeps_its_largest_component() {
        let Components::Int8 { scale, values } =
            encode_components(&[0.5, -1.0, 0.25, 0.0], Encoding::Int8).unwrap()
        else {
            panic!("not int8");
        };
        assert_eq!(scale, 1.0);
        assert_eq!(values, [64, -127, 32, 0]);
        let Components::Int8 { scale, values } =
            encode_components(&[0.0, 0.0], Encoding::Int8).unwrap()
        else {
            panic!("not int8");
        };
        assert_eq!((scale, values), (0.0, vec![0, 0]));
    }

    #[test]
    fn a_component_out_of_its_encoding_is_refused() {
        assert!(encode_components(&[f32::NAN], Encoding::Float32).is_err());
        assert!(encode_components(&[f32::INFINITY], Encoding::Int8).is_err());
        assert!(encode_components(&[65_505.0], Encoding::Float16).is_err());
        assert!(encode_components(&[65_505.0], Encoding::Float32).is_ok());
    }

    #[test]
    fn the_offsets_fall_inside_the_text_on_characters() {
        let text = "a é b";
        assert!(check_offsets(text, &[(0, 1), (2, 4), (5, 6)]).is_ok());
        assert!(check_offsets(text, &[(0, 3)]).is_err());
        assert!(check_offsets(text, &[(5, 7)]).is_err());
    }
}
