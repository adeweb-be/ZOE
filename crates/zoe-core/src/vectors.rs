//! The vectors of the passages of the text deltas (prototype of the spike
//! of the passages).
//!
//! A row of `vectors` holds one passage of one text delta for one model:
//! its offsets in the text of the delta and its vector. The key of the row
//! starts with the key of the delta, so the rows of a delta go with it, and
//! a read as of a tid reads the rows of the live delta only.
//!
//! A put is one backend write of its own, outside the commit sequencer,
//! with no sync, as a put of a derivation: it writes no record and no
//! transaction row, takes no lock, raises no conflict and sends no
//! invalidation. In the same write it checks that its delta exists and is a
//! text delta, else it fails with `NoDelta`. A lost put is a miss.

use std::ops::Bound::{Excluded, Included};

use xxhash_rust::xxh3::xxh3_64;

use crate::backend::VectorWrite;
use crate::error::{Result, ZoeError};
use crate::format::{Compression, KeySpace, text, vectors};
use crate::store::Store;
use crate::types::{Oid, Tid};

/// The rows that one read of a scan holds.
const SCAN_CHUNK: usize = 1_024;

/// One passage of a put: its offsets in the text and its vector.
#[derive(Clone, Debug, PartialEq)]
pub struct PassageVector {
    /// The byte offset of the start of the passage in the text.
    pub start: u32,
    /// The byte offset of the end of the passage, exclusive.
    pub end: u32,
    /// The vector of the passage.
    pub vector: Vec<f32>,
}

/// One passage that a read gives.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredPassage {
    /// The number of the passage in its delta, from 0.
    pub number: u32,
    /// The passage and its vector.
    pub passage: PassageVector,
}

/// The counts of `Store::vectors_as_of`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AsOf {
    /// The documents with a live text at the snapshot.
    pub live: u64,
    /// The live documents whose delta has vectors of the model.
    pub with_vectors: u64,
    /// The live documents whose delta has no vector of the model yet.
    pub pending: u64,
    /// The rows of `vectors` that the scan read.
    pub rows_read: u64,
}

/// Return the error of a damaged row of `vectors`.
fn corrupt(key: &[u8]) -> ZoeError {
    ZoeError::CorruptVector { key: xxh3_64(key) }
}

/// Check a model id: 1 to 255 bytes.
fn check_model(model: &str) -> Result<()> {
    if model.is_empty() || model.len() > vectors::MAX_MODEL_LEN {
        return Err(ZoeError::InvalidVector(
            "a model id is empty or longer than 255 bytes",
        ));
    }
    Ok(())
}

/// Return the first key after every key that starts with `prefix`.
fn after(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut next = prefix.to_vec();
    while let Some(last) = next.pop() {
        if last < u8::MAX {
            next.push(last + 1);
            return Some(next);
        }
    }
    None
}

impl Store {
    /// Put the passages of the model `model` of the text delta of `rid`
    /// in `index` of `catalog` at `tid`, in place of the passages of that
    /// model of the delta. One backend write with no sync.
    pub fn vector_put(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        tid: Tid,
        model: &str,
        passages: &[PassageVector],
    ) -> Result<()> {
        self.vector_put_encoded(
            catalog,
            index,
            rid,
            tid,
            model,
            passages,
            vectors::ENCODING_F32,
        )
    }

    /// Put as `vector_put` does, with the vectors in `encoding`: 1 float32,
    /// 2 float16, 3 int8 with a scale. Another value is `InvalidVector`.
    #[allow(clippy::too_many_arguments)]
    pub fn vector_put_encoded(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        tid: Tid,
        model: &str,
        passages: &[PassageVector],
        encoding: u8,
    ) -> Result<()> {
        if !(vectors::ENCODING_F32..=vectors::ENCODING_I8).contains(&encoding) {
            return Err(ZoeError::InvalidVector("an unknown encoding"));
        }
        self.writable()?;
        check_model(model)?;
        if self.backend.frames().is_sealed() {
            return Err(ZoeError::InvalidVector(
                "an encrypted store takes no vector",
            ));
        }
        let dimension = passages.first().map_or(0, |p| p.vector.len());
        if passages
            .iter()
            .any(|p| p.vector.is_empty() || p.vector.len() != dimension || p.end < p.start)
            || dimension > vectors::MAX_DIMENSION
        {
            return Err(ZoeError::InvalidVector(
                "a vector is empty or of another dimension",
            ));
        }
        let delta = text::delta_key(&text::text_prefix(catalog, index, rid), tid);
        let frames = self.backend.frames();
        let rows: Vec<(Vec<u8>, Vec<u8>, u32, u32)> = passages
            .iter()
            .zip(0u32..)
            .map(|(p, number)| {
                let key = vectors::vector_key(&delta, model, number);
                let payload = vectors::encode_payload(p.start, p.end, &p.vector, encoding);
                let frame = frames.encode(
                    KeySpace::Vectors,
                    &key,
                    Tid::ZERO,
                    &payload,
                    Compression::None,
                );
                (key, frame, p.start, p.end)
            })
            .collect();
        self.backend.write_vectors(&VectorWrite::Put {
            delta: &delta,
            model,
            rows: &rows,
        })?;
        self.derivations.mark();
        Ok(())
    }

    /// Return the passages of the model `model` of the delta of `rid` in
    /// `index` of `catalog` at `tid`, in the order of their numbers. Each
    /// row is read only under its own key.
    pub fn vectors_of(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        tid: Tid,
        model: &str,
    ) -> Result<Vec<StoredPassage>> {
        check_model(model)?;
        let delta = text::delta_key(&text::text_prefix(catalog, index, rid), tid);
        let prefix = vectors::model_prefix(&delta, model);
        let end = after(&prefix).ok_or_else(|| corrupt(&prefix))?;
        let rows = self
            .backend
            .vector_rows(Included(&prefix), Excluded(&end), usize::MAX)?;
        rows.iter()
            .map(|(key, frame)| self.decode_vector(&delta, key, frame))
            .collect()
    }

    /// Decode the row `key` of the delta `delta`.
    fn decode_vector(&self, delta: &[u8], key: &[u8], frame: &[u8]) -> Result<StoredPassage> {
        let (_, _, number) = vectors::split_key(key, delta.len()).ok_or_else(|| corrupt(key))?;
        let decoded = self
            .backend
            .frames()
            .decode(KeySpace::Vectors, key, frame)
            .map_err(|_| corrupt(key))?;
        let passage = vectors::decode_payload(&decoded.data).ok_or_else(|| corrupt(key))?;
        Ok(StoredPassage {
            number,
            passage: PassageVector {
                start: passage.start,
                end: passage.end,
                vector: passage.vector,
            },
        })
    }

    /// Return the tid of the delta and the text of the live text of `rid`
    /// in `index` of `catalog` before `before`, or `None`.
    pub fn text_live(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        before: Tid,
    ) -> Result<Option<(Tid, String)>> {
        let snapshot = self.text_snapshot(before);
        let Some((tid, payload)) = self.live_delta(catalog, index, rid, snapshot)? else {
            return Ok(None);
        };
        let text = text::decode_payload(&payload)
            .ok()
            .flatten()
            .map(|(_, text)| text.to_owned())
            .expect("a live payload decodes");
        Ok(Some((tid, text)))
    }

    /// Return the statistics of the table `vectors` or `text_deltas`: the
    /// leaf pages, the branch pages, the stored bytes, the metadata bytes
    /// and the fragmented bytes. A store without the table gives `None`.
    pub fn table_stats(&self, name: &str) -> Result<Option<[u64; 5]>> {
        self.backend.table_stats(name)
    }

    /// Remove at most `limit` rows of the model `model`. Return their
    /// number.
    pub fn vector_drop(&self, model: &str, limit: usize) -> Result<u64> {
        self.writable()?;
        check_model(model)?;
        let removed = self
            .backend
            .write_vectors(&VectorWrite::Drop { model, limit })?;
        self.derivations.mark();
        Ok(removed)
    }

    /// Give `each` the rid, the tid of the delta and the passages of the
    /// model `model` of each document of `index` of `catalog` that has a
    /// live text before `before`. A live text whose delta has no vector of
    /// the model counts as pending, and `each` does not get it. The scan
    /// reads the deltas of the index and the rows of `vectors` of the index
    /// in one pass each, in key order, and never gives a row of a delta
    /// that is not live at the snapshot.
    pub fn vectors_as_of(
        &self,
        catalog: Oid,
        index: &str,
        model: &str,
        before: Tid,
        mut each: impl FnMut(i32, Tid, &[StoredPassage]),
    ) -> Result<AsOf> {
        check_model(model)?;
        let snapshot = self.text_snapshot(before);
        let clear =
            self.text_clears
                .newest_before(self, &text::clear_prefix(catalog, index), snapshot)?;
        // The live deltas, in key order.
        let low = text::delta_key(&text::text_prefix(catalog, index, i32::MIN), Tid::ZERO);
        let high = text::delta_key(&text::text_prefix(catalog, index, i32::MAX), Tid::MAX);
        let mut live: Vec<(Vec<u8>, i32, Tid)> = Vec::new();
        let mut held: Option<(Vec<u8>, i32, Tid, bool)> = None;
        let mut from = low.clone();
        let mut first = true;
        loop {
            let lower = if first {
                Included(from.as_slice())
            } else {
                Excluded(from.as_slice())
            };
            let rows = self
                .backend
                .text_rows(lower, Included(high.as_slice()), SCAN_CHUNK)?;
            first = false;
            let full = rows.len() == SCAN_CHUNK;
            for (key, frame) in &rows {
                let (parts, _, tid) = text::split_key(key).ok_or_else(|| corrupt(key))?;
                let rid = parts.rid.ok_or_else(|| corrupt(key))?;
                if tid >= snapshot {
                    continue;
                }
                let empty = frame.get(16..20).is_some_and(|l| l == [0, 0, 0, 0]);
                if let Some((_, held_rid, _, _)) = &held
                    && *held_rid != rid
                {
                    let (k, r, t, e) = held.take().expect("held");
                    if !e && clear.is_none_or(|c| t >= c) {
                        live.push((k, r, t));
                    }
                }
                held = Some((key.clone(), rid, tid, empty));
            }
            match rows.last() {
                Some((key, _)) if full => from = key.clone(),
                _ => break,
            }
        }
        if let Some((k, r, t, e)) = held.take()
            && !e
            && clear.is_none_or(|c| t >= c)
        {
            live.push((k, r, t));
        }
        // The rows of `vectors` of the index, in key order, against the
        // live deltas.
        let mut counts = AsOf {
            live: live.len() as u64,
            ..AsOf::default()
        };
        let vlow = text::text_prefix(catalog, index, i32::MIN);
        let vhigh =
            after(&text::text_prefix(catalog, index, i32::MAX)).ok_or_else(|| corrupt(&vlow))?;
        let mut at = 0usize;
        let mut found: Vec<StoredPassage> = Vec::new();
        let mut from = vlow.clone();
        let mut first = true;
        let mut matched = vec![false; live.len()];
        loop {
            let lower = if first {
                Included(from.as_slice())
            } else {
                Excluded(from.as_slice())
            };
            let rows = self
                .backend
                .vector_rows(lower, Excluded(vhigh.as_slice()), SCAN_CHUNK)?;
            first = false;
            let full = rows.len() == SCAN_CHUNK;
            for (key, frame) in &rows {
                counts.rows_read += 1;
                let len = vectors::delta_len(key).ok_or_else(|| corrupt(key))?;
                let (delta, row_model, _) =
                    vectors::split_key(key, len).ok_or_else(|| corrupt(key))?;
                while at < live.len() && live[at].0.as_slice() < delta {
                    if !found.is_empty() {
                        each(live[at].1, live[at].2, &found);
                        found.clear();
                    }
                    at += 1;
                }
                if at < live.len() && live[at].0.as_slice() == delta && row_model == model {
                    matched[at] = true;
                    found.push(self.decode_vector(delta, key, frame)?);
                }
            }
            match rows.last() {
                Some((key, _)) if full => from = key.clone(),
                _ => break,
            }
        }
        if at < live.len() && !found.is_empty() {
            each(live[at].1, live[at].2, &found);
        }
        counts.with_vectors = matched.iter().filter(|m| **m).count() as u64;
        counts.pending = counts.live - counts.with_vectors;
        Ok(counts)
    }
}
