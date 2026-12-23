//! Derivations: values computed from one record and kept under the key
//! `(oid, tid, kind, name)` (ADR 0064, sections 6 to 8).
//!
//! A value is at most 16 MiB. The table `derivations` keeps it in parts of
//! 32,000 bytes, each part a frame of tag 12 under its own key
//! (`format::outbox`, ADR 0067). A put, a delete and a drop are each one
//! backend write of its own, outside the commit sequencer, with no sync:
//! they write no record and no transaction row, take no per-OID lock and
//! send no invalidation. The next synced write of the store makes them
//! durable. A sweep step that follows them commits with a sync.
//!
//! A read gives a value only under the key that wrote it. A part that fails
//! its checksum, a missing or an extra part, and a length that the parts do
//! not give raise `CorruptDerivation`, never an absent value.
//!
//! A new record of an oid makes the values of its older records dead. Pack
//! removes the values of each record that it removes (`pack`). A put with a
//! retention removes the values of its oid and kind that are dead for
//! longer than the retention.
//!
//! A fork reads a value of a record at or before its fork tid from its base
//! when its overlay has no value under the key, and writes its values into
//! its overlay (`fork`, ADR 0064, section 11). Each frame carries the
//! branch id of the store.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "testing")]
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use xxhash_rust::xxh3::xxh3_64;

use crate::backend::{Bytes, DerivationWrite};
use crate::clock::timestamp;
use crate::error::{Result, ZoeError};
use crate::format::outbox::{self, DerivationKey, MAX_NAME_LEN, PART_LEN};
use crate::format::{self, Frames, KeySpace};
use crate::store::Store;
use crate::stream::Derived as Noted;
use crate::types::{Oid, Tid};

/// The most values that `Store::derivation_list` gives.
pub const LIST_LIMIT: usize = 1_000;

/// The most parts that one read of a scan holds.
const SCAN_CHUNK: usize = 1_024;

/// The writes of the derivations of an open store that no sync covered.
#[derive(Default)]
pub(crate) struct Pending {
    /// True after a write of the derivations, until a sweep step takes it.
    unsynced: AtomicBool,
    /// A test hook that each put runs in its backend write, before the
    /// commit.
    #[cfg(feature = "testing")]
    hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl Pending {
    /// Take the mark of a write that no sync covered.
    pub(crate) fn take(&self) -> bool {
        self.unsynced.swap(false, Ordering::AcqRel)
    }

    /// Mark a write that no sync covered: a write of the derivations, or
    /// a sync that took the mark and failed.
    pub(crate) fn mark(&self) {
        self.unsynced.store(true, Ordering::Release);
    }

    /// Set the test hook of the puts.
    #[cfg(feature = "testing")]
    pub(crate) fn set_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *crate::lock(&self.hook) = hook;
    }

    /// Return the test hook of the puts: a put of a derivation or of
    /// vectors runs it in its backend write, before the commit.
    #[cfg(feature = "testing")]
    pub(crate) fn hook(&self) -> Option<Arc<dyn Fn() + Send + Sync>> {
        crate::lock(&self.hook).clone()
    }
}

/// One value of `Store::derivation_list`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Derived {
    /// The tid of the record of the value.
    pub tid: Tid,
    /// The name of the value.
    pub name: String,
    /// The length of the value, in bytes.
    pub length: u64,
}

/// The values of one kind that `Store::verify_derivations` read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KindTotals {
    /// The number of values.
    pub values: u64,
    /// The bytes of the values.
    pub bytes: u64,
}

/// One finding of `Store::verify_derivations`. It names the value by its
/// key, never its bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivationFinding {
    /// The oid, when the key gives it.
    pub oid: Option<Oid>,
    /// The tid, when the key gives it.
    pub tid: Option<Tid>,
    /// The kind, when the key gives it.
    pub kind: Option<String>,
    /// The name, when the key gives it.
    pub name: Option<String>,
    /// What is wrong.
    pub problem: String,
}

/// The report of `Store::verify_derivations`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DerivationCheck {
    /// The values that read whole and have their record, by kind.
    pub kinds: BTreeMap<String, KindTotals>,
    /// The findings, in key order.
    pub findings: Vec<DerivationFinding>,
}

/// Return the key of the part `part` of the value `(oid, tid, kind, name)`.
/// A kind of 0 bytes, or a kind or a name of more than 255 bytes, is
/// `InvalidDerivation`.
fn part_key(oid: Oid, tid: Tid, kind: &str, name: &str, part: u32) -> Result<Vec<u8>> {
    check_kind(kind)?;
    if name.len() > MAX_NAME_LEN {
        return Err(ZoeError::InvalidDerivation(
            "a name is longer than 255 bytes",
        ));
    }
    outbox::derivation_key(DerivationKey {
        oid,
        tid,
        kind,
        name,
        part,
    })
    .ok_or(ZoeError::InvalidDerivation("a key does not encode"))
}

/// Check a kind: 1 to 255 bytes.
fn check_kind(kind: &str) -> Result<()> {
    if kind.is_empty() || kind.len() > MAX_NAME_LEN {
        return Err(ZoeError::InvalidDerivation(
            "a kind is empty or longer than 255 bytes",
        ));
    }
    Ok(())
}

/// Return the key of a value without the number of the part: the prefix of
/// the keys of its parts.
fn value_prefix(oid: Oid, tid: Tid, kind: &str, name: &str) -> Result<Vec<u8>> {
    let mut key = part_key(oid, tid, kind, name, 0)?;
    key.truncate(key.len() - 4);
    Ok(key)
}

/// Return the key of the part `part` of the value whose prefix is `prefix`.
fn with_part(prefix: &[u8], part: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + 4);
    key.extend_from_slice(prefix);
    key.extend_from_slice(&part.to_be_bytes());
    key
}

/// Return the first key after every key that starts with `prefix`, or
/// `None` when no key comes after them.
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

/// Return the error of a damaged value.
fn corrupt(oid: Oid, tid: Tid, kind: &str, name: &str) -> ZoeError {
    ZoeError::CorruptDerivation {
        oid,
        tid,
        kind: kind.to_owned(),
        name: name.to_owned(),
    }
}

/// Decode the frame of the part `key` with `frames`. A frame of a newer
/// format is `Format`, and a sealed frame of a store opened without its
/// key `KeyRequired`. Any other refusal is the error that `corrupt` gives.
fn decode_part(
    frames: &Frames,
    key: &[u8],
    bytes: &[u8],
    corrupt: impl FnOnce() -> ZoeError,
) -> Result<Vec<u8>> {
    match frames.decode(KeySpace::Derivations, key, bytes) {
        Ok(frame) => Ok(frame.data.into_owned()),
        Err(e) => Err(e.or_damaged("a part of a derivation", corrupt())),
    }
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

/// The rows of one derivation (`Store::stored_derivation`).
pub(crate) struct StoredDerivation<'a> {
    oid: Oid,
    tid: Tid,
    kind: &'a str,
    /// The key of the value without the number of the part.
    prefix: Vec<u8>,
    /// The key and the frame of each part.
    parts: Vec<(Vec<u8>, Vec<u8>)>,
}

impl StoredDerivation<'_> {
    /// Return the put of the derivation.
    pub(crate) fn write<'a>(
        &'a self,
        dead_before: Option<Tid>,
        before_commit: Option<&'a (dyn Fn() + Send + Sync)>,
    ) -> DerivationWrite<'a> {
        DerivationWrite::Put {
            oid: self.oid,
            tid: self.tid,
            kind: self.kind,
            prefix: &self.prefix,
            parts: &self.parts,
            dead_before,
            before_commit,
        }
    }
}

impl Store {
    /// Put `value` under `(oid, tid, kind, name)`, in place of the value of
    /// the key (ADR 0064, section 7).
    ///
    /// The put is one backend write of its own, outside the commit
    /// sequencer. It writes no record and no transaction row, takes no
    /// per-OID lock, raises no conflict, sends no invalidation and makes no
    /// vote fail. In the same write it checks that the record of `oid` at
    /// `tid` exists and is not a deletion, in the tables or in the backlog
    /// of the log, else it fails with `NoRecord` and writes nothing. With
    /// `keep`, it also removes each value of `oid` and `kind` of another
    /// tid whose next record of `oid` is more than `keep` before now: the
    /// retention of the kind.
    ///
    /// The write has no sync: the next synced write of the store makes it
    /// durable, and a crash before it loses the put whole. A kind of 0 or
    /// of more than 255 bytes, a name of more than 255 bytes and a value of
    /// more than 16 MiB are `InvalidDerivation`. A read-only store fails
    /// with `ReadOnly`. A fork puts the value into its overlay, also for a
    /// record of its base.
    pub fn derivation_put(
        &self,
        oid: Oid,
        tid: Tid,
        kind: &str,
        name: &str,
        value: &[u8],
        keep: Option<Duration>,
    ) -> Result<()> {
        self.writable()?;
        let put = self.stored_derivation(oid, tid, kind, name, value)?;
        let dead_before = keep.map(|keep| {
            let now = self.clock.now();
            timestamp(now.checked_sub(keep).unwrap_or(UNIX_EPOCH))
        });
        #[cfg(feature = "testing")]
        let hook = self.derivations.hook();
        #[cfg(not(feature = "testing"))]
        let hook: Option<std::sync::Arc<dyn Fn() + Send + Sync>> = None;
        self.backend
            .write_derivations(&put.write(dead_before, hook.as_deref()))?;
        self.derivations.mark();
        self.notes.derived(|| Noted::Derivation {
            oid,
            tid,
            kind: kind.to_owned(),
            name: name.to_owned(),
        });
        Ok(())
    }

    /// Return the parts of `value` under `(oid, tid, kind, name)` as the
    /// store holds them, ready for a write.
    pub(crate) fn stored_derivation<'a>(
        &self,
        oid: Oid,
        tid: Tid,
        kind: &'a str,
        name: &str,
        value: &[u8],
    ) -> Result<StoredDerivation<'a>> {
        let prefix = value_prefix(oid, tid, kind, name)?;
        let payloads = outbox::derivation_parts(value)
            .ok_or(ZoeError::InvalidDerivation("a value is longer than 16 MiB"))?;
        let compression = self.compression();
        let frames = self.backend.frames();
        let parts = payloads
            .iter()
            .zip(0u32..)
            .map(|(payload, part)| {
                let key = with_part(&prefix, part);
                let frame =
                    frames.encode(KeySpace::Derivations, &key, Tid::ZERO, payload, compression);
                (key, frame)
            })
            .collect();
        Ok(StoredDerivation {
            oid,
            tid,
            kind,
            prefix,
            parts,
        })
    }

    /// Return the value under `(oid, tid, kind, name)`, or `None`.
    ///
    /// The call reads every part in one snapshot. It never gives the value
    /// of another key. A part that fails its checksum, a missing or an
    /// extra part, and a length that the parts do not give raise
    /// `CorruptDerivation`, never `None`. A bad kind or name is
    /// `InvalidDerivation`.
    pub fn derivation_get(
        &self,
        oid: Oid,
        tid: Tid,
        kind: &str,
        name: &str,
    ) -> Result<Option<Vec<u8>>> {
        let prefix = value_prefix(oid, tid, kind, name)?;
        let (start, end) = (with_part(&prefix, 0), with_part(&prefix, u32::MAX));
        let rows =
            self.backend
                .derivation_rows(Included(&start), Included(&end), false, usize::MAX)?;
        if rows.is_empty() {
            return Ok(None);
        }
        let damaged = || corrupt(oid, tid, kind, name);
        let mut payloads = Vec::with_capacity(rows.len());
        for ((key, bytes), part) in rows.iter().zip(0u32..) {
            // A missing part, or a key outside the scan that a damaged
            // page gives, is not the key of the next part.
            if *key != with_part(&prefix, part) {
                return Err(damaged());
            }
            payloads.push(decode_part(self.backend.frames(), key, bytes, damaged)?);
        }
        outbox::join_derivation_parts(payloads.iter().map(Vec::as_slice))
            .map(Some)
            .ok_or_else(damaged)
    }

    /// Return the values of `oid` and `kind`, of all the records of `oid`:
    /// the tid, the name and the length of each, newest tid first, then in
    /// the order of the names, at most `LIST_LIMIT`. A part 0 that fails
    /// its checksum raises `CorruptDerivation`.
    pub fn derivation_list(&self, oid: Oid, kind: &str) -> Result<Vec<Derived>> {
        check_kind(kind)?;
        let prefix = oid.0.to_be_bytes();
        let from: Bound<Vec<u8>> = Included(prefix.to_vec());
        let mut to: Bound<Vec<u8>> = after(&prefix).map_or(Unbounded, Excluded);
        let mut found: Vec<Derived> = Vec::new();
        let mut last: Option<Vec<u8>> = None;
        'scan: loop {
            let (start, end) = bounds(&from, &to);
            let rows = self.backend.derivation_rows(start, end, true, SCAN_CHUNK)?;
            let full = rows.len() == SCAN_CHUNK;
            for (key, bytes) in rows {
                let damaged = |tid: Tid, name: &str| corrupt(oid, tid, kind, name);
                // The scan goes back: each key is below the one before it.
                if !key.starts_with(&prefix) || last.as_ref().is_some_and(|last| key >= *last) {
                    return Err(damaged(Tid::ZERO, ""));
                }
                let Some(parsed) = outbox::split_derivation_key(&key) else {
                    return Err(damaged(Tid::ZERO, ""));
                };
                if parsed.kind == kind && parsed.part == 0 {
                    let payload = decode_part(self.backend.frames(), &key, &bytes, || {
                        damaged(parsed.tid, parsed.name)
                    })?;
                    let length = payload
                        .first_chunk::<8>()
                        .map(|length| u64::from_le_bytes(*length))
                        .ok_or_else(|| damaged(parsed.tid, parsed.name))?;
                    found.push(Derived {
                        tid: parsed.tid,
                        name: parsed.name.to_owned(),
                        length,
                    });
                    if found.len() == LIST_LIMIT {
                        break 'scan;
                    }
                }
                last = Some(key);
            }
            match (&last, full) {
                (Some(key), true) => to = Excluded(key.clone()),
                _ => break,
            }
        }
        found.sort_by(|a, b| b.tid.cmp(&a.tid).then_with(|| a.name.cmp(&b.name)));
        Ok(found)
    }

    /// Remove the value under `(oid, tid, kind, name)`, in one backend
    /// write of its own with no sync, as a put does. A key without a value
    /// changes nothing. A read-only store fails with `ReadOnly`. A fork
    /// removes the value of its overlay: a value of its base stays.
    pub fn derivation_delete(&self, oid: Oid, tid: Tid, kind: &str, name: &str) -> Result<()> {
        self.writable()?;
        let prefix = value_prefix(oid, tid, kind, name)?;
        if self
            .backend
            .write_derivations(&DerivationWrite::Delete { prefix: &prefix })?
            > 0
        {
            self.derivations.mark();
        }
        Ok(())
    }

    /// Remove at most `limit` values of `kind` in the whole store, in one
    /// backend write of its own with no sync, as a put does. Return the
    /// number that it removed. The caller calls it again until it gives 0.
    /// A read-only store fails with `ReadOnly`. A fork removes the values
    /// of its overlay: the values of its base stay.
    pub fn derivation_drop(&self, kind: &str, limit: usize) -> Result<u64> {
        self.writable()?;
        check_kind(kind)?;
        if limit == 0 {
            return Ok(0);
        }
        let removed = self
            .backend
            .write_derivations(&DerivationWrite::Drop { kind, limit })?;
        if removed > 0 {
            self.derivations.mark();
        }
        Ok(removed)
    }

    /// Tell if the store has the table of the derivations: a put wrote it
    /// once. A fork tells it of its overlay.
    pub fn has_derivations(&self) -> Result<bool> {
        self.backend.has_derivations()
    }

    /// Add the key of each value of the record of `oid` at `tid` to `found`.
    /// A key that does not parse is `CorruptDerivation`.
    pub(crate) fn derivations_at(
        &self,
        oid: Oid,
        tid: Tid,
        found: &mut VecDeque<Noted>,
    ) -> Result<()> {
        let prefix = format::record_key(oid, tid);
        let to: Bound<Vec<u8>> = after(&prefix).map_or(Unbounded, Excluded);
        let mut from: Bound<Vec<u8>> = Included(prefix.to_vec());
        loop {
            let (start, end) = bounds(&from, &to);
            let rows = self
                .backend
                .derivation_rows(start, end, false, SCAN_CHUNK)?;
            for (key, _) in &rows {
                let parsed = outbox::split_derivation_key(key)
                    .filter(|_| key.starts_with(&prefix))
                    .ok_or_else(|| corrupt(oid, tid, "", ""))?;
                if parsed.part == 0 {
                    found.push_back(Noted::Derivation {
                        oid,
                        tid,
                        kind: parsed.kind.to_owned(),
                        name: parsed.name.to_owned(),
                    });
                }
            }
            match rows.last() {
                Some((key, _)) if rows.len() == SCAN_CHUNK => from = Excluded(key.clone()),
                _ => return Ok(()),
            }
        }
    }

    /// Return the number of values of the record of `oid` at `tid`. A
    /// dry run of a pack counts them.
    pub(crate) fn derivation_values_of(&self, oid: Oid, tid: Tid) -> Result<u64> {
        let prefix = format::record_key(oid, tid);
        let to: Bound<Vec<u8>> = after(&prefix).map_or(Unbounded, Excluded);
        let mut from: Bound<Vec<u8>> = Included(prefix.to_vec());
        let mut count = 0;
        let mut last: Option<Vec<u8>> = None;
        loop {
            let (start, end) = bounds(&from, &to);
            let rows = self
                .backend
                .derivation_rows(start, end, false, SCAN_CHUNK)?;
            let full = rows.len() == SCAN_CHUNK;
            for (key, _) in &rows {
                let value = &key[..key.len().saturating_sub(4)];
                if key.starts_with(&prefix) && last.as_deref() != Some(value) {
                    count += 1;
                    last = Some(value.to_vec());
                }
            }
            match rows.last() {
                Some((key, _)) if full => from = Excluded(key.clone()),
                _ => return Ok(count),
            }
        }
    }

    /// Check every part of every value, for `zoe verify` (ADR 0064,
    /// section 11).
    ///
    /// A finding names the oid, the tid, the kind and the name of a value,
    /// never its bytes. The findings are: a part that fails its checksum,
    /// a missing or an extra part, a length that the parts do not give, a
    /// value whose record the store does not hold or holds as a deletion,
    /// and a key that does not parse, by the xxh3-64 hash of the key. A
    /// scan that fails or gives a key out of order gives one finding and
    /// ends the check. The values that read whole count by kind.
    ///
    /// A fork checks the values of its overlay alone, and their records
    /// through the fork: `zoe verify` on the base checks the base.
    pub fn verify_derivations(&self) -> Result<DerivationCheck> {
        let mut check = DerivationCheck::default();
        let table = self.backend.overlay().unwrap_or(&**self.backend);
        if !table.has_derivations()? {
            return Ok(check);
        }
        let mut value: Option<Checked> = None;
        let mut from: Bound<Vec<u8>> = Unbounded;
        let to: Bound<Vec<u8>> = Unbounded;
        let mut last: Option<Vec<u8>> = None;
        'scan: loop {
            let (start, end) = bounds(&from, &to);
            let rows = match table.derivation_rows(start, end, false, SCAN_CHUNK) {
                Ok(rows) => rows,
                Err(error) => {
                    check.findings.push(DerivationFinding::of_scan(format!(
                        "the scan of the parts failed: {error}"
                    )));
                    break;
                }
            };
            let full = rows.len() == SCAN_CHUNK;
            for (key, bytes) in rows {
                if last.as_ref().is_some_and(|last| key <= *last) {
                    check.findings.push(DerivationFinding::of_scan(format!(
                        "a key out of order, of hash {:#018x}",
                        xxh3_64(&key)
                    )));
                    break 'scan;
                }
                let Some(parsed) = outbox::split_derivation_key(&key) else {
                    self.close_value(value.take(), &mut check);
                    check.findings.push(DerivationFinding::of_scan(format!(
                        "a key that does not parse, of hash {:#018x}",
                        xxh3_64(&key)
                    )));
                    last = Some(key);
                    continue;
                };
                let prefix = &key[..key.len() - 4];
                if value.as_ref().is_none_or(|value| value.prefix != prefix) {
                    self.close_value(value.take(), &mut check);
                    value = Some(Checked::new(prefix, &parsed));
                }
                let current = value.as_mut().expect("a value is open");
                current.part(self.backend.frames(), &key, &bytes, parsed.part);
                last = Some(key);
            }
            match &last {
                Some(key) if full => from = Excluded(key.clone()),
                _ => break,
            }
        }
        self.close_value(value, &mut check);
        Ok(check)
    }

    /// End the check of `value`: its parts, then its record.
    fn close_value(&self, value: Option<Checked>, check: &mut DerivationCheck) {
        let Some(value) = value else {
            return;
        };
        let problem =
            value
                .problem()
                .or_else(|| match self.backend.load_serial(value.oid, value.tid) {
                    Ok(Some(data)) if !data.is_empty() => None,
                    Ok(_) => Some("a value without its record".to_owned()),
                    Err(error) => Some(format!("its record does not read: {error}")),
                });
        match problem {
            Some(problem) => check.findings.push(DerivationFinding {
                oid: Some(value.oid),
                tid: Some(value.tid),
                kind: Some(value.kind),
                name: Some(value.name),
                problem,
            }),
            None => {
                let totals = check.kinds.entry(value.kind).or_default();
                totals.values += 1;
                totals.bytes += value.length.unwrap_or(0);
            }
        }
    }
}

impl DerivationFinding {
    /// Return a finding that names no value.
    fn of_scan(problem: String) -> Self {
        Self {
            oid: None,
            tid: None,
            kind: None,
            name: None,
            problem,
        }
    }
}

/// The check of one value in progress: the parts read so far.
struct Checked {
    prefix: Bytes,
    oid: Oid,
    tid: Tid,
    kind: String,
    name: String,
    /// The length that part 0 states.
    length: Option<u64>,
    /// The number of the next part.
    next: u32,
    /// The first problem of the parts.
    problem: Option<String>,
}

impl Checked {
    fn new(prefix: &[u8], key: &DerivationKey<'_>) -> Self {
        Self {
            prefix: prefix.to_vec(),
            oid: key.oid,
            tid: key.tid,
            kind: key.kind.to_owned(),
            name: key.name.to_owned(),
            length: None,
            next: 0,
            problem: None,
        }
    }

    /// Check the part `part` under `key`, with the frame `bytes` of the
    /// store whose frames are `frames`.
    fn part(&mut self, frames: &Frames, key: &[u8], bytes: &[u8], part: u32) {
        if self.problem.is_some() {
            return;
        }
        if part != self.next {
            self.problem = Some(format!("part {} is missing", self.next));
            return;
        }
        self.next += 1;
        let data = match frames.decode(KeySpace::Derivations, key, bytes) {
            Ok(frame) => frame.data,
            Err(error) => {
                self.problem = Some(format!("part {part} does not read: {error:?}"));
                return;
            }
        };
        let data: &[u8] = if part == 0 {
            match data.first_chunk::<8>() {
                Some(length) => {
                    self.length = Some(u64::from_le_bytes(*length));
                    &data[8..]
                }
                None => {
                    self.problem = Some("part 0 holds no length".to_owned());
                    return;
                }
            }
        } else {
            &data
        };
        let length = self.length.unwrap_or(0);
        let before = u64::from(part) * PART_LEN as u64;
        let want = length.saturating_sub(before).min(PART_LEN as u64);
        if data.len() as u64 != want || (part > 0 && want == 0) {
            self.problem = Some(format!(
                "part {part} holds {} bytes, and the length gives {want}",
                data.len()
            ));
        }
    }

    /// Return the problem of the parts, once every part is read.
    fn problem(&self) -> Option<String> {
        if let Some(problem) = &self.problem {
            return Some(problem.clone());
        }
        let length = self.length?;
        if length > outbox::MAX_VALUE_LEN as u64 {
            return Some(format!("the length {length} is over 16 MiB"));
        }
        let parts = length.div_ceil(PART_LEN as u64).max(1);
        (u64::from(self.next) != parts).then(|| {
            format!(
                "the value has {} parts, and its length gives {parts}",
                self.next
            )
        })
    }
}
