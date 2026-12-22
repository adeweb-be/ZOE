//! The marks and the kept revisions (ADR 0066, section 7).
//!
//! A mark names a revision `(oid, tid)` and an owner, a name of 1 to 255
//! bytes of UTF-8. `Txn::keep` and `Txn::release` stage a mark and its
//! removal, and the commit writes them in `pack_marks`. A pack that would
//! remove a marked revision moves it into `pack_kept`: the frame of its
//! record and of its blob record, byte for byte, with the pack tid. Its
//! blob file stays in place. `load_serial` and `load_blob` read a kept
//! revision when `records` has no row; no other read sees it. A pack also
//! removes each kept revision that no mark names, with its blob file.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use xxhash_rust::xxh3::xxh3_64;

use crate::backend::Backend;
use crate::blob::{BlobFile, PendingBlob};
use crate::error::{Result, ZoeError};
use crate::format::{self, Frames, KeySpace, window};
use crate::store::Store;
use crate::types::{Oid, Tid};

/// The longest owner of a mark, in bytes.
pub const MAX_OWNER_LEN: usize = 255;

/// The number of rows of `pack_marks` or `pack_kept` that one read asks
/// for.
const CHUNK: usize = 1024;

/// A mark, as `Store::marks` gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mark {
    /// The oid of the revision.
    pub oid: Oid,
    /// The tid of the revision.
    pub tid: Tid,
    /// The owner of the mark.
    pub owner: String,
    /// The tid of the commit that set the mark.
    pub set: Tid,
}

/// A kept revision, as `Store::kept_revisions` gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptRevision {
    /// The oid of the revision.
    pub oid: Oid,
    /// The tid of the revision.
    pub tid: Tid,
    /// The tid of the pack that moved it into `pack_kept`.
    pub pack: Tid,
    /// The length of its pickle.
    pub size: u64,
    /// The size of its blob, when it has a blob. On an encrypted store,
    /// its sealed blob file is longer.
    pub blob: Option<u64>,
}

/// A kept revision that a restore of dumps writes (ADR 0030), for
/// `Store::restore_marks`.
pub struct RestoredKept {
    /// The oid of the revision.
    pub oid: Oid,
    /// The tid of the revision.
    pub tid: Tid,
    /// The tid of the pack that moved it into `pack_kept`.
    pub pack: Tid,
    /// Its pickle. It is never empty.
    pub data: Vec<u8>,
    /// The file of its blob, when it has a blob.
    pub blob: Option<BlobFile>,
}

/// The parts of a kept revision.
pub(crate) struct Kept {
    /// The tid of the pack that moved it.
    pub(crate) pack: Tid,
    /// Its pickle.
    pub(crate) data: Vec<u8>,
    /// Its blob record, when it has a blob.
    pub(crate) blob: Option<crate::backend::BlobRecord>,
}

/// A problem that `Store::verify_marks` found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkFinding {
    /// The oid of the revision, when the key gives it.
    pub oid: Option<Oid>,
    /// The tid of the revision, when the key gives it.
    pub tid: Option<Tid>,
    /// What is wrong. It holds no owner: a key that does not parse is the
    /// xxh3-64 hash of the key.
    pub problem: String,
}

/// The report of `Store::verify_marks`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MarkCheck {
    /// The marks that read whole.
    pub marks: u64,
    /// The kept revisions that read whole.
    pub kept: u64,
    /// The bytes of the rows of these kept revisions.
    pub kept_bytes: u64,
    /// The findings: the marks first, then the kept revisions, in key
    /// order.
    pub findings: Vec<MarkFinding>,
}

/// Check the owner of a mark: 1 to 255 bytes.
pub(crate) fn check_owner(owner: &str) -> Result<()> {
    if owner.is_empty() || owner.len() > MAX_OWNER_LEN {
        return Err(ZoeError::InvalidMark(
            "an owner is empty or longer than 255 bytes",
        ));
    }
    Ok(())
}

/// Return the `CorruptMark` of the mark `key`. A key that does not parse
/// gives the oid 0 and the tid 0.
pub(crate) fn corrupt_mark(key: &[u8]) -> ZoeError {
    let (oid, tid) =
        window::split_mark_key(key).map_or((Oid(0), Tid::ZERO), |(oid, tid, _)| (oid, tid));
    ZoeError::CorruptMark { oid, tid }
}

/// Decode the mark `key` with its frame `bytes`, as `frames` read it.
fn decode_mark(key: &[u8], bytes: &[u8], frames: &Frames) -> Result<Mark> {
    let (oid, tid, owner) = window::split_mark_key(key).ok_or_else(|| corrupt_mark(key))?;
    let frame = frames
        .decode(KeySpace::PackMarks, key, bytes)
        .map_err(|e| e.or_damaged("a mark", corrupt_mark(key)))?;
    let set = window::decode_mark(&frame.data).ok_or_else(|| corrupt_mark(key))?;
    Ok(Mark {
        oid,
        tid,
        owner: owner.to_owned(),
        set,
    })
}

/// Decode the kept revision of `oid` at `tid` with its frame `bytes`, as
/// `frames` read it. Each frame inside opens under its own key space and
/// key. A record frame that fails is `CorruptRecord`, and a blob record
/// that fails `CorruptBlob`.
pub(crate) fn decode_kept(oid: Oid, tid: Tid, bytes: &[u8], frames: &Frames) -> Result<Kept> {
    let key = format::record_key(oid, tid);
    let row = format!("kept revision of oid {oid:?}, tid {tid:?}");
    let corrupt = || ZoeError::CorruptRecord { oid, tid };
    let outer = frames
        .decode(KeySpace::PackKept, &key, bytes)
        .map_err(|e| e.or_damaged(&row, corrupt()))?;
    let (pack, record, blob) = window::decode_kept(&outer.data).ok_or_else(corrupt)?;
    let data = frames
        .decode(KeySpace::Records, &key, record)
        .map_err(|e| e.or_damaged(&row, corrupt()))?
        .data
        .into_owned();
    let blob = blob
        .map(|blob| {
            frames
                .decode(KeySpace::Blobs, &key, blob)
                .and_then(|frame| format::blob::decode_blob(&frame.data))
                .map_err(|e| e.or_damaged(&row, ZoeError::CorruptBlob { oid, tid }))
        })
        .transpose()?;
    Ok(Kept { pack, data, blob })
}

/// Return the 16 bytes after `key` in the order of the keys, or `None`
/// after the last key.
fn next_key(key: [u8; 16]) -> Option<[u8; 16]> {
    u128::from_be_bytes(key)
        .checked_add(1)
        .map(u128::to_be_bytes)
}

/// Return the keys of the marks of `backend` whose revision is from `from`
/// to `to`, both included. Each frame passes its checksum, and each key is
/// inside the read and after the key before it, or the read is
/// `CorruptMark`.
pub(crate) fn mark_keys(
    backend: &dyn Backend,
    from: (Oid, Tid),
    to: (Oid, Tid),
) -> Result<BTreeSet<Vec<u8>>> {
    let frames = backend.frames();
    let start = format::record_key(from.0, from.1);
    let end = next_key(format::record_key(to.0, to.1));
    let mut keys = BTreeSet::new();
    let mut cursor: Bound<Vec<u8>> = Included(start.to_vec());
    loop {
        let to: Bound<&[u8]> = match &end {
            Some(end) => Excluded(end.as_slice()),
            None => Unbounded,
        };
        let rows = backend.mark_rows(cursor.as_ref().map(Vec::as_slice), to, CHUNK)?;
        for (key, bytes) in &rows {
            let inside = key.as_slice() >= start.as_slice()
                && end.is_none_or(|end| key.as_slice() < end.as_slice())
                && match &cursor {
                    Excluded(last) => key > last,
                    _ => true,
                };
            if !inside {
                return Err(corrupt_mark(key));
            }
            decode_mark(key, bytes, frames)?;
            keys.insert(key.clone());
            cursor = Excluded(key.clone());
        }
        if rows.len() < CHUNK {
            return Ok(keys);
        }
    }
}

/// Return the keys of the marks of `backend` after `after`, in key order,
/// at most `limit`. Each frame passes its checksum, and each key is after
/// the key before it, or the read is `CorruptMark`.
pub(crate) fn keys_after(
    backend: &dyn Backend,
    after: Option<&[u8]>,
    limit: usize,
) -> Result<Vec<Vec<u8>>> {
    let frames = backend.frames();
    let from = after.map_or(Unbounded, Excluded);
    let rows = backend.mark_rows(from, Unbounded, limit)?;
    let mut keys: Vec<Vec<u8>> = Vec::with_capacity(rows.len());
    for (key, bytes) in rows {
        let last = keys.last().map(Vec::as_slice).or(after);
        if last.is_some_and(|last| key.as_slice() <= last) {
            return Err(corrupt_mark(&key));
        }
        decode_mark(&key, &bytes, frames)?;
        keys.push(key);
    }
    Ok(keys)
}

/// The marks that a pack obeys: the marks of the table, when the pack
/// keeps them, and the keeps and the releases that the finishes during the
/// pack noted, in the order of their commits.
#[derive(Default)]
pub(crate) struct Keeping {
    /// True when the marks of the table keep their revisions. A pack with
    /// `pack_keep` false obeys only the marks that a finish during it set.
    pub(crate) table: bool,
    /// The last noted op on each key of a mark: true for a keep.
    noted: BTreeMap<Vec<u8>, bool>,
}

impl Keeping {
    /// Return the obedience of a pack with `pack_keep` equal to `table`.
    pub(crate) fn new(table: bool) -> Self {
        Keeping {
            table,
            noted: BTreeMap::new(),
        }
    }

    /// Add the ops of the marks of one finish, after the ops of the
    /// finishes before it.
    pub(crate) fn note(&mut self, ops: Vec<(Vec<u8>, bool)>) {
        self.noted.extend(ops);
    }

    /// Tell if a finish during the pack set the mark `key`, and no later
    /// finish cleared it.
    pub(crate) fn noted_keep(&self, key: &[u8]) -> bool {
        self.noted.get(key).copied().unwrap_or(false)
    }

    /// Tell if a mark names the revision of `oid` at `tid`. `table` holds
    /// the keys of the marks of the table that a read found for it.
    pub(crate) fn marked(&self, oid: Oid, tid: Tid, table: &[Vec<u8>]) -> bool {
        if self.table
            && table
                .iter()
                .any(|key| self.noted.get(key).copied().unwrap_or(true))
        {
            return true;
        }
        let prefix = format::record_key(oid, tid);
        self.noted
            .range::<[u8], _>((Included(prefix.as_slice()), Unbounded))
            .take_while(|(key, _)| key.starts_with(&prefix))
            .any(|(_, &keep)| keep)
    }
}

/// Return the keys of `keys` whose revision is `(oid, tid)`.
pub(crate) fn keys_of(keys: &BTreeSet<Vec<u8>>, oid: Oid, tid: Tid) -> Vec<Vec<u8>> {
    let prefix = format::record_key(oid, tid);
    keys.range::<[u8], _>((Included(prefix.as_slice()), Unbounded))
        .take_while(|key| key.starts_with(&prefix))
        .cloned()
        .collect()
}

impl Store {
    /// Return the marks of the store after `after`, in key order: by oid,
    /// then tid, then the bytes of the owner. Return at most `limit`. The
    /// marks of commits in the write-ahead log count. A mark that does not
    /// read is `CorruptMark`, and a frame of a newer format `Format`. A
    /// fork holds no mark.
    pub fn marks(&self, after: Option<(Oid, Tid, &str)>, limit: usize) -> Result<Vec<Mark>> {
        let frames = self.backend.frames();
        let mut cursor = match after {
            Some((oid, tid, owner)) => Some(window::mark_key(oid, tid, owner).ok_or(
                ZoeError::InvalidMark("an owner is empty or longer than 255 bytes"),
            )?),
            None => None,
        };
        let from = cursor.clone();
        let from = from.as_deref().map_or(Unbounded, Excluded);
        let rows = self.backend.mark_rows(from, Unbounded, limit)?;
        let mut marks = Vec::with_capacity(rows.len());
        for (key, bytes) in &rows {
            if cursor.as_ref().is_some_and(|last| key <= last) {
                return Err(corrupt_mark(key));
            }
            marks.push(decode_mark(key, bytes, frames)?);
            cursor = Some(key.clone());
        }
        Ok(marks)
    }

    /// Return the kept revisions of the store after `after`, in key order,
    /// at most `limit`. Each frame passes its checksum, and the frames
    /// inside it too: a record that does not read is `CorruptRecord`, and a
    /// blob record `CorruptBlob`.
    pub fn kept_revisions(
        &self,
        after: Option<(Oid, Tid)>,
        limit: usize,
    ) -> Result<Vec<KeptRevision>> {
        let frames = self.backend.frames();
        let from = after.map(|(oid, tid)| format::record_key(oid, tid));
        let rows =
            self.backend
                .kept_rows(from.as_ref().map_or(Unbounded, Excluded), Unbounded, limit)?;
        let mut kept = Vec::with_capacity(rows.len());
        let mut last = from;
        for (key, bytes) in &rows {
            let (oid, tid) = format::split_record_key(key);
            if last.is_some_and(|last| *key <= last) {
                return Err(ZoeError::CorruptRecord { oid, tid });
            }
            last = Some(*key);
            let revision = decode_kept(oid, tid, bytes, frames)?;
            kept.push(KeptRevision {
                oid,
                tid,
                pack: revision.pack,
                size: revision.data.len() as u64,
                blob: revision.blob.map(|blob| blob.size),
            });
        }
        Ok(kept)
    }

    /// Return the tid of the pack that moved the revision of `oid` at
    /// `tid` into `pack_kept`, or `None` when `pack_kept` does not hold it.
    pub fn kept_pack(&self, oid: Oid, tid: Tid) -> Result<Option<Tid>> {
        let key = format::record_key(oid, tid);
        let rows = self.backend.kept_rows(Included(&key), Included(&key), 1)?;
        match rows.first() {
            Some((found, bytes)) if *found == key => Ok(Some(
                decode_kept(oid, tid, bytes, self.backend.frames())?.pack,
            )),
            _ => Ok(None),
        }
    }

    /// Write `marks` and `kept` for a restore of dumps (ADR 0030), in one
    /// backend write under the commit sequencer, and return the number of
    /// kept revisions that it wrote.
    ///
    /// A kept revision whose record `records` holds stays out, and its blob
    /// file goes: the record is the same revision. Each other blob file
    /// goes into its place before the write, as a finish places its blobs,
    /// and stays there. A crash before the write leaves an intent file that
    /// names it, and the next open removes it.
    ///
    /// An owner of 0 or of more than 255 bytes is `InvalidMark`, and an
    /// empty pickle `Protocol`. A read-only store refuses the call with
    /// `ReadOnly`, a fork with `Fork`, and a halted store with `Halted`.
    pub fn restore_marks(&self, marks: &[Mark], kept: Vec<RestoredKept>) -> Result<u64> {
        self.writable()?;
        if self.fork_info().is_some() {
            return Err(ZoeError::Fork("a fork takes no mark".to_owned()));
        }
        // A halted store gets no blob file in its place. The store can still
        // halt before the write, so the check comes again there.
        if self.lock_sequencer().is_none() {
            return Err(ZoeError::Halted);
        }
        if marks.is_empty() && kept.is_empty() {
            return Ok(0);
        }
        let mut rows = Vec::with_capacity(marks.len());
        for mark in marks {
            check_owner(&mark.owner)?;
            let key = window::mark_key(mark.oid, mark.tid, &mark.owner).ok_or(
                ZoeError::InvalidMark("an owner is empty or longer than 255 bytes"),
            )?;
            rows.push((key, window::encode_mark(mark.set)));
        }
        let mut revisions = Vec::with_capacity(kept.len());
        let mut files: BTreeMap<Tid, BTreeMap<Oid, PendingBlob>> = BTreeMap::new();
        for revision in kept {
            if revision.data.is_empty() {
                return Err(ZoeError::Protocol("a kept revision with an empty pickle"));
            }
            if self
                .backend
                .record_info(revision.oid, revision.tid)?
                .is_some()
            {
                continue;
            }
            let blob = match revision.blob {
                Some(file) => {
                    let pending = file.close(&self.backend, true)?;
                    let record = *pending.record();
                    files
                        .entry(revision.tid)
                        .or_default()
                        .insert(revision.oid, pending);
                    Some(record)
                }
                None => None,
            };
            revisions.push((
                revision.oid,
                revision.tid,
                revision.pack,
                revision.data,
                blob,
            ));
        }
        let mut intents = Vec::with_capacity(files.len());
        for (tid, mut placed) in files {
            intents.push(self.blobs().place(tid, &mut placed)?);
        }
        let sequencer = self.lock_sequencer();
        let last = (*sequencer).ok_or(ZoeError::Halted)?;
        self.backend.fold(last.max(self.last_transaction()))?;
        let mut write = self.backend.begin_write()?;
        for (key, payload) in &rows {
            write.put_mark(key, payload)?;
        }
        for (oid, tid, pack, data, blob) in &revisions {
            write.put_kept(*oid, *tid, *pack, data, blob.as_ref())?;
        }
        write.commit()?;
        drop(sequencer);
        for intent in intents {
            self.blobs().finished(intent);
        }
        Ok(revisions.len() as u64)
    }

    /// Check every mark and every kept revision for `zoe verify` (ADR 0066,
    /// section 10): each frame and each frame inside a kept revision. A
    /// kept revision whose record `records` also holds is a finding. A
    /// finding names the revision, never the owner.
    pub fn verify_marks(&self) -> Result<MarkCheck> {
        let mut check = MarkCheck::default();
        let frames = self.backend.frames();
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let from = cursor.as_deref().map_or(Unbounded, Excluded);
            let rows = self.backend.mark_rows(from, Unbounded, CHUNK)?;
            for (key, bytes) in &rows {
                if cursor.as_ref().is_some_and(|last| key <= last) {
                    check.findings.push(MarkFinding {
                        oid: None,
                        tid: None,
                        problem: format!("a mark key out of order, of hash {:#018x}", xxh3_64(key)),
                    });
                    return self.verify_kept(check);
                }
                cursor = Some(key.clone());
                let parsed = window::split_mark_key(key);
                match decode_mark(key, bytes, frames) {
                    Ok(_) => check.marks += 1,
                    Err(error) => check.findings.push(MarkFinding {
                        oid: parsed.map(|(oid, _, _)| oid),
                        tid: parsed.map(|(_, tid, _)| tid),
                        problem: match parsed {
                            Some(_) => format!("a mark does not read: {error}"),
                            None => format!(
                                "a mark key that does not parse, of hash {:#018x}",
                                xxh3_64(key)
                            ),
                        },
                    }),
                }
            }
            if rows.len() < CHUNK {
                return self.verify_kept(check);
            }
        }
    }

    /// Add the check of every kept revision to `check`.
    fn verify_kept(&self, mut check: MarkCheck) -> Result<MarkCheck> {
        let frames = self.backend.frames();
        let mut cursor: Option<[u8; 16]> = None;
        loop {
            let from = cursor.as_ref().map_or(Unbounded, Excluded);
            let rows = self.backend.kept_rows(from, Unbounded, CHUNK)?;
            for (key, bytes) in &rows {
                let (oid, tid) = format::split_record_key(key);
                let finding = |problem: String| MarkFinding {
                    oid: Some(oid),
                    tid: Some(tid),
                    problem,
                };
                if cursor.is_some_and(|last| *key <= last) {
                    check
                        .findings
                        .push(finding("a kept revision out of order".to_owned()));
                    return Ok(check);
                }
                cursor = Some(*key);
                if let Err(error) = decode_kept(oid, tid, bytes, frames) {
                    check
                        .findings
                        .push(finding(format!("a kept revision does not read: {error}")));
                    continue;
                }
                check.kept += 1;
                check.kept_bytes += (key.len() + bytes.len()) as u64;
                if self.backend.record_info(oid, tid)?.is_some() {
                    check.findings.push(finding(
                        "a kept revision that `records` also holds".to_owned(),
                    ));
                }
            }
            if rows.len() < CHUNK {
                return Ok(check);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;
    use crate::vfs::MemVfs;

    /// The blob files in `vfs`, with the temporary files of the blob store.
    fn blob_files(vfs: &MemVfs) -> Vec<String> {
        let mut names = vfs.names();
        names.retain(|name| name.starts_with("blobs/tmp/") || name.ends_with(".blob"));
        names
    }

    #[test]
    fn a_halted_store_refuses_the_marks_of_a_restore() {
        let vfs = MemVfs::new();
        let store = Store::open_vfs(vfs.clone()).unwrap();
        let mark = Mark {
            oid: Oid(1),
            tid: Tid(2),
            owner: "versions".to_owned(),
            set: Tid(3),
        };
        let mut file = store.new_blob_file().unwrap();
        file.write_all(b"a blob").unwrap();
        let kept = RestoredKept {
            oid: Oid(1),
            tid: Tid(2),
            pack: Tid(4),
            data: b"a pickle".to_vec(),
            blob: Some(file),
        };
        *store.lock_sequencer() = None;

        let refused = store.restore_marks(std::slice::from_ref(&mark), vec![kept]);
        assert!(matches!(refused, Err(ZoeError::Halted)), "{refused:?}");
        assert!(store.marks(None, 1).unwrap().is_empty());
        assert!(store.kept_revisions(None, 1).unwrap().is_empty());
        assert_eq!(blob_files(&vfs), Vec::<String>::new());
    }

    #[test]
    fn an_owner_has_1_to_255_bytes() {
        assert!(matches!(check_owner(""), Err(ZoeError::InvalidMark(_))));
        assert!(check_owner("a").is_ok());
        assert!(check_owner(&"x".repeat(255)).is_ok());
        assert!(matches!(
            check_owner(&"x".repeat(256)),
            Err(ZoeError::InvalidMark(_))
        ));
    }

    #[test]
    fn a_noted_op_overrides_the_table() {
        let key = window::mark_key(Oid(1), Tid(2), "versions").unwrap();
        let mut keeping = Keeping::new(true);
        assert!(keeping.marked(Oid(1), Tid(2), std::slice::from_ref(&key)));
        assert!(!keeping.marked(Oid(1), Tid(3), &[]));
        keeping.note(vec![(key.clone(), false)]);
        assert!(!keeping.marked(Oid(1), Tid(2), std::slice::from_ref(&key)));
        keeping.note(vec![(key.clone(), true)]);
        assert!(keeping.marked(Oid(1), Tid(2), &[]));
        let mut ignoring = Keeping::new(false);
        assert!(!ignoring.marked(Oid(1), Tid(2), std::slice::from_ref(&key)));
        ignoring.note(vec![(key, true)]);
        assert!(ignoring.marked(Oid(1), Tid(2), &[]));
        assert!(!ignoring.marked(Oid(1), Tid(1), &[]));
    }
}
