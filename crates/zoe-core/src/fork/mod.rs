//! Forks (ADR 0063): an overlay store over a base store at the fork tid F.
//!
//! A fork is a store folder of its own, the overlay. Its `meta` holds the
//! fork rows (`format::fork`), which name the base and F. A read through
//! the fork reads the overlay first, then the base as of F (`ForkBackend`).
//! A write goes to the overlay. A fork never writes a byte of its base.
//!
//! The key spaces with history (`records`, `blobs`, `txns`, `txn_oids`,
//! `text_deltas` and `text_txn`) give the base up to F, then the overlay. A
//! sequence gives the larger end of the overlay and of the base. A
//! namespace is the namespace of the base until the first commit of the
//! fork that writes it. That commit copies the rows of the base into the
//! overlay (`ForkWrite`), and the overlay holds the whole namespace from
//! then on. A durable namespace that the base wrote after F, and that the
//! overlay does not hold, fails its reads with `Fork`.
//!
//! A value of a derivation of a record at or before F reads from the base
//! when the overlay has no value under its key (ADR 0064, section 11). A
//! put goes to the overlay, also for a record of the base. A delete, a
//! drop and the retention of a put act on the overlay only. The vectors of
//! a text delta at or before F follow the same rules (ADR 0071, section 9).
//!
//! The key of such a value holds the tid of its record or of its text
//! delta, not the tid of its write. So the fork reads these values as the
//! base has them now: a value that the base wrote or removed after F
//! shows through the fork.
//!
//! The outbox of a fork is the outbox of the overlay (ADR 0064, section
//! 11). The overlay starts with no message and no consumer, and a read
//! never falls through to the base. So a fork delivers no message of the
//! base, and the base none of the fork.
//!
//! The base gives its frames with its own branch id. A read of the fork
//! that gives a frame of the base as it is stored gives it with the branch
//! id of the overlay. So each reader checks every frame of a fork with one
//! branch id.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::hash::{BuildHasher, Hasher};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::backend::{
    Back, Backend, BatchPlan, BeforeSync, BlobRecord, Bytes, DerivationWrite, Framed, NewPayload,
    NewRecord, Pickle, Record, RecordEncoding, RecordMeta, Rows, TxnIter, TxnMeta, TxnRecords,
    VectorWrite, Walk, Windowed, WriteTxn,
};
use crate::clock::Clock;
use crate::commit::Observer;
use crate::error::{Result, ZoeError};
use crate::format::declared::StoredFormat;
use crate::format::pair::PairRows;
use crate::format::{self, Frames, KeySpace, fork, outbox};
use crate::kv::{self, Flavour, Swept};
use crate::pack::PackCap;
use crate::redb::RedbBackend;
use crate::scrub::{LogItem, ScanRow, Table};
use crate::store::{Opened, Store};
use crate::types::{Oid, Tid};

/// The database file in the folder of a store.
const DATABASE: &str = "zoe.redb";

/// The rows of a namespace that one read of the base gives to a copy.
const COPY_CHUNK: usize = 256;

/// The fork rows of an overlay (ADR 0063, section 1): what makes a store
/// folder a fork.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkInfo {
    /// The folder of the base, as the row `fork_base` gives it: absolute,
    /// or relative to the folder of the fork.
    pub base: PathBuf,
    /// The fork tid F. The fork reads the base as of F.
    pub tid: Tid,
    /// The proof of the base, the row `fork_base_txn`
    /// (`format::fork::base_txn`).
    pub base_txn: u64,
    /// The branch id of the overlay. Each frame of the overlay carries it.
    pub branch: u32,
    /// The blob directory of the base, an absolute path, when it is not
    /// `blobs` in the folder of the base.
    pub base_blob_dir: Option<PathBuf>,
}

impl ForkInfo {
    /// Read the fork rows with `read`, a reader of the rows of `meta`.
    /// Return `None` for a store that is not a fork: it has none of the
    /// rows. A row that is missing while another one is there, or a row
    /// that does not decode, fails with `Fork`.
    pub(crate) fn read(read: impl Fn(&str) -> Result<Option<Vec<u8>>>) -> Result<Option<Self>> {
        let base = read(fork::FORK_BASE)?;
        let tid = read(fork::FORK_TID)?;
        let base_txn = read(fork::FORK_BASE_TXN)?;
        let branch = read(fork::FORK_BRANCH)?;
        let base_blob_dir = read(fork::FORK_BASE_BLOB_DIR)?;
        let none = [&base, &tid, &base_txn, &branch, &base_blob_dir]
            .iter()
            .all(|row| row.is_none());
        if none {
            return Ok(None);
        }
        let number = |row: &str, value: Option<Vec<u8>>| -> Result<u64> {
            let value = value.ok_or_else(|| missing(row))?;
            format::decode_u64(&value).ok_or_else(|| bad(row))
        };
        let path = |row: &str, value: Vec<u8>| -> Result<PathBuf> {
            String::from_utf8(value)
                .map(PathBuf::from)
                .map_err(|_| bad(row))
        };
        let branch = branch.ok_or_else(|| missing(fork::FORK_BRANCH))?;
        let base_blob_dir = match base_blob_dir {
            Some(value) => {
                let dir = path(fork::FORK_BASE_BLOB_DIR, value)?;
                if !dir.is_absolute() {
                    return Err(bad(fork::FORK_BASE_BLOB_DIR));
                }
                Some(dir)
            }
            None => None,
        };
        Ok(Some(Self {
            base: path(
                fork::FORK_BASE,
                base.ok_or_else(|| missing(fork::FORK_BASE))?,
            )?,
            tid: Tid(number(fork::FORK_TID, tid)?),
            base_txn: number(fork::FORK_BASE_TXN, base_txn)?,
            branch: fork::decode_branch(&branch).ok_or_else(|| bad(fork::FORK_BRANCH))?,
            base_blob_dir,
        }))
    }

    /// Return the rows to write into `meta`, as `read` reads them. A path
    /// that is not UTF-8 fails with `Fork`.
    pub(crate) fn encode(&self) -> Result<Vec<(&'static str, Vec<u8>)>> {
        let text = |row: &str, path: &Path| -> Result<Vec<u8>> {
            path.to_str()
                .map(|text| text.as_bytes().to_vec())
                .ok_or_else(|| {
                    ZoeError::Fork(format!(
                        "the path of the row `{row}` is not UTF-8: {}",
                        path.display()
                    ))
                })
        };
        let branch = fork::encode_branch(self.branch).ok_or_else(|| bad(fork::FORK_BRANCH))?;
        let mut rows = vec![
            (fork::FORK_BASE, text(fork::FORK_BASE, &self.base)?),
            (fork::FORK_TID, format::encode_u64(self.tid.0).to_vec()),
            (
                fork::FORK_BASE_TXN,
                format::encode_u64(self.base_txn).to_vec(),
            ),
            (fork::FORK_BRANCH, branch.to_vec()),
        ];
        if let Some(dir) = &self.base_blob_dir {
            rows.push((
                fork::FORK_BASE_BLOB_DIR,
                text(fork::FORK_BASE_BLOB_DIR, dir)?,
            ));
        }
        Ok(rows)
    }
}

/// Return the error of the fork row `row` that is missing.
fn missing(row: &str) -> ZoeError {
    ZoeError::Fork(format!("the fork row `{row}` is missing"))
}

/// Return the error of the fork row `row` that does not decode.
fn bad(row: &str) -> ZoeError {
    ZoeError::Fork(format!("the fork row `{row}` does not decode"))
}

/// The base of an open fork. The open store of the fork holds it.
pub(crate) struct ForkLink {
    /// The fork rows of the overlay.
    pub(crate) info: ForkInfo,
    /// The open base.
    pub(crate) base: Arc<Opened>,
    /// The cap of the packs of a base that this process holds open as a
    /// store, at F. A base that the fork opened from its folder has none:
    /// the shared lock keeps every writer out.
    pub(crate) _cap: Option<PackCap>,
}

impl ForkLink {
    /// Tell if a write of the fork to the namespace `name` of `flavour`
    /// copies rows of the base: `overlay`, the overlay of the fork, does
    /// not hold the namespace, and the base has a row of it. The call reads
    /// one row of each at most, and counts no rows.
    pub(crate) fn copies(
        &self,
        overlay: &dyn Backend,
        flavour: Flavour,
        name: &[u8],
    ) -> Result<bool> {
        if holds_namespace(overlay, flavour, name)? {
            return Ok(false);
        }
        let start = format::kv_key(name, b"");
        let end = kv::namespace_end(name);
        let rows = self
            .base
            .kv_rows(flavour, Excluded(&start), as_slice(&end), 1)?;
        Ok(!rows.is_empty())
    }
}

/// The backend of a fork: the overlay, and the base as of the fork tid.
pub(crate) struct ForkBackend {
    overlay: Box<dyn Backend>,
    base: Arc<Opened>,
    /// The fork tid F.
    tid: Tid,
    /// The namespaces that a write found in the overlay, by the tag of
    /// their key space and their name. The overlay never loses a namespace,
    /// so the writes look for each of them there once.
    held: Mutex<BTreeSet<(u8, Vec<u8>)>>,
}

/// Tell if `overlay`, the overlay of a fork, holds the namespace `name` of
/// `flavour`: it has the generation row of a durable namespace, or the
/// ephemeral marker of an ephemeral one. Both are the row with the empty
/// key.
fn holds_namespace(overlay: &dyn Backend, flavour: Flavour, name: &[u8]) -> Result<bool> {
    let row = format::kv_key(name, b"");
    Ok(overlay.kv_row(flavour, &row)?.is_some())
}

impl ForkBackend {
    /// Return the backend of the fork whose overlay is `overlay`, whose base
    /// is `base` and whose fork tid is `tid`.
    pub(crate) fn new(overlay: Box<dyn Backend>, base: Arc<Opened>, tid: Tid) -> Self {
        Self {
            overlay,
            base,
            tid,
            held: Mutex::default(),
        }
    }

    fn base(&self) -> &dyn Backend {
        &**self.opened_base()
    }

    fn opened_base(&self) -> &Opened {
        #[cfg(test)]
        tests::level_read();
        &self.base
    }

    /// Return the bound of a read of the base: the tid after F. A read
    /// before it gives only records at or before F.
    fn bound(&self) -> Tid {
        Tid(self.tid.0.saturating_add(1))
    }

    /// Return `frame`, a frame of the base under `key` in `space`, as the
    /// overlay writes it: with the branch id of the overlay, and in an
    /// encrypted fork opened under the data key of the base and sealed
    /// again under the data key of the overlay (ADR 0065, section 5). A
    /// frame that fails its check stays as it is, so the reader reports
    /// the damage.
    fn relabel(&self, space: KeySpace, key: &[u8], frame: Bytes) -> Bytes {
        let (from, to) = (self.base.frames(), self.overlay.frames());
        format::rebranch(space, key, &frame, from, to).unwrap_or(frame)
    }

    /// Tell if the overlay holds the namespace `name` of `flavour`.
    fn owns(&self, flavour: Flavour, name: &[u8]) -> Result<bool> {
        holds_namespace(&*self.overlay, flavour, name)
    }

    fn held(&self) -> MutexGuard<'_, BTreeSet<(u8, Vec<u8>)>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Fail with `Fork` when the base wrote the durable namespace `name`
    /// after F: its rows in the base are then not its rows at F. A
    /// generation row that does not decode is `CorruptKv`.
    fn check_generation(&self, name: &[u8]) -> Result<()> {
        let row = format::kv_key(name, b"");
        let Some(bytes) = self.base().kv_row(Flavour::Durable, &row)? else {
            return Ok(());
        };
        let generation = self
            .base
            .frames()
            .decode(KeySpace::KvDurable, &row, &bytes)
            .ok()
            .and_then(|frame| format::decode_kv_generation(&frame.data).ok())
            .ok_or_else(|| kv::corrupt(Flavour::Durable, &row))?;
        if generation > self.tid {
            return Err(ZoeError::Fork(format!(
                "the base wrote the durable namespace {} at {}, after the fork tid {}, \
                 and the fork has no copy of it",
                String::from_utf8_lossy(name),
                generation.hex(),
                self.tid.hex()
            )));
        }
        Ok(())
    }

    /// Return the start of the first namespace of `flavour` that a level
    /// holds a row of from `from` to `to`, and a key that names it. `from`
    /// is before that start. A damaged key names no namespace: the call
    /// gives the key itself.
    ///
    /// The call reads the own rows of each level of the chain, and checks
    /// no generation: the overlay can hold a namespace that a base of the
    /// chain does not read. `level_rows` makes the check for a namespace
    /// that the overlay does not hold.
    fn next_namespace(
        &self,
        flavour: Flavour,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
    ) -> Result<Option<(Bound<Bytes>, Bytes)>> {
        let mut rows = self.overlay.kv_rows(flavour, from, to, 1)?;
        let mut level = self.opened_base();
        loop {
            let own = level.overlay().unwrap_or(&**level);
            rows.extend(own.kv_rows(flavour, from, to, 1)?);
            match &level.fork {
                Some(link) => level = &link.base,
                None => break,
            }
        }
        let first = rows.into_iter().map(|(key, _)| key).min();
        Ok(first.map(|key| {
            let start = match format::split_kv_key(&key) {
                Some((name, _)) => format::kv_key(name, b""),
                None => key,
            };
            (Included(start.clone()), start)
        }))
    }

    /// Return the rows from `from` to `to`, at most `limit`, from the level
    /// that holds the namespace of `key`. The range is inside that
    /// namespace. A damaged `key` names no namespace: each level gives its
    /// row.
    ///
    /// The reads take no lock of the store, so a commit can come between
    /// two of them. The overlay never loses a namespace, so the call first
    /// asks if the overlay holds it, then reads the rows. The rows of the
    /// base are then the rows of the fork at the time of the question. The
    /// generation of a durable namespace, read after its rows, tells if
    /// they are its rows at F. Two calls of one scan can give rows of the
    /// base, then rows of the overlay: the first write of the fork came
    /// between them.
    fn level_rows(
        &self,
        flavour: Flavour,
        key: &[u8],
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let name = format::split_kv_key(key).map(|(name, _)| name);
        let owns = || name.map_or(Ok(false), |name| self.owns(flavour, name));
        if owns()? {
            return self.overlay.kv_rows(flavour, from, to, limit);
        }
        let mut rows = self.base().kv_rows(flavour, from, to, limit)?;
        if let Some(name) = name.filter(|_| flavour == Flavour::Durable) {
            self.check_generation(name)?;
        }
        for (key, frame) in &mut rows {
            *frame = self.relabel(flavour.space(), key, std::mem::take(frame));
        }
        // An overlay that lost its generation row or its marker, or that
        // took a restore of durable rows without one, holds rows of a
        // namespace that it does not hold. A scan gives them too, so
        // `verify_kv` reports them. Rows of a first write that commits now
        // are not such rows: the overlay then holds the namespace.
        let stray = self.overlay.kv_rows(flavour, from, to, limit)?;
        if !stray.is_empty() && !owns()? {
            rows.splice(0..0, stray);
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            rows.truncate(limit);
        }
        Ok(rows)
    }

    /// Return the first oid at or after `from` that has a record at or
    /// before F in the base, with its newest record at or before F.
    fn base_current_from(&self, mut from: Oid) -> Result<Option<(Oid, Record)>> {
        loop {
            let Some((oid, _)) = self.base().current_from(from)? else {
                return Ok(None);
            };
            if let Some(record) = self.base().load_before(oid, self.bound())? {
                return Ok(Some((oid, record)));
            }
            match oid.0.checked_add(1) {
                Some(next) => from = Oid(next),
                None => return Ok(None),
            }
        }
    }

    /// Stage in `write` a copy of the rows of the namespace `name` of
    /// `flavour` of the base, as the first write of the namespace in the
    /// fork (ADR 0063, section 5). The copy leaves out the row with the
    /// empty key: the commit writes the generation row of a durable
    /// namespace. An ephemeral row keeps its expiry and gets its key in the
    /// index of the expiries. Then the copy of an ephemeral namespace
    /// writes the marker.
    ///
    /// Each page is a read of its own, so a commit of the base can come
    /// between two pages. A commit that changes a durable namespace raises
    /// its generation in the same write. So the copy reads the generation
    /// again after the last page: at or before F, each page gave the rows
    /// at F. Else the copy fails with `Fork`, and the caller drops `write`.
    fn copy_namespace(
        &self,
        write: &mut dyn WriteTxn,
        flavour: Flavour,
        name: &[u8],
    ) -> Result<()> {
        let start = format::kv_key(name, b"");
        if flavour == Flavour::Durable {
            self.check_generation(name)?;
        }
        let end = kv::namespace_end(name);
        let frames = self.base.frames();
        let mut from = Excluded(start);
        loop {
            let rows = self
                .base()
                .kv_rows(flavour, as_slice(&from), as_slice(&end), COPY_CHUNK)?;
            let full = rows.len() == COPY_CHUNK;
            let Some((last, _)) = rows.last() else {
                break;
            };
            from = Excluded(last.clone());
            for (row, bytes) in rows {
                let frame = frames
                    .decode(flavour.space(), &row, &bytes)
                    .map_err(|_| kv::corrupt(flavour, &row))?;
                if flavour == Flavour::Ephemeral {
                    let (expiry, _) = format::decode_kv_ephemeral(&frame.data)
                        .map_err(|_| kv::corrupt(flavour, &row))?;
                    write.put_kv_expiry(&format::kv_expiry_key(expiry, &row))?;
                }
                write.put_kv(flavour, &row, &frame.data)?;
            }
            if !full {
                break;
            }
            #[cfg(test)]
            tests::page_copied();
        }
        match flavour {
            Flavour::Durable => self.check_generation(name),
            Flavour::Ephemeral => {
                write.put_kv(flavour, &fork::marker_key(name), &fork::marker_payload())
            }
        }
    }

    /// Return the rows from `from` to `to` of `derivations` or of `vectors`,
    /// at most `limit`, in the order of the keys, or in the reverse order
    /// with `reverse`. The last 4 bytes of a key are the number of a part,
    /// and the bytes before them name its value: a value of a derivation,
    /// or the vectors of a delta and a model. A value of the overlay hides
    /// the value of the base with that name. A value of the base after F
    /// never reads.
    ///
    /// `read` reads the rows of one level in one snapshot. `tid_of` gives
    /// the tid in a key. A key of the base that gives none stays, so the
    /// reader reports it.
    ///
    /// The reads take no lock of the store, so a write can come between two
    /// of them. A put and a removal are each one backend write, and both can
    /// change the level that holds a value. So the call reads the base
    /// first, then the overlay, and one snapshot of the overlay both tells
    /// that it holds a value and gives its rows. After a put, that snapshot
    /// has the whole new value. After a removal it has no row, and the rows
    /// of the base are the value.
    ///
    /// The call never reads again when a level changed. Each pass starts
    /// after the last key of the pass before it. A pass reads at most
    /// `limit` rows of each level, and the rows of the overlay for a value
    /// that an end of the pass cuts. Without a limit there is one pass. With
    /// a limit, a value that two passes cut can come from two snapshots.
    fn part_rows(
        &self,
        space: KeySpace,
        range: (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        limit: usize,
        read: impl Fn(&dyn Backend, Bound<&[u8]>, Bound<&[u8]>, usize) -> Result<Rows>,
        tid_of: impl Fn(&[u8]) -> Option<Tid>,
    ) -> Result<Rows> {
        // Tell if a scan that ended at the key `end` read `key`.
        let reached = |end: &Option<Bytes>, key: &[u8]| match end.as_deref() {
            Some(end) if reverse => key >= end,
            Some(end) => key <= end,
            None => true,
        };
        let mut out = Rows::new();
        let (mut from, mut to) = (to_owned(range.0), to_owned(range.1));
        while out.len() < limit {
            let left = limit - out.len();
            let range = (as_slice(&from), as_slice(&to));
            let base = read(self.base(), range.0, range.1, left)?;
            #[cfg(test)]
            tests::level_read();
            let overlay = read(&*self.overlay, range.0, range.1, left)?;
            // A full page holds every row of the range up to its last key.
            // So the merge is whole up to the first of these keys.
            let last = |rows: &Rows| match rows.last() {
                Some((key, _)) if rows.len() == left => Some(key.clone()),
                _ => None,
            };
            let overlay_end = last(&overlay);
            let end = match (last(&base), overlay_end.clone()) {
                (Some(a), Some(b)) => Some(if reverse { a.max(b) } else { a.min(b) }),
                (a, b) => a.or(b),
            };

            let held: HashSet<&[u8]> = overlay.iter().map(|(key, _)| value_of(key)).collect();
            let mut rows = Rows::new();
            // The value of the last row of the base, and if it reads.
            let mut value: (Bytes, bool) = (Bytes::new(), false);
            for (key, frame) in base {
                if !reached(&end, &key) {
                    break;
                }
                let reads = match tid_of(&key) {
                    None => true,
                    Some(tid) if tid > self.tid => false,
                    Some(_) if value.0 == value_of(&key) => value.1,
                    Some(_) => {
                        let name = value_of(&key);
                        let (first, last) = (part_key(name, 0), part_key(name, u32::MAX));
                        let whole = [&first, &last].into_iter().all(|part| {
                            range.contains(part.as_slice()) && reached(&overlay_end, part)
                        });
                        let reads = if held.contains(name) {
                            false
                        } else if whole {
                            true
                        } else {
                            // The page of the overlay does not tell if it
                            // holds a value that the page cuts.
                            #[cfg(test)]
                            tests::level_read();
                            let (first, last) = (Included(&first[..]), Included(&last[..]));
                            let mut parts = read(&*self.overlay, first, last, usize::MAX)?;
                            let reads = parts.is_empty();
                            parts.retain(|(key, _)| range.contains(key.as_slice()));
                            rows.append(&mut parts);
                            reads
                        };
                        value = (name.to_vec(), reads);
                        reads
                    }
                };
                if reads {
                    let frame = self.relabel(space, &key, frame);
                    rows.push((key, frame));
                }
            }
            rows.extend(overlay);
            rows.retain(|(key, _)| reached(&end, key));
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            if reverse {
                rows.reverse();
            }
            rows.truncate(left);
            out.append(&mut rows);
            match end {
                Some(end) if reverse => to = Excluded(end),
                Some(end) => from = Excluded(end),
                None => break,
            }
        }
        Ok(out)
    }

    /// Return the key without the number of the part of each value of
    /// `oid` and `kind` in the overlay, of a record of the base other than
    /// `tid`, whose next record in the base at or before F is before
    /// `dead_before`: the retention of a put (ADR 0064, section 8). The
    /// overlay finds the deaths that its own records give.
    fn dead_in_base(&self, oid: Oid, tid: Tid, kind: &str, dead_before: Tid) -> Result<Vec<Bytes>> {
        let end = format::record_key(oid, self.bound()).to_vec();
        let mut from: Bound<Vec<u8>> = Included(oid.0.to_be_bytes().to_vec());
        let mut deaths: BTreeMap<Tid, Option<Tid>> = BTreeMap::new();
        let mut dead = Vec::new();
        loop {
            let rows = self.overlay.derivation_rows(
                as_slice(&from),
                Excluded(end.as_slice()),
                false,
                COPY_CHUNK,
            )?;
            let full = rows.len() == COPY_CHUNK;
            for (key, _) in &rows {
                let Some(parsed) = outbox::split_derivation_key(key) else {
                    continue;
                };
                if parsed.oid != oid || parsed.kind != kind || parsed.tid == tid || parsed.part != 0
                {
                    continue;
                }
                let death = match deaths.get(&parsed.tid) {
                    Some(&death) => death,
                    None => {
                        let after = Tid(parsed.tid.0.saturating_add(1));
                        let (_, death) = self.base().load_before_next(oid, after)?;
                        let death = death.filter(|&death| death <= self.tid);
                        deaths.insert(parsed.tid, death);
                        death
                    }
                };
                if death.is_some_and(|death| death < dead_before) {
                    dead.push(key[..key.len() - 4].to_vec());
                }
            }
            match rows.last() {
                Some((last, _)) if full => from = Excluded(last.clone()),
                _ => return Ok(dead),
            }
        }
    }
}

/// Return `key`, a key of `derivations` or of `vectors`, without the number
/// of its part.
fn value_of(key: &[u8]) -> &[u8] {
    &key[..key.len().saturating_sub(4)]
}

/// Return the key of the part `part` of the value whose key without the
/// number of the part is `value`.
fn part_key(value: &[u8], part: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(value.len() + 4);
    key.extend_from_slice(value);
    key.extend_from_slice(&part.to_be_bytes());
    key
}

fn as_slice(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match bound {
        Included(v) => Included(v.as_slice()),
        Excluded(v) => Excluded(v.as_slice()),
        Unbounded => Unbounded,
    }
}

fn to_owned(bound: Bound<&[u8]>) -> Bound<Vec<u8>> {
    match bound {
        Included(v) => Included(v.to_vec()),
        Excluded(v) => Excluded(v.to_vec()),
        Unbounded => Unbounded,
    }
}

/// The write of a fork. The first write of a namespace copies the
/// namespace of the base first.
struct ForkWrite<'a> {
    inner: Box<dyn WriteTxn + 'a>,
    fork: &'a ForkBackend,
    /// The namespaces that this write copied, by the tag of their key space
    /// and their name.
    copied: BTreeSet<(u8, Vec<u8>)>,
}

impl ForkWrite<'_> {
    /// Make the overlay hold the namespace of `row` of `flavour` before a
    /// write of `row`: copy it from the base at its first write.
    fn own(&mut self, flavour: Flavour, row: &[u8]) -> Result<()> {
        let Some((name, _)) = format::split_kv_key(row) else {
            return Ok(());
        };
        let key = (flavour.space().tag(), name.to_vec());
        if self.copied.contains(&key) || self.fork.held().contains(&key) {
            return Ok(());
        }
        if self.fork.owns(flavour, name)? {
            self.fork.held().insert(key);
        } else {
            self.fork.copy_namespace(&mut *self.inner, flavour, name)?;
            self.copied.insert(key);
        }
        Ok(())
    }
}

impl WriteTxn for ForkWrite<'_> {
    fn put_record(&mut self, oid: Oid, tid: Tid, prev: Tid, data: &[u8]) -> Result<()> {
        self.inner.put_record(oid, tid, prev, data)
    }

    fn put_records(
        &mut self,
        tid: Tid,
        records: &mut dyn Iterator<Item = Result<NewRecord<'_>>>,
    ) -> Result<()> {
        self.inner.put_records(tid, records)
    }

    fn put_payloads(
        &mut self,
        tid: Tid,
        records: &mut dyn Iterator<Item = Result<NewPayload<'_>>>,
    ) -> Result<()> {
        self.inner.put_payloads(tid, records)
    }

    fn put_blob(&mut self, oid: Oid, tid: Tid, blob: &BlobRecord) -> Result<()> {
        self.inner.put_blob(oid, tid, blob)
    }

    fn put_frame(&mut self, row: Framed<'_>) -> Result<()> {
        self.inner.put_frame(row)
    }

    fn put_txn(&mut self, meta: &TxnMeta) -> Result<()> {
        self.inner.put_txn(meta)
    }

    fn remove_record(&mut self, oid: Oid, tid: Tid) -> Result<()> {
        self.inner.remove_record(oid, tid)
    }

    fn remove_blob(&mut self, oid: Oid, tid: Tid) -> Result<()> {
        self.inner.remove_blob(oid, tid)
    }

    fn replace_txn(&mut self, meta: &TxnMeta) -> Result<()> {
        self.inner.replace_txn(meta)
    }

    fn remove_txn(&mut self, tid: Tid) -> Result<()> {
        self.inner.remove_txn(tid)
    }

    fn put_pack_watermark(&mut self, tid: Tid) -> Result<()> {
        self.inner.put_pack_watermark(tid)
    }

    fn put_sequence_end(&mut self, name: &str, end: u64) -> Result<()> {
        self.inner.put_sequence_end(name, end)
    }

    fn put_kv(&mut self, flavour: Flavour, row: &[u8], payload: &[u8]) -> Result<()> {
        self.own(flavour, row)?;
        self.inner.put_kv(flavour, row, payload)
    }

    fn remove_kv(&mut self, flavour: Flavour, row: &[u8]) -> Result<()> {
        self.own(flavour, row)?;
        self.inner.remove_kv(flavour, row)
    }

    fn put_kv_expiry(&mut self, key: &[u8]) -> Result<()> {
        self.inner.put_kv_expiry(key)
    }

    fn sweep_kv(&mut self, now: u64, limit: usize) -> Result<Swept> {
        self.inner.sweep_kv(now, limit)
    }

    fn put_text(&mut self, key: &[u8], prev: Tid, payload: &[u8]) -> Result<()> {
        self.inner.put_text(key, prev, payload)
    }

    fn remove_text(&mut self, key: &[u8]) -> Result<()> {
        self.inner.remove_text(key)
    }

    fn migrate_format(&mut self) -> Result<()> {
        self.inner.migrate_format()
    }

    fn put_pair_row(&mut self, row: &'static str, value: Option<&[u8]>) -> Result<()> {
        self.inner.put_pair_row(row, value)
    }

    fn remove_derivations(&mut self, oid: Oid, tid: Tid) -> Result<u64> {
        self.inner.remove_derivations(oid, tid)
    }

    fn put_message(&mut self, key: &[u8], payload: &[u8]) -> Result<()> {
        self.inner.put_message(key, payload)
    }

    fn message_keys(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Bytes>> {
        self.inner.message_keys(from, to, limit)
    }

    fn remove_message(&mut self, key: &[u8]) -> Result<()> {
        self.inner.remove_message(key)
    }

    fn consumer(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.consumer(key)
    }

    fn consumers(&self) -> Result<Vec<(Bytes, Bytes)>> {
        self.inner.consumers()
    }

    fn put_consumer(&mut self, key: &[u8], payload: &[u8]) -> Result<()> {
        self.inner.put_consumer(key, payload)
    }

    fn remove_consumer(&mut self, key: &[u8]) -> Result<bool> {
        self.inner.remove_consumer(key)
    }

    fn window_move(&mut self, row: Windowed<'_>, pack: Tid) -> Result<()> {
        self.inner.window_move(row, pack)
    }

    fn put_window_header(&mut self, pack: Tid, payload: &[u8]) -> Result<()> {
        self.inner.put_window_header(pack, payload)
    }

    fn remove_window_row(&mut self, key: &[u8]) -> Result<()> {
        self.inner.remove_window_row(key)
    }

    fn window_back(&mut self, row: Back<'_>) -> Result<()> {
        self.inner.window_back(row)
    }

    fn remove_pack_watermark(&mut self) -> Result<()> {
        self.inner.remove_pack_watermark()
    }

    fn commit(self: Box<Self>) -> Result<()> {
        self.inner.commit()
    }

    fn commit_deferred(self: Box<Self>) -> Result<()> {
        self.inner.commit_deferred()
    }
}

impl Backend for ForkBackend {
    fn load_before(&self, oid: Oid, tid: Tid) -> Result<Option<Record>> {
        if tid > self.bound()
            && let Some(record) = self.overlay.load_before(oid, tid)?
        {
            return Ok(Some(record));
        }
        self.base().load_before(oid, tid.min(self.bound()))
    }

    fn current_serials(&self, oids: &mut dyn Iterator<Item = Oid>) -> Result<Vec<Option<Tid>>> {
        let oids: Vec<Oid> = oids.collect();
        let mut serials = self.overlay.current_serials(&mut oids.iter().copied())?;
        for (&oid, serial) in oids.iter().zip(serials.iter_mut()) {
            if serial.is_none() {
                *serial = self
                    .base()
                    .load_before(oid, self.bound())?
                    .map(|record| record.tid);
            }
        }
        Ok(serials)
    }

    fn load_serial(&self, oid: Oid, tid: Tid) -> Result<Option<Bytes>> {
        if tid <= self.tid {
            self.base().load_serial(oid, tid)
        } else {
            self.overlay.load_serial(oid, tid)
        }
    }

    fn record_info(&self, oid: Oid, tid: Tid) -> Result<Option<RecordEncoding>> {
        if tid <= self.tid {
            self.base().record_info(oid, tid)
        } else {
            self.overlay.record_info(oid, tid)
        }
    }

    fn load_blob(&self, oid: Oid, tid: Tid) -> Result<Option<BlobRecord>> {
        if tid <= self.tid {
            self.base().load_blob(oid, tid)
        } else {
            self.overlay.load_blob(oid, tid)
        }
    }

    /// The blob records of the overlay alone: the blob directory of the
    /// overlay holds only their files.
    fn has_blobs(&self) -> Result<bool> {
        self.overlay.has_blobs()
    }

    /// The blob records of the overlay alone, as in `has_blobs`.
    fn first_blobs(&self, limit: usize) -> Result<Vec<(Oid, Tid)>> {
        self.overlay.first_blobs(limit)
    }

    fn last_tid(&self) -> Tid {
        self.overlay.last_tid().max(self.tid)
    }

    fn frames(&self) -> &Frames {
        self.overlay.frames()
    }

    fn overlay(&self) -> Option<&dyn Backend> {
        Some(&*self.overlay)
    }

    fn begin_write(&self) -> Result<Box<dyn WriteTxn + '_>> {
        Ok(Box::new(ForkWrite {
            inner: self.overlay.begin_write()?,
            fork: self,
            copied: BTreeSet::new(),
        }))
    }

    fn begin_batch(&self, plan: &BatchPlan) -> Result<Box<dyn WriteTxn + '_>> {
        Ok(Box::new(ForkWrite {
            inner: self.overlay.begin_batch(plan)?,
            fork: self,
            copied: BTreeSet::new(),
        }))
    }

    fn fold(&self, tid: Tid) -> Result<()> {
        self.overlay.fold(tid)
    }

    fn confirmed(&self) -> Tid {
        self.overlay.confirmed()
    }

    fn confirm(&self, tid: Tid) {
        self.overlay.confirm(tid);
    }

    fn await_standby(&self, last: Tid) {
        self.overlay.await_standby(last);
    }

    fn has_room(&self, bytes: u64) -> bool {
        self.overlay.has_room(bytes)
    }

    fn wait_for_room(&self, bytes: u64) -> Result<()> {
        self.overlay.wait_for_room(bytes)
    }

    fn backlog_bytes(&self) -> u64 {
        self.overlay.backlog_bytes()
    }

    fn cut_at_open(&self) -> Option<(Tid, Tid)> {
        self.overlay.cut_at_open()
    }

    fn fold_failed(&self) -> bool {
        self.overlay.fold_failed()
    }

    fn set_observer(&self, observer: Arc<dyn Observer>) {
        self.overlay.set_observer(observer);
    }

    fn close(&self, fold: bool) {
        self.overlay.close(fold);
    }

    fn iter_txns(&self, from: Tid, to: Tid) -> TxnIter<'_> {
        let base = (from <= self.tid).then(|| self.base().iter_txns(from, to.min(self.tid)));
        let overlay = (to > self.tid).then(|| self.overlay.iter_txns(from.max(self.bound()), to));
        Box::new(
            base.into_iter()
                .flatten()
                .chain(overlay.into_iter().flatten()),
        )
    }

    fn history(&self, oid: Oid, limit: usize) -> Result<Vec<RecordMeta>> {
        let mut out = self.overlay.history(oid, limit)?;
        if out.len() >= limit {
            return Ok(out);
        }
        // The history of the base gives its records after F first. Ask for
        // more until the records at or before F fill the rest.
        let want = limit - out.len();
        let mut ask = want.saturating_add(16);
        loop {
            let entries = self.base().history(oid, ask)?;
            let exhausted = entries.len() < ask;
            let kept: Vec<RecordMeta> = entries
                .into_iter()
                .filter(|entry| entry.tid <= self.tid)
                .take(want)
                .collect();
            if kept.len() == want || exhausted {
                out.extend(kept);
                return Ok(out);
            }
            ask = ask.saturating_mul(4);
        }
    }

    /// The kept revisions of the base up to F. The overlay holds no mark,
    /// so it has no kept revision.
    fn kept_history(&self, oid: Oid, from: Tid, to: Tid, limit: usize) -> Result<Vec<(Tid, u64)>> {
        self.base().kept_history(oid, from, to.min(self.tid), limit)
    }

    fn txns_before(&self, before: Tid, limit: usize) -> Result<Vec<TxnMeta>> {
        // The overlay holds no row at or before F.
        let mut out = if before > self.bound() {
            self.overlay.txns_before(before, limit)?
        } else {
            Vec::new()
        };
        if out.len() < limit {
            let rows = self
                .base()
                .txns_before(before.min(self.bound()), limit - out.len())?;
            out.extend(rows);
        }
        Ok(out)
    }

    fn load_before_next(
        &self,
        oid: Oid,
        tid: Tid,
    ) -> Result<(Option<Record<Pickle>>, Option<Tid>)> {
        if tid > self.bound() {
            let (record, next) = self.overlay.load_before_next(oid, tid)?;
            let record = match record {
                Some(record) => Some(record),
                None => self.base().load_before(oid, self.bound())?.map(Into::into),
            };
            return Ok((record, next));
        }
        let (record, next) = self.base().load_before_next(oid, tid)?;
        let next = match next {
            Some(next) if next <= self.tid => Some(next),
            _ => self.overlay.load_before_next(oid, self.bound())?.1,
        };
        Ok((record, next))
    }

    fn txn_oids(&self, from: Tid, to: Tid) -> Result<BTreeMap<Tid, Vec<Oid>>> {
        let mut map = if from <= self.tid {
            self.base().txn_oids(from, to.min(self.tid))?
        } else {
            BTreeMap::new()
        };
        if to > self.tid {
            map.extend(self.overlay.txn_oids(from.max(self.bound()), to)?);
        }
        Ok(map)
    }

    fn indexed_tids(&self, from: Tid, to: Tid, limit: usize) -> Result<Vec<Tid>> {
        let mut tids = if from <= self.tid {
            self.base().indexed_tids(from, to.min(self.tid), limit)?
        } else {
            Vec::new()
        };
        if to > self.tid && tids.len() < limit {
            let left = limit - tids.len();
            tids.extend(
                self.overlay
                    .indexed_tids(from.max(self.bound()), to, left)?,
            );
        }
        Ok(tids)
    }

    fn current_from(&self, from: Oid) -> Result<Option<(Oid, Record)>> {
        let overlay = self.overlay.current_from(from)?;
        let base = self.base_current_from(from)?;
        Ok(match (overlay, base) {
            (Some(o), Some(b)) if b.0 < o.0 => Some(b),
            (Some(o), _) => Some(o),
            (None, b) => b,
        })
    }

    /// The larger of the watermarks of the overlay and of the base. A pack
    /// of the base stops at F while the fork is open, and a pack of the
    /// overlay packs at a tid after F (ADR 0063, section 7).
    fn pack_watermark(&self) -> Result<Tid> {
        Ok(self
            .overlay
            .pack_watermark()?
            .max(self.base().pack_watermark()?))
    }

    fn object_count(&self) -> Option<u64> {
        self.overlay.object_count()
    }

    fn stored_bytes(&self, clock: &Arc<dyn Clock>) -> Option<(u64, Walk)> {
        self.overlay.stored_bytes(clock)
    }

    fn record_keys(&self, from: Oid, limit: usize) -> Result<Vec<(Oid, Tid)>> {
        let mut out: Vec<(Oid, Tid)> = Vec::new();
        let mut from = from;
        loop {
            let base = self.base().record_keys(from, limit)?;
            let overlay = self.overlay.record_keys(from, limit)?;
            // Each list holds every key of each oid in it, and a full list
            // stops at its last oid. So the merge is whole up to the lower
            // last oid of the full lists.
            let stop = |keys: &[(Oid, Tid)]| {
                (keys.len() >= limit)
                    .then(|| keys.last().map(|&(oid, _)| oid))
                    .flatten()
            };
            let stop = match (stop(&base), stop(&overlay)) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let mut keys: Vec<(Oid, Tid)> = base
                .into_iter()
                .filter(|&(_, tid)| tid <= self.tid)
                .chain(overlay)
                .filter(|&(oid, _)| stop.is_none_or(|stop| oid <= stop))
                .collect();
            keys.sort_unstable();
            let mut keys = keys.into_iter().peekable();
            while let Some((oid, tid)) = keys.next() {
                out.push((oid, tid));
                let last_of_oid = keys.peek().is_none_or(|&(next, _)| next != oid);
                if last_of_oid && out.len() >= limit {
                    return Ok(out);
                }
            }
            match stop.and_then(|stop| stop.0.checked_add(1)) {
                Some(next) => from = Oid(next),
                None => return Ok(out),
            }
        }
    }

    fn txn_records(&self, tid: Tid) -> Result<Option<TxnRecords>> {
        if tid <= self.tid {
            self.base().txn_records(tid)
        } else {
            self.overlay.txn_records(tid)
        }
    }

    fn txn_data_lens(&self, tid: Tid) -> Result<Vec<(Oid, u64)>> {
        if tid <= self.tid {
            self.base().txn_data_lens(tid)
        } else {
            self.overlay.txn_data_lens(tid)
        }
    }

    fn sync(&self) -> Result<()> {
        self.overlay.sync()
    }

    fn set_before_sync(&self, hook: Arc<dyn BeforeSync>) {
        self.overlay.set_before_sync(hook);
    }

    fn abandon(&self) {
        self.overlay.abandon();
    }

    #[cfg(feature = "testing")]
    fn read_stored(&self, key: crate::testing::Key) -> Result<Option<Bytes>> {
        self.overlay.read_stored(key)
    }

    #[cfg(feature = "testing")]
    fn write_stored(&self, key: crate::testing::Key, bytes: &[u8]) -> Result<()> {
        self.overlay.write_stored(key, bytes)
    }

    #[cfg(feature = "testing")]
    fn write_meta_stored(&self, key: &str, value: Option<&[u8]>) -> Result<()> {
        self.overlay.write_meta_stored(key, value)
    }

    #[cfg(feature = "testing")]
    fn write_kv_stored(
        &self,
        flavour: Option<Flavour>,
        row: &[u8],
        bytes: Option<&[u8]>,
    ) -> Result<()> {
        self.overlay.write_kv_stored(flavour, row, bytes)
    }

    #[cfg(feature = "testing")]
    fn remove_index_key_for_test(&self, tid: Tid, oid: Oid) -> Result<()> {
        self.overlay.remove_index_key_for_test(tid, oid)
    }

    #[cfg(feature = "testing")]
    fn remove_record_for_test(&self, oid: Oid, tid: Tid) -> Result<()> {
        self.overlay.remove_record_for_test(oid, tid)
    }

    /// The rows of the overlay alone: a scrub of a fork checks the overlay,
    /// and a scrub of the base checks the base.
    fn scrub_rows(
        &self,
        table: Table,
        after: Option<&[u8]>,
        limit: usize,
        bytes: usize,
    ) -> Result<Vec<ScanRow>> {
        self.overlay.scrub_rows(table, after, limit, bytes)
    }

    fn scrub_log(
        &self,
        each: &mut dyn FnMut(LogItem) -> std::ops::ControlFlow<()>,
    ) -> std::ops::ControlFlow<()> {
        self.overlay.scrub_log(each)
    }

    fn sequence_end(&self, name: &str) -> Result<Option<u64>> {
        let overlay = self.overlay.sequence_end(name)?;
        let base = self.base().sequence_end(name)?;
        Ok(overlay.max(base))
    }

    fn sequence_names(&self) -> Result<Vec<String>> {
        let mut names: BTreeSet<String> = self.overlay.sequence_names()?.into_iter().collect();
        names.extend(self.base().sequence_names()?);
        Ok(names.into_iter().collect())
    }

    fn kv_row(&self, flavour: Flavour, row: &[u8]) -> Result<Option<Bytes>> {
        let Some((name, _)) = format::split_kv_key(row) else {
            return self.overlay.kv_row(flavour, row);
        };
        if self.owns(flavour, name)? {
            return self.overlay.kv_row(flavour, row);
        }
        let frame = self.base().kv_row(flavour, row)?;
        if flavour == Flavour::Durable {
            self.check_generation(name)?;
        }
        Ok(frame.map(|frame| self.relabel(flavour.space(), row, frame)))
    }

    fn kv_rows(
        &self,
        flavour: Flavour,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let mut out = Vec::new();
        if limit == 0 {
            return Ok(out);
        }
        // The start of a pass, and a key that names its namespace. A key
        // that starts the range names one, also when the namespace has no
        // row in the range.
        let mut pass = match from {
            Included(key) | Excluded(key) if format::split_kv_key(key).is_some() => {
                Some((to_owned(from), key.to_vec()))
            }
            _ => self.next_namespace(flavour, from, to)?,
        };
        // Each pass reads the rows of one namespace, from one level.
        while let Some((from, key)) = pass {
            let end = match format::split_kv_key(&key) {
                Some((name, _)) => kv::namespace_end(name),
                // The pass reads a damaged key alone.
                None => Excluded([&key[..], &[0]].concat()),
            };
            // The end of the pass, when the range goes on after it.
            let next = match (end, to) {
                (Excluded(end), Included(to)) if end.as_slice() <= to => Some(end),
                (Excluded(end), Excluded(to)) if end.as_slice() < to => Some(end),
                (Excluded(end), Unbounded) => Some(end),
                _ => None,
            };
            let stop = next.as_deref().map_or(to, Excluded);
            let left = limit - out.len();
            out.extend(self.level_rows(flavour, &key, as_slice(&from), stop, left)?);
            pass = match next {
                Some(next) if out.len() < limit => {
                    self.next_namespace(flavour, Included(&next), to)?
                }
                _ => None,
            };
        }
        Ok(out)
    }

    /// The level that holds the namespace of the row answers. The overlay
    /// also answers for a namespace that it does not hold: a scan gives the
    /// rows that it has of one (`level_rows`).
    fn kv_expiry_has(&self, key: &[u8]) -> Result<bool> {
        let owns =
            match format::split_kv_expiry_key(key).and_then(|(_, row)| format::split_kv_key(row)) {
                Some((name, _)) => self.owns(Flavour::Ephemeral, name)?,
                None => false,
            };
        if !owns && self.base().kv_expiry_has(key)? {
            return Ok(true);
        }
        self.overlay.kv_expiry_has(key)
    }

    fn has_kv(&self, flavour: Flavour) -> Result<bool> {
        Ok(self.overlay.has_kv(flavour)? || self.base().has_kv(flavour)?)
    }

    fn text_newest(&self, prefix: &[u8], before: Tid) -> Result<Option<(Bytes, Bytes)>> {
        if before > self.bound()
            && let Some(found) = self.overlay.text_newest(prefix, before)?
        {
            return Ok(Some(found));
        }
        Ok(self
            .base()
            .text_newest(prefix, before.min(self.bound()))?
            .map(|(key, frame)| {
                let frame = self.relabel(KeySpace::TextDeltas, &key, frame);
                (key, frame)
            }))
    }

    fn text_newest_key(&self, prefix: &[u8], before: Tid) -> Result<Option<Bytes>> {
        if before > self.bound()
            && let Some(key) = self.overlay.text_newest_key(prefix, before)?
        {
            return Ok(Some(key));
        }
        self.base()
            .text_newest_key(prefix, before.min(self.bound()))
    }

    fn text_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        // The rows of the base at or before F, until `limit` of them or the
        // end of the range. A key that gives no tid stays, so the reader
        // reports it.
        let mut rows: Vec<(Bytes, Bytes)> = Vec::new();
        let mut at = to_owned(from);
        while rows.len() < limit {
            let page = self.base().text_rows(as_slice(&at), to, limit)?;
            let full = page.len() == limit;
            let Some((last, _)) = page.last() else {
                break;
            };
            at = Excluded(last.clone());
            for (key, frame) in page {
                if format::text::key_tid(&key).is_none_or(|tid| tid <= self.tid) {
                    let frame = self.relabel(KeySpace::TextDeltas, &key, frame);
                    rows.push((key, frame));
                }
            }
            if !full {
                break;
            }
        }
        rows.extend(self.overlay.text_rows(from, to, limit)?);
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows.truncate(limit);
        Ok(rows)
    }

    fn text_txn_keys(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Bytes>> {
        // A key of `text_txn` starts with its tid, big-endian. So the keys
        // of the base before `split` come before the keys of the overlay.
        let split = self.bound().0.to_be_bytes();
        let split = &split[..];
        let base_to = match to {
            Included(t) | Excluded(t) if t < split => to,
            _ => Excluded(split),
        };
        let base_empty = match from {
            Included(f) | Excluded(f) => f >= split,
            Unbounded => false,
        };
        let mut keys = if base_empty {
            Vec::new()
        } else {
            self.base().text_txn_keys(from, base_to, limit)?
        };
        let overlay_empty = match to {
            Included(t) | Excluded(t) => t < split,
            Unbounded => false,
        };
        if keys.len() < limit && !overlay_empty {
            let overlay_from = match from {
                Included(f) | Excluded(f) if f >= split => from,
                _ => Included(split),
            };
            keys.extend(
                self.overlay
                    .text_txn_keys(overlay_from, to, limit - keys.len())?,
            );
        }
        Ok(keys)
    }

    #[cfg(feature = "testing")]
    fn write_text_stored(&self, index: bool, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.overlay.write_text_stored(index, key, bytes)
    }

    #[cfg(feature = "testing")]
    fn write_previous_format_for_test(&self) -> Result<()> {
        self.overlay.write_previous_format_for_test()
    }

    fn pair_rows(&self) -> Result<PairRows> {
        self.overlay.pair_rows()
    }

    fn stored_format(&self) -> Result<Option<StoredFormat>> {
        self.overlay.stored_format()
    }

    /// A put goes to the overlay, also for a record of the base: the call
    /// checks a record at or before F in the base, and the overlay checks
    /// a record after F. A delete and a drop act on the overlay only. The
    /// retention of a put removes the values of the overlay that are dead:
    /// the overlay finds the deaths that its records give, then the call
    /// removes the values whose next record is a record of the base.
    fn write_derivations(&self, write: &DerivationWrite<'_>) -> Result<u64> {
        let DerivationWrite::Put {
            oid,
            tid,
            kind,
            dead_before,
            ..
        } = *write
        else {
            return self.overlay.write_derivations(write);
        };
        if tid <= self.tid {
            match self.base().load_serial(oid, tid)? {
                Some(data) if !data.is_empty() => {}
                _ => return Err(ZoeError::NoRecord { oid, tid }),
            }
        }
        let mut removed = self.overlay.write_derivations(write)?;
        if let Some(dead_before) = dead_before {
            for value in self.dead_in_base(oid, tid, kind, dead_before)? {
                removed += self
                    .overlay
                    .write_derivations(&DerivationWrite::Delete { prefix: &value })?;
            }
        }
        Ok(removed)
    }

    /// The values of the overlay, and the values of the base of the records
    /// at or before F whose key the overlay does not hold, with the branch
    /// id of the overlay.
    fn derivation_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.part_rows(
            KeySpace::Derivations,
            (from, to),
            reverse,
            limit,
            |level, from, to, limit| level.derivation_rows(from, to, reverse, limit),
            |key| outbox::split_derivation_key(key).map(|parsed| parsed.tid),
        )
    }

    /// The table of the overlay: a fork that took no put has none, also
    /// when its base has values.
    fn has_derivations(&self) -> Result<bool> {
        self.overlay.has_derivations()
    }

    #[cfg(feature = "testing")]
    fn write_derivation_stored(&self, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.overlay.write_derivation_stored(key, bytes)
    }

    /// A put of vectors of a delta at or before F checks the delta in the
    /// base, then writes into the overlay. A drop acts on the overlay only.
    fn write_vectors(&self, write: &VectorWrite<'_>) -> Result<(u64, Option<Bytes>)> {
        if let VectorWrite::Put { delta, offsets, .. } = *write
            && format::text::key_tid(delta).is_some_and(|tid| tid <= self.tid)
        {
            let rows = self.base().text_rows(Included(delta), Included(delta), 1)?;
            let Some((_, frame)) = rows.first() else {
                return Err(crate::vectors::no_delta(delta));
            };
            let text = crate::vectors::delta_text(delta, frame, self.base.frames())?;
            crate::vectors::check_offsets(&text, offsets)?;
        }
        self.overlay.write_vectors(write)
    }

    /// The rows of the overlay, and the rows of the base of the deltas at
    /// or before F whose delta and model the overlay does not hold, with
    /// the branch id of the overlay.
    fn vector_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.part_rows(
            KeySpace::Vectors,
            (from, to),
            false,
            limit,
            |level, from, to, limit| level.vector_rows(from, to, limit),
            |key| format::vectors::split_key(key).map(|parsed| parsed.tid),
        )
    }

    fn has_vectors(&self) -> Result<bool> {
        self.overlay.has_vectors()
    }

    #[cfg(feature = "testing")]
    fn write_vector_stored(&self, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.overlay.write_vector_stored(key, bytes)
    }

    /// The messages of the overlay alone: a read of the outbox never falls
    /// through to the base.
    fn outbox_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
        frames: bool,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.overlay.outbox_rows(from, to, limit, frames)
    }

    /// The consumers of the overlay alone.
    fn consumer_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.overlay.consumer_rows(from, to, limit)
    }

    fn has_outbox(&self) -> Result<bool> {
        self.overlay.has_outbox()
    }

    #[cfg(feature = "testing")]
    fn write_outbox_stored(&self, consumers: bool, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.overlay.write_outbox_stored(consumers, key, bytes)
    }

    #[cfg(feature = "testing")]
    fn create_table_for_test(&self, name: &str) -> Result<()> {
        self.overlay.create_table_for_test(name)
    }
}

/// Return the tid of the newest transaction of `base` at or before `at`,
/// and the proof of its row (`format::fork::base_txn`). A base without
/// such a transaction gives `Tid::ZERO` and the proof 0.
pub(crate) fn fork_point(base: &dyn Backend, at: Tid) -> Result<(Tid, u64)> {
    match base.txns_before(Tid(at.0.saturating_add(1)), 1)?.pop() {
        Some(row) => {
            let proof = fork::base_txn(row.tid, &row.user, &row.description, &row.extension);
            Ok((row.tid, proof))
        }
        None => Ok((Tid::ZERO, 0)),
    }
}

/// Return the object count of `base` at `tid`: `count`, its count at its
/// last tid `last`, less the oids whose first record is after `tid`. The
/// cost grows with the commits after `tid`, not with the base.
pub(crate) fn count_at(base: &dyn Backend, tid: Tid, last: Tid, count: u64) -> Result<u64> {
    if tid >= last {
        return Ok(count);
    }
    let bound = Tid(tid.0.saturating_add(1));
    let mut later = BTreeSet::new();
    for oids in base.txn_oids(bound, last)?.into_values() {
        later.extend(oids);
    }
    let mut created = 0u64;
    for oid in later {
        if base.load_before(oid, bound)?.is_none() {
            created += 1;
        }
    }
    Ok(count.saturating_sub(created))
}

/// Fail with `Fork` when `base`, the store at `path`, is not the base that
/// `info` names: a pack of the base passed the fork tid, or the
/// transaction row of the base at the fork tid is missing or has another
/// proof (ADR 0063, section 2).
pub(crate) fn check_base(base: &dyn Backend, info: &ForkInfo, path: &Path) -> Result<()> {
    let watermark = base.pack_watermark()?;
    if watermark > info.tid {
        return Err(ZoeError::Fork(format!(
            "the base {} was packed at {}, after the fork tid {}",
            path.display(),
            watermark.hex(),
            info.tid.hex()
        )));
    }
    let (tid, proof) = fork_point(base, info.tid)?;
    if tid != info.tid || proof != info.base_txn {
        return Err(ZoeError::Fork(format!(
            "the store at {} is not the base of the fork: its transaction at the fork tid {} \
             is missing or differs",
            path.display(),
            info.tid.hex()
        )));
    }
    Ok(())
}

/// Return the folder of the base that `info` names, for the fork in the
/// folder `fork`: a relative path is taken from the folder of the fork. A
/// fork of a store in memory names no folder: it fails with `Fork`.
pub(crate) fn base_path(fork: &Path, info: &ForkInfo) -> Result<PathBuf> {
    if info.base.as_os_str().is_empty() {
        return Err(ZoeError::Fork(
            "the base of the fork is a store in memory: open the fork through the open store \
             of its base"
                .to_owned(),
        ));
    }
    Ok(if info.base.is_absolute() {
        info.base.clone()
    } else {
        fork.join(&info.base)
    })
}

impl Store {
    /// Return the bases of this fork, the nearest first, each with the
    /// newest tid of it that the fork reads: the lowest fork tid from the
    /// fork down to that base. A text index of a base at or before that
    /// tid holds no delta that the fork does not see (ADR 0063, section
    /// 8).
    ///
    /// The folder of a base is the path that the fork rows give. A relative
    /// path is relative to the folder of this store. A store that is not a
    /// fork has no base. The walk stops at a base in memory, which has no
    /// folder.
    pub fn fork_bases(&self) -> Vec<(PathBuf, Tid)> {
        let mut bases = Vec::new();
        let mut level: &Opened = &self.backend;
        let mut folder = PathBuf::new();
        let mut tid = Tid::MAX;
        while let Some(link) = &level.fork {
            if link.info.base.as_os_str().is_empty() {
                break;
            }
            folder = folder.join(&link.info.base);
            tid = tid.min(link.info.tid);
            bases.push((folder.clone(), tid));
            level = &link.base;
        }
        bases
    }
}

/// Fail with `Fork` when the store in the folder `dir` is a fork whose base
/// has another format than this build (ADR 0063, section 10). `zoe
/// migrate` never writes the base of a fork: the owner of the base migrates
/// it first. A store that is not a fork passes. So do fork rows and a base
/// that do not read: the open of the fork reports them.
pub(crate) fn check_base_format(dir: &Path) -> Result<()> {
    let Ok(db) = ::redb::Builder::new().open_read_only(dir.join(DATABASE)) else {
        return Ok(());
    };
    let Ok(Some(info)) = RedbBackend::read_fork_rows(&db) else {
        return Ok(());
    };
    drop(db);
    let Ok(base) = base_path(dir, &info) else {
        return Ok(());
    };
    let Ok(db) = ::redb::Builder::new().open_read_only(base.join(DATABASE)) else {
        return Ok(());
    };
    let name = RedbBackend::read_format(&db)?;
    base_of_format(&base, &name)
}

/// Fail with `Fork` unless the base of the fork in the folder `dir`, with
/// the fork rows `info`, is a store of the format of this build. `zoe
/// migrate` calls it before it moves a fork of format 6 or of format 5 (ADR
/// 0075, section "What format 7 declares"): a fork moves after its base. The call reads
/// the base with the read-only database of redb and never writes it. A
/// fork outside a folder (`None`), a base in memory and a base that does
/// not read fail too: the call moves no fork whose base it did not read.
pub(crate) fn check_base_to_move(dir: Option<&Path>, info: &ForkInfo) -> Result<()> {
    let Some(dir) = dir else {
        return Err(ZoeError::Fork(
            "zoe migrate moves a fork only in its folder, after its base".to_owned(),
        ));
    };
    let base = base_path(dir, info)?;
    let name = ::redb::Builder::new()
        .open_read_only(base.join(DATABASE))
        .map_err(|error| {
            ZoeError::Fork(format!(
                "the base {} does not read ({error}), and zoe migrate moves a fork after its \
                 base: migrate the base first",
                base.display()
            ))
        })
        .and_then(|db| RedbBackend::read_format(&db))?;
    base_of_format(&base, &name)
}

/// Fail with `Fork` that names the base `base` when its format name `name`
/// is not the name of this build.
fn base_of_format(base: &Path, name: &[u8]) -> Result<()> {
    if name == format::FORMAT_NAME {
        return Ok(());
    }
    Err(ZoeError::Fork(format!(
        "the base {} has the format {}, and zoe migrate never writes the base of a fork: \
         migrate the base first",
        base.display(),
        String::from_utf8_lossy(name)
    )))
}

/// Return a new random branch id: not 0, and not one of `taken`, the branch
/// ids of the levels below the new fork. The keys of `RandomState` come
/// from the system, and each call takes new keys.
pub(crate) fn new_branch(taken: &[u32]) -> u32 {
    loop {
        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        hasher.write_u64(u64::from(taken.len() as u32));
        let value = hasher.finish();
        let branch = (value ^ (value >> 32)) as u32;
        if branch != format::MAIN_BRANCH && !taken.contains(&branch) {
            return branch;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::time::Duration;

    use super::*;
    use crate::clock::SystemClock;
    use crate::format::vectors::Encoding;
    use crate::store::Options;
    use crate::vectors::Passage;
    use crate::vfs::MemVfs;

    thread_local! {
        /// The function that the next `page_copied` of this thread calls.
        static PAGE_COPIED: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    /// Call the function that a test set for this thread, once. The copy of
    /// a namespace calls this between two pages.
    pub(super) fn page_copied() {
        if let Some(hook) = PAGE_COPIED.take() {
            hook();
        }
    }

    type Hook = Box<dyn FnOnce()>;

    thread_local! {
        /// A function that a read of a level calls, and the number of these
        /// reads that this thread makes before that read.
        static LEVEL_READ: RefCell<Option<(usize, Hook)>> = const { RefCell::new(None) };
    }

    /// Call the function that a test set for this read of a level. A fork
    /// calls this before each read of its base, and before each read of its
    /// overlay in `part_rows`.
    pub(super) fn level_read() {
        let due = LEVEL_READ.with_borrow_mut(|next| match next {
            Some((0, _)) => next.take(),
            Some((left, _)) => {
                *left -= 1;
                None
            }
            None => None,
        });
        if let Some((_, hook)) = due {
            hook();
        }
    }

    /// Call `case` once for each read of a level that it makes (`level_read`).
    /// `case` gives a function to its argument, then reads. The function runs
    /// before the first of these reads in the first call, before the second
    /// one in the second call, and so on.
    fn at_each_level_read(case: impl Fn(&dyn Fn(Hook))) {
        for n in 0.. {
            case(&|hook| LEVEL_READ.set(Some((n, hook))));
            if LEVEL_READ.take().is_some() {
                assert!(n > 0, "the case reads no level");
                return;
            }
        }
    }

    const NAME: &str = "queue";

    /// Return the key of the row `n`. The keys are in the order of `n`.
    fn key(n: usize) -> [u8; 8] {
        (n as u64).to_be_bytes()
    }

    /// Commit `value` for each row of `rows` in the durable namespace
    /// `NAME`.
    fn set(store: &Store, rows: impl IntoIterator<Item = usize>, value: &[u8]) -> Result<Tid> {
        let mut txn = store.tpc_begin(b"", b"", b"")?;
        for n in rows {
            txn.kv_set(Flavour::Durable, NAME, &key(n), value, None)?;
        }
        txn.vote()?;
        txn.finish()
    }

    #[test]
    fn a_base_that_writes_a_namespace_between_two_pages_fails_its_copy() {
        let base = Arc::new(Store::open_vfs(MemVfs::new()).unwrap());
        // The last row is alone in the second page.
        set(&base, 0..=COPY_CHUNK, b"at the fork tid").unwrap();
        let vfs = MemVfs::new();
        let open = || {
            base.fork_in(vfs.clone(), SystemClock, Options::default())
                .unwrap()
        };
        let store = open();
        let writer = Arc::clone(&base);
        PAGE_COPIED.set(Some(Box::new(move || {
            set(&writer, [COPY_CHUNK], b"after the fork tid").unwrap();
        })));
        let written = set(&store, [0], b"of the fork");
        assert!(PAGE_COPIED.take().is_none(), "the copy has one page");
        assert!(matches!(written, Err(ZoeError::Fork(_))), "{written:?}");
        drop(store);

        let store = open();
        let overlay = store.backend.overlay().unwrap();
        let rows = overlay
            .kv_rows(Flavour::Durable, Unbounded, Unbounded, 1)
            .unwrap();
        assert!(rows.is_empty(), "the overlay holds a row of the copy");
        let read = store.kv_get(Flavour::Durable, NAME, &key(COPY_CHUNK));
        assert!(matches!(read, Err(ZoeError::Fork(_))), "{read:?}");
    }

    fn store() -> Arc<Store> {
        Arc::new(Store::open_vfs(MemVfs::new()).unwrap())
    }

    fn fork_of(base: &Store) -> Arc<Store> {
        let fork = base.fork_in(MemVfs::new(), SystemClock, Options::default());
        Arc::new(fork.unwrap())
    }

    /// Commit `value` for each key of `keys` in the namespace `name`, or
    /// the removal of the key.
    fn write(store: &Store, flavour: Flavour, name: &str, keys: &[u8], value: Option<&[u8]>) {
        let ttl = (flavour == Flavour::Ephemeral).then_some(Duration::from_secs(3600));
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for key in keys.chunks(1) {
            match value {
                Some(value) => txn.kv_set(flavour, name, key, value, ttl),
                None => txn.kv_delete(flavour, name, key),
            }
            .unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
    }

    /// Return the keys of `NAME`, one byte each.
    fn keys(store: &Store, flavour: Flavour) -> Vec<u8> {
        let rows = store.kv_scan(flavour, NAME, None, None, 10).unwrap();
        rows.into_iter().flat_map(|(key, _)| key).collect()
    }

    #[test]
    fn a_read_of_a_row_gives_no_value_that_the_base_wrote_meanwhile() {
        at_each_level_read(|meanwhile| {
            let base = store();
            write(&base, Flavour::Durable, NAME, b"a", Some(b"at"));
            let store = fork_of(&base);
            let writer = Arc::clone(&base);
            meanwhile(Box::new(move || {
                write(&writer, Flavour::Durable, NAME, b"a", Some(b"after"));
            }));
            match store.kv_get(Flavour::Durable, NAME, b"a") {
                Ok(value) => assert_eq!(value.as_deref(), Some(&b"at"[..])),
                Err(error) => assert!(matches!(error, ZoeError::Fork(_)), "{error}"),
            }
        });
    }

    #[test]
    fn a_scan_gives_no_row_that_the_base_wrote_meanwhile() {
        // The first six rows of the base are the generation row and the
        // three keys of `m`, then the generation row and the first key of
        // `n`. The fork holds `m` with no key, so its first six rows end
        // after those of the base.
        const ROWS: usize = 6;
        at_each_level_read(|meanwhile| {
            let base = store();
            write(&base, Flavour::Durable, "m", b"abc", Some(b"at"));
            write(&base, Flavour::Durable, "n", b"abc", Some(b"at"));
            let store = fork_of(&base);
            write(&store, Flavour::Durable, "m", b"abc", None);
            let (at, _) = store.kv_durable_rows(None, ROWS).unwrap();
            assert_eq!(at.len(), 5);
            let writer = Arc::clone(&base);
            meanwhile(Box::new(move || {
                write(&writer, Flavour::Durable, "n", b"c", Some(b"after"));
            }));
            match store.kv_durable_rows(None, ROWS) {
                Ok((rows, _)) => assert_eq!(rows, at),
                Err(error) => assert!(matches!(error, ZoeError::Fork(_)), "{error}"),
            }
        });
    }

    #[test]
    fn a_scan_beside_the_first_write_of_the_fork_gives_every_row() {
        for flavour in [Flavour::Durable, Flavour::Ephemeral] {
            at_each_level_read(|meanwhile| {
                let base = store();
                write(&base, flavour, NAME, b"abc", Some(b"at"));
                let store = fork_of(&base);
                let writer = Arc::clone(&store);
                meanwhile(Box::new(move || {
                    write(&writer, flavour, NAME, b"d", Some(b"of the fork"));
                }));
                let keys = keys(&store, flavour);
                assert!(keys == b"abc" || keys == b"abcd", "{flavour:?}: {keys:?}");
            });
        }
    }

    #[test]
    fn a_copy_beside_the_first_write_of_the_fork_below_gets_every_row() {
        let flavour = Flavour::Ephemeral;
        at_each_level_read(|meanwhile| {
            let root = store();
            write(&root, flavour, NAME, b"abc", Some(b"at"));
            let base = fork_of(&root);
            let store = fork_of(&base);
            let writer = Arc::clone(&base);
            meanwhile(Box::new(move || {
                write(&writer, flavour, NAME, b"d", Some(b"of the base"));
            }));
            write(&store, flavour, NAME, b"e", Some(b"of the fork"));
            let keys = keys(&store, flavour);
            assert!(keys == b"abce" || keys == b"abcde", "{keys:?}");
        });
    }

    #[test]
    fn a_scan_gives_the_rows_of_an_overlay_without_their_generation_row() {
        let base = store();
        let store = fork_of(&base);
        let row = kv::DurableRow {
            name: NAME.to_owned(),
            key: b"a".to_vec(),
            payload: b"restored".to_vec(),
        };
        store.kv_restore_durable(&[row]).unwrap();
        assert_eq!(keys(&store, Flavour::Durable), b"a");
        let check = store.verify_kv().unwrap();
        assert_eq!(check.durable_keys, 1);
        assert_eq!(check.findings.len(), 1, "{:?}", check.findings);
    }

    #[test]
    fn a_scan_steps_over_a_namespace_that_only_the_overlay_can_read() {
        let flavour = Flavour::Durable;
        let root = store();
        write(&root, flavour, NAME, b"ab", Some(b"at"));
        write(&root, flavour, "registry", b"c", Some(b"at"));
        let base = fork_of(&root);
        let store = fork_of(&base);
        write(&store, flavour, NAME, b"b", Some(b"of the fork"));
        write(&root, flavour, NAME, b"a", Some(b"after"));
        let read = base.kv_get(flavour, NAME, b"a");
        assert!(matches!(read, Err(ZoeError::Fork(_))), "{read:?}");

        let (rows, _) = store.kv_durable_rows(None, 10).unwrap();
        let rows: Vec<_> = rows
            .iter()
            .filter(|row| !row.key.is_empty())
            .map(|row| (row.name.as_str(), &row.key[..], &row.payload[..]))
            .collect();
        assert_eq!(
            rows,
            [
                (NAME, &b"a"[..], &b"at"[..]),
                (NAME, b"b", b"of the fork"),
                ("registry", b"c", b"at"),
            ]
        );
        let check = store.verify_kv().unwrap();
        assert_eq!(check.durable_keys, 3);
        assert!(check.findings.is_empty(), "{:?}", check.findings);

        // The overlay does not hold this namespace.
        write(&root, flavour, "registry", b"c", Some(b"after"));
        let read = store.kv_durable_rows(None, 10);
        assert!(matches!(read, Err(ZoeError::Fork(_))), "{read:?}");
    }

    const CATALOG: Oid = Oid(7);
    const KIND: &str = "preview";

    /// Commit a text and a record in one transaction. Return the oid and
    /// the tid.
    fn text_and_record(store: &Store) -> (Oid, Tid) {
        let oid = store.new_oid().unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, b"a record").unwrap();
        txn.text_set(CATALOG, "title", 1, "en", "a b c d", Tid(1))
            .unwrap();
        txn.vote().unwrap();
        (oid, txn.finish().unwrap())
    }

    /// Put `count` vectors, each of the value `count`, for the text of
    /// `text_and_record`.
    fn put_vectors(store: &Store, tid: Tid, count: u32) {
        let vector = [count as f32];
        let passages: Vec<Passage<'_>> = (0..count)
            .map(|n| Passage {
                start: 2 * n,
                end: 2 * n + 1,
                vector: &vector,
            })
            .collect();
        store
            .vector_put(
                CATALOG,
                "title",
                1,
                tid,
                "a model",
                &passages,
                Encoding::Float32,
            )
            .unwrap();
    }

    /// Check that `vectors` is one put of `put_vectors`, and return its
    /// count.
    fn whole(vectors: &[crate::Vector]) -> usize {
        for vector in vectors {
            assert_eq!(vector.components.to_f32(), [vectors.len() as f32]);
        }
        vectors.len()
    }

    #[test]
    fn a_read_of_vectors_beside_a_write_of_the_fork_gives_one_put() {
        // The vectors of the fork before the read and after the write in
        // the middle of the read.
        for (before, after) in [(None, Some(3)), (Some(3), None), (Some(3), Some(1))] {
            for as_of in [false, true] {
                at_each_level_read(|meanwhile| {
                    let base = store();
                    let (_, tid) = text_and_record(&base);
                    put_vectors(&base, tid, 2);
                    let store = fork_of(&base);
                    if let Some(count) = before {
                        put_vectors(&store, tid, count);
                    }
                    let writer = Arc::clone(&store);
                    meanwhile(Box::new(move || match after {
                        Some(count) => put_vectors(&writer, tid, count),
                        None => {
                            writer.vector_drop(CATALOG, &[], &[], None, 10).unwrap();
                        }
                    }));
                    let mut found = Vec::new();
                    if as_of {
                        store
                            .vectors_as_of(CATALOG, "title", "a model", Tid::MAX, |live| {
                                found.push(whole(&live.vectors));
                            })
                            .unwrap();
                    } else {
                        let vectors = store.vectors(CATALOG, "title", 1, tid, "a model");
                        found.push(whole(&vectors.unwrap()));
                    }
                    let counts = [before.unwrap_or(2), after.unwrap_or(2)];
                    assert_eq!(found.len(), 1);
                    assert!(counts.contains(&(found[0] as u32)), "{found:?} {counts:?}");
                });
            }
        }
    }

    /// Return a value of `parts` parts.
    fn value(parts: usize) -> Vec<u8> {
        vec![parts as u8; parts * outbox::PART_LEN]
    }

    fn derive(store: &Store, oid: Oid, tid: Tid, name: &str, parts: usize) {
        store
            .derivation_put(oid, tid, KIND, name, &value(parts), None)
            .unwrap();
    }

    #[test]
    fn a_read_of_a_derivation_beside_a_write_of_the_fork_gives_one_value() {
        // The parts of the value of the fork before the read and after the
        // write in the middle of the read.
        for (before, after) in [(None, Some(3)), (Some(3), None), (Some(3), Some(1))] {
            for list in [false, true] {
                at_each_level_read(|meanwhile| {
                    let base = store();
                    let (oid, tid) = text_and_record(&base);
                    derive(&base, oid, tid, "small", 2);
                    let store = fork_of(&base);
                    if let Some(parts) = before {
                        derive(&store, oid, tid, "small", parts);
                    }
                    let writer = Arc::clone(&store);
                    meanwhile(Box::new(move || match after {
                        Some(parts) => derive(&writer, oid, tid, "small", parts),
                        None => writer.derivation_delete(oid, tid, KIND, "small").unwrap(),
                    }));
                    let lengths: Vec<usize> = if list {
                        let found = store.derivation_list(oid, KIND).unwrap();
                        found.iter().map(|found| found.length as usize).collect()
                    } else {
                        let found = store.derivation_get(oid, tid, KIND, "small").unwrap();
                        found.iter().map(Vec::len).collect()
                    };
                    let either = [before.unwrap_or(2), after.unwrap_or(2)];
                    let either = either.map(|parts| parts * outbox::PART_LEN);
                    assert_eq!(lengths.len(), 1);
                    assert!(either.contains(&lengths[0]), "{lengths:?} {either:?}");
                });
            }
        }
    }

    #[test]
    fn a_scan_of_the_parts_in_pages_gives_the_rows_of_a_scan_without_a_limit() {
        let base = store();
        let (oid, tid) = text_and_record(&base);
        for (name, parts) in [("a", 3), ("b", 2), ("c", 1)] {
            derive(&base, oid, tid, name, parts);
        }
        let store = fork_of(&base);
        let mut txn = base.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, tid, b"a record after the fork tid").unwrap();
        txn.vote().unwrap();
        let later = txn.finish().unwrap();
        derive(&base, oid, later, "a", 3);
        for (name, parts) in [("a", 1), ("c", 3), ("d", 2)] {
            derive(&store, oid, tid, name, parts);
        }

        let key = |name: &str, part: u32| {
            outbox::derivation_key(outbox::DerivationKey {
                oid,
                tid,
                kind: KIND,
                name,
                part,
            })
            .unwrap()
        };
        let expected: Vec<Bytes> = [("a", 1), ("b", 2), ("c", 3), ("d", 2)]
            .into_iter()
            .flat_map(|(name, parts)| (0..parts).map(move |part| (name, part)))
            .map(|(name, part)| key(name, part))
            .collect();
        let whole = store
            .backend
            .derivation_rows(Unbounded, Unbounded, false, usize::MAX)
            .unwrap();
        let found: Vec<&Bytes> = whole.iter().map(|(key, _)| key).collect();
        assert_eq!(found, expected.iter().collect::<Vec<_>>());
        for reverse in [false, true] {
            for limit in 1..=whole.len() + 1 {
                let mut rows = Rows::new();
                loop {
                    let last = rows.last().map(|(key, _)| Excluded(key.clone()));
                    let last = last.unwrap_or(Unbounded);
                    let (from, to) = match reverse {
                        true => (Unbounded, as_slice(&last)),
                        false => (as_slice(&last), Unbounded),
                    };
                    let page = store.backend.derivation_rows(from, to, reverse, limit);
                    let page = page.unwrap();
                    let full = page.len() == limit;
                    rows.extend(page);
                    if !full {
                        break;
                    }
                }
                if reverse {
                    rows.reverse();
                }
                assert!(rows == whole, "limit {limit}, reverse {reverse}");
            }
        }
        // The overlay hides each part of a value that it holds, also a part
        // that its own value does not have.
        let hidden = key("a", 2);
        let at = Included(&hidden[..]);
        let rows = store.backend.derivation_rows(at, at, false, 1).unwrap();
        assert!(rows.is_empty());
    }
}
