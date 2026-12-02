//! Forks: an overlay store over a base store at a fixed tid.
//!
//! This module is the prototype of a spike. A fork is a store folder of
//! its own, the overlay, whose `meta` names its base and its fork tid. A
//! read through the fork reads the overlay first, then the base as of the
//! fork tid. A write goes to the overlay. The fork never writes a byte of
//! its base.
//!
//! The key spaces with history (`records`, `blobs`, `txns`, `txn_oids`,
//! `text_deltas`, `text_txn`) read the base up to the fork tid. A sequence
//! gives the larger end of the overlay and of the base. A KV namespace is
//! the base's until the fork writes it: the first write of a namespace in
//! the fork copies the rows of the base into the overlay, in the backend
//! write of that commit, and from then on the overlay holds the whole
//! namespace. A durable namespace of the base whose generation is after
//! the fork tid cannot be read as of the fork tid: a read of it fails.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use xxhash_rust::xxh3::Xxh3;

use crate::backend::{
    Backend, BatchPlan, BeforeSync, BlobRecord, Bytes, Framed, NewPayload, NewRecord, Record,
    RecordEncoding, RecordMeta, TxnIter, TxnMeta, TxnRecords, WriteTxn,
};
use crate::commit::Observer;
use crate::error::{Result, ZoeError};
use crate::format::{self, KeySpace};
use crate::kv::{Flavour, Swept};
use crate::pack::PackCap;
use crate::store::Opened;
use crate::types::{Oid, Tid};

/// The `meta` row that names the base: the path of its folder, UTF-8.
pub(crate) const FORK_BASE: &str = "fork_base";
/// The `meta` row of the fork tid: 8 bytes big-endian.
pub(crate) const FORK_TID: &str = "fork_tid";
/// The `meta` row of the proof of the base: the xxh3-64 hash of the
/// transaction row of the base at the fork tid, 8 bytes big-endian.
pub(crate) const FORK_BASE_TXN: &str = "fork_base_txn";
/// The `meta` row of the branch id of the overlay: 8 bytes big-endian.
pub(crate) const FORK_BRANCH: &str = "fork_branch";
/// The `meta` row of the blob directory of the base, UTF-8, when it is
/// not `blobs` in the folder of the base.
pub(crate) const FORK_BASE_BLOB_DIR: &str = "fork_base_blob_dir";

/// The rows of `meta` that make a store folder a fork.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ForkRows {
    pub(crate) base: PathBuf,
    pub(crate) tid: Tid,
    pub(crate) base_txn: u64,
    pub(crate) branch: u32,
    pub(crate) base_blob_dir: Option<PathBuf>,
}

impl ForkRows {
    /// Read the fork rows from `read`, a reader of `meta` rows. Return
    /// `None` for a store that is not a fork.
    pub(crate) fn read(read: impl Fn(&str) -> Result<Option<Vec<u8>>>) -> Result<Option<Self>> {
        let Some(base) = read(FORK_BASE)? else {
            return Ok(None);
        };
        let text = |bytes: Vec<u8>| {
            String::from_utf8(bytes)
                .map(PathBuf::from)
                .map_err(|_| ZoeError::Format("a fork row is not UTF-8".to_owned()))
        };
        let number = |key: &str| -> Result<u64> {
            read(key)?
                .as_deref()
                .and_then(format::decode_u64)
                .ok_or_else(|| ZoeError::Format(format!("the fork row {key} is missing")))
        };
        Ok(Some(Self {
            base: text(base)?,
            tid: Tid(number(FORK_TID)?),
            base_txn: number(FORK_BASE_TXN)?,
            branch: u32::try_from(number(FORK_BRANCH)?)
                .map_err(|_| ZoeError::Format("the branch id is too large".to_owned()))?,
            base_blob_dir: read(FORK_BASE_BLOB_DIR)?.map(text).transpose()?,
        }))
    }

    /// Return the rows to write into `meta`.
    pub(crate) fn encode(&self) -> Vec<(&'static str, Vec<u8>)> {
        let mut rows = vec![
            (
                FORK_BASE,
                self.base.to_string_lossy().into_owned().into_bytes(),
            ),
            (FORK_TID, format::encode_u64(self.tid.0).to_vec()),
            (FORK_BASE_TXN, format::encode_u64(self.base_txn).to_vec()),
            (
                FORK_BRANCH,
                format::encode_u64(u64::from(self.branch)).to_vec(),
            ),
        ];
        if let Some(dir) = &self.base_blob_dir {
            rows.push((
                FORK_BASE_BLOB_DIR,
                dir.to_string_lossy().into_owned().into_bytes(),
            ));
        }
        rows
    }
}

/// Return the proof of a transaction row: the xxh3-64 hash of its tid, its
/// user, its description and its extension, each with its length. Pack
/// changes the oid count of a row, so the proof leaves it out.
pub(crate) fn txn_proof(meta: &TxnMeta) -> u64 {
    let mut hasher = Xxh3::new();
    hasher.update(&meta.tid.0.to_be_bytes());
    for field in [&meta.user, &meta.description, &meta.extension] {
        hasher.update(&(field.len() as u64).to_be_bytes());
        hasher.update(field);
    }
    hasher.digest()
}

/// The base of a fork, as the opened store of the fork holds it: the fork
/// tid, the opened base and, for a base that this process holds open, the
/// cap of its packs.
pub(crate) struct ForkLink {
    pub(crate) tid: Tid,
    pub(crate) base: Arc<Opened>,
    pub(crate) _cap: Option<PackCap>,
}

/// The backend of a fork: the overlay, and the base read as of the fork
/// tid.
pub(crate) struct ForkBackend {
    overlay: Box<dyn Backend>,
    base: Arc<Opened>,
    /// The fork tid.
    tid: Tid,
    /// The pack watermark of the base at the open. It is at or before the
    /// fork tid.
    base_watermark: Tid,
}

impl ForkBackend {
    pub(crate) fn new(overlay: Box<dyn Backend>, base: Arc<Opened>, tid: Tid) -> Result<Self> {
        let base_watermark = base.pack_watermark()?;
        if base_watermark > tid {
            return Err(ZoeError::Format(format!(
                "the base was packed at {base_watermark:?}, after the fork tid {tid:?}"
            )));
        }
        Ok(Self {
            overlay,
            base,
            tid,
            base_watermark,
        })
    }

    fn base(&self) -> &dyn Backend {
        &**self.base
    }

    /// Return the bound of a read of the base: the tid after the fork tid.
    /// A read before it reads only records at or before the fork tid.
    fn bound(&self) -> Tid {
        Tid(self.tid.0.saturating_add(1))
    }

    /// Tell if the overlay holds the namespace of `row` of `flavour`. The
    /// overlay holds a durable namespace when it has its generation row,
    /// and an ephemeral namespace when it has its row with the empty key.
    fn owns(&self, flavour: Flavour, row: &[u8]) -> Result<bool> {
        let Some((name, _)) = format::split_kv_key(row) else {
            return Ok(false);
        };
        let marker = format::kv_key(name, b"");
        Ok(self.overlay.kv_row(flavour, &marker)?.is_some())
    }

    /// Fail when the durable namespace of `row` of the base changed after
    /// the fork tid: its rows are then not the rows at the fork tid.
    fn check_generation(&self, row: &[u8]) -> Result<()> {
        let Some((name, _)) = format::split_kv_key(row) else {
            return Ok(());
        };
        let marker = format::kv_key(name, b"");
        let Some(bytes) = self.base().kv_row(Flavour::Durable, &marker)? else {
            return Ok(());
        };
        let generation = format::decode_frame(KeySpace::KvDurable, &marker, &bytes)
            .ok()
            .and_then(|frame| format::decode_kv_generation(&frame.data).ok())
            .ok_or_else(|| ZoeError::CorruptKv {
                flavour: Flavour::Durable,
                name: String::from_utf8_lossy(name).into_owned(),
                key_len: 0,
            })?;
        if generation > self.tid {
            return Err(ZoeError::Format(format!(
                "the durable namespace {} of the base changed at {generation:?}, after the fork tid {:?}",
                String::from_utf8_lossy(name),
                self.tid
            )));
        }
        Ok(())
    }

    /// Return the newest version of `oid` in the base as of the fork tid,
    /// for the oids from `from`.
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

    /// Copy the namespace `name` of `flavour` of the base into `write`, as
    /// the first write of the namespace in the fork, and write the marker of
    /// an ephemeral namespace.
    fn copy_namespace(
        &self,
        write: &mut dyn WriteTxn,
        flavour: Flavour,
        name: &[u8],
    ) -> Result<()> {
        let start = format::kv_key(name, b"");
        let end = namespace_end(name);
        if flavour == Flavour::Durable {
            self.check_generation(&start)?;
        }
        let mut from = Excluded(start.clone());
        loop {
            let rows = self
                .base()
                .kv_rows(flavour, as_slice(&from), as_slice(&end), 256)?;
            let Some((last, _)) = rows.last() else { break };
            from = Excluded(last.clone());
            let full = rows.len() == 256;
            for (row, bytes) in rows {
                let frame = format::decode_frame(flavour.space(), &row, &bytes).map_err(|_| {
                    ZoeError::CorruptKv {
                        flavour,
                        name: String::from_utf8_lossy(name).into_owned(),
                        key_len: row.len(),
                    }
                })?;
                write.put_kv(flavour, &row, &frame.data)?;
                if flavour == Flavour::Ephemeral {
                    let (expiry, _) = format::decode_kv_ephemeral(&frame.data).map_err(|_| {
                        ZoeError::CorruptKv {
                            flavour,
                            name: String::from_utf8_lossy(name).into_owned(),
                            key_len: row.len(),
                        }
                    })?;
                    write.put_kv_expiry(&format::kv_expiry_key(expiry, &row))?;
                }
            }
            if !full {
                break;
            }
        }
        if flavour == Flavour::Ephemeral {
            write.put_kv(flavour, &start, &format::encode_kv_ephemeral(u64::MAX, b""))?;
        }
        Ok(())
    }
}

/// Return the bound after the last row of the namespace `name`.
fn namespace_end(name: &[u8]) -> Bound<Vec<u8>> {
    // The rows of the namespace start with its length and its name.
    // A key of the namespace can be any bytes, so take the name prefix
    // with its last byte raised.
    let mut end = format::kv_key(name, b"");
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return Excluded(end);
        }
    }
    Unbounded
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

/// The write of a commit batch of a fork. The first write of a namespace
/// copies the namespace of the base first.
struct ForkWrite<'a> {
    inner: Box<dyn WriteTxn + 'a>,
    fork: &'a ForkBackend,
    /// The namespaces that this write copied or found in the overlay.
    owned: BTreeSet<(u8, Vec<u8>)>,
}

impl ForkWrite<'_> {
    fn own(&mut self, flavour: Flavour, row: &[u8]) -> Result<()> {
        let Some((name, _)) = format::split_kv_key(row) else {
            return Ok(());
        };
        let key = (flavour.space().tag(), name.to_vec());
        if self.owned.contains(&key) {
            return Ok(());
        }
        if !self.fork.owns(flavour, row)? {
            self.fork.copy_namespace(&mut *self.inner, flavour, name)?;
        }
        self.owned.insert(key);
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
        new: &mut dyn Iterator<Item = Result<NewRecord<'_>>>,
    ) -> Result<()> {
        self.inner.put_records(tid, new)
    }
    fn put_payloads(
        &mut self,
        tid: Tid,
        new: &mut dyn Iterator<Item = Result<NewPayload<'_>>>,
    ) -> Result<()> {
        self.inner.put_payloads(tid, new)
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

    fn has_blobs(&self) -> Result<bool> {
        Ok(self.overlay.has_blobs()? || self.base().has_blobs()?)
    }

    fn last_tid(&self) -> Tid {
        self.overlay.last_tid().max(self.tid)
    }

    fn begin_write(&self) -> Result<Box<dyn WriteTxn + '_>> {
        Ok(Box::new(ForkWrite {
            inner: self.overlay.begin_write()?,
            fork: self,
            owned: BTreeSet::new(),
        }))
    }

    fn begin_batch(&self, plan: &BatchPlan) -> Result<Box<dyn WriteTxn + '_>> {
        Ok(Box::new(ForkWrite {
            inner: self.overlay.begin_batch(plan)?,
            fork: self,
            owned: BTreeSet::new(),
        }))
    }

    fn fold(&self, tid: Tid) -> Result<()> {
        self.overlay.fold(tid)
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

    fn txns_before(&self, before: Tid, limit: usize) -> Result<Vec<TxnMeta>> {
        let mut out = if before > self.bound() {
            self.overlay.txns_before(before, limit)?
        } else {
            Vec::new()
        };
        // The overlay holds no row at or before the fork tid.
        out.retain(|row| row.tid > self.tid);
        if out.len() < limit {
            out.extend(
                self.base()
                    .txns_before(before.min(self.bound()), limit - out.len())?,
            );
        }
        Ok(out)
    }

    fn load_before_next(&self, oid: Oid, tid: Tid) -> Result<(Option<Record>, Option<Tid>)> {
        if tid > self.bound() {
            let (record, next) = self.overlay.load_before_next(oid, tid)?;
            let record = match record {
                Some(record) => Some(record),
                None => self.base().load_before(oid, self.bound())?,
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
            tids.extend(self.overlay.indexed_tids(
                from.max(self.bound()),
                to,
                limit - tids.len(),
            )?);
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

    fn pack_watermark(&self) -> Result<Tid> {
        Ok(self.overlay.pack_watermark()?.max(self.base_watermark))
    }

    fn object_count(&self) -> Option<u64> {
        self.overlay.object_count()
    }

    fn record_keys(&self, from: Oid, limit: usize) -> Result<Vec<(Oid, Tid)>> {
        let base = self.base().record_keys(from, limit)?;
        let overlay = self.overlay.record_keys(from, limit)?;
        // Each list holds every key of the oids that it reaches, but the
        // last list may stop before the other. Keep the oids that both
        // lists reach.
        let end = |keys: &Vec<(Oid, Tid)>| {
            if keys.len() >= limit {
                keys.last().map(|&(oid, _)| oid)
            } else {
                None
            }
        };
        let stop = match (end(&base), end(&overlay)) {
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
        Ok(keys)
    }

    fn txn_records(&self, tid: Tid) -> Result<Option<TxnRecords>> {
        if tid <= self.tid {
            self.base().txn_records(tid)
        } else {
            self.overlay.txn_records(tid)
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

    fn overlay(&self) -> Option<&dyn Backend> {
        Some(&*self.overlay)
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
        if self.owns(flavour, row)? {
            return self.overlay.kv_row(flavour, row);
        }
        if flavour == Flavour::Durable {
            self.check_generation(row)?;
        }
        self.base().kv_row(flavour, row)
    }

    fn kv_rows(
        &self,
        flavour: Flavour,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        // The overlay holds only the namespaces that it owns, whole. The
        // base gives the rows of the other namespaces.
        let mut out = Vec::new();
        let mut overlay: VecDeque<(Bytes, Bytes)> = VecDeque::new();
        let mut base: VecDeque<(Bytes, Bytes)> = VecDeque::new();
        let (mut o_from, mut b_from) = (to_owned(from), to_owned(from));
        let (mut o_done, mut b_done) = (false, false);
        let mut owned: BTreeMap<Vec<u8>, bool> = BTreeMap::new();
        while out.len() < limit {
            if overlay.is_empty() && !o_done {
                let rows = self
                    .overlay
                    .kv_rows(flavour, as_slice(&o_from), to, limit)?;
                o_done = rows.len() < limit;
                if let Some((last, _)) = rows.last() {
                    o_from = Excluded(last.clone());
                }
                overlay.extend(rows);
            }
            if base.is_empty() && !b_done {
                let rows = self.base().kv_rows(flavour, as_slice(&b_from), to, limit)?;
                b_done = rows.len() < limit;
                if let Some((last, _)) = rows.last() {
                    b_from = Excluded(last.clone());
                }
                for (row, bytes) in rows {
                    let name = format::split_kv_key(&row)
                        .map(|(name, _)| name.to_vec())
                        .unwrap_or_default();
                    let own = match owned.get(&name) {
                        Some(&own) => own,
                        None => {
                            let own = self.owns(flavour, &row)?;
                            if !own && flavour == Flavour::Durable {
                                self.check_generation(&row)?;
                            }
                            owned.insert(name, own);
                            own
                        }
                    };
                    if !own {
                        base.push_back((row, bytes));
                    }
                }
                if base.is_empty() && !b_done {
                    continue;
                }
            }
            let take_overlay = match (overlay.front(), base.front()) {
                (Some(o), Some(b)) => o.0 <= b.0,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };
            if take_overlay {
                out.push(overlay.pop_front().unwrap());
            } else {
                out.push(base.pop_front().unwrap());
            }
        }
        Ok(out)
    }

    fn kv_expiry_has(&self, key: &[u8]) -> Result<bool> {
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
        self.base().text_newest(prefix, before.min(self.bound()))
    }

    fn text_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let mut rows: Vec<(Bytes, Bytes)> = self
            .base()
            .text_rows(from, to, limit)?
            .into_iter()
            .filter(|(key, _)| format::text::key_tid(key).is_some_and(|tid| tid <= self.tid))
            .collect();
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
        // A key of `text_txn` starts with its tid, so the keys of the base
        // come before the keys of the overlay.
        let split = self.bound().0.to_be_bytes();
        let mut keys = self
            .base()
            .text_txn_keys(from, Excluded(&split[..]), limit)?;
        if keys.len() < limit {
            let from = match from {
                Included(f) if f > &split[..] => Included(f),
                Excluded(f) if f >= &split[..] => Excluded(f),
                _ => Included(&split[..]),
            };
            keys.extend(self.overlay.text_txn_keys(from, to, limit - keys.len())?);
        }
        Ok(keys)
    }
}

/// Return the tid of the newest transaction of `base` at or before `at`,
/// and the proof of its row. A store without such a transaction gives
/// `Tid::ZERO` and the proof 0.
pub(crate) fn fork_point(base: &dyn Backend, at: Tid) -> Result<(Tid, u64)> {
    match base.txns_before(Tid(at.0.saturating_add(1)), 1)?.pop() {
        Some(row) => Ok((row.tid, txn_proof(&row))),
        None => Ok((Tid::ZERO, 0)),
    }
}

/// Return the object count of `base` as of `tid`: its count less the oids
/// whose first record is after `tid`. The cost grows with the commits after
/// `tid`, not with the base.
pub(crate) fn count_at(base: &dyn Backend, tid: Tid, count: u64) -> Result<u64> {
    let last = base.last_tid();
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

/// Check that `base` is still the base that `rows` name: the transaction
/// at the fork tid has the same proof, and no pack passed the fork tid.
pub(crate) fn check_base(base: &dyn Backend, rows: &ForkRows) -> Result<()> {
    let watermark = base.pack_watermark()?;
    if watermark > rows.tid {
        return Err(ZoeError::Format(format!(
            "{}: the base was packed at {watermark:?}, after the fork tid {:?}",
            rows.base.display(),
            rows.tid
        )));
    }
    let (tid, proof) = fork_point(base, rows.tid)?;
    if tid != rows.tid || proof != rows.base_txn {
        return Err(ZoeError::Format(format!(
            "{}: this store is not the base of the fork: its transaction at the fork tid {:?} differs",
            rows.base.display(),
            rows.tid
        )));
    }
    Ok(())
}

/// Return the path of the base that `rows` name, from the folder `fork` of
/// the fork: a relative path is taken from the folder of the fork.
pub(crate) fn base_path(fork: &Path, rows: &ForkRows) -> PathBuf {
    if rows.base.is_absolute() {
        rows.base.clone()
    } else {
        fork.join(&rows.base)
    }
}
