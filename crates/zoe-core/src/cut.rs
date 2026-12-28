//! The return of an old leader: what its server reads of the store before
//! it opens it, and the cut of the commits that the new leader does not
//! hold (ADR 0075, section 5).
//!
//! The cut works on a closed store. A store that opens for writes folds the
//! old commits of its log at once, and gives its last tid to its readers,
//! its mirrors and its indexes. No reader ever sees a last tid go back.
//!
//! The steps of a cut after the tid E:
//!
//! 1. The checks. A refusal changes no row, no commit and no file.
//! 2. An intent file for the blobs of each commit after E.
//! 3. The fold of the commits up to E into the tables.
//! 4. **One backend write with a sync**: the row `standby` says that the
//!    store is not whole, the row `terms` holds the terms of the new
//!    leader, and what the tables derived from the commits after E goes.
//!    From here on, the store holds no commit after E: an open drops the
//!    log of a store that is not whole (`drop_unfolded`).
//! 5. The removal of the segments that hold the commits after E.
//! 6. The row `standby` says that the store is whole.
//!
//! So a crash before step 4 leaves the old leader with each of its commits,
//! and a crash after it a standby that ends at E. A crash between step 4
//! and step 6 leaves a standby that is not whole: the next catch-up from
//! its leader makes it whole.
//!
//! A row outside the log can name a commit after E, or come from a write
//! that no commit made:
//!
//! | Row | What the cut does |
//! | --- | --- |
//! | a derivation or a vector of a commit after E | removes it: its record or its text is gone |
//! | the position of a consumer after E | sets it to E, else the consumer misses the next messages |
//! | the end of a sequence | keeps it: the values between are a gap |
//! | the watermark, the kept revisions and the windows of a pack | keeps them: a pack folds the log up to its tid first, so its tid is at or before E |
//! | the marks | nothing: a mark is a write of its commit, in the log |
//! | the rows that a sweep removed | nothing: they were expired, or read by each consumer |
//!
//! The next oid, the object count and the count of the stored bytes come
//! from the tables and the log, so they go back by themselves. A direct
//! batch is in the tables, so a store with one after E is refused: it needs
//! a new copy.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::backend::{Backend, WriteTxn};
use crate::blob::BlobStore;
use crate::crypt::Given;
use crate::error::{Result, ZoeError};
use crate::format::Frames;
use crate::format::outbox::encode_consumer;
use crate::format::pair::{Identity, PairRows, Standby, Term};
use crate::outbox;
use crate::redb::RedbBackend;
use crate::store::{DATABASE, Options, Relocation, Store, blob_dir, in_folder, relocation};
use crate::types::Tid;
use crate::vfs::{Dir, OsVfs, Vfs};
use crate::wal::Tail;

/// What a closed store holds, as the two servers of a pair compare it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Standing {
    /// The identity of the store.
    pub identity: Identity,
    /// The terms of the store, in rising order.
    pub terms: Vec<Term>,
    /// The state of a standby, or `None` for a store that led last.
    pub standby: Option<Standby>,
    /// The last tid that a standby confirmed, when the store acknowledged
    /// alone after it.
    pub solo: Option<Tid>,
    /// The last tid of the store.
    pub last: Tid,
    /// The last tid of its tables. The commits after it are in the log
    /// only, so a cut can remove them.
    pub folded: Tid,
    /// The tid of its last pack.
    pub watermark: Tid,
}

/// A store that no thread uses: its tables, and the commits that only its
/// log holds. The backend closes before the lock of the directory goes.
struct Closed {
    backend: RedbBackend,
    pair: PairRows,
    tail: Tail,
    blob_dir: Arc<dyn Dir>,
    dir: Arc<dyn Dir>,
}

impl Store {
    /// Return what the store in the directory `dir` holds, without an open
    /// of the store. `options` gives its key and its page cache.
    ///
    /// The call takes the lock of the store, and repairs a database that a
    /// crash left open. It writes nothing else: it folds no commit and
    /// removes no leftover. A directory without a store fails with an I/O
    /// error of the kind `NotFound`, and a fork with `Unsupported`.
    pub fn standing(dir: impl AsRef<Path>, options: &Options) -> Result<Standing> {
        Closed::open_at(dir.as_ref(), options)?.standing()
    }

    /// Return what the store in `vfs` holds, as `standing` does.
    pub fn standing_in<V: Vfs>(vfs: V, options: &Options) -> Result<Standing> {
        Closed::open(vfs, options, None)?.standing()
    }

    /// Remove the commits after `after` from the store in the directory
    /// `dir`, and make the store a standby of the leader whose terms are
    /// `terms`. Then `Options::open_standby` opens it, and it ends at
    /// `after`. With the last tid of the store, the call removes nothing
    /// and only makes it a standby.
    ///
    /// The caller knows that no client saw the commits, and that the leader
    /// holds the transaction `after`. The call fails with `Protocol` and
    /// changes nothing in these cases:
    ///
    /// - The store has the row `solo` and a commit after `after`: clients
    ///   saw commits that no standby confirmed.
    /// - Its tables hold a commit after `after`: it needs a new copy.
    /// - It does not hold the transaction `after`.
    /// - Its terms do not start `terms`, or the first term after them
    ///   started before `after`.
    /// - It led in the last term of `terms`: it follows no other leader of
    ///   that term.
    ///
    /// A crash leaves the store of before or a standby that ends at
    /// `after`. The next writer open removes the blob files of the commits.
    /// The module `cut` gives the steps.
    pub fn cut(dir: impl AsRef<Path>, options: &Options, after: Tid, terms: &[Term]) -> Result<()> {
        Closed::open_at(dir.as_ref(), options)?.cut(after, terms, options.write_log.slice_bytes)
    }

    /// Cut the store in `vfs`, as `cut` does.
    pub fn cut_in<V: Vfs>(vfs: V, options: &Options, after: Tid, terms: &[Term]) -> Result<()> {
        Closed::open(vfs, options, None)?.cut(after, terms, options.write_log.slice_bytes)
    }

    /// Tell if `tid` is in the past of the store: the store holds that
    /// transaction, or a pack can have removed it. The tid of a commit that
    /// a cut removed is not, also when the store has later commits.
    ///
    /// A file beside the store that holds the commits up to a tid, such as a
    /// text index, checks its tid with this when it opens. A comparison
    /// with the last tid does not find a commit that a cut removed. A fork
    /// is never cut: each tid up to its last one passes.
    pub fn has_passed(&self, tid: Tid) -> Result<bool> {
        if tid > self.last_transaction() {
            return Ok(false);
        }
        if self.fork_info().is_some() || tid <= self.backend.pack_watermark()? {
            return Ok(true);
        }
        Ok(self.backend.iter_txns(tid, tid).next().is_some())
    }
}

impl Closed {
    fn open_at(dir: &Path, options: &Options) -> Result<Self> {
        let vfs = OsVfs::existing(dir, DATABASE)?;
        let relocated = relocation(options, |parent: PathBuf| {
            Ok(Box::new(OsVfs::unlocked(&parent)?))
        })?;
        Self::open(vfs, options, relocated)
    }

    fn open<V: Vfs>(vfs: V, options: &Options, relocated: Relocation) -> Result<Self> {
        if !vfs.exists(DATABASE)? {
            let text = "no store in the directory";
            return Err(ZoeError::Io(io::Error::new(io::ErrorKind::NotFound, text)));
        }
        let mut builder = redb::Builder::new();
        if let Some(bytes) = options.cache_size {
            builder.set_cache_size(bytes);
        }
        let db = builder
            .create_with_backend(vfs.open(DATABASE)?)
            .map_err(|e| ZoeError::Backend(Box::new(e)))?;
        let key = options
            .encryption_key
            .as_ref()
            .map_or(Given::Nothing, Given::Key);
        let backend = RedbBackend::open(db, key).map_err(|e| in_folder(&vfs.path(""), e))?;
        if backend.fork_rows().is_some() {
            return Err(ZoeError::Unsupported("a fork has no standby"));
        }
        let dir: Arc<dyn Dir> = Arc::new(vfs);
        Ok(Self {
            pair: backend.pair_rows()?,
            tail: Tail::read(&*dir, backend.last_tid(), backend.frames())?,
            backend,
            blob_dir: blob_dir(&dir, relocated),
            dir,
        })
    }

    /// Return the last tid of the store. The log of a store that is not
    /// whole does not count.
    fn last(&self) -> Tid {
        match self.pair.standby {
            Some(Standby::Copying) => self.backend.last_tid(),
            _ => self.tail.last(),
        }
    }

    fn standing(self) -> Result<Standing> {
        Ok(Standing {
            last: self.last(),
            folded: self.backend.last_tid(),
            watermark: self.backend.pack_watermark()?,
            identity: self.pair.identity,
            terms: self.pair.terms,
            standby: self.pair.standby,
            solo: self.pair.solo,
        })
    }

    /// Check that the store can end at `after` and follow the leader whose
    /// terms are `terms`.
    fn check(&self, after: Tid, terms: &[Term]) -> Result<()> {
        let refuse = |rule| Err(ZoeError::Protocol(rule));
        let folded = self.backend.last_tid();
        let last = self.last();
        if self.pair.solo.is_some() && last > after {
            return refuse("the store acknowledged commits alone, and clients can have seen them");
        }
        if folded > after {
            return refuse("the tables of the store hold a commit after the cut");
        }
        if after != folded && !(after <= last && self.tail.holds(after)) {
            return refuse("the store does not hold the last transaction before the cut");
        }
        let Some(new) = terms.strip_prefix(&self.pair.terms[..]) else {
            return refuse("the leader does not hold each term of the store");
        };
        match new.first() {
            Some(term) if term.before < after => {
                refuse("the leader does not hold the last transaction before the cut")
            }
            None if self.pair.standby.is_none() => {
                refuse("the store led in the last term of the leader")
            }
            _ => Ok(()),
        }
    }

    fn cut(mut self, after: Tid, terms: &[Term], slice_bytes: u64) -> Result<()> {
        self.check(after, terms)?;
        let mut rows = PairRows {
            identity: self.pair.identity,
            terms: terms.to_vec(),
            standby: Some(self.pair.standby.unwrap_or(Standby::Complete)),
            solo: None,
        };
        if !rows.terms_rise() {
            return Err(ZoeError::Protocol("the terms do not rise"));
        }
        if self.last() > after {
            let state = rows.standby.replace(Standby::Copying);
            let blobs = self.tail.blobs().split_off(&Tid(after.0 + 1));
            self.blobs().intend_drop(&self.backend, &blobs)?;
            self.tail.fold(&self.backend, after, slice_bytes)?;
            self.write(&rows, |write, tail, frames| {
                lower_consumers(write, frames, after)?;
                tail.remove_derived(write)
            })?;
            self.tail.remove(&*self.dir)?;
            rows.standby = state;
        }
        self.write(&rows, |_, _, _| Ok(()))
    }

    /// Return the blob store of the store. Its drop releases the lock on
    /// the blob directory.
    fn blobs(&self) -> BlobStore {
        blobs_of(&self.backend, &self.pair, &self.blob_dir)
    }

    /// Write the rows of `rows` that changed, and what `more` stages, in
    /// one backend write with a sync.
    fn write(
        &mut self,
        rows: &PairRows,
        more: impl FnOnce(&mut dyn WriteTxn, &Tail, &Frames) -> Result<()>,
    ) -> Result<()> {
        let mut write = self.backend.begin_write()?;
        for (row, value) in rows.changes_from(&self.pair) {
            write.put_pair_row(row, value.as_deref())?;
        }
        more(&mut *write, &self.tail, self.backend.frames())?;
        write.commit()?;
        self.pair = rows.clone();
        Ok(())
    }
}

/// Return the blob store of the store of `backend` and `pair` in
/// `blob_dir`.
fn blobs_of(backend: &RedbBackend, pair: &PairRows, blob_dir: &Arc<dyn Dir>) -> BlobStore {
    BlobStore::new_in(
        Arc::clone(blob_dir),
        backend.frames().clone(),
        pair.identity,
    )
}

/// Set the position of each consumer after `after` to `after`. A row that
/// does not read stays as it is, as the evidence of a damage.
fn lower_consumers(write: &mut dyn WriteTxn, frames: &Frames, after: Tid) -> Result<()> {
    for (key, frame) in write.consumers()? {
        if let Ok((position, state)) = outbox::decode_row(&key, &frame, frames)
            && position > after
        {
            write.put_consumer(&key, &encode_consumer(after, state))?;
        }
    }
    Ok(())
}

/// Remove the commits that only the log of a store holds, for the open of a
/// store that is not whole: a copy goes into the tables, and a cut that a
/// crash stopped left the commits that it removes. `backend` and `pair` are
/// the tables of the store and its rows.
///
/// The recovery of the blob directory in the same open then removes their
/// blob files.
pub(crate) fn drop_unfolded(
    backend: &RedbBackend,
    pair: &PairRows,
    dir: &dyn Dir,
    blob_dir: &Arc<dyn Dir>,
) -> Result<()> {
    let folded = backend.last_tid();
    let tail = Tail::read(dir, folded, backend.frames())?;
    if tail.last() == folded {
        return Ok(());
    }
    tracing::info!(
        after = folded.0,
        last = tail.last().0,
        "the store is not whole: the open removes the commits that only its log holds"
    );
    blobs_of(backend, pair, blob_dir).intend_drop(backend, &tail.blobs())?;
    tail.remove(dir)
}
