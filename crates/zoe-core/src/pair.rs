//! The identity of a store, and the rows of a pair of servers: their reads
//! and their writes (ADR 0075, section "What format 7 declares").
//! `format::pair` gives the rows.
//!
//! The store reads the rows once, at its open, and keeps them in memory.
//! Each write here is one backend write of its own under the commit
//! sequencer, with a sync. It writes only the rows that change. It folds
//! nothing, and waits at most for the slice of the fold that runs.
//!
//! The blob directory holds the identity too. A change of the identity
//! first removes that file, then writes the row, then writes the file
//! again (`BlobStore::change_identity`). So a crash leaves a missing file,
//! never the identity of before, and the next writer open writes it.

use std::sync::atomic::Ordering;

use crate::blob::IdentityChange;
use crate::error::{Result, ZoeError};
use crate::format::pair::{Identity, PairRows, Standby, Term};
use crate::lock;
use crate::store::Store;
use crate::types::Tid;

impl Store {
    /// Return the identity of the store. The identity of a fork is the one
    /// of its overlay.
    pub fn identity(&self) -> Identity {
        lock(&self.pair).identity
    }

    /// Return the terms of the store, in rising order. A store without a
    /// promotion has none.
    pub fn terms(&self) -> Vec<Term> {
        lock(&self.pair).terms.clone()
    }

    /// Return the state of the standby, or `None` for a store that is not a
    /// standby. A writer opens a standby only with
    /// `Options::open_standby`.
    pub fn standby(&self) -> Option<Standby> {
        lock(&self.pair).standby
    }

    /// Return the last tid that a standby confirmed, while the store
    /// acknowledges alone, else `None`.
    pub fn solo(&self) -> Option<Tid> {
        lock(&self.pair).solo
    }

    /// Give the store and its blob directory a new identity, and return it:
    /// the work of `zoe new-identity`. The other rows stay.
    ///
    /// An error after the write of the row leaves the blob directory
    /// without its file, which the next writer open writes.
    pub fn renew_identity(&self) -> Result<Identity> {
        let identity = Identity::random()?;
        self.write_pair(None, |rows, _| {
            rows.identity = identity;
            Ok(())
        })?;
        Ok(identity)
    }

    /// Make the store a standby in the state `state`, with the identity and
    /// the terms of its leader, in one write. The write removes the row
    /// `solo`. A store that waits for a standby stops to wait.
    ///
    /// A store takes another identity only while it holds no transaction,
    /// else the call fails with `Protocol`. So does a list of terms that
    /// does not rise.
    pub fn set_standby(&self, state: Standby, identity: Identity, terms: &[Term]) -> Result<()> {
        self.start_standby(state, identity, terms, None)
    }

    /// Make the store a standby, as `set_standby` does, and write
    /// `watermark` as its pack watermark in the same write. The caller
    /// gives one for a store without a transaction only: the copy that
    /// follows holds what the last pack of the leader kept.
    pub(crate) fn start_standby(
        &self,
        state: Standby,
        identity: Identity,
        terms: &[Term],
        watermark: Option<Tid>,
    ) -> Result<()> {
        self.write_pair(watermark, |rows, last| {
            if rows.identity != identity && last != Tid::ZERO {
                return Err(ZoeError::Protocol(
                    "a store that holds transactions takes no other identity",
                ));
            }
            *rows = PairRows {
                identity,
                terms: terms.to_vec(),
                standby: Some(state),
                solo: None,
            };
            Ok(())
        })
    }

    /// Start the term `term` in the store: add it after the last term, with
    /// the last tid of the store, and remove the row `standby`, in one
    /// write. Return the new term.
    ///
    /// A term that is not above the last one fails with `Protocol`, and so
    /// does a standby that is not whole: its first copy or a long catch-up
    /// did not end (`Store::apply`). A store that ends
    /// before the start of its last term fails with `Protocol` too: it does
    /// not hold each transaction of the terms before.
    pub fn promote(&self, term: u64) -> Result<Term> {
        self.start_term(term, false)
    }

    /// Start the term `term` in the store, as `promote` does, and write the
    /// row `solo` in the same write. Then the store waits for no standby:
    /// each commit that waits, and each later one, counts as confirmed.
    ///
    /// The one write matters. The new leader serves its clients at once, so
    /// a crash must not leave a store that leads and that does not say that
    /// it acknowledged alone. A store that has the row keeps its tid.
    pub fn promote_alone(&self, term: u64) -> Result<Term> {
        let started = self.start_term(term, true)?;
        self.go_alone()?;
        Ok(started)
    }

    fn start_term(&self, term: u64, alone: bool) -> Result<Term> {
        let mut started = Term {
            term,
            before: Tid::ZERO,
        };
        // The leader of a standby confirms what it published. The standby
        // holds each commit up to its last tid.
        let confirmed = match self.standby() {
            Some(_) => Tid::MAX,
            None => self.backend.confirmed(),
        };
        self.write_pair(None, |rows, last| {
            if rows.standby == Some(Standby::Copying) {
                return Err(ZoeError::Protocol(
                    "the standby does not hold each write of its leader yet",
                ));
            }
            started.before = last;
            rows.terms.push(started);
            rows.standby = None;
            if alone {
                rows.solo.get_or_insert(last.min(confirmed));
            }
            Ok(())
        })?;
        Ok(started)
    }

    /// Write the row `solo` with `confirmed`, the last tid that a standby
    /// confirmed, or remove the row for `None`. The leader calls it before
    /// it acknowledges alone, and when its standby has caught up.
    ///
    /// A tid after the last tid fails with `Protocol`, and so does a store
    /// that is a standby.
    pub fn set_solo(&self, confirmed: Option<Tid>) -> Result<()> {
        self.write_pair(None, |rows, last| {
            if rows.standby.is_some() {
                return Err(ZoeError::Protocol("a standby does not acknowledge alone"));
            }
            if confirmed > Some(last) {
                return Err(ZoeError::Protocol("a confirmed tid after the last tid"));
            }
            rows.solo = confirmed;
            Ok(())
        })
    }

    /// Write the row `solo` with the last tid, when a store of a pair is
    /// open outside the pair: a writer that holds no commit back, as a tool
    /// or a server without a peer is one. The first batch of commits calls
    /// it before its write. So the store says that the standby lacks its
    /// later commits, also after a crash. A store that never had a peer has
    /// no term, and writes nothing.
    ///
    /// A failed write leaves the store halted.
    pub(crate) fn leave_pair(&self) -> Result<()> {
        if !self.leaves_pair.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.write_pair(None, |rows, last| {
            // The rows can have changed since the open.
            if rows.standby.is_none() {
                rows.solo.get_or_insert(last);
            }
            Ok(())
        })?;
        self.leaves_pair.store(false, Ordering::Relaxed);
        Ok(())
    }

    /// Hide each later commit of a standby from its readers until `confirm`
    /// gives its tid: the leader published it then (ADR 0075, section 7). The
    /// commits that the store holds now stay visible. A write that cannot
    /// wait for that tid shows its commits, after it ended the readers
    /// (`Apply::ends_readers`).
    ///
    /// A standby that hides its commits already stays as it is. A store that
    /// is no standby fails with `Protocol`, and a halted store with
    /// `Halted`.
    pub fn await_leader(&self) -> Result<()> {
        let sequencer = self.lock_sequencer();
        let last = (*sequencer).ok_or(ZoeError::Halted)?;
        if self.standby().is_none() {
            return Err(ZoeError::Protocol("only a standby has a leader"));
        }
        if !self.awaits_standby() {
            self.backend.await_standby(last);
        }
        Ok(())
    }

    /// Tell if the store holds its commits back until a standby confirms
    /// them, or until the leader of a standby published them.
    pub fn awaits_standby(&self) -> bool {
        self.backend.confirmed() != Tid::MAX
    }

    /// Take the confirmation of the standby: it holds each transaction up to
    /// `tid`, with a sync. For a standby (`await_leader`), its leader
    /// published each transaction up to `tid`. The fold and the readers of the store then take
    /// them. The caller publishes them after this call. A tid after the last
    /// tid counts as the last tid, and a lower tid than before changes
    /// nothing.
    ///
    /// The call takes no lock of the commit path and waits for nothing.
    pub fn confirm(&self, tid: Tid) {
        if self.awaits_standby() {
            self.backend.confirm(tid.min(self.last_committed()));
            self.notes.confirmed();
        }
    }

    /// Stop to wait for a standby: each commit that waits, and each later
    /// one, counts as confirmed. The store must hold the row `solo`
    /// (`set_solo`), else the call fails with `Protocol`: no client may see
    /// a commit that the standby lacks before that row is durable.
    pub fn go_alone(&self) -> Result<()> {
        if self.solo().is_none() {
            return Err(ZoeError::Protocol(
                "a store acknowledges alone only with the row solo",
            ));
        }
        self.backend.confirm(Tid::MAX);
        self.notes.confirmed();
        Ok(())
    }

    /// Wait for the confirmation of each later commit again, and return the
    /// last tid of the store: the standby must hold it before the caller
    /// removes the row `solo`. The commits up to that tid stay visible.
    ///
    /// A store that waits already stays as it is, and the call returns its
    /// confirmed tid. A standby and a fork fail with `Protocol`, and a
    /// read-only store with `ReadOnly`.
    pub fn await_standby(&self) -> Result<Tid> {
        self.writable()?;
        if self.standby().is_some() || self.fork_info().is_some() {
            return Err(ZoeError::Protocol("a standby and a fork have no standby"));
        }
        let sequencer = self.lock_sequencer();
        let last = (*sequencer).ok_or(ZoeError::Halted)?;
        if self.awaits_standby() {
            return Ok(self.backend.confirmed());
        }
        self.leaves_pair.store(false, Ordering::Relaxed);
        self.backend.await_standby(last);
        Ok(last)
    }

    /// Change the rows with `change`, which gets the rows and the last tid,
    /// and write each row that it changed, and the pack watermark for
    /// `Some`. An error of `change` writes nothing. Terms that do not rise fail with `Protocol`. A read-only
    /// store fails with `ReadOnly`, and a halted store with `Halted`. A
    /// failed write leaves the store halted, as a failed `sync` does.
    fn write_pair(
        &self,
        watermark: Option<Tid>,
        change: impl FnOnce(&mut PairRows, Tid) -> Result<()>,
    ) -> Result<()> {
        self.writable()?;
        let mut sequencer = self.lock_sequencer();
        let last = (*sequencer).ok_or(ZoeError::Halted)?;
        let mut pair = lock(&self.pair);
        let mut rows = pair.clone();
        change(&mut rows, last)?;
        if !rows.terms_rise() {
            return Err(ZoeError::Protocol("the terms do not rise"));
        }
        let changes = rows.changes_from(&pair);
        let watermark = match watermark {
            Some(tid) if tid != self.backend.pack_watermark()? => Some(tid),
            _ => None,
        };
        if changes.is_empty() && watermark.is_none() {
            return Ok(());
        }
        let renamed = rows.identity != pair.identity;
        let change = renamed
            .then(|| self.blobs().change_identity(rows.identity))
            .transpose()?;
        // The sequencer stays empty if the write below fails.
        *sequencer = None;
        let mut write = self.backend.begin_write()?;
        for (row, value) in changes {
            write.put_pair_row(row, value.as_deref())?;
        }
        if let Some(tid) = watermark {
            write.put_pack_watermark(tid)?;
        }
        write.commit()?;
        *sequencer = Some(last);
        let led = pair.standby.is_none();
        *pair = rows;
        if led && pair.standby.is_some() {
            // A new standby waits for the confirmation of nobody.
            self.backend.confirm(Tid::MAX);
        }
        change.map_or(Ok(()), IdentityChange::finish)
    }
}
