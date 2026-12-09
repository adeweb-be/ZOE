//! The records of the conflicts of the votes of `zoe.Storage` (ADR 0068,
//! section 3), when the storage has a conflict log.
//!
//! `Notes` lives in the entry of an open transaction. It keeps the read set
//! of the extension and the read-current oids. A first vote that raises a
//! conflict writes a record of the side `server`. A first vote that lists
//! conflicts keeps a snapshot until the second vote. Then:
//!
//! - a `ConflictError` of the resolver of Python writes the record of the
//!   side `client`, with that error and the oids that did not resolve;
//! - a second vote that raises a conflict writes it as the side `server`;
//! - a second vote that passes drops it;
//! - an abort or a finish before a second vote passed writes it as the side
//!   `client`, without an error.
//!
//! `close` drops the notes of its open transactions and writes no record.
//!
//! A record holds pickles. So no log line holds a part of it: a warning
//! names the storage, an oid and a count of bytes only. Each call returns
//! its warning, and the caller logs it under the logger `zoe.storage` after
//! the detach.

use std::collections::BTreeMap;
use std::sync::Arc;

use pyo3::prelude::*;
use zoe_core::{Oid, Store, Tid};
use zoe_server::conflicts::{ConflictLog, Listed, Raised, Record, Side, Snapshot, Taken, Written};

use super::SharedTxn;

/// What a transaction keeps for the record of its conflict.
pub(super) struct Notes {
    log: Arc<ConflictLog>,
    storage: String,
    read_set: Option<Vec<u8>>,
    read_current: BTreeMap<Oid, Tid>,
    /// The snapshot of a first vote that listed conflicts, until the
    /// second vote.
    pending: Option<Taken>,
}

impl Notes {
    /// Return the notes of a transaction of the storage named `storage`.
    /// `read_set` is the read set of the extension of the transaction.
    pub(super) fn new(log: &Arc<ConflictLog>, storage: &str, read_set: Option<Vec<u8>>) -> Notes {
        Notes {
            log: Arc::clone(log),
            storage: storage.to_owned(),
            read_set,
            read_current: BTreeMap::new(),
            pending: None,
        }
    }

    /// Note that the transaction read `oid` at `serial` as current.
    pub(super) fn read_current(&mut self, oid: Oid, serial: Tid) {
        self.read_current.insert(oid, serial);
    }

    /// Note the first vote of `txn` on `store`. `raised` is the conflict
    /// that failed it, and `listed` the conflicts that it listed.
    pub(super) fn first_vote(
        &mut self,
        store: &Store,
        txn: &SharedTxn,
        raised: Option<&Raised>,
        listed: Vec<Listed>,
    ) -> Option<String> {
        if let Some(raised) = raised {
            let taken = self.log.snapshot(store, txn, Vec::new(), Some(raised));
            self.write(&taken, Side::Server, Some(raised), &[])
        } else if !listed.is_empty() {
            self.pending = Some(self.log.snapshot(store, txn, listed, None));
            None
        } else {
            None
        }
    }

    /// Note the second vote: `raised` is the conflict that failed it, or
    /// `None` when it passed or failed with another error.
    pub(super) fn second_vote(&mut self, raised: Option<&Raised>) -> Option<String> {
        let taken = self.pending.take()?;
        let raised = raised?;
        self.write(&taken, Side::Server, Some(raised), &[])
    }

    /// Note the conflict `raised` that the resolver of Python refused after
    /// the first vote. `unresolved` are the listed oids that it did not
    /// resolve.
    pub(super) fn unresolved(&mut self, raised: &Raised, unresolved: &[Oid]) -> Option<String> {
        let taken = self.pending.take()?;
        self.write(&taken, Side::Client, Some(raised), unresolved)
    }

    /// Note the end of the transaction `txn`, by an abort or a finish. A
    /// first vote that listed conflicts and no second vote that passed
    /// writes the record of the side `client`. A listed oid whose staged
    /// serial is not its committed serial did not resolve. Without `txn`,
    /// no listed oid resolved.
    pub(super) fn end(&mut self, txn: Option<&SharedTxn>) -> Option<String> {
        let taken = self.pending.take()?;
        let unresolved: Vec<Oid> = match &taken {
            Taken::Snapshot(snapshot) => snapshot
                .listed
                .iter()
                .filter(|listed| {
                    let staged = txn.and_then(|txn| txn.staged(listed.oid).ok().flatten());
                    staged.is_none_or(|(serial, _)| serial != listed.committed)
                })
                .map(|listed| listed.oid)
                .collect(),
            _ => Vec::new(),
        };
        self.write(&taken, Side::Client, None, &unresolved)
    }

    /// Write the record of `taken`. Return the warning when it is not
    /// written.
    fn write(
        &self,
        taken: &Taken,
        side: Side,
        raised: Option<&Raised>,
        unresolved: &[Oid],
    ) -> Option<String> {
        let snapshot: &Snapshot = match taken {
            Taken::Snapshot(snapshot) => snapshot,
            Taken::TooLarge { oid, bytes } => {
                return Some(format!(
                    "{}: the staged pickles of a conflict of the oid {:#018x} pass the staging \
                     memory ({bytes} bytes): no record of the conflict",
                    self.storage,
                    oid.map_or(0, |oid| oid.0),
                ));
            }
            Taken::Off => return None,
        };
        let written = self.log.write(&Record {
            storage: &self.storage,
            side,
            raised,
            unresolved,
            snapshot,
            read_current: &self.read_current,
            read_set: self.read_set.as_deref(),
        });
        match written {
            Written::Record(_) => None,
            Written::Full { first: true } => Some(format!(
                "{}: the conflict log {} reached its bound of {} bytes: no record until it is \
                 shorter",
                self.storage,
                self.log.path().display(),
                self.log.bound(),
            )),
            Written::Failed { error, first: true } => Some(format!(
                "{}: a write of the conflict log {} failed; later failures are not logged: {error}",
                self.storage,
                self.log.path().display(),
            )),
            Written::Full { first: false } | Written::Failed { first: false, .. } => None,
        }
    }
}

/// Log `warning` of the conflict log, if any, as a warning of the logger
/// `zoe.storage`.
pub(super) fn warn(py: Python<'_>, warning: Option<String>) {
    let Some(message) = warning else {
        return;
    };
    let logged = py
        .import("logging")
        .and_then(|logging| logging.call_method1("getLogger", ("zoe.storage",)))
        .and_then(|logger| logger.call_method1("warning", (message,)));
    if let Err(error) = logged {
        error.write_unraisable(py, None);
    }
}
