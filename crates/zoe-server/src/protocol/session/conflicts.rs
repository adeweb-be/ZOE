//! The records of the conflicts of a transaction (ADR 0068, section 3),
//! when the storage has a conflict log.
//!
//! `Notes` lives in the open transaction. It keeps the read set of the
//! extension and the read-current oids. A first vote that raises a
//! conflict writes a record of the side `server`. A first vote that lists
//! conflicts keeps a snapshot until the second vote: a second vote that
//! fails writes the record as the side `server`, and a second vote that
//! passes drops it. The transaction that ends before a second vote passes
//! drops its notes, and the drop writes the record as the side `client`.
//!
//! A record holds pickles. So no log line holds a part of it: a WARN line
//! names the storage, an oid and a count of bytes only.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use rmpv::Value;
use zoe_core::{Oid, Store, Tid, Txn};

use crate::conflicts::{
    ConflictLog, Listed, READ_SET, Raised, Record, Side, Snapshot, Taken, Written,
};

/// What a transaction keeps for the record of its conflict.
pub(super) struct Notes {
    log: Arc<ConflictLog>,
    storage: String,
    read_set: Option<Vec<u8>>,
    read_current: BTreeMap<Oid, Tid>,
    /// The snapshot of a first vote that listed conflicts, until the
    /// second vote.
    pending: Option<Pending>,
}

/// The snapshot of a first vote that listed conflicts.
struct Pending {
    taken: Taken,
    /// The listed oids that the client stored again.
    stored: HashSet<Oid>,
}

impl Notes {
    /// Return the notes of a transaction of the storage `storage`, whose
    /// extension is `extension`, the msgpack map of `tpc_begin`.
    pub(super) fn new(log: &Arc<ConflictLog>, storage: &str, extension: Option<&Value>) -> Notes {
        let read_set = match extension {
            Some(Value::Map(items)) => {
                items
                    .iter()
                    .find_map(|(key, value)| match (key.as_str(), value) {
                        (Some(READ_SET), Value::Binary(bytes)) => Some(bytes.clone()),
                        _ => None,
                    })
            }
            _ => None,
        };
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

    /// Note a store of `oid` after a first vote that listed conflicts.
    pub(super) fn stored(&mut self, oid: Oid) {
        if let Some(pending) = &mut self.pending {
            pending.stored.insert(oid);
        }
    }

    /// Note the first vote of `txn` on `store`. `raised` is the conflict
    /// that failed it, and `listed` the conflicts that it listed.
    pub(super) fn first_vote(
        &mut self,
        store: &Store,
        txn: &Txn<Arc<Store>>,
        raised: Option<&Raised>,
        listed: &[Listed],
    ) {
        if let Some(raised) = raised {
            let taken = self.log.snapshot(store, txn, Vec::new(), Some(raised));
            self.write(&taken, Side::Server, Some(raised), &[]);
        } else if !listed.is_empty() {
            let taken = self.log.snapshot(store, txn, listed.to_vec(), None);
            self.pending = Some(Pending {
                taken,
                stored: HashSet::new(),
            });
        }
    }

    /// Note the second vote: `raised` is the conflict that failed it, or
    /// `None` when it passed or failed with another error.
    pub(super) fn second_vote(&mut self, raised: Option<&Raised>) {
        let Some(pending) = self.pending.take() else {
            return;
        };
        if let Some(raised) = raised {
            self.write(&pending.taken, Side::Server, Some(raised), &[]);
        }
    }

    /// Write the record of `taken`, or log why it is not written.
    fn write(&self, taken: &Taken, side: Side, raised: Option<&Raised>, unresolved: &[Oid]) {
        let snapshot: &Snapshot = match taken {
            Taken::Snapshot(snapshot) => snapshot,
            Taken::TooLarge { oid, bytes } => {
                tracing::warn!(
                    storage = self.storage.as_str(),
                    oid = format_args!("{:#018x}", oid.map_or(0, |oid| oid.0)),
                    bytes = *bytes,
                    "the staged pickles of a conflict pass the staging memory: \
                     no record of the conflict"
                );
                return;
            }
            Taken::Off => return,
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
            Written::Record(_) => {}
            Written::Full { first } => {
                if first {
                    tracing::warn!(
                        storage = self.storage.as_str(),
                        path = %self.log.path().display(),
                        bound = self.log.bound(),
                        "the conflict log reached its bound: no record until it is shorter"
                    );
                }
            }
            Written::Failed { error, first } => {
                if first {
                    tracing::warn!(
                        storage = self.storage.as_str(),
                        path = %self.log.path().display(),
                        error = %error,
                        "a write of the conflict log failed; later failures are not logged"
                    );
                }
            }
        }
    }
}

impl Drop for Notes {
    /// A transaction that ends between its two votes writes the record of
    /// the side `client`: the listed oids that the client did not store
    /// again are unresolved.
    fn drop(&mut self) {
        let Some(pending) = self.pending.take() else {
            return;
        };
        let unresolved: Vec<Oid> = match &pending.taken {
            Taken::Snapshot(snapshot) => snapshot
                .listed
                .iter()
                .map(|listed| listed.oid)
                .filter(|oid| !pending.stored.contains(oid))
                .collect(),
            _ => Vec::new(),
        };
        self.write(&pending.taken, Side::Client, None, &unresolved);
    }
}
