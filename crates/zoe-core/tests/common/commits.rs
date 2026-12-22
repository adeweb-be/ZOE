//! A commit of one object or of one namespace row, an undo, and the
//! messages of the outbox.

use std::collections::BTreeMap;
use std::time::Duration;

use zoe_core::testing::commit_txn;
use zoe_core::{Flavour, Message, Oid, Store, Tid, ZoeError};

use super::pickles::PICKLE;

/// Return `n` new oids of `store`.
pub fn new_oids(store: &Store, n: usize) -> Vec<Oid> {
    (0..n).map(|_| store.new_oid().unwrap()).collect()
}

/// Commit one new object with the description `description`. Return its
/// oid and the tid of the commit.
pub fn commit_one(store: &Store, description: &[u8]) -> (Oid, Tid) {
    let oid = store.new_oid().unwrap();
    let mut txn = store.tpc_begin(b"user", description, b"").unwrap();
    txn.store(oid, Tid::ZERO, PICKLE).unwrap();
    (oid, commit_txn(txn))
}

/// Return the last tid of `oid` in `records`, or the tid 0 when they hold
/// none.
pub fn last_tid<V>(records: &BTreeMap<(Oid, Tid), V>, oid: Oid) -> Tid {
    records
        .keys()
        .filter(|(o, _)| *o == oid)
        .map(|&(_, tid)| tid)
        .max()
        .unwrap_or(Tid::ZERO)
}

/// Commit one write of `value` for `key` in the namespace `name` of
/// `flavour`, with `ttl`, and no record. Return the tid.
pub fn commit_kv(
    store: &Store,
    flavour: Flavour,
    name: &str,
    key: &[u8],
    value: &[u8],
    ttl: Option<Duration>,
) -> Tid {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(flavour, name, key, value, ttl).unwrap();
    commit_txn(txn)
}

/// Undo `tid` in a transaction of its own. Return the tid of the undo.
pub fn undo(store: &Store, tid: Tid) -> Result<Tid, ZoeError> {
    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    let undone = txn.undo(tid)?;
    assert_eq!(undone.conflicts, []);
    txn.vote()?;
    txn.finish()
}

/// Return each message as `(tid, index, payload)`.
pub fn triples(messages: Vec<Message>) -> Vec<(Tid, u32, Vec<u8>)> {
    messages
        .into_iter()
        .map(|message| (message.tid, message.index, message.payload))
        .collect()
}
