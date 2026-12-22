//! The tables that `ZOE format 5` and `ZOE format 6` declare, and the
//! check of the declarations that a store holds (ADR 0067, sections 3 and
//! 5; ADR 0071, section "What format 6 declares").
//!
//! The card of each mechanism writes its tables with the definitions of
//! `tables`. The vectors write `vectors` (`crate::vectors`), the
//! derivations write `derivations` (`crate::derivation`), and the outbox
//! writes `outbox` and `outbox_consumers` (`crate::outbox`). The make of a fork
//! writes the fork rows (`super::RedbBackend::initialise_fork`). An open
//! checks the declarations with `held`, after the row `format` and before
//! any other read, and refuses the store at the first one of a mechanism
//! that the build does not have.

use std::collections::BTreeSet;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use redb::{ReadTransaction, ReadableTable, TableHandle};

use super::{KV_EPHEMERAL, META, backend};
use crate::error::{Result, ZoeError};
use crate::format::declared::{self, Declared};
use crate::format::{fork, seal, vectors};

/// The definitions of the tables of format 5 and of format 6. A key of
/// `pack_kept` is the key of a record, 16 bytes. Every other key is bytes
/// of any length. Every value is a frame.
#[cfg_attr(not(feature = "testing"), allow(dead_code))]
pub(crate) mod tables {
    use redb::TableDefinition;

    use crate::format::{outbox, vectors, window};

    /// The vectors of the passages of the text deltas (tag 6).
    pub(crate) const VECTORS: TableDefinition<&[u8], &[u8]> =
        TableDefinition::new(vectors::VECTORS);
    /// The messages of the outbox (tag 10).
    pub(crate) const OUTBOX: TableDefinition<&[u8], &[u8]> = TableDefinition::new(outbox::MESSAGES);
    /// The consumers of the outbox (tag 11).
    pub(crate) const OUTBOX_CONSUMERS: TableDefinition<&[u8], &[u8]> =
        TableDefinition::new(outbox::CONSUMERS);
    /// The parts of the values of the derivations (tag 12).
    pub(crate) const DERIVATIONS: TableDefinition<&[u8], &[u8]> =
        TableDefinition::new(outbox::DERIVATIONS);
    /// The headers and the rows of the retention windows (tag 13).
    pub(crate) const PACK_WINDOW: TableDefinition<&[u8], &[u8]> =
        TableDefinition::new(window::WINDOW);
    /// The marks of the revisions (tag 14).
    pub(crate) const PACK_MARKS: TableDefinition<&[u8], &[u8]> =
        TableDefinition::new(window::MARKS);
    /// The kept revisions (tag 15).
    pub(crate) const PACK_KEPT: TableDefinition<&[u8; 16], &[u8]> =
        TableDefinition::new(window::KEPT);
}

/// Return the declarations that the store of `txn` holds, in the order of
/// the refusals: the rows of `declared::ROWS`, the ephemeral marker, then
/// the tables of `declared::tables`. With `first`, stop at the first one
/// of a mechanism that the build does not have.
pub(super) fn held(txn: &ReadTransaction, first: bool) -> Result<Vec<Declared>> {
    let mut held = Vec::new();
    let stops = |declared: &Declared| first && !declared.mechanism.built();
    let meta = txn.open_table(META).map_err(backend)?;
    for row in declared::ROWS {
        if meta.get(row.name).map_err(backend)?.is_some() {
            held.push(row);
            if stops(&row) {
                return Ok(held);
            }
        }
    }
    if holds_marker(txn)? {
        held.push(declared::MARKER);
        if stops(&declared::MARKER) {
            return Ok(held);
        }
    }
    let names: BTreeSet<String> = txn
        .list_tables()
        .map_err(backend)?
        .map(|table| table.name().to_owned())
        .collect();
    for (table, _) in declared::tables() {
        if names.contains(table.name) {
            held.push(table);
            if stops(&table) {
                return Ok(held);
            }
        }
    }
    Ok(held)
}

/// Return the refusal of the first declaration that the store of `txn`
/// holds of a mechanism that the build does not have, or `Ok` for a store
/// that holds none.
pub(super) fn refuse_held(txn: &ReadTransaction) -> Result<()> {
    match held(txn, true)?
        .iter()
        .find(|declared| !declared.mechanism.built())
    {
        Some(declared) => Err(ZoeError::Format(declared.refusal())),
        None => Ok(()),
    }
}

/// Fail with `Format` when the store of `txn` is encrypted and holds the
/// table `vectors`, also an empty one (ADR 0071, section "What format 6
/// declares"). An encrypted store takes no vector, so such a store is not
/// one that this build writes.
pub(super) fn refuse_sealed_vectors(txn: &ReadTransaction) -> Result<()> {
    let meta = txn.open_table(META).map_err(backend)?;
    if meta.get(seal::ENCRYPTION).map_err(backend)?.is_none() {
        return Ok(());
    }
    let held = txn
        .list_tables()
        .map_err(backend)?
        .any(|table| table.name() == vectors::VECTORS);
    if held {
        return Err(ZoeError::Format(format!(
            "the store holds the table `{}`, and an encrypted store takes no vector: \
             format 6 declares no vector with encryption at rest",
            vectors::VECTORS
        )));
    }
    Ok(())
}

/// Tell if `kv_ephemeral` holds an ephemeral marker. The marker is the
/// first key of its namespace, so the scan reads the first key of each
/// namespace and skips the other keys of the namespace.
fn holds_marker(txn: &ReadTransaction) -> Result<bool> {
    let table = match txn.open_table(KV_EPHEMERAL) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(false),
        Err(e) => return Err(backend(e)),
    };
    let mut from: Bound<Vec<u8>> = Unbounded;
    loop {
        let key = {
            let start = from.as_ref().map(Vec::as_slice);
            let mut scan = table.range((start, Unbounded)).map_err(backend)?;
            match scan.next() {
                Some(entry) => entry.map_err(backend)?.0.value().to_vec(),
                None => return Ok(false),
            }
        };
        if fork::is_marker_key(&key) {
            return Ok(true);
        }
        from = match key.split_first() {
            // A damaged key whose length runs past it is its own prefix.
            Some((&len, _)) => match after_prefix(&key[..key.len().min(1 + usize::from(len))]) {
                Some(next) => Included(next),
                None => return Ok(false),
            },
            None => Excluded(Vec::new()),
        };
    }
}

/// Return the first key after every key that starts with `prefix`, or
/// `None` when no key comes after them.
fn after_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut next = prefix.to_vec();
    while let Some(last) = next.pop() {
        if last < u8::MAX {
            next.push(last + 1);
            return Some(next);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_key_after_a_prefix_skips_every_key_of_the_prefix() {
        assert_eq!(after_prefix(b"\x02ab"), Some(b"\x02ac".to_vec()));
        assert_eq!(after_prefix(b"\x02a\xff"), Some(b"\x02b".to_vec()));
        assert_eq!(after_prefix(b"\xff\xff"), None);
        assert_eq!(after_prefix(b""), None);
    }
}
