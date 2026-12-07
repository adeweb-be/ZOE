//! The tables that `ZOE format 5` declares, and the check of the
//! declarations that a store holds (ADR 0067, sections 3 and 5).
//!
//! The card of each mechanism writes its tables with the definitions of
//! `tables`. Until then, only the test hook creates them. An open checks
//! the declarations with `refuse_held`, after the row `format` and before
//! any other read, and refuses the store at the first one whose mechanism
//! this build does not have. This build has forks (ADR 0063): their rows
//! and the ephemeral marker open.

use std::collections::BTreeSet;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use redb::{ReadTransaction, TableHandle};

use super::{KV_EPHEMERAL, META, backend};
use crate::error::{Result, ZoeError};
use crate::format::declared::{self, Declared, Mechanism};
use crate::format::fork;

/// The definitions of the tables of format 5. A key of `pack_kept` is the
/// key of a record, 16 bytes. Every other key is bytes of any length.
/// Every value is a frame.
#[cfg_attr(not(feature = "testing"), allow(dead_code))]
pub(crate) mod tables {
    use redb::TableDefinition;

    use crate::format::{outbox, window};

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

/// Return the declarations of format 5 that the store of `txn` holds, in
/// the order of the refusals: the rows of `declared::ROWS`, the ephemeral
/// marker, then the tables of `declared::TABLES`. With `first`, stop at the
/// first one.
pub(super) fn held(txn: &ReadTransaction, first: bool) -> Result<Vec<Declared>> {
    held_of(txn, first, |_| true)
}

/// Return the declarations that `held` gives, of the mechanisms for which
/// `of` gives true.
fn held_of(
    txn: &ReadTransaction,
    first: bool,
    of: impl Fn(Mechanism) -> bool,
) -> Result<Vec<Declared>> {
    let mut held = Vec::new();
    let meta = txn.open_table(META).map_err(backend)?;
    for row in declared::ROWS {
        if of(row.mechanism) && meta.get(row.name).map_err(backend)?.is_some() {
            held.push(row);
            if first {
                return Ok(held);
            }
        }
    }
    if of(declared::MARKER.mechanism) && holds_marker(txn)? {
        held.push(declared::MARKER);
        if first {
            return Ok(held);
        }
    }
    let names: BTreeSet<String> = txn
        .list_tables()
        .map_err(backend)?
        .map(|table| table.name().to_owned())
        .collect();
    for (table, _) in declared::TABLES {
        if of(table.mechanism) && names.contains(table.name) {
            held.push(table);
            if first {
                return Ok(held);
            }
        }
    }
    Ok(held)
}

/// Return the refusal of the first declaration that the store of `txn`
/// holds and whose mechanism this build does not have, or `Ok` for a store
/// that holds none. The rows of a fork and the ephemeral marker do not
/// refuse the store: the open of a fork checks its rows.
pub(super) fn refuse_held(txn: &ReadTransaction) -> Result<()> {
    match held_of(txn, true, |mechanism| mechanism != Mechanism::Forks)?.first() {
        Some(declared) => Err(ZoeError::Format(declared.refusal())),
        None => Ok(()),
    }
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
            let mut scan = table.range::<&[u8]>((start, Unbounded)).map_err(backend)?;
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
