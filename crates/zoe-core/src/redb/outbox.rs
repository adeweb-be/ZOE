//! The tables of the outbox and of the derivations in the redb backend
//! (prototype of ADR 0064): `outbox`, one row for each message,
//! `outbox_consumers`, one row for each consumer, and `derivations`, the
//! parts of the derived values. A store without a table reads as a store
//! without its rows.

use redb::{ReadableTable, TableDefinition, TableHandle, WriteTransaction};

use super::backend;
use crate::error::Result;
use crate::format::{self, Compression, KeySpace};
use crate::types::{Oid, Tid};

/// The rows of the messages.
pub(crate) const OUTBOX: TableDefinition<&[u8], &[u8]> = TableDefinition::new("outbox");

/// The rows of the consumers.
pub(crate) const CONSUMERS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("outbox_consumers");

/// The parts of the derivations.
pub(crate) const DERIVATIONS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("derivations");

/// Stage the message `key` in `txn` with `frame`, a frame that is ready.
pub(super) fn put_frame(txn: &WriteTransaction, key: &[u8], frame: &[u8]) -> Result<()> {
    let mut rows = txn.open_table(OUTBOX).map_err(backend)?;
    rows.insert(key, frame).map_err(backend)?;
    Ok(())
}

/// Stage the message `key` in `txn` with its payload.
pub(super) fn put(
    txn: &WriteTransaction,
    key: &[u8],
    payload: &[u8],
    compression: Compression,
) -> Result<()> {
    let frame = format::encode_frame_with(
        KeySpace::Outbox,
        key,
        format::MAIN_BRANCH,
        Tid::ZERO,
        payload,
        compression,
    );
    put_frame(txn, key, &frame)
}

/// Stage the removal of every part of the derivations of the record
/// `oid`, `tid`. Return the count of the parts that the write removes.
pub(super) fn remove_derivations(txn: &WriteTransaction, oid: Oid, tid: Tid) -> Result<u64> {
    // A store without derivations keeps no table of them.
    let exists = txn
        .list_tables()
        .map_err(backend)?
        .any(|table| table.name() == DERIVATIONS.name());
    if !exists {
        return Ok(0);
    }
    let prefix = format::record_key(oid, tid);
    let mut rows = txn.open_table(DERIVATIONS).map_err(backend)?;
    let mut keys: Vec<Vec<u8>> = Vec::new();
    for row in rows.range(&prefix[..]..).map_err(backend)? {
        let (key, _) = row.map_err(backend)?;
        if !key.value().starts_with(&prefix) {
            break;
        }
        keys.push(key.value().to_vec());
    }
    for key in &keys {
        rows.remove(key.as_slice()).map_err(backend)?;
    }
    Ok(keys.len() as u64)
}
