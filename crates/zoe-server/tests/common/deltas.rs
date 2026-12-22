//! Stores with text deltas and vectors: the names in them, and what they
//! hold.

use zoe_core::{Oid, Store, Tid, TxnInfo};

/// The oid of the root.
pub const ROOT: Oid = Oid(0);

/// The oid of the catalog.
pub const CATALOG: Oid = Oid(1);

/// The text index that gives the passages of the vectors.
pub const INDEX: &str = "SearchableText";

/// The second text index.
pub const TITLE: &str = "Title";

/// The words of each text. No output may hold them.
pub const SECRET: &str = "confidential-words";

/// The first tid of the stores with fixed tids.
pub const BASE: u64 = 0x03f6_db4f_2222_2222;

/// Return the snapshot of `store` that holds its last transaction.
pub fn snapshot(store: &Store) -> Tid {
    Tid(store.last_transaction().0 + 1)
}

/// Return every transaction of `store`, with its records.
pub fn transactions(store: &Store) -> Vec<TxnInfo> {
    store
        .iterator(None, None)
        .unwrap()
        .map(|txn| txn.unwrap())
        .collect()
}
