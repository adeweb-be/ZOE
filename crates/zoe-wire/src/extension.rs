//! The names of the ZOE extensions. A ZOE client declares them in the
//! third argument of `register`, and `get_info` gives back the names that
//! the server accepted.

/// The sequences: `sequence_next(name)`.
pub const SEQUENCES: &str = "sequences";

/// The KV namespaces: three reads, and two writes in the transaction of
/// the connection.
pub const KV: &str = "kv";

/// The early write-intent locks: `lock_intent(oids)` and `unlock_intent()`.
pub const LOCK_INTENT: &str = "lock_intent";

/// The trace context of a call: a fifth element, a map with the W3C
/// `traceparent` of the client.
pub const TRACE_CONTEXT: &str = "trace_context";

/// The vote of the connection can write a record that its transaction did
/// not store (ADR 0049).
pub const SERVER_WRITES: &str = "server_writes";

/// The catalog queries of the mirror (ADR 0059):
/// `catalog_query(catalog, tid, plan, overlay)`.
pub const CATALOG_QUERY: &str = "catalog_query";

/// The native text index (ADR 0060): `text_set`, `text_unindex` and
/// `text_clear` stage into the transaction of the connection, and
/// `text_query` and `text_info` read the text index of a catalog.
pub const TEXT: &str = "text";

/// The derivations of the records (ADR 0064): `derivation_put`,
/// `derivation_get`, `derivation_list`, `derivation_delete` and
/// `derivation_drop`, outside the transaction of the connection.
pub const DERIVATIONS: &str = "derivations";

/// The transactional outbox (ADR 0064): `outbox_put` stages a message into
/// the transaction of the connection, and `outbox_subscribe`,
/// `outbox_read`, `outbox_acknowledge` and `outbox_unsubscribe` act on a
/// consumer outside it.
pub const OUTBOX: &str = "outbox";

/// The marks of the revisions that a pack keeps (ADR 0066, section 7):
/// `keepRevision` and `releaseRevision` stage a mark and its removal into
/// the transaction of the connection.
pub const MARKS: &str = "marks";
