//! The methods that the server serves, in one table.
//!
//! Each row gives the name of a method on the wire, the arm of the dispatch
//! that runs it (`Op`), where its call runs (`Lane`), whether a stock
//! client waits for its reply, and the extension that adds it. A new method
//! is one row here and one arm in `Session::dispatch` or
//! `Transaction::dispatch`. The server keeps no other list of method names.

use zoe_wire::extension::{
    CATALOG_QUERY, DERIVATIONS, KV, LOCK_INTENT, MARKS, OUTBOX, SEQUENCES, TEXT,
};

/// Where the call of a method runs, once the connection is registered.
/// Before `register`, each call runs alone on the read pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
    /// The read pool. The call takes a turn in the window of the read pool
    /// of its connection.
    Read,
    /// The read pool, with a turn. The reader starts the next call of the
    /// connection only after the end of this call.
    ReadBeforeNext,
    /// The read pool, without a turn. The reader starts the next call of
    /// the connection only after the end of this call.
    BeforeNext,
    /// The lane of the transaction of the connection: one thread runs these
    /// calls in their order.
    Transaction,
    /// A thread of its own, once the call has one of the places of the
    /// downloads: the call waits for its client.
    Download,
    /// A thread of its own, once the call has the place of the packs of its
    /// storage: the store runs one pack at a time.
    Pack,
    /// A thread of its own, once the call has the place of the writes of its
    /// storage: the store takes one write at a time.
    Write,
}

impl Lane {
    /// Tell if the call takes a turn in the window of the read pool.
    pub(crate) fn takes_turn(self) -> bool {
        matches!(self, Self::Read | Self::ReadBeforeNext)
    }

    /// Tell if the reader waits for the end of the call before it starts
    /// the next call of the connection.
    pub(crate) fn ends_before_next(self) -> bool {
        matches!(self, Self::ReadBeforeNext | Self::BeforeNext)
    }
}

/// The arm of the dispatch that runs a method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    LoadBefore,
    Register,
    LastTransaction,
    GetInfo,
    GetSizeInfo,
    ServerStatus,
    Ping,
    SetClientLabel,
    GetTid,
    NewOids,
    LoadSerial,
    GetInvalidations,
    History,
    UndoLog,
    UndoInfo,
    RecordIternext,
    IteratorStart,
    IteratorNext,
    IteratorRecordStart,
    IteratorRecordNext,
    IteratorGc,
    Pack,
    SendBlob,
    SequenceNext,
    KvGet,
    KvScan,
    KvGeneration,
    CatalogQuery,
    TextQuery,
    TextInfo,
    DerivationGet,
    DerivationList,
    DerivationPut,
    DerivationDelete,
    DerivationDrop,
    OutboxRead,
    OutboxSubscribe,
    OutboxAcknowledge,
    OutboxUnsubscribe,
    LockIntent,
    UnlockIntent,
    TpcBegin,
    Storea,
    Restorea,
    CheckCurrentSerial,
    DeleteObject,
    KvSet,
    KvDelete,
    TextSet,
    TextUnindex,
    TextClear,
    OutboxPut,
    KeepRevision,
    ReleaseRevision,
    Undoa,
    Vote,
    TpcFinish,
    TpcAbort,
    StoreBlobStart,
    StoreBlobChunk,
    StoreBlobEnd,
    StoreBlobShared,
}

/// One method of the protocol.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Method {
    /// The name of the method on the wire.
    pub(crate) name: &'static str,
    pub(crate) op: Op,
    pub(crate) lane: Lane,
    /// False for a call that a stock client sends without waiting for a
    /// reply (`docs/spikes/zeo-wire.md`). The server takes the flag of each
    /// call from its message, so only the tests read this field.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) replies: bool,
    /// The extension that adds the method, or `None` for a method of ZEO.
    /// A connection calls the method only after it declared the extension.
    pub(crate) extension: Option<&'static str>,
}

impl Method {
    /// A method of ZEO with a reply.
    pub(crate) const fn new(name: &'static str, op: Op, lane: Lane) -> Self {
        Self {
            name,
            op,
            lane,
            replies: true,
            extension: None,
        }
    }

    /// The method, for a call without a reply.
    const fn no_reply(mut self) -> Self {
        self.replies = false;
        self
    }

    /// The method, which `extension` adds.
    pub(crate) const fn of(mut self, extension: &'static str) -> Self {
        self.extension = Some(extension);
        self
    }
}

use Lane::{BeforeNext, Download, Pack, Read, ReadBeforeNext, Transaction, Write};

/// The methods that the server serves. `loadBefore` comes first because a
/// lookup reads the table in order, and most calls are loads.
///
/// `set_client_label` ends before the next call, so each later call logs
/// with the label. `iterator_gc` ends before the next call, so a later call
/// for an iterator that it removed fails with `KeyError`. `sendBlob` waits
/// while its client reads, and `pack` reads the whole store, so each runs
/// on a thread of its own. `sendBlob` first waits for one of the places of
/// the downloads, and `pack` for the place of the packs of its storage.
/// The extension `sequences` adds `sequence_next`,
/// `lock_intent` adds `lock_intent` and `unlock_intent` (ADR 0045), and
/// `kv` adds three reads and two writes in the transaction (ADR 0043).
/// `text` adds three writes in the transaction and two reads of the text
/// index (ADR 0060). `derivations` adds two reads on the read pool, and
/// three writes outside the transaction (ADR 0064). `outbox` adds one write
/// in the transaction, one read on the read pool, and three writes of a
/// consumer outside the transaction (ADR 0064). Each of these six writes
/// runs on a thread of its own, because it waits for the writer of the
/// store. It first waits for the place of the writes of its storage.
/// `marks` adds two writes in the transaction, sent as `storea` is sent
/// (ADR 0066, section 7).
pub(crate) const METHODS: &[Method] = &[
    Method::new("loadBefore", Op::LoadBefore, Read),
    Method::new("register", Op::Register, Read),
    Method::new("lastTransaction", Op::LastTransaction, Read),
    Method::new("get_info", Op::GetInfo, Read),
    Method::new("get_size_info", Op::GetSizeInfo, Read),
    Method::new("server_status", Op::ServerStatus, Read),
    Method::new("ping", Op::Ping, Read),
    Method::new("set_client_label", Op::SetClientLabel, BeforeNext).no_reply(),
    Method::new("getTid", Op::GetTid, Read),
    Method::new("new_oids", Op::NewOids, Read),
    Method::new("loadSerial", Op::LoadSerial, Read),
    Method::new("getInvalidations", Op::GetInvalidations, Read),
    Method::new("history", Op::History, Read),
    Method::new("undoLog", Op::UndoLog, Read),
    Method::new("undoInfo", Op::UndoInfo, Read),
    Method::new("record_iternext", Op::RecordIternext, Read),
    Method::new("iterator_start", Op::IteratorStart, Read),
    Method::new("iterator_next", Op::IteratorNext, Read),
    Method::new("iterator_record_start", Op::IteratorRecordStart, Read),
    Method::new("iterator_record_next", Op::IteratorRecordNext, Read),
    Method::new("iterator_gc", Op::IteratorGc, ReadBeforeNext).no_reply(),
    Method::new("pack", Op::Pack, Pack),
    Method::new("sendBlob", Op::SendBlob, Download),
    Method::new("sequence_next", Op::SequenceNext, Read).of(SEQUENCES),
    Method::new("kv_get", Op::KvGet, Read).of(KV),
    Method::new("kv_scan", Op::KvScan, Read).of(KV),
    Method::new("kv_generation", Op::KvGeneration, Read).of(KV),
    Method::new("catalog_query", Op::CatalogQuery, Read).of(CATALOG_QUERY),
    Method::new("text_query", Op::TextQuery, Read).of(TEXT),
    Method::new("text_info", Op::TextInfo, Read).of(TEXT),
    Method::new("derivation_get", Op::DerivationGet, Read).of(DERIVATIONS),
    Method::new("derivation_list", Op::DerivationList, Read).of(DERIVATIONS),
    Method::new("derivation_put", Op::DerivationPut, Write).of(DERIVATIONS),
    Method::new("derivation_delete", Op::DerivationDelete, Write).of(DERIVATIONS),
    Method::new("derivation_drop", Op::DerivationDrop, Write).of(DERIVATIONS),
    Method::new("outbox_read", Op::OutboxRead, Read).of(OUTBOX),
    Method::new("outbox_subscribe", Op::OutboxSubscribe, Write).of(OUTBOX),
    Method::new("outbox_acknowledge", Op::OutboxAcknowledge, Write).of(OUTBOX),
    Method::new("outbox_unsubscribe", Op::OutboxUnsubscribe, Write).of(OUTBOX),
    Method::new("lock_intent", Op::LockIntent, Transaction).of(LOCK_INTENT),
    Method::new("unlock_intent", Op::UnlockIntent, Transaction).of(LOCK_INTENT),
    Method::new("tpc_begin", Op::TpcBegin, Transaction).no_reply(),
    Method::new("storea", Op::Storea, Transaction).no_reply(),
    Method::new("restorea", Op::Restorea, Transaction).no_reply(),
    Method::new(
        "checkCurrentSerialInTransaction",
        Op::CheckCurrentSerial,
        Transaction,
    )
    .no_reply(),
    Method::new("deleteObject", Op::DeleteObject, Transaction).no_reply(),
    Method::new("kv_set", Op::KvSet, Transaction)
        .no_reply()
        .of(KV),
    Method::new("kv_delete", Op::KvDelete, Transaction)
        .no_reply()
        .of(KV),
    Method::new("text_set", Op::TextSet, Transaction)
        .no_reply()
        .of(TEXT),
    Method::new("text_unindex", Op::TextUnindex, Transaction)
        .no_reply()
        .of(TEXT),
    Method::new("text_clear", Op::TextClear, Transaction)
        .no_reply()
        .of(TEXT),
    Method::new("outbox_put", Op::OutboxPut, Transaction)
        .no_reply()
        .of(OUTBOX),
    Method::new("keepRevision", Op::KeepRevision, Transaction)
        .no_reply()
        .of(MARKS),
    Method::new("releaseRevision", Op::ReleaseRevision, Transaction)
        .no_reply()
        .of(MARKS),
    Method::new("undoa", Op::Undoa, Transaction).no_reply(),
    Method::new("vote", Op::Vote, Transaction),
    Method::new("tpc_finish", Op::TpcFinish, Transaction),
    Method::new("tpc_abort", Op::TpcAbort, Transaction),
    Method::new("storeBlobStart", Op::StoreBlobStart, Transaction).no_reply(),
    Method::new("storeBlobChunk", Op::StoreBlobChunk, Transaction).no_reply(),
    Method::new("storeBlobEnd", Op::StoreBlobEnd, Transaction).no_reply(),
    Method::new("storeBlobShared", Op::StoreBlobShared, Transaction).no_reply(),
];

/// Return the method named `name`, or `None` for a method that the server
/// does not serve.
pub(crate) fn find(name: &str) -> Option<&'static Method> {
    METHODS.iter().find(|method| method.name == name)
}

/// Return where a call of `name` runs. A call of a method that the server
/// does not serve runs on the read pool, and closes the connection there.
pub(crate) fn lane(name: &str) -> Lane {
    find(name).map_or(Read, |method| method.lane)
}

/// Tell if a call of `name` takes a turn in the window of the read pool,
/// once the connection is registered.
pub(crate) fn on_read_pool(name: &str) -> bool {
    lane(name).takes_turn()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_calls_of_the_read_pool_are_the_calls_that_read() {
        for method in [
            "loadBefore",
            "loadSerial",
            "history",
            "new_oids",
            "iterator_next",
            "sequence_next",
        ] {
            assert!(on_read_pool(method), "{method}");
        }
        let transaction_calls = METHODS.iter().filter(|m| m.lane == Transaction);
        for method in transaction_calls.map(|m| m.name) {
            assert!(!on_read_pool(method), "{method}");
        }
        for method in [
            "set_client_label",
            "sendBlob",
            "pack",
            "derivation_put",
            "derivation_delete",
            "derivation_drop",
            "outbox_subscribe",
            "outbox_acknowledge",
            "outbox_unsubscribe",
        ] {
            assert!(!on_read_pool(method), "{method}");
        }
        for method in ["derivation_get", "derivation_list", "outbox_read"] {
            assert!(on_read_pool(method), "{method}");
        }
    }

    #[test]
    fn the_calls_without_a_reply_are_the_asynchronous_calls_of_a_stock_client() {
        let asynchronous: Vec<&str> = METHODS
            .iter()
            .filter(|m| !m.replies)
            .map(|m| m.name)
            .collect();
        assert_eq!(
            asynchronous,
            [
                "set_client_label",
                "iterator_gc",
                "tpc_begin",
                "storea",
                "restorea",
                "checkCurrentSerialInTransaction",
                "deleteObject",
                "kv_set",
                "kv_delete",
                "text_set",
                "text_unindex",
                "text_clear",
                "outbox_put",
                "keepRevision",
                "releaseRevision",
                "undoa",
                "storeBlobStart",
                "storeBlobChunk",
                "storeBlobEnd",
                "storeBlobShared",
            ]
        );
    }
}
