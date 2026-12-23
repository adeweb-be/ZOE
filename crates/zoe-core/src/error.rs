//! The error type of the core.

use std::path::PathBuf;

use crate::guard::SizeLimit;
use crate::kv::Flavour;
use crate::outbox::OutboxLimit;
use crate::types::{Oid, Tid};

/// The result type of the core.
pub type Result<T> = std::result::Result<T, ZoeError>;

/// An error of the core.
#[derive(Debug, thiserror::Error)]
pub enum ZoeError {
    /// The store has no record of the object.
    #[error("no record: oid {oid:?}")]
    NotFound {
        /// The object id that has no record.
        oid: Oid,
    },

    /// The checksum of a stored record does not match its bytes, or its
    /// payload does not decode, or a scan for the oid gave the key of the
    /// tid outside the scan or out of order. The last case is a damaged
    /// index of the database.
    #[error("corrupt record: oid {oid:?}, tid {tid:?}")]
    CorruptRecord {
        /// The object id of the record.
        oid: Oid,
        /// The transaction id of the record.
        tid: Tid,
    },

    /// A blob file does not match the size and the BLAKE3 hash in its blob
    /// record, or the file is missing, or the blob record is damaged.
    #[error("corrupt blob: oid {oid:?}, tid {tid:?}")]
    CorruptBlob {
        /// The object id of the blob.
        oid: Oid,
        /// The transaction id of the blob.
        tid: Tid,
    },

    /// The checksum of a transaction row does not match its bytes, or its
    /// payload does not decode, or a record or an index key has no
    /// transaction row, or an index key has no record, or the index keys of
    /// a transaction do not match the oid count of its row, or a scan of
    /// the rows or of the index gave a key outside the scan or out of
    /// order.
    #[error("corrupt transaction row: tid {tid:?}")]
    CorruptTxn {
        /// The transaction id of the row.
        tid: Tid,
    },

    /// The checksum of a sequence row does not match the name and the
    /// bytes, or its payload does not decode.
    #[error("corrupt sequence row: {name:?}")]
    CorruptSequence {
        /// The name of the sequence.
        name: String,
    },

    /// The checksum of a row of a KV namespace does not match its key and
    /// its bytes, or its payload does not decode, or a scan of the rows gave
    /// a key outside the scan or out of order. The error names the flavour,
    /// the namespace and the length of the key, never the key: a key can be
    /// a session id.
    #[error("corrupt row of the {} namespace {name:?}: a key of {key_len} bytes", .flavour.name())]
    CorruptKv {
        /// The flavour of the namespace.
        flavour: Flavour,
        /// The name of the namespace, as the key of the row gives it. It is
        /// empty when the key gives no name.
        name: String,
        /// The length of the key of the row.
        key_len: usize,
    },

    /// A call of a KV namespace has a bad argument: an empty name or a name
    /// longer than 255 bytes, an empty key or a key longer than 1,024
    /// bytes, a TTL of 0 or longer than 2^32 - 1 seconds, a TTL for a
    /// durable key or none for an ephemeral key, or a scan limit of 0. The
    /// call changes nothing.
    #[error("invalid namespace call: {0}")]
    InvalidKv(&'static str),

    /// A value of a namespace write is over `max-record-size`, or takes the
    /// transaction past `max-transaction-size`. The transaction refuses the
    /// call and stages nothing. The message holds no key and no value.
    #[error("namespace write refused: {} of {size} bytes, over {} ({max} bytes)", .limit.subject(), .limit.key())]
    KvTooLarge {
        /// The limit that refused the call.
        limit: SizeLimit,
        /// The size that the call gives, in bytes: the value, or the sum of
        /// the pickles and the values of the transaction.
        size: u64,
        /// The limit, in bytes.
        max: u64,
    },

    /// The frame of a text delta or of a clear delta does not pass its
    /// checksum, or its payload does not decode, or a scan of the deltas
    /// gave a key outside the scan or out of order. The error names the
    /// catalog, the index, the rid of a text delta and the tid, never the
    /// text.
    #[error("corrupt text delta: catalog {catalog:?}, index {index:?}, {}, tid {tid:?}", rid_text(*.rid))]
    CorruptText {
        /// The oid of the catalog.
        catalog: Oid,
        /// The index id.
        index: String,
        /// The rid of a text delta. A clear delta has none.
        rid: Option<i32>,
        /// The tid of the delta, when the key gives it, else 0.
        tid: Tid,
    },

    /// A call that stages a delta has a bad argument: an empty index id or
    /// one longer than 255 bytes, a language longer than 35 bytes or not
    /// ASCII, or a rid outside the signed 32-bit range. The call stages
    /// nothing.
    #[error("invalid text delta: {0}")]
    InvalidText(&'static str),

    /// A text delta is over `max-record-size`, or takes the transaction
    /// past `max-transaction-size`. The transaction refuses the call and
    /// stages nothing. The message holds no text.
    #[error("text delta refused: {} of {size} bytes, over {} ({max} bytes)", .limit.subject(), .limit.key())]
    TextTooLarge {
        /// The limit that refused the call.
        limit: SizeLimit,
        /// The size that the call gives, in bytes.
        size: u64,
        /// The limit, in bytes.
        max: u64,
    },

    /// A put of a derivation names a record that the store does not hold,
    /// or a deletion (ADR 0064, section 7). The put writes nothing.
    #[error("no record for a derivation: oid {oid:?}, tid {tid:?}")]
    NoRecord {
        /// The oid of the record.
        oid: Oid,
        /// The tid of the record.
        tid: Tid,
    },

    /// A part of a derivation does not pass its checksum, a part is
    /// missing or extra, the parts do not give the length that part 0
    /// states, or a scan gave a key outside the scan or out of order. A
    /// read never gives an absent value for it. The error names the oid,
    /// the tid, the kind and the name, never the value.
    #[error("corrupt derivation: oid {oid:?}, tid {tid:?}, kind {kind:?}, name {name:?}")]
    CorruptDerivation {
        /// The oid of the record of the value.
        oid: Oid,
        /// The tid of the record of the value, when the key gives it,
        /// else 0.
        tid: Tid,
        /// The kind of the value.
        kind: String,
        /// The name of the value.
        name: String,
    },

    /// A call of the derivations has a bad argument: a kind of 0 bytes or
    /// of more than 255 bytes, a name of more than 255 bytes, or a value of
    /// more than 16 MiB. The call writes nothing.
    #[error("invalid derivation call: {0}")]
    InvalidDerivation(&'static str),

    /// A put of vectors names a text delta that the store does not hold
    /// (ADR 0071, section 4). The put writes nothing.
    #[error(
        "no text delta for a vector: catalog {catalog:?}, index {index:?}, rid {rid}, tid {tid:?}"
    )]
    NoDelta {
        /// The oid of the catalog.
        catalog: Oid,
        /// The index id.
        index: String,
        /// The rid.
        rid: i32,
        /// The tid of the delta.
        tid: Tid,
    },

    /// A row of `vectors` does not pass its checksum, its payload does not
    /// decode, a component is not finite, or a read found its key out of
    /// its range or its number out of order (ADR 0071, section 5). A read
    /// never gives an absent vector for it. The error names the catalog,
    /// the index, the rid, the tid of the delta, the model and the number
    /// of the passage, never a component.
    #[error(
        "corrupt vector: catalog {catalog:?}, index {index:?}, rid {rid}, tid {tid:?}, model {model:?}, passage {number}"
    )]
    CorruptVector {
        /// The oid of the catalog.
        catalog: Oid,
        /// The index id.
        index: String,
        /// The rid.
        rid: i32,
        /// The tid of the delta.
        tid: Tid,
        /// The model id.
        model: String,
        /// The number of the passage.
        number: u32,
    },

    /// A call of the vectors has a bad argument: a model id of 0 or of
    /// more than 255 bytes, a passage that does not fall inside the text of
    /// its delta or on characters, passages whose starts do not increase,
    /// a dimension of 0, of more than 65,535 or not the same for each
    /// passage, a component that is not finite in its encoding, or a delta
    /// that is an unindex (ADR 0071, section 4). The call writes nothing.
    #[error("invalid vector call: {0}")]
    InvalidVector(&'static str),

    /// A call of the outbox has a bad argument: a topic of 0 or of more
    /// than 255 bytes, a consumer name of 0 or of more than 255 bytes, a
    /// payload of more than 1 MiB, a read limit of 0, or the tid of an
    /// acknowledgement after the last published tid. The call changes
    /// nothing.
    #[error("invalid outbox call: {0}")]
    InvalidOutbox(&'static str),

    /// A keep or a release of a revision has a bad argument: an owner of 0
    /// or of more than 255 bytes (ADR 0066, section 7). The call stages
    /// nothing.
    #[error("invalid mark: {0}")]
    InvalidMark(&'static str),

    /// The frame of a mark does not pass its checksum, its key does not
    /// parse, or a scan of the marks gave a key outside the scan or out of
    /// order. The error names the revision of the mark, when the key gives
    /// it, else 0 for both.
    #[error("corrupt mark: oid {oid:?}, tid {tid:?}")]
    CorruptMark {
        /// The oid of the revision.
        oid: Oid,
        /// The tid of the revision.
        tid: Tid,
    },

    /// A message is over `max-record-size` with its topic, or its payload
    /// takes the transaction past `max-transaction-size`, or the message
    /// takes the transaction past the bound of the outbox: 1,000 messages
    /// or 1 MiB of payloads. The transaction refuses the call and stages
    /// nothing. The message holds no payload.
    #[error(
        "message refused: {} of {size} {}, over {} ({max} {})",
        .limit.subject(), .limit.unit(), .limit.bound(), .limit.unit()
    )]
    OutboxTooLarge {
        /// The bound that refused the call.
        limit: OutboxLimit,
        /// The size that the call gives, in the unit of the bound.
        size: u64,
        /// The bound, in its unit.
        max: u64,
    },

    /// The topic has no consumer of this name. The empty topic is the
    /// topic of the named consumers of the feed.
    #[error("unknown consumer {consumer:?} of the topic {topic:?}")]
    UnknownConsumer {
        /// The topic.
        topic: String,
        /// The name of the consumer.
        consumer: String,
    },

    /// The sweep step dropped the consumer: a message after its position
    /// was older than `outbox-max-age` (ADR 0064, section 4). Its reads and
    /// its acknowledgements fail until a subscribe makes it live again.
    #[error("the consumer {consumer:?} of the topic {topic:?} is dropped")]
    ConsumerDropped {
        /// The topic.
        topic: String,
        /// The name of the consumer.
        consumer: String,
    },

    /// The frame of a message does not pass its checksum, or a scan of the
    /// messages gave a key outside the scan or out of order. The error
    /// names the topic, the tid and the index, never the payload.
    #[error("corrupt message: topic {topic:?}, tid {tid:?}, index {index}")]
    CorruptMessage {
        /// The topic, when the key gives it.
        topic: String,
        /// The tid of the message, when the key gives it, else 0.
        tid: Tid,
        /// The index of the message, when the key gives it, else 0.
        index: u32,
    },

    /// The row of a consumer does not pass its checksum, or its payload
    /// does not decode.
    #[error("corrupt consumer: topic {topic:?}, consumer {consumer:?}")]
    CorruptConsumer {
        /// The topic.
        topic: String,
        /// The name of the consumer.
        consumer: String,
    },

    /// A named consumer of the feed asked for a position before the pack
    /// watermark whose transaction row a pack removed (ADR 0062, section
    /// 6; ADR 0064, section 5). The call leaves the consumer as it was.
    #[error("the feed from {from:?} is packed: the pack watermark is {watermark:?}")]
    FeedPacked {
        /// The position that the call asked for.
        from: Tid,
        /// The pack watermark.
        watermark: Tid,
    },

    /// Another transaction committed another text for a key of a text
    /// delta of this transaction since its snapshot, or reserves the key
    /// in its own commit, or a pack ran at or after the snapshot. This is
    /// a `ConflictError` of ZODB on the catalog.
    #[error("text conflict: catalog {catalog:?}")]
    TextConflict {
        /// The oid of the catalog.
        catalog: Oid,
    },

    /// Another transaction changed the object since the serial that this
    /// transaction read, or held its lock past the lock timeout, or a
    /// `LockCancel` ended the wait for its lock.
    /// `Txn::conflict_serials` gives the serials of a stale serial.
    #[error("conflict: oid {oid:?}")]
    Conflict {
        /// The object id in conflict.
        oid: Oid,
    },

    /// Another transaction changed an object that this transaction read as
    /// current, since the serial that this transaction read. This is the
    /// `ReadConflictError` of ZODB. `Txn::conflict_serials` gives the
    /// serials.
    #[error("read conflict: oid {oid:?}")]
    ReadConflict {
        /// The object id that this transaction read as current.
        oid: Oid,
    },

    /// An undo cannot undo its transaction: the transaction is at or
    /// before the last pack, the store has no such transaction, or a later
    /// transaction changed an object of it in a way that no tier merges.
    /// This is the `UndoError` of ZODB. `oid` is the object that stops the
    /// undo, when one does.
    #[error("undo refused: {reason}")]
    Undo {
        /// The object that stops the undo.
        oid: Option<Oid>,
        /// Why the undo is refused.
        reason: &'static str,
    },

    /// A lock request is not in ascending oid order. The lock manager
    /// refuses it and takes no lock.
    #[error("lock request out of oid order: oid {oid:?}")]
    LockOrder {
        /// The first oid that is not greater than the oid before it.
        oid: Oid,
    },

    /// The store refuses a call. A two-phase commit call came out of order,
    /// for example `finish` before `vote`, or a restore gave a tid that is
    /// not after the last tid, or no tid, oid or sequence value is left, or
    /// an oid is reserved.
    #[error("two-phase commit out of order: {0}")]
    Protocol(&'static str),

    /// A `store` or a `store_blob` is over a size limit of the store. The
    /// transaction refuses the call and stages nothing. The message names
    /// the configuration key of the limit, and holds no pickle bytes.
    #[error(
        "store of oid {oid:?} refused: {} of {size} bytes, over {limit} ({max} bytes)",
        .limit.subject()
    )]
    TooLarge {
        /// The oid of the refused call.
        oid: Oid,
        /// The limit that refused the call.
        limit: SizeLimit,
        /// The size that the call gives, in bytes: the pickle, the sum of
        /// the pickles of the transaction, or the blob.
        size: u64,
        /// The limit, in bytes.
        max: u64,
    },

    /// The store holds as many bytes as its quota, or more, and the vote
    /// stores a record or a blob. The vote writes nothing and holds no lock
    /// after it. The message names the configuration key, `quota`.
    #[error("vote refused: the store holds {bytes} bytes, at or over quota ({quota} bytes)")]
    QuotaExceeded {
        /// The bytes that the store holds, as `Store::stored_bytes` counts
        /// them.
        bytes: u64,
        /// The quota, in bytes.
        quota: u64,
    },

    /// A thread that did not begin the transaction called `store`,
    /// `store_blob`, `restore`, `check_current_serial` or `vote`. The
    /// transaction refuses the call and does not change.
    #[error("the call came from a thread that did not begin the transaction")]
    WrongThread,

    /// A finish failed before, so the outcome of its commit is unknown.
    /// The store refuses every finish until it is reopened.
    #[error("a finish failed: reopen the store to commit again")]
    Halted,

    /// Another open store holds the lock of the store directory, or of the
    /// blob directory.
    #[error("the store or its blob directory is locked by another open store")]
    Locked,

    /// The store is the standby of a pair of servers (ADR 0075): its row
    /// `standby` is in `meta`. Only a server with a peer opens it for
    /// writes, because another write would leave the history of its leader.
    #[error(
        "the store is the standby of another server, so it opens for reads only: start the server with its peer, or promote it with zoe admin promote"
    )]
    Standby,

    /// The store is open for reads only. It refuses every write.
    #[error("the store is open for reads only")]
    ReadOnly,

    /// The store was not closed cleanly. A read-only open cannot rebuild
    /// the free-space map of its database. Open the store once with a
    /// writer: the writer rebuilds it. `Store::open_read_only` gives it.
    /// `Store::open_read_only_repairing` repairs the store instead.
    #[error(
        "the store was not closed cleanly: open it once with a writer, which rebuilds the free-space map of its database"
    )]
    NotClosedCleanly,

    /// The store was not closed cleanly, and its repair failed.
    /// `Store::open_read_only_repairing` opens the database file for
    /// writes to repair it. The source is the error of that open or of the
    /// repair. An error of the system stays as it is: for example
    /// `Read-only file system (os error 30)` on a read-only file system,
    /// or `Permission denied (os error 13)` for a file without write
    /// permission.
    #[error("the store was not closed cleanly, and its repair failed: {0}")]
    RepairFailed(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// The store is closed. A transaction iterator or a blob file outlived
    /// its store. `Store::pack_until` also gives it when its stop ends the
    /// pack between two batches.
    #[error("the store is closed")]
    Closed,

    /// The store has blob records, but its blob directory has no layout
    /// file. The first blob of a store creates the layout file before any
    /// blob record, so this is not the blob directory of the store: the
    /// blob directory option is missing or wrong, or the directory is not
    /// mounted. A writer open refuses the store, so that it does not start
    /// a second blob directory.
    #[error(
        "the store has blobs, but the blob directory {} has no layout file: open the store with its blob directory",
        path.display()
    )]
    MissingBlobDir {
        /// The blob directory that the open found without a layout file.
        path: PathBuf,
    },

    /// The blob directory is the one of another store. Its file
    /// `.identity` holds the identity of another store, or the store has
    /// blob records and the directory holds blob files that the store has
    /// no record of, and no blob file of the store where the check looks.
    /// The blob directory option is wrong, or the store and its blob
    /// directory do not come from the same copy. The call that refuses the
    /// directory changes nothing in it.
    #[error(
        "the blob directory {} is the one of another store: open the store with its own blob directory. \
         When this directory is the one of the store, remove the file .identity in it: the next open for writes writes it again",
        path.display()
    )]
    ForeignBlobDir {
        /// The blob directory of the other store.
        path: PathBuf,
    },

    /// The blob directory has no layout file, and it holds files of
    /// another program. A writer open refuses it, so that the recovery of
    /// the blob store never removes those files. A blob directory without
    /// a layout file can hold only an empty `tmp/`, or a `tmp/` with only
    /// the new layout file that a stopped first blob left.
    #[error(
        "the blob directory {} has no layout file and holds other files: give an empty or a missing directory",
        path.display()
    )]
    NotBlobDir {
        /// The blob directory.
        path: PathBuf,
    },

    /// The store has records at or before the pack tid, and no state of the
    /// root object at the pack tid or after it. The mark of a pack with
    /// garbage collection starts at the root object, so such a pack would
    /// remove the older objects. It changes nothing. A pack with
    /// `Options::pack_gc` false packs the store.
    #[error(
        "the store has no root object (oid 0) at the pack time or after it, so a pack with garbage collection would remove its older objects: check the store, or pack it with pack-gc false"
    )]
    NoRoot,

    /// The store is not in a format that this code reads. Pack also gives
    /// it for a record whose persistent references it cannot read: the
    /// text then names the oid and the tid of the record.
    #[error("unknown store format: {0}")]
    Format(String),

    /// The store is encrypted, and the open gave no key (ADR 0065). The
    /// open read no frame.
    #[error(
        "the store is encrypted: give its key with encryption-key-file, encryption-key-command or ZOE_ENCRYPTION_KEY"
    )]
    KeyRequired,

    /// The open gave a key, and the store is not encrypted (ADR 0065). A
    /// store is encrypted from its creation, so the open refuses it.
    #[error("the store is not encrypted: open it without a key")]
    NotEncrypted,

    /// The key that the open gave is not the key of the store (ADR 0065).
    /// The message gives both key ids, never a key.
    #[error("{}", wrong_key(*store, *given, folder.as_deref()))]
    WrongKey {
        /// The key id that the row `encryption` of the store names.
        store: crate::crypt::KeyId,
        /// The key id of the key given.
        given: crate::crypt::KeyId,
        /// The folder of the store whose row does not open: a level of a
        /// fork, or `None` when the error does not name it.
        folder: Option<PathBuf>,
    },

    /// The source of a wrapping key failed: a key file that does not read,
    /// a key command that fails, a text that is not a key, or two sources
    /// (ADR 0065, section 6). The text names the source, never a key.
    #[error("encryption key: {0}")]
    KeySource(String),

    /// The store cannot do what the call asks: an encrypted store refuses
    /// a blob (ADR 0065).
    #[error("unsupported: {0}")]
    Unsupported(&'static str),

    /// A fork cannot open or cannot do what the call asks (ADR 0063). The
    /// text names the fork or the base, and the cause: the folder of a new
    /// fork is in a directory of a base; the base is missing, was packed
    /// after the fork tid, is not the base, or was not closed cleanly; a
    /// durable namespace of the base changed after the fork tid; a fork row
    /// is missing or does not decode; the call is a backup of a fork; or
    /// the call migrates a fork whose base has another format.
    #[error("fork: {0}")]
    Fork(String),

    /// The backend failed.
    #[error("backend error: {0}")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// An I/O operation failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// A redb storage backend failed. Its I/O error becomes `Io`.
impl From<redb::BackendError> for ZoeError {
    fn from(error: redb::BackendError) -> Self {
        ZoeError::Io(error.into())
    }
}

/// Return the message of `WrongKey`.
fn wrong_key(
    store: crate::crypt::KeyId,
    given: crate::crypt::KeyId,
    folder: Option<&std::path::Path>,
) -> String {
    let store_text = match folder {
        Some(folder) => format!("the store {}", folder.display()),
        None => "the store".to_owned(),
    };
    format!("wrong key: {store_text} needs the key {store}, and the key given is {given}")
}

/// Return the words of a rid in the message of `CorruptText`.
fn rid_text(rid: Option<i32>) -> String {
    match rid {
        Some(rid) => format!("rid {rid}"),
        None => "a clear delta".to_owned(),
    }
}
