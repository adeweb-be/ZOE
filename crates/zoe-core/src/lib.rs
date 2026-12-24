//! The ZOE storage core.
//!
//! This crate is synchronous. It has no tokio and no Python inside.
//! Both skins call it: the in-process storage (`zoe-py`) and the server
//! (`zoe-server`). The core owns correctness: the data model, two-phase
//! commit, per-OID locks, conflict handling, pack and blobs. A backend
//! owns bytes, behind the internal trait `Backend`.

mod backend;
mod blob;
mod clock;
mod commit;
pub mod crypt;
mod cut;
mod derivation;
mod error;
mod fork;
mod format;
mod guard;
mod kv;
mod lock;
mod mark;
pub mod merge;
mod outbox;
mod pack;
mod pair;
mod read;
mod redb;
mod scrub;
mod sequence;
mod store;
mod stream;
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod testing;
mod text;
mod types;
mod undo;
mod vectors;
pub mod vfs;
mod wal;
pub mod worker;

pub use backend::{BlobRecord, Bytes, Pickle, Record, RecordEncoding, TxnMeta, TxnStatus};
pub use blob::{BlobFile, BlobReader, CheckedBlob, fill};
pub use clock::{
    Clock, SystemClock, Waiter, civil_from_days, civil_from_tid, days_from_civil, tid_seconds,
    timestamp,
};
pub use commit::{Encoded, Finished, IntentLocks, Observer, Txn};
pub use cut::Standing;
pub use derivation::{DerivationCheck, DerivationFinding, Derived, KindTotals, LIST_LIMIT};
pub use error::{Result, ZoeError};
pub use fork::ForkInfo;
pub use format::declared::{Declared, Held, Mechanism, StoredFormat};
pub use format::pair::{Identity, Standby, Term};
pub use format::vectors::{Components as VectorComponents, Encoding as VectorEncoding, Vector};
pub use format::window::{WindowHeader, WindowState};
pub use format::{Codec, Compression, FORMAT_NAME};
pub use guard::SizeLimit;
pub use kv::{
    DurableRow, Flavour, KvCheck, KvFinding, MAX_TTL_SECONDS, SCAN_BYTES, SCAN_LIMIT,
    SWEEP_INTERVAL, SWEEP_LIMIT, Swept,
};
pub use lock::{HeldLock, LockCancel, LockHolder, LockKind};
pub use mark::{KeptRevision, MAX_OWNER_LEN, Mark, MarkCheck, MarkFinding, RestoredKept};
pub use merge::{Mode, Reason, Resolution, Resolved, StructuralMerges};
pub use outbox::{
    BEHIND_LIMIT, Consumer, ConsumerState, DEFAULT_MAX_AGE, Message, OutboxCheck, OutboxFinding,
    OutboxLimit, Published, READ_BYTES, READ_LIMIT, Subscribed, TXN_BYTES, TXN_MESSAGES,
};
pub use pack::{
    ClassTotals, MAX_PACK_PAUSE, OpenPack, PackCap, PackReport, PackRevert, PackWaker, PackWindow,
    WindowCheck, WindowFinding, WindowsClosed,
};
pub use read::{CurrentRecord, HistoryEntry, LoadedRecord, RecordInfo, Transactions, TxnInfo};
pub use scrub::{Fault, Pace, Progress, Row, ScrubReport, Scrubbed, Space};
pub use sequence::Sequence;
pub use store::{Migrated, Options, Store, WriteLog};
pub use stream::{Apply, Commit, Item, Packs, Rows, RowsOf, Stream, Streamed};
pub use text::{LiveText, TextChange, TextCheck, TextDelta, TextFinding, check_rid};
pub use types::{Oid, Tid};
pub use undo::{UndoConflict, Undone, undo_id, undo_tid};
pub use vectors::{
    DeltaVectors, LiveVectors, Passage, StoredVector, VectorCheck, VectorFinding, VectorTotals,
    VectorsDropped, encoding_name,
};

/// Lock `mutex`. A thread that panicked while it held the mutex does not
/// stop the others: they take the data as that thread left it.
pub fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
