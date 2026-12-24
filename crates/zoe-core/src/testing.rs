//! A test hook that reads and rewrites the stored bytes of a row, so that
//! a test can damage a frame and check that every read detects it. It
//! also writes and removes a row of `meta`, so that a test can make a
//! store of an older format. Each hook that reads or changes stored bytes
//! first folds the whole write-ahead log, then works on the tables.
//!
//! The module also holds the helpers that the tests of this crate share:
//! the unit tests and the integration tests. `tests/support` holds the
//! helpers that only the integration tests use.
//!
//! The feature `testing` builds this module and the test hooks of
//! `Store`. Only dev-dependencies turn the feature on, so only test builds
//! have the hook. A release build never has it.

mod compare;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::{self, Read};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use zoe_pickle::python::{Heap, Pickler, Value};

use crate::clock::Clock;
use crate::commit::Txn;
use crate::error::{Result, ZoeError};
use crate::format::pair::{FIXED, Identity};
use crate::format::{Codec, Compression};
use crate::kv::Flavour;
use crate::store::{Options, Store};
use crate::stream::BOUNDS;
use crate::types::{Oid, Tid};
use crate::vfs::{DirLock, MemFile, MemVfs, Vfs, WriteFile};

pub use compare::{Contents, Difference, assert_none, assert_same, contents, differences};

/// A row of a store: its key space and its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Key {
    /// The record of the oid at the tid, in `records`.
    Record(Oid, Tid),
    /// The blob record of the oid at the tid, in `blobs`.
    Blob(Oid, Tid),
    /// The transaction row of the tid, in `txns`.
    Txn(Tid),
    /// The row of the sequence of the name, in `sequences`.
    Sequence(&'static str),
}

/// Return the bytes that `store` holds under `key`, as stored. A row that
/// does not exist is a `Backend` error.
pub fn read_frame(store: &Store, key: Key) -> Result<Vec<u8>> {
    store.fold()?;
    store
        .backend
        .read_stored(key)?
        .ok_or_else(|| ZoeError::Backend(format!("no row under {key:?}").into()))
}

/// Store `bytes` under `key` in `store`, in place of the row. The hook
/// checks nothing and changes no other row.
pub fn write_frame(store: &Store, key: Key, bytes: &[u8]) -> Result<()> {
    store.fold()?;
    store.backend.write_stored(key, bytes)
}

/// Store `bytes` in the row `key` of `meta`. The hook checks nothing and
/// changes no other row. The open store keeps the state that it read at
/// its open, so the change counts from the next open.
pub fn write_meta(store: &Store, key: &str, bytes: &[u8]) -> Result<()> {
    store.fold()?;
    store.backend.write_meta_stored(key, Some(bytes))
}

/// Remove the row `key` of `meta`, as `write_meta` changes it. A row that
/// does not exist is a `Backend` error.
pub fn remove_meta(store: &Store, key: &str) -> Result<()> {
    store.fold()?;
    store.backend.write_meta_stored(key, None)
}

/// Run `work`. Each store that it creates on this thread gets the identity
/// `identity`, so two runs can write the same bytes.
pub fn with_identity<T>(identity: Identity, work: impl FnOnce() -> T) -> T {
    /// Gives a random identity again, also after a panic of `work`.
    struct Fixed;
    impl Drop for Fixed {
        fn drop(&mut self) {
            FIXED.set(None);
        }
    }
    FIXED.set(Some(identity));
    let _fixed = Fixed;
    work()
}

/// Run `work`. In each apply of a stream that starts on this thread, a
/// catch-up holds at most `held` bytes in memory, and a write of a copy
/// takes about `write` bytes. So a small store goes the way of a large one.
pub fn with_catch_up<T>(held: usize, write: usize, work: impl FnOnce() -> T) -> T {
    /// Gives the bounds of production again, also after a panic of `work`.
    struct Bounded;
    impl Drop for Bounded {
        fn drop(&mut self) {
            BOUNDS.set(None);
        }
    }
    BOUNDS.set(Some((held, write)));
    let _bounded = Bounded;
    work()
}

/// Return the key of the row of `key` in the namespace `name`, as the
/// format writes it.
pub fn kv_row_key(name: &[u8], key: &[u8]) -> Vec<u8> {
    crate::format::kv_key(name, key)
}

/// Return the key of the index of the expiries for the row `row` that
/// expires at `expiry`, in milliseconds since the Unix epoch.
pub fn kv_expiry_key(expiry: u64, row: &[u8]) -> Vec<u8> {
    crate::format::kv_expiry_key(expiry, row)
}

/// Return the bytes that `store` holds for the row `row` of the namespaces
/// of `flavour`, as stored. A row that does not exist is a `Backend` error.
pub fn read_kv_frame(store: &Store, flavour: Flavour, row: &[u8]) -> Result<Vec<u8>> {
    store.fold()?;
    store
        .backend
        .kv_row(flavour, row)?
        .ok_or_else(|| ZoeError::Backend("no namespace row under the key".into()))
}

/// Store `bytes` for the row `row` of the namespaces of `flavour` in
/// `store`, in place of the row, or remove the row for `None`. The hook
/// checks nothing and changes no other row.
pub fn write_kv_frame(
    store: &Store,
    flavour: Flavour,
    row: &[u8],
    bytes: Option<&[u8]>,
) -> Result<()> {
    store.fold()?;
    store.backend.write_kv_stored(Some(flavour), row, bytes)
}

/// Put `key` in the index of the expiries of `store`, or remove it for
/// `false`. The hook checks nothing and changes no other row.
pub fn write_kv_expiry_key(store: &Store, key: &[u8], present: bool) -> Result<()> {
    store.fold()?;
    store
        .backend
        .write_kv_stored(None, key, present.then_some(&[][..]))
}

/// Return the key of `text_deltas` of a delta at `tid`: a text delta of
/// `rid` in `index` of `catalog`, or a clear delta of the index for `None`.
pub fn text_delta_key(catalog: Oid, index: &str, rid: Option<i32>, tid: Tid) -> Vec<u8> {
    let prefix = match rid {
        Some(rid) => crate::format::text::text_prefix(catalog, index, rid),
        None => crate::format::text::clear_prefix(catalog, index),
    };
    crate::format::text::delta_key(&prefix, tid)
}

/// Return the frame of the delta `key` with the previous serial `prev` and
/// `payload` as it is, codec 0, as the store writes it.
pub fn text_frame(key: &[u8], prev: Tid, payload: &[u8]) -> Vec<u8> {
    use crate::format::{KeySpace, MAIN_BRANCH, encode_frame};
    encode_frame(KeySpace::TextDeltas, key, MAIN_BRANCH, prev, payload)
}

/// Return the payload of a text delta in `language` with `text`.
pub fn text_payload(language: &str, text: &str) -> Vec<u8> {
    crate::format::text::encode_payload(language, text)
}

/// Return the key of `text_txn` of the delta `key`, a key of
/// `text_deltas`.
pub fn text_txn_key(key: &[u8]) -> Vec<u8> {
    crate::format::text::txn_key_of(key).expect("a key of a delta ends in its tid")
}

/// Return the bytes that `store` holds for the delta `key` in
/// `text_deltas`, as stored. A row that does not exist is a `Backend`
/// error.
pub fn read_text_frame(store: &Store, key: &[u8]) -> Result<Vec<u8>> {
    store.fold()?;
    let at = std::ops::Bound::Included(key);
    store
        .backend
        .text_rows(at, at, 1)?
        .pop()
        .map(|(_, frame)| frame)
        .ok_or_else(|| ZoeError::Backend("no delta under the key".into()))
}

/// Store `bytes` for the delta `key` in `text_deltas` of `store`, in place
/// of the row, or remove the row for `None`. The hook checks nothing and
/// changes no other row: the key in `text_txn` stays.
pub fn write_text_frame(store: &Store, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
    store.fold()?;
    store.backend.write_text_stored(false, key, bytes)
}

/// Put `key` in `text_txn` of `store`, or remove it for `false`. The hook
/// checks nothing and changes no other row.
pub fn write_text_txn_key(store: &Store, key: &[u8], present: bool) -> Result<()> {
    store.fold()?;
    store
        .backend
        .write_text_stored(true, key, present.then_some(&[][..]))
}

/// Return the key of the part `part` of the derivation `(oid, tid, kind,
/// name)` in `derivations`.
pub fn derivation_key(oid: Oid, tid: Tid, kind: &str, name: &str, part: u32) -> Vec<u8> {
    crate::format::outbox::derivation_key(crate::format::outbox::DerivationKey {
        oid,
        tid,
        kind,
        name,
        part,
    })
    .expect("a kind of 1 to 255 bytes and a name of at most 255 bytes")
}

/// Return the bytes that `store` holds for the part `key` of
/// `derivations`, as stored. A part that does not exist is a `Backend`
/// error.
pub fn read_derivation_frame(store: &Store, key: &[u8]) -> Result<Vec<u8>> {
    use std::ops::Bound::Included;
    let mut rows = store
        .backend
        .derivation_rows(Included(key), Included(key), false, 1)?;
    match rows.pop() {
        Some((_, bytes)) => Ok(bytes),
        None => Err(ZoeError::Backend("no such part of a derivation".into())),
    }
}

/// Store `bytes` for the part `key` in `derivations` of `store`, in place
/// of the part, or remove the part for `None`. The hook checks nothing and
/// changes no other row.
pub fn write_derivation_frame(store: &Store, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
    store.backend.write_derivation_stored(key, bytes)
}

/// Run `hook` in the backend write of each later put of a derivation of
/// `store`, before its commit, or run nothing for `None`. A test holds a
/// put in its write with it.
pub fn hold_puts(store: &Store, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
    store.derivations.set_hook(hook);
}

pub use crate::pack::StepKind;

/// Run `hook` in each later step of a pack and of a close of `store`
/// (ADR 0066, section 8), or run nothing for `None`. The hook runs under
/// the commit sequencer, before the backend commit of the step, with the
/// kind and the number of the rows that the step writes. A test counts
/// the rows of each step with it.
pub fn watch_pack_steps(store: &Store, hook: Option<Arc<dyn Fn(StepKind, usize) + Send + Sync>>) {
    store.packing.set_hook(hook);
}

/// Return each nonce that the frame key of `store` gave since its open, in
/// the order of the seals: the frames of the commits, of the log, of the
/// rows that a pack wrote again and of every other write. A plain store
/// gives none. Each open has its own frame key, so a test that reopens the
/// store adds the nonces of each open.
pub fn sealed_nonces(store: &Store) -> Vec<[u8; 12]> {
    store
        .backend
        .frames()
        .key()
        .map(|key| key.given())
        .unwrap_or_default()
}

/// A frame that the tables of a store hold.
#[derive(Clone, Debug)]
pub struct StoredFrame {
    /// The key space of its table.
    pub space: crate::format::KeySpace,
    /// The key of its row.
    pub key: Vec<u8>,
    /// The frame, as stored.
    pub frame: Vec<u8>,
}

/// Return every row of `table` of `store`, in key order.
fn table_rows(store: &Store, table: crate::scrub::Table) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut all = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let rows = store
            .backend
            .scrub_rows(table, after.as_deref(), 1024, 1 << 20)?;
        let Some(last) = rows.last() else {
            return Ok(all);
        };
        after = Some(last.key.to_vec());
        all.extend(
            rows.into_iter()
                .map(|row| (row.key.to_vec(), row.value.to_vec())),
        );
    }
}

/// Return every frame that the tables of `store` hold, after a fold of
/// the whole log: `records`, `blobs`, `txns`, `sequences`, the two tables
/// of the namespaces, `text_deltas`, `vectors`, `outbox`, `outbox_consumers`,
/// `derivations`, `pack_window`, `pack_marks` and `pack_kept`, in this
/// order, each in key order.
pub fn stored_frames(store: &Store) -> Result<Vec<StoredFrame>> {
    use crate::format::KeySpace;
    use crate::scrub::Table;
    store.fold()?;
    let tables = [
        (Table::Records, KeySpace::Records),
        (Table::Blobs, KeySpace::Blobs),
        (Table::Txns, KeySpace::Txns),
        (Table::Sequences, KeySpace::Sequences),
        (Table::Kv(Flavour::Ephemeral), KeySpace::KvEphemeral),
        (Table::Kv(Flavour::Durable), KeySpace::KvDurable),
        (Table::TextDeltas, KeySpace::TextDeltas),
        (Table::Vectors, KeySpace::Vectors),
        (Table::Outbox, KeySpace::Outbox),
        (Table::OutboxConsumers, KeySpace::OutboxConsumers),
        (Table::Derivations, KeySpace::Derivations),
        (Table::PackWindow, KeySpace::PackWindow),
        (Table::PackMarks, KeySpace::PackMarks),
        (Table::PackKept, KeySpace::PackKept),
    ];
    let mut frames = Vec::new();
    for (table, space) in tables {
        frames.extend(
            table_rows(store, table)?
                .into_iter()
                .map(|(key, frame)| StoredFrame { space, key, frame }),
        );
    }
    Ok(frames)
}

/// Return every key of the two indexes of `store`, after a fold of the
/// whole log: the keys of `txn_oids`, then the keys of `text_txn`, each in
/// key order.
pub fn index_keys(store: &Store) -> Result<Vec<Vec<u8>>> {
    use crate::scrub::Table;
    store.fold()?;
    let mut keys = Vec::new();
    for table in [Table::TxnOids, Table::TextTxn] {
        keys.extend(table_rows(store, table)?.into_iter().map(|(key, _)| key));
    }
    Ok(keys)
}

/// Return every key of `pack_window` of `store`, in key order: the keys of
/// the headers, then the keys of the rows. On a fork, the hook reads the
/// table of the overlay.
pub fn window_keys(store: &Store) -> Result<Vec<Vec<u8>>> {
    use std::ops::Bound::Unbounded;
    store.fold()?;
    let rows = store
        .own_rows()
        .window_rows(Unbounded, Unbounded, usize::MAX)?;
    Ok(rows.into_iter().map(|(key, _)| key.to_vec()).collect())
}

/// Return the bytes that `store` holds for the row `key` of
/// `pack_window`, as stored. The hook first folds the whole write-ahead
/// log. A row that does not exist is a `Backend` error.
pub fn read_window_frame(store: &Store, key: &[u8]) -> Result<Vec<u8>> {
    use std::ops::Bound::Included;
    store.fold()?;
    match store
        .own_rows()
        .window_rows(Included(key), Included(key), 1)?
        .pop()
    {
        Some((_, bytes)) => Ok(bytes.to_vec()),
        None => Err(ZoeError::Backend("no such row of the window".into())),
    }
}

/// Store `bytes` for the row `key` of `pack_window` in place of the row,
/// or remove the row for `None`. The hook first folds the whole
/// write-ahead log. It checks nothing and changes no other row.
pub fn write_window_frame(store: &Store, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
    store.fold()?;
    store.own_rows().write_window_stored(key, bytes)
}

/// Store `bytes` for the row `key` of `vectors` in place of the row, or
/// remove the row for `None`. The write creates the table when the store
/// has none. The hook first folds the whole write-ahead log. It checks
/// nothing and changes no other row.
pub fn write_vector_frame(store: &Store, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
    store.fold()?;
    store.own_rows().write_vector_stored(key, bytes)
}

/// Return the stored frame of the row `key` of `vectors`, as the store
/// holds it: of a fork, the row of its overlay. Fail with `Backend` when
/// the row does not exist.
pub fn read_vector_frame(store: &Store, key: &[u8]) -> Result<Vec<u8>> {
    use std::ops::Bound::Included;
    let mut rows = store
        .own_rows()
        .vector_rows(Included(key), Included(key), 1)?;
    match rows.pop() {
        Some((_, bytes)) => Ok(bytes),
        None => Err(ZoeError::Backend("no such row of vectors".into())),
    }
}

/// Return the key of the message `index` of `topic` in the commit `tid`,
/// in `outbox`.
pub fn message_key(topic: &str, tid: Tid, index: u32) -> Vec<u8> {
    crate::format::outbox::message_key(crate::format::outbox::MessageKey { topic, tid, index })
        .expect("a topic of 1 to 255 bytes")
}

/// Return the key of the consumer `name` of `topic` in
/// `outbox_consumers`. The empty topic is the topic of the feed.
pub fn consumer_key(topic: &str, name: &str) -> Vec<u8> {
    crate::format::outbox::consumer_key(topic, name)
        .expect("a topic of at most 255 bytes and a name of 1 to 255 bytes")
}

/// Return the bytes that `store` holds for the message `key`, or for the
/// consumer `key` when `consumers` is true, as stored. The hook first
/// folds the whole write-ahead log. A row that does not exist is a
/// `Backend` error.
pub fn read_outbox_frame(store: &Store, consumers: bool, key: &[u8]) -> Result<Vec<u8>> {
    use std::ops::Bound::Included;
    store.fold()?;
    let mut rows = if consumers {
        store
            .backend
            .consumer_rows(Included(key), Included(key), 1)?
    } else {
        store
            .backend
            .outbox_rows(Included(key), Included(key), 1, true)?
    };
    match rows.pop() {
        Some((_, bytes)) => Ok(bytes),
        None => Err(ZoeError::Backend("no such row of the outbox".into())),
    }
}

/// Store `bytes` for the message `key`, or for the consumer `key` when
/// `consumers` is true, in place of the row, or remove the row for
/// `None`. The hook first folds the whole write-ahead log. It checks
/// nothing and changes no other row.
pub fn write_outbox_frame(
    store: &Store,
    consumers: bool,
    key: &[u8],
    bytes: Option<&[u8]>,
) -> Result<()> {
    store.fold()?;
    store.backend.write_outbox_stored(consumers, key, bytes)
}

/// Return the key of the mark of `owner` on the revision of `oid` at `tid`,
/// in `pack_marks`.
pub fn mark_key(oid: Oid, tid: Tid, owner: &str) -> Vec<u8> {
    crate::format::window::mark_key(oid, tid, owner).expect("an owner of 1 to 255 bytes")
}

/// Return the bytes that `store` holds for the mark `key`, or for the kept
/// revision `key` (the key of its record) when `kept` is true, as stored.
/// The hook first folds the whole write-ahead log. A row that does not
/// exist is a `Backend` error.
pub fn read_mark_frame(store: &Store, kept: bool, key: &[u8]) -> Result<Vec<u8>> {
    use std::ops::Bound::Included;
    store.fold()?;
    let mut rows = if kept {
        let key: [u8; 16] = key
            .try_into()
            .map_err(|_| ZoeError::Backend("a key of pack_kept is 16 bytes".into()))?;
        store
            .backend
            .kept_rows(Included(&key), Included(&key), 1)?
            .into_iter()
            .map(|(key, bytes)| (key.to_vec(), bytes))
            .collect()
    } else {
        store.backend.mark_rows(Included(key), Included(key), 1)?
    };
    match rows.pop() {
        Some((_, bytes)) => Ok(bytes),
        None => Err(ZoeError::Backend("no such row of the marks".into())),
    }
}

/// Store `bytes` for the mark `key`, or for the kept revision `key` when
/// `kept` is true, in place of the row, or remove the row for `None`. The
/// hook first folds the whole write-ahead log. It checks nothing and
/// changes no other row.
pub fn write_mark_frame(store: &Store, kept: bool, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
    store.fold()?;
    store.backend.write_mark_stored(kept, key, bytes)
}

/// Make the store a store of `ZOE format 3`: remove the tables of the
/// deltas and write the name of that format in `meta`. The open store
/// keeps the state that it read at its open, so the change counts from the
/// next open. A store of `ZOE format 4` has the tables of this format, so
/// `write_meta` of its name makes one.
pub fn write_previous_format(store: &Store) -> Result<()> {
    store.fold()?;
    store.backend.write_previous_format_for_test()
}

/// Create the table `name` that `ZOE format 5` or `ZOE format 6`
/// declares, empty, in `store`: `vectors`, `outbox`, `outbox_consumers`,
/// `derivations`, `pack_window`, `pack_marks` or `pack_kept`. The hook
/// checks nothing and changes no row. The open store keeps the state that
/// it read at its open, so the change counts from the next open.
pub fn create_table(store: &Store, name: &str) -> Result<()> {
    store.fold()?;
    store.backend.create_table_for_test(name)
}

/// Return the bytes of an op of the log with a key: the kind, the length
/// of `key` as a `u16`, `key`, then for `Some` the length of the frame as
/// a `u32` and the frame.
pub fn log_op(kind: u8, key: &[u8], frame: Option<&[u8]>) -> Vec<u8> {
    crate::format::wal::keyed_op(kind, key, frame)
}

/// Add `op`, the bytes of an op of an entry of the write-ahead log, after
/// the last op of the newest entry of the log of the store in `vfs`, and
/// write the checksums of the entry again. No store may have `vfs` open.
/// The hook checks nothing: it writes an op that this build never writes.
/// `log_op` gives the bytes of an op. A log without an entry is a
/// `Backend` error.
pub fn add_log_op(vfs: &MemVfs, op: &[u8]) -> Result<()> {
    use redb::StorageBackend;

    use crate::format::wal::{self, EntryHeader, SEGMENT_HEADER_LEN};

    let mut newest: Option<(MemFile, u64, Vec<u8>, Tid)> = None;
    for name in vfs.names() {
        if !(name.starts_with("wal/") && name.ends_with(".wal")) {
            continue;
        }
        let file = vfs.file(&name);
        let mut bytes = vec![0; file.len()? as usize];
        file.read(0, &mut bytes)?;
        let mut at = SEGMENT_HEADER_LEN as usize;
        while let Some(header) = bytes.get(at..).and_then(EntryHeader::decode) {
            let Some(len) = header.len() else { break };
            if newest.as_ref().is_none_or(|(.., last)| header.last > *last) {
                let entry = bytes[at..].to_vec();
                newest = Some((file.clone(), at as u64, entry, header.last));
            }
            at += len as usize;
        }
    }
    let (file, at, entry, _) =
        newest.ok_or_else(|| ZoeError::Backend("no entry in the write-ahead log".into()))?;
    let entry = wal::with_op(&entry, op)
        .ok_or_else(|| ZoeError::Backend("the entry does not read".into()))?;
    file.write(at, &entry)?;
    file.sync_data()?;
    Ok(())
}

/// The declarations of `ZOE format 5` and `ZOE format 6`, the rows of `ZOE
/// format 7` and the codec of the frames, for the tests of the format
/// (ADR 0067, ADR 0071, ADR 0075).
pub mod format {
    pub use crate::format::declared::{self, Declared, Held, Mechanism};
    pub use crate::format::{
        FLAG_SEALED, FORMAT_3_NAME, FORMAT_4_NAME, FORMAT_5_NAME, FORMAT_6_NAME, FORMAT_NAME,
        Frame, FrameError, HEADER_LEN, KeySpace, MAIN_BRANCH, decode_frame, encode_frame,
        encode_kv_ephemeral, fork, kv_key, outbox, pair, record_key, seal, txn_key, vectors,
        window,
    };
}

/// A record that zstd shrinks, so that a store with compression keeps it
/// with codec 1.
pub fn compressible() -> Vec<u8> {
    let mut data = b"\x80\x03capp.content\nDocument\nq\x00.\x80\x03}q\x01(".to_vec();
    for i in 0..500u32 {
        data.extend_from_slice(b"X\x0b\x00\x00\x00descriptionq\x02X\x05\x00\x00\x00title");
        data.extend_from_slice(&i.to_le_bytes());
    }
    data.extend_from_slice(b"u.");
    data
}

/// The length of the header of a frame.
pub const FRAME_HEADER_LEN: usize = crate::format::HEADER_LEN;

/// Encode `data` for the payload of a record frame, as the finish of a
/// store with `compression` encodes it. Return the codec and the payload.
pub fn encode_payload(data: &[u8], compression: Compression) -> (Codec, Cow<'_, [u8]>) {
    crate::format::encode_payload(data, compression)
}

/// Decode the payload `stored` of the codec `codec`, as a read decodes
/// it. Return the data, or `None` when the payload does not decode.
pub fn decode_payload(codec: Codec, stored: &[u8]) -> Option<Cow<'_, [u8]>> {
    crate::format::decode_payload(codec, stored).ok()
}

/// Return the number of zstd compressions of records that this thread
/// made. The finish of a transaction runs on the thread that calls it
/// when no other finish leads a batch, so a test reads what its finish
/// compressed.
pub fn compressions() -> u64 {
    crate::format::compressions()
}

/// The user, the description and the extension of a transaction.
pub type Meta<'m> = (&'m [u8], &'m [u8], &'m [u8]);

/// Vote and finish `txn`. Return the tid of its commit.
pub fn commit_txn<S: Deref<Target = Store>>(mut txn: Txn<S>) -> Tid {
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Commit `writes` in one transaction of `meta`. Each write is an oid,
/// the serial that the transaction read and a pickle. Return the tid.
pub fn commit_as<D: AsRef<[u8]>>(store: &Store, meta: Meta<'_>, writes: &[(Oid, Tid, D)]) -> Tid {
    let (user, description, extension) = meta;
    let mut txn = store.tpc_begin(user, description, extension).unwrap();
    for (oid, serial, data) in writes {
        txn.store(*oid, *serial, data.as_ref()).unwrap();
    }
    commit_txn(txn)
}

/// Commit `writes` in one transaction, as `commit_as` does, with an empty
/// user, description and extension.
pub fn commit_all<D: AsRef<[u8]>>(store: &Store, writes: &[(Oid, Tid, D)]) -> Tid {
    commit_as(store, (b"", b"", b""), writes)
}

/// Commit `data` as the record of `oid` over `serial`, in a transaction
/// with an empty user, description and extension. Return the tid.
pub fn commit(store: &Store, oid: Oid, serial: Tid, data: &[u8]) -> Tid {
    commit_all(store, &[(oid, serial, data)])
}

/// Commit a root object that refers to nothing in a new `store`, and
/// return the tid. A pack with garbage collection needs a root object, and
/// it then removes each older object that no later record refers to.
pub fn commit_root(store: &Store) -> Tid {
    const MAPPING: &[u8] = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01.";
    commit(store, Oid(0), Tid::ZERO, MAPPING)
}

/// Commit `data` as `commit` does. Return the error of the first call that
/// fails: `tpc_begin`, `store`, `vote` or `finish`.
pub fn try_commit(store: &Store, oid: Oid, serial: Tid, data: &[u8]) -> Result<Tid> {
    let mut txn = store.tpc_begin(b"", b"", b"")?;
    txn.store(oid, serial, data)?;
    txn.vote()?;
    txn.finish()
}

/// Return a new oid of `store` other than the root oid 0.
pub fn new_oid(store: &Store) -> Oid {
    loop {
        let oid = store.new_oid().unwrap();
        if oid != Oid(0) {
            return oid;
        }
    }
}

/// Return the pickle of a record of `class` and `state`.
pub fn record(heap: &Heap, class: Value, state: Value) -> Vec<u8> {
    let mut pickler = Pickler::new(heap);
    pickler.dump(class).unwrap();
    pickler.dump(state).unwrap();
    pickler.into_bytes()
}

/// Return the root of ZODB, a `PersistentMapping` that names the merge
/// policy at `policy`, as ZODB writes it.
pub fn root(policy: Oid) -> Vec<u8> {
    [
        &b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x04\x00\x00\x00\
           dataq\x02}q\x03X\x10\x00\x00\x00zoe.merge_policyq\x04C\x08"[..],
        &policy.0.to_be_bytes(),
        b"q\x05czoe.policy\nMergePolicy\nq\x06\x86q\x07Qss.",
    ]
    .concat()
}

/// A new, empty directory for one test, in the temporary directory of the
/// system. Its drop removes the directory and everything in it. When the
/// test panics, the drop keeps the directory, so the files of a failed
/// test stay to read.
///
/// A borrow of it is a path: `Store::open(&dir)`. The directory itself is
/// no `AsRef<Path>`, so a call cannot take it by value and remove the
/// directory at the end of the call.
#[derive(Debug)]
pub struct TempDir(PathBuf);

impl TempDir {
    /// Return the path of the directory.
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Deref for TempDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for &TempDir {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if !thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

/// Return a new, empty directory `zoe-<name>-<process id>` in the temporary
/// directory of the system. A directory of that name that a run before
/// left goes first. The names of the directories of one process must
/// differ.
pub fn fresh_dir(name: &str) -> TempDir {
    let dir = std::env::temp_dir().join(format!("zoe-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    TempDir(dir)
}

/// Wait until `done` is true. Fail the test after 10 s.
pub fn wait_until(done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(10), "timed out");
        thread::sleep(Duration::from_millis(1));
    }
}

/// A clock that moves only when a test moves it. Its clones share the
/// time.
#[derive(Clone, Debug)]
pub struct ManualClock(Arc<Mutex<SystemTime>>);

impl ManualClock {
    /// Return a clock at a fixed time.
    pub fn new() -> Self {
        let start = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        Self(Arc::new(Mutex::new(start)))
    }

    /// Move the clock forward by `by`.
    pub fn advance(&self, by: Duration) {
        *self.0.lock().unwrap() += by;
    }

    /// Return the time of the clock in milliseconds since the Unix epoch.
    pub fn millis(&self) -> u64 {
        let now = *self.0.lock().unwrap();
        now.duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
    }
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for ManualClock {
    fn now(&self) -> SystemTime {
        *self.0.lock().unwrap()
    }
}

/// A clock of the system whose monotonic time moves only when a test moves
/// it. It starts at 0. Its clones share the time.
///
/// The store sees no pause before a batch of large records until the test
/// moves the time. So such a batch goes into the tables when the backlog is
/// empty.
#[derive(Clone, Debug, Default)]
pub struct HeldClock(Arc<Mutex<Duration>>);

impl HeldClock {
    /// Move the monotonic time forward by `by`.
    pub fn advance(&self, by: Duration) {
        *self.0.lock().unwrap() += by;
    }
}

impl Clock for HeldClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }

    fn monotonic(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

/// Open a store in memory with `options` and a clock that the test moves.
pub fn open_with_clock(options: Options) -> (Store, ManualClock) {
    let clock = ManualClock::new();
    let store = Store::open_full(MemVfs::new(), clock.clone(), options).unwrap();
    (store, clock)
}

/// One event that a capture of `tracing` kept: its level, and each field
/// as text.
#[derive(Clone, Debug)]
pub struct Captured {
    /// The level of the event.
    pub level: Level,
    /// Each field of the event and its value as text. The message is the
    /// field `message`.
    pub fields: BTreeMap<String, String>,
}

impl Captured {
    /// Return the message of the event, or an empty text.
    pub fn message(&self) -> &str {
        self.fields.get("message").map_or("", String::as_str)
    }

    /// Return the field `field` as a number, or `None` when it has no
    /// number.
    pub fn number(&self, field: &str) -> Option<u64> {
        self.fields.get(field)?.parse().ok()
    }
}

/// The fields of one event, as text.
#[derive(Default)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_owned(), value.to_string());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().to_owned(), value.to_string());
    }
}

/// A `tracing` subscriber that keeps each event in a list.
struct Capture {
    events: Arc<Mutex<Vec<Captured>>>,
    next_span: AtomicU64,
}

impl Capture {
    fn new(events: &Arc<Mutex<Vec<Captured>>>) -> Self {
        Capture {
            events: Arc::clone(events),
            next_span: AtomicU64::new(1),
        }
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(self.next_span.fetch_add(1, Ordering::Relaxed))
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let captured = Captured {
            level: *event.metadata().level(),
            fields: fields.0,
        };
        crate::lock(&self.events).push(captured);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// Run `f` with a capture of the events of this thread. Return the result
/// of `f` and the events.
pub fn events_of<R>(f: impl FnOnce() -> R) -> (R, Vec<Captured>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let result = tracing::subscriber::with_default(Capture::new(&events), f);
    let events = crate::lock(&events).clone();
    (result, events)
}

/// The events of every thread of the process, once `capture_events` ran.
static EVENTS: OnceLock<Arc<Mutex<Vec<Captured>>>> = OnceLock::new();

/// Install a capture of the events of every thread of the process, once.
pub fn capture_events() {
    EVENTS.get_or_init(|| {
        let events = Arc::new(Mutex::new(Vec::new()));
        tracing::subscriber::set_global_default(Capture::new(&events)).unwrap();
        events
    });
}

/// Return every event that the capture of `capture_events` kept.
pub fn events() -> Vec<Captured> {
    EVENTS
        .get()
        .map_or_else(Vec::new, |events| crate::lock(events).clone())
}

/// The database file of a store.
const DATABASE: &str = "zoe.redb";

/// A `MemVfs` that counts the syncs of the database file and of the files
/// of the write-ahead log. It also counts the growth syncs apart.
/// Its clones share the files and the counts.
///
/// A growth sync is the first sync of the database file after the file
/// becomes longer. redb syncs the database file each time it makes the
/// file longer, also in a commit that does not sync. The store does not
/// ask for these syncs.
#[derive(Clone, Default)]
pub struct CountingVfs {
    vfs: MemVfs,
    syncs: Arc<AtomicU64>,
    growth: Arc<Growth>,
}

/// The growths of a database file and the syncs that follow them.
#[derive(Debug, Default)]
pub struct Growth {
    /// True when the file became longer after its last sync.
    grown: AtomicBool,
    /// The number of growth syncs.
    syncs: AtomicU64,
}

impl Growth {
    /// Note a change of the length of the file from `old` to `new`.
    pub fn set_len(&self, old: u64, new: u64) {
        if new > old {
            self.grown.store(true, Ordering::SeqCst);
        }
    }

    /// Note a sync of the file. Return true for a growth sync.
    pub fn sync(&self) -> bool {
        let grown = self.grown.swap(false, Ordering::SeqCst);
        if grown {
            self.syncs.fetch_add(1, Ordering::SeqCst);
        }
        grown
    }

    /// Return the number of growth syncs.
    pub fn syncs(&self) -> u64 {
        self.syncs.load(Ordering::SeqCst)
    }

    /// Set the number of growth syncs to 0. A growth that waits for its
    /// sync stays.
    pub fn reset(&self) {
        self.syncs.store(0, Ordering::SeqCst);
    }
}

/// A file of `CountingVfs`.
#[derive(Debug)]
pub struct CountedFile {
    file: MemFile,
    /// The count of the database file and of the files of the log, `None`
    /// for another file.
    syncs: Option<Arc<AtomicU64>>,
    /// The growths of the database file, `None` for another file.
    growth: Option<Arc<Growth>>,
}

impl CountingVfs {
    /// Return the number of syncs of the database file and of the files of
    /// the write-ahead log.
    pub fn syncs(&self) -> u64 {
        self.syncs.load(Ordering::SeqCst)
    }

    /// Return the number of growth syncs of the database file.
    pub fn growth_syncs(&self) -> u64 {
        self.growth.syncs()
    }

    /// Return the number of syncs that the store asks for: `syncs` less the
    /// growth syncs.
    pub fn syncs_without_growths(&self) -> u64 {
        self.syncs() - self.growth_syncs()
    }

    fn counted(&self, name: &str, file: MemFile) -> CountedFile {
        let counted = name == DATABASE || name.starts_with("wal/");
        let syncs = counted.then(|| Arc::clone(&self.syncs));
        let growth = (name == DATABASE).then(|| Arc::clone(&self.growth));
        CountedFile {
            file,
            syncs,
            growth,
        }
    }
}

impl redb::StorageBackend for CountedFile {
    fn len(&self) -> std::result::Result<u64, redb::BackendError> {
        self.file.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> std::result::Result<(), redb::BackendError> {
        self.file.read(offset, out)
    }

    fn set_len(&self, len: u64) -> std::result::Result<(), redb::BackendError> {
        if let Some(growth) = &self.growth {
            growth.set_len(self.file.len()?, len);
        }
        self.file.set_len(len)
    }

    fn sync_data(&self) -> std::result::Result<(), redb::BackendError> {
        if let Some(syncs) = &self.syncs {
            syncs.fetch_add(1, Ordering::SeqCst);
        }
        if let Some(growth) = &self.growth {
            growth.sync();
        }
        self.file.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> std::result::Result<(), redb::BackendError> {
        self.file.write(offset, data)
    }
}

impl Vfs for CountingVfs {
    type File = CountedFile;

    fn exists(&self, name: &str) -> io::Result<bool> {
        self.vfs.exists(name)
    }

    fn open(&self, name: &str) -> io::Result<CountedFile> {
        Ok(self.counted(name, self.vfs.open(name)?))
    }

    fn create_new(&self, name: &str) -> io::Result<CountedFile> {
        Ok(self.counted(name, self.vfs.create_new(name)?))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.vfs.rename(from, to)
    }

    fn hard_link(&self, from: &str, to: &str) -> io::Result<()> {
        self.vfs.hard_link(from, to)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.vfs.remove(name)
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.vfs.sync_dir()
    }

    fn sync_dir_at(&self, dir: &str) -> io::Result<()> {
        self.vfs.sync_dir_at(dir)
    }

    fn create_dir(&self, name: &str) -> io::Result<()> {
        self.vfs.create_dir(name)
    }

    fn list_files(&self, dir: &str) -> io::Result<Vec<String>> {
        self.vfs.list_files(dir)
    }

    fn list_entries(&self, dir: &str) -> io::Result<Vec<String>> {
        self.vfs.list_entries(dir)
    }

    fn create_file(&self, name: &str) -> io::Result<Box<dyn WriteFile>> {
        self.vfs.create_file(name)
    }

    fn read_file(&self, name: &str) -> io::Result<Box<dyn Read + Send>> {
        self.vfs.read_file(name)
    }

    fn sync_file(&self, name: &str) -> io::Result<()> {
        self.vfs.sync_file(name)
    }

    fn set_read_only(&self, name: &str) -> io::Result<()> {
        self.vfs.set_read_only(name)
    }

    fn lock_dir(&self, name: &str) -> io::Result<DirLock> {
        self.vfs.lock_dir(name)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.vfs.path(name)
    }
}
