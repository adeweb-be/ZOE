//! The calls that stage the work of a transaction before its vote: the
//! stores, the blob stores, the deletions, the restores, the namespace
//! writes and the read-current marks. Each call checks the order of the
//! calls and the size limits before it stages anything.
//!
//! Each call also refuses data that does not fit in a frame, whatever the
//! limits of the store, and a restore transaction makes this check too.
//! The finish cannot write such data, and a failed finish halts the store.

use std::borrow::Cow;
use std::ops::Deref;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use super::{Encoded, Txn};
use crate::blob::{BlobFile, PendingBlob};
use crate::error::{Result, ZoeError};
use crate::format;
use crate::guard::SizeLimit;
use crate::kv::{self, Flavour};
use crate::store::Store;
use crate::types::{Oid, Tid};

// A message always fits in a frame, so `outbox_put` does not check it.
const _: () = assert!(format::outbox::MAX_MESSAGE_LEN < format::MAX_FRAME_DATA);

impl<S: Deref<Target = Store>> Txn<S> {
    /// Stage a new version of `oid`. `serial` is the serial that the client
    /// read; it is `Tid::ZERO` for a new object.
    ///
    /// An empty pickle marks a deletion, so `store` refuses it with
    /// `Protocol`. A restore transaction takes `store` too, with the same
    /// serial check at the vote.
    ///
    /// After a vote, `store` takes only an oid that `vote_resolving` gave
    /// as a conflict. Then `serial` is the serial of the committed record.
    ///
    /// A blob that `store_blob` staged for `oid` stays, as in ZODB.
    ///
    /// A pickle longer than `max-record-size`, or a pickle that takes the
    /// transaction past `max-transaction-size`, fails with `TooLarge`. A
    /// restore transaction checks no size limit.
    pub fn store(&mut self, oid: Oid, serial: Tid, data: &[u8]) -> Result<()> {
        self.check_store(oid, data)?;
        let stored_bytes = self.check_size(oid, data)?;
        self.stage(oid, serial, data, false, stored_bytes)?;
        self.stores = true;
        Ok(())
    }

    /// Stage a deletion of `oid`: a record with an empty pickle. `serial`
    /// is the serial that the client read. This is `deleteObject` of ZODB.
    ///
    /// The vote checks `serial` as it does for `store`: a stale serial
    /// fails the vote with `Conflict`. `vote_resolving` never resolves a
    /// deletion. A restore transaction takes `delete` too, with the same
    /// check.
    ///
    /// The deletion replaces a pickle that the transaction staged for
    /// `oid`, and drops the staged blob of `oid`: a deleted object has no
    /// blob. It counts 0 bytes toward `max-transaction-size`. After a vote,
    /// `delete` fails with `Protocol`.
    pub fn delete(&mut self, oid: Oid, serial: Tid) -> Result<()> {
        self.check_thread()?;
        if self.locked() {
            return Err(ZoeError::Protocol("delete after vote"));
        }
        check_oid(oid)?;
        let stored_bytes = self.check_size(oid, &[])?;
        self.stage(oid, serial, &[], false, stored_bytes)?;
        self.blobs.remove(&oid);
        Ok(())
    }

    /// Check that `store` or `store_blob` can stage `data` for `oid`. A
    /// refused call changes nothing.
    fn check_store(&self, oid: Oid, data: &[u8]) -> Result<()> {
        self.check_thread()?;
        if self.voted() {
            return Err(ZoeError::Protocol("store after vote"));
        }
        if self.locked() && !self.resolving.contains(&oid) {
            return Err(ZoeError::Protocol(
                "store after vote of an oid without conflict",
            ));
        }
        if data.is_empty() {
            return Err(ZoeError::Protocol("store of an empty pickle"));
        }
        check_oid(oid)
    }

    /// Check `data` for `oid` against `max-record-size` and
    /// `max-transaction-size`. Return the new value of `stored_bytes`,
    /// with `data` in it. A refused call changes nothing.
    ///
    /// The callers check the order of the call first, so a call out of
    /// order is `Protocol`, whatever its size.
    pub(super) fn check_size(&self, oid: Oid, data: &[u8]) -> Result<u64> {
        self.check_pickle_size(oid, data.len())
    }

    /// Check a pickle of `size` bytes for `oid`, as `check_size` does.
    fn check_pickle_size(&self, oid: Oid, size: usize) -> Result<u64> {
        if self.is_restore() {
            check_pickle_frame(oid, size)?;
            return Ok(self.stored_bytes);
        }
        let guardrails = &self.store.guardrails;
        guardrails.check(SizeLimit::Record, oid, size as u64)?;
        check_pickle_frame(oid, size)?;
        let size = size as u64;
        // A pickle that replaces a staged pickle of the same oid counts
        // once. The check reads the length of the staged pickle, never its
        // bytes, so a spilled pickle costs no read.
        let staged = self
            .staged
            .record(oid)
            .map_or(0, |staged| staged.pickle_len() as u64);
        let stored_bytes = self
            .stored_bytes
            .saturating_sub(staged)
            .saturating_add(size);
        guardrails.check(SizeLimit::Transaction, oid, stored_bytes)?;
        Ok(stored_bytes)
    }

    /// Check a blob of `size` bytes for `oid` against `max-blob-size`. A
    /// restore transaction checks no size limit.
    fn check_blob_size(&self, oid: Oid, size: u64) -> Result<()> {
        if self.is_restore() {
            return Ok(());
        }
        self.store.guardrails.check(SizeLimit::Blob, oid, size)
    }

    /// Tell if this is a restore transaction. A restore transaction copies
    /// records as they are, so it checks no size limit: a copy never
    /// refuses what its source took.
    pub(super) fn is_restore(&self) -> bool {
        self.tid.is_some()
    }

    /// Stage a write of `value` for `key` in the namespace `name` of
    /// `flavour`. An ephemeral key needs `ttl`, more than 0 and at most
    /// `MAX_TTL_SECONDS`: the finish sets its expiry to the time of the
    /// write of its commit batch plus `ttl`. A durable key takes no TTL.
    ///
    /// The write takes no lock, and the vote checks nothing for it: when
    /// two transactions write one key, the commit with the later tid wins.
    /// A later write of the same key in this transaction replaces this
    /// one. An abort drops it.
    ///
    /// The value counts toward `max-record-size` and
    /// `max-transaction-size` as a pickle does: a refusal is `KvTooLarge`.
    /// A bad name, key or TTL is `InvalidKv`. A call from another thread is
    /// `WrongThread`. A call after the vote, or in a restore transaction,
    /// is `Protocol`. A refused call stages nothing.
    pub fn kv_set(
        &mut self,
        flavour: Flavour,
        name: &str,
        key: &[u8],
        value: &[u8],
        ttl: Option<Duration>,
    ) -> Result<()> {
        self.check_kv(name, key)?;
        let ttl_ms = kv::ttl_millis(flavour, ttl)?;
        self.check_fork_namespace(flavour, name)?;
        let row = format::kv_key(name.as_bytes(), key);
        let stored_bytes = self.check_kv_size(flavour, &row, value.len())?;
        self.stage_kv(flavour, row, Some(value), ttl_ms, stored_bytes)
    }

    /// Stage a delete of `key` in the namespace `name` of `flavour`, with
    /// the rules of `kv_set`. The finish removes the row. A delete of a key
    /// that has no row does nothing.
    pub fn kv_delete(&mut self, flavour: Flavour, name: &str, key: &[u8]) -> Result<()> {
        self.check_kv(name, key)?;
        self.check_fork_namespace(flavour, name)?;
        let row = format::kv_key(name.as_bytes(), key);
        let stored_bytes = self.check_kv_size(flavour, &row, 0)?;
        self.stage_kv(flavour, row, None, 0, stored_bytes)
    }

    /// Stage the message `payload` on `topic` (ADR 0064, section 1). The
    /// leader writes it with the records of the transaction, so it commits
    /// or aborts with them. The messages of a transaction keep the order of
    /// their calls: the index of a message is its place among them.
    ///
    /// A message takes no lock, and the vote checks nothing for it. The
    /// topic and the payload count toward `max-record-size`, and the
    /// payload toward `max-transaction-size`. A transaction stages at most
    /// `TXN_MESSAGES` (1,000) messages and `TXN_BYTES` (1 MiB) of payloads,
    /// on all its topics, so that one read holds it whole. A refusal is
    /// `OutboxTooLarge`. A topic of 0 or of more than 255 bytes and a
    /// payload of more than 1 MiB are `InvalidOutbox`. A call from another
    /// thread is `WrongThread`. A call after the vote, or in a restore
    /// transaction, is `Protocol`. A read-only store fails at the vote with
    /// `ReadOnly`. A refused call stages nothing.
    pub fn outbox_put(&mut self, topic: &str, payload: &[u8]) -> Result<()> {
        self.check_thread()?;
        if self.is_restore() {
            return Err(ZoeError::Protocol("a message in a restore transaction"));
        }
        if self.locked() {
            return Err(ZoeError::Protocol("a message after vote"));
        }
        crate::outbox::check_topic(topic)?;
        if payload.len() > format::outbox::MAX_MESSAGE_LEN {
            return Err(ZoeError::InvalidOutbox("a payload is longer than 1 MiB"));
        }
        let guardrails = &self.store.guardrails;
        guardrails.check_outbox(SizeLimit::Record, (topic.len() + payload.len()) as u64)?;
        let stored_bytes = self.stored_bytes.saturating_add(payload.len() as u64);
        guardrails.check_outbox(SizeLimit::Transaction, stored_bytes)?;
        crate::outbox::check_transaction(
            self.staged.messages().len() + 1,
            self.staged.message_bytes() + payload.len(),
        )?;
        let area = &self.store.backend.staging;
        self.staged.put_message(area, topic, payload)?;
        self.stored_bytes = stored_bytes;
        Ok(())
    }

    /// Stage a text delta: the text `text` in the language `language` of
    /// the document `rid` in the text index `index` of the catalog
    /// `catalog`. `before` is the snapshot of the transaction: the tid
    /// that its Connection loads before.
    ///
    /// The delta takes no lock. The vote reserves its key and checks it
    /// against the deltas committed since `before` (ADR 0060, section 8).
    /// A later delta of the same key in this transaction replaces this one,
    /// and an abort drops it.
    ///
    /// The language and the text count toward `max-record-size`, and the
    /// key and the payload toward `max-transaction-size` and
    /// `staging-memory`: a refusal is `TextTooLarge`. A bad index id or
    /// language is `InvalidText`. A call from another thread is
    /// `WrongThread`. A call after the vote, or in a restore transaction,
    /// is `Protocol`. A refused call stages nothing.
    pub fn text_set(
        &mut self,
        catalog: Oid,
        index: &str,
        rid: i32,
        language: &str,
        text: &str,
        before: Tid,
    ) -> Result<()> {
        self.check_text(index, false)?;
        crate::text::check_language(language)?;
        let payload = format::text::encode_payload(language, text);
        let key = format::text::text_prefix(catalog, index, rid);
        let stored_bytes = self.check_text_size(&key, payload.len(), 0)?;
        self.stage_text(key, Some(&payload), before, false, stored_bytes)
    }

    /// Stage an unindex: the document `rid` leaves the text index `index`
    /// of the catalog `catalog`, with the rules of `text_set`.
    pub fn text_unindex(&mut self, catalog: Oid, index: &str, rid: i32, before: Tid) -> Result<()> {
        self.check_text(index, false)?;
        let key = format::text::text_prefix(catalog, index, rid);
        let stored_bytes = self.check_text_size(&key, 0, 0)?;
        self.stage_text(key, None, before, false, stored_bytes)
    }

    /// Stage a clear delta, which empties the text index `index` of the
    /// catalog `catalog`, with the rules of `text_set`. The call drops the
    /// text deltas of the index that the transaction staged before it. A
    /// text delta staged after it commits at the same tid and stays live.
    /// The vote checks nothing for a clear delta.
    pub fn text_clear(&mut self, catalog: Oid, index: &str) -> Result<()> {
        self.check_text(index, false)?;
        let key = format::text::clear_prefix(catalog, index);
        // The keys of the text deltas of the index: the catalog, the
        // length of the index id and the index id, then the rid.
        let mut texts = catalog.0.to_be_bytes().to_vec();
        texts.push(index.len() as u8);
        texts.extend_from_slice(index.as_bytes());
        // The size check counts the transaction without the deltas that
        // the call drops.
        let dropped = self.staged.texts_bytes(&texts);
        let stored_bytes = self.check_text_size(&key, 0, dropped)?;
        self.staged.remove_texts(&texts);
        self.stage_text(key, None, Tid::ZERO, false, stored_bytes)
    }

    /// Stage a text delta in a restore transaction, at the tid of the
    /// transaction: the text `text` of `rid`, or an unindex for `None`. The
    /// vote checks nothing for it, and the call checks no size limit. A
    /// bad index id or language is `InvalidText`. A normal transaction
    /// refuses it with `Protocol`.
    pub fn restore_text(
        &mut self,
        catalog: Oid,
        index: &str,
        rid: i32,
        language: &str,
        text: Option<&str>,
    ) -> Result<()> {
        self.check_text(index, true)?;
        crate::text::check_language(language)?;
        let key = format::text::text_prefix(catalog, index, rid);
        let payload = text.map(|text| format::text::encode_payload(language, text));
        check_text_frame(payload.as_ref().map_or(0, Vec::len))?;
        let stored_bytes = self.stored_bytes;
        self.stage_text(key, payload.as_deref(), Tid::ZERO, true, stored_bytes)
    }

    /// Stage a clear delta in a restore transaction, at the tid of the
    /// transaction, as `restore_text` does. It drops no staged delta.
    pub fn restore_clear(&mut self, catalog: Oid, index: &str) -> Result<()> {
        self.check_text(index, true)?;
        let key = format::text::clear_prefix(catalog, index);
        let stored_bytes = self.stored_bytes;
        self.stage_text(key, None, Tid::ZERO, true, stored_bytes)
    }

    /// Check that the transaction can stage a delta of `index`: a restore
    /// delta when `restore` is true, else a delta of a normal transaction.
    /// A refused call changes nothing.
    fn check_text(&self, index: &str, restore: bool) -> Result<()> {
        self.check_thread()?;
        if self.is_restore() != restore {
            return Err(ZoeError::Protocol(if restore {
                "a restored delta in a normal transaction"
            } else {
                "a text delta in a restore transaction"
            }));
        }
        if self.locked() {
            return Err(ZoeError::Protocol("a text delta after vote"));
        }
        crate::text::check_index(index)
    }

    /// Check a payload of `size` bytes for the delta `key` against
    /// `max-record-size` and `max-transaction-size`, as `check_kv_size`
    /// does for a namespace write. `freed` is the bytes of the staged
    /// deltas that the call drops. Return the new value of `stored_bytes`.
    pub(super) fn check_text_size(&self, key: &[u8], size: usize, freed: u64) -> Result<u64> {
        let guardrails = &self.store.guardrails;
        guardrails.check_text(SizeLimit::Record, size as u64)?;
        check_text_frame(size)?;
        let size = (key.len() + size) as u64;
        let staged = self
            .staged
            .text(key)
            .map_or(0, |staged| (key.len() + staged.payload_len()) as u64);
        let stored_bytes = self
            .stored_bytes
            .saturating_sub(staged)
            .saturating_sub(freed)
            .saturating_add(size);
        guardrails.check_text(SizeLimit::Transaction, stored_bytes)?;
        Ok(stored_bytes)
    }

    /// Stage the delta `key` with `payload`, and make `stored_bytes` the
    /// transaction size. A stage that fails keeps the size and the staged
    /// deltas.
    pub(super) fn stage_text(
        &mut self,
        key: Vec<u8>,
        payload: Option<&[u8]>,
        before: Tid,
        restored: bool,
        stored_bytes: u64,
    ) -> Result<()> {
        let area = &self.store.backend.staging;
        self.staged.put_text(area, key, payload, before, restored)?;
        self.stored_bytes = stored_bytes;
        Ok(())
    }

    /// Stage `data` for `oid` with `serial`, and make `stored_bytes` the
    /// transaction size: the size of the staged pickles with `data`, as
    /// `check_size` gives it. A stage that fails keeps the size.
    pub(super) fn stage(
        &mut self,
        oid: Oid,
        serial: Tid,
        data: &[u8],
        restored: bool,
        stored_bytes: u64,
    ) -> Result<()> {
        let area = &self.store.backend.staging;
        self.staged.put(area, oid, serial, data, restored)?;
        self.stored_bytes = stored_bytes;
        Ok(())
    }

    /// Stage a namespace write of `value`, or a delete for `None`, in the
    /// row `row` of `flavour` with a TTL of `ttl_ms`, and make
    /// `stored_bytes` the transaction size, as `check_kv_size` gives it. A
    /// stage that fails keeps the size.
    fn stage_kv(
        &mut self,
        flavour: Flavour,
        row: Vec<u8>,
        value: Option<&[u8]>,
        ttl_ms: u64,
        stored_bytes: u64,
    ) -> Result<()> {
        let area = &self.store.backend.staging;
        self.staged.put_kv(area, flavour, row, value, ttl_ms)?;
        self.stored_bytes = stored_bytes;
        Ok(())
    }

    /// Check that the transaction can stage a namespace write of `key` in
    /// the namespace `name`. A refused call changes nothing.
    fn check_kv(&self, name: &str, key: &[u8]) -> Result<()> {
        self.check_thread()?;
        if self.is_restore() {
            return Err(ZoeError::Protocol(
                "a namespace write in a restore transaction",
            ));
        }
        if self.locked() {
            return Err(ZoeError::Protocol("a namespace write after vote"));
        }
        kv::check_name(name)?;
        kv::check_key(key)
    }

    /// Fail with `Fork` when the store is a fork, the overlay does not hold
    /// the durable namespace `name`, and the base wrote it after the fork
    /// tid (ADR 0063, section 5): the first commit of the fork that writes
    /// the namespace cannot copy its rows as of the fork tid. The read of
    /// the generation row through the fork makes the check. A store that is
    /// not a fork reads nothing here.
    fn check_fork_namespace(&self, flavour: Flavour, name: &str) -> Result<()> {
        if flavour == Flavour::Durable && self.store.fork_info().is_some() {
            let row = format::kv_key(name.as_bytes(), b"");
            self.store.backend.kv_row(Flavour::Durable, &row)?;
        }
        Ok(())
    }

    /// Check a value of `size` bytes for the row `row` of `flavour` against
    /// `max-record-size` and `max-transaction-size`, as `check_size` does
    /// for a pickle. The key of the row counts toward the transaction size
    /// with the value, and a write that replaces a staged write of the same
    /// row counts once. Return the new value of `stored_bytes`.
    fn check_kv_size(&self, flavour: Flavour, row: &[u8], size: usize) -> Result<u64> {
        let guardrails = &self.store.guardrails;
        guardrails.check_kv(SizeLimit::Record, size as u64)?;
        check_kv_frame(size)?;
        let size = (row.len() + size) as u64;
        let staged = self
            .staged
            .kv_record(flavour, row)
            .map_or(0, |staged| (row.len() + staged.value_len()) as u64);
        let stored_bytes = self
            .stored_bytes
            .saturating_sub(staged)
            .saturating_add(size);
        guardrails.check_kv(SizeLimit::Transaction, stored_bytes)?;
        Ok(stored_bytes)
    }

    /// Return the serial that the transaction read for `oid` and the pickle
    /// that it staged. Return `None` when the transaction did not stage
    /// `oid`.
    ///
    /// A pickle in the spill file is read from the file. A read that fails,
    /// or whose bytes do not match the hash of the pickle, fails the call
    /// with `Io`.
    pub fn staged(&self, oid: Oid) -> Result<Option<(Tid, Cow<'_, [u8]>)>> {
        self.staged.get(oid)
    }

    /// Return each oid that the transaction staged, in ascending oid order.
    /// This reads no pickle.
    pub fn staged_oids(&self) -> impl Iterator<Item = Oid> + '_ {
        self.staged.iter().map(|(oid, _)| oid)
    }

    /// Return the class of the pickle that the transaction staged for
    /// `oid`, as `module.name`. `zoe_pickle` reads it from the class
    /// pickle and never unpickles. This is the `class_name` of a ZODB
    /// `ConflictError`.
    ///
    /// Return `None` when the transaction did not stage `oid` or staged a
    /// deletion, when the class pickle does not decode or names no class,
    /// and when a spilled pickle does not read.
    pub fn staged_class_name(&self, oid: Oid) -> Option<String> {
        let (_, pickle) = self.staged(oid).ok()??;
        if pickle.is_empty() {
            return None;
        }
        zoe_pickle::decode_class_key(&pickle).ok()?
    }

    /// Attach `encoded` to the staged record of `oid`, so the finish writes
    /// it and does not encode the pickle. Return true when it is attached.
    ///
    /// The call attaches `encoded` only when it encodes the staged pickle
    /// of `oid` with the compression of the store: the length, the xxh3-64
    /// hash and the compression must be the same. Else it returns false,
    /// and the finish encodes the pickle inline. So the frame is always the
    /// frame of an inline encode. A later `store`, `delete` or `restore` of
    /// `oid` drops the payload.
    ///
    /// The call computes the hash of a pickle in memory. A call from
    /// another thread fails with `WrongThread`.
    pub fn set_encoded(&mut self, oid: Oid, encoded: Encoded) -> Result<bool> {
        self.check_thread()?;
        if encoded.compression != self.store.compression() {
            return Ok(false);
        }
        Ok(self.staged.attach(oid, encoded))
    }

    /// Tell if the transaction keeps the staged pickle of `oid` in memory.
    /// It is false for an oid that is not staged, and for a pickle in the
    /// spill file.
    pub fn stages_in_memory(&self, oid: Oid) -> bool {
        self.staged.in_memory_of(oid)
    }

    /// Return the bytes of the staged pickles that the transaction keeps in
    /// memory. The other staged pickles are in its spill file.
    pub fn staged_in_memory(&self) -> usize {
        self.staged.in_memory()
    }

    /// Stage a new version of `oid` with the blob in `file`, as `store`
    /// does, with the same checks. Then sync the file. `finish` renames it
    /// into the blob store. A second blob of `oid` replaces the first.
    ///
    /// `file` must come from `new_blob_file` of this store. A file of
    /// another store is refused with `Protocol`, and a file of a closed
    /// store with `Closed`. Then a blob longer than `max-blob-size` fails
    /// with `TooLarge`, before the sync, as a pickle over a size limit
    /// does. A restore transaction checks no size limit. A refused call
    /// stages nothing and drops `file`, which removes it.
    pub fn store_blob(&mut self, oid: Oid, serial: Tid, data: &[u8], file: BlobFile) -> Result<()> {
        self.check_store(oid, data)?;
        file.check_owner(&self.store.backend)?;
        let stored_bytes = self.check_size(oid, data)?;
        self.check_blob_size(oid, file.size())?;
        let blob = file.close(&self.store.backend, !self.defer_blobs)?;
        self.stage_blob(oid, serial, data, false, stored_bytes, blob)
    }

    /// Stage a new version of `oid` with the blob in the file at `path`, as
    /// `store_blob` does, with the same checks. The file must be in the
    /// blob temporary directory of this store, `Store::blob_temp_dir`, or
    /// in one of its subdirectories.
    ///
    /// The call takes the file by rename, never by copy: it syncs the file,
    /// renames it to a temporary name of the store and computes its BLAKE3
    /// hash. `finish` renames it into the blob store. A second blob of
    /// `oid` replaces the first.
    ///
    /// A refused call leaves the file in its place: a call from another
    /// thread, after the vote, with an empty pickle or a reserved oid, with
    /// a path outside the blob temporary directory, or on an encrypted
    /// store, which takes no file by its path (`Protocol`). A file that the
    /// transaction took belongs to it: an error after the rename, an abort
    /// or a drop of the transaction removes the file. So a blob longer
    /// than `max-blob-size`, which the call can measure only after it took
    /// the file, fails with `TooLarge` and removes the file.
    pub fn store_blob_at(&mut self, oid: Oid, serial: Tid, data: &[u8], path: &Path) -> Result<()> {
        self.check_store(oid, data)?;
        let stored_bytes = self.check_size(oid, data)?;
        let blob = self.store.take_blob_file(path)?;
        self.check_blob_size(oid, blob.record().size)?;
        self.stage_blob(oid, serial, data, false, stored_bytes, blob)
    }

    /// Stage a new version of `oid` with the blob in the file `name` of the
    /// directory of `oid` in the blob directory, as `store_blob_at` does,
    /// with the same checks. This is the `storeBlobShared` of ZEO: a client
    /// that shares the blob directory writes the file there, and gives its
    /// name.
    ///
    /// `name` is a name, not a path: it has no `/`, and it ends in `.tmp` or
    /// `.tmp-`. Another name is refused with `Protocol`. The call syncs the
    /// levels of the oid directory and the file, then takes the file by
    /// rename, as `store_blob_at` does. A refused call leaves the file in
    /// its place, and a file that the transaction took belongs to it. An
    /// encrypted store refuses the call with `Protocol`.
    pub fn store_blob_shared(
        &mut self,
        oid: Oid,
        serial: Tid,
        data: &[u8],
        name: &str,
    ) -> Result<()> {
        self.check_store(oid, data)?;
        let stored_bytes = self.check_size(oid, data)?;
        self.store.writable()?;
        self.store.refuse_blob_paths()?;
        let blob =
            self.store
                .blobs()
                .take_shared(Arc::downgrade(&self.store.backend), oid, name)?;
        self.check_blob_size(oid, blob.record().size)?;
        self.stage_blob(oid, serial, data, false, stored_bytes, blob)
    }

    /// Stage `data` for `oid` with `serial`, and the blob `blob`.
    /// `stored_bytes` is the size of the staged pickles with `data`, as
    /// `check_size` gives it. A stage that fails drops `blob`, which
    /// removes its file.
    fn stage_blob(
        &mut self,
        oid: Oid,
        serial: Tid,
        data: &[u8],
        restored: bool,
        stored_bytes: u64,
        blob: PendingBlob,
    ) -> Result<()> {
        self.stage(oid, serial, data, restored, stored_bytes)?;
        self.blobs.insert(oid, blob);
        self.stores = true;
        Ok(())
    }

    /// Stage a copy of a version of `oid` in a restore transaction. `None`
    /// copies a deletion. The version gets the tid of the transaction.
    ///
    /// The previous serial of the version is the current serial of `oid` in
    /// this store. The vote takes an exclusive lock on `oid`, as for
    /// `store`. If another transaction changes `oid` before the vote, the
    /// vote fails with `Conflict`.
    ///
    /// A blob that `store_blob` staged for `oid` stays, unless `data` is a
    /// deletion: a deleted object has no blob.
    ///
    /// A restore copies a record as it is: it checks no size limit. A
    /// pickle that does not fit in a frame is refused with `TooLarge`.
    pub fn restore(&mut self, oid: Oid, data: Option<&[u8]>) -> Result<()> {
        let current = self.check_restore(oid, data.map_or(0, <[u8]>::len))?;
        let area = &self.store.backend.staging;
        self.staged
            .put(area, oid, current, data.unwrap_or_default(), true)?;
        match data {
            None => {
                self.blobs.remove(&oid);
            }
            Some(data) => self.stores |= !data.is_empty(),
        }
        Ok(())
    }

    /// Stage a copy of a version of `oid` with the blob in `file`, in a
    /// restore transaction. This is `restore` with a blob, the
    /// `restoreBlob` of ZODB. Then sync the file. `finish` renames it into
    /// the blob store.
    ///
    /// As for `restore`, the version gets the tid of the transaction, and
    /// its previous serial is the current serial of `oid` in this store. A
    /// change of `oid` by another transaction before the vote fails the
    /// vote with `Conflict`, and `vote_resolving` never resolves it. So
    /// `restore_blob` differs from `store_blob` in a restore transaction:
    /// `store_blob` takes the serial of the client and checks it at the
    /// vote.
    ///
    /// `data` cannot be empty, because a deletion has no blob: an empty
    /// pickle is refused with `Protocol`. `file` must come from
    /// `new_blob_file` of this store, as for `store_blob`. A refused call
    /// stages nothing and drops `file`, which removes it.
    pub fn restore_blob(&mut self, oid: Oid, data: &[u8], file: BlobFile) -> Result<()> {
        let current = self.check_restore_blob(oid, data)?;
        let blob = file.close(&self.store.backend, !self.defer_blobs)?;
        self.stage_blob(oid, current, data, true, self.stored_bytes, blob)
    }

    /// Stage a copy of a version of `oid` with the blob in the file at
    /// `path`, as `restore_blob` does, with the same checks. The call takes
    /// the file by rename, as `store_blob_at` does, and a refused call
    /// leaves the file in its place.
    pub fn restore_blob_at(&mut self, oid: Oid, data: &[u8], path: &Path) -> Result<()> {
        let current = self.check_restore_blob(oid, data)?;
        let blob = self.store.take_blob_file(path)?;
        self.stage_blob(oid, current, data, true, self.stored_bytes, blob)
    }

    /// Check that `restore` can stage a copy of `oid` with a pickle of
    /// `size` bytes, and return the current serial of `oid`. A refused call
    /// changes nothing.
    fn check_restore(&self, oid: Oid, size: usize) -> Result<Tid> {
        self.check_thread()?;
        if self.tid.is_none() {
            return Err(ZoeError::Protocol("restore outside a restore transaction"));
        }
        if self.locked() {
            return Err(ZoeError::Protocol("restore after vote"));
        }
        check_oid(oid)?;
        check_pickle_frame(oid, size)?;
        self.current_serial(oid)
    }

    /// Check that `restore_blob` can stage a copy of `oid` with `data`, and
    /// return the current serial of `oid`.
    fn check_restore_blob(&self, oid: Oid, data: &[u8]) -> Result<Tid> {
        let current = self.check_restore(oid, data.len())?;
        if data.is_empty() {
            return Err(ZoeError::Protocol("restore of a blob with an empty pickle"));
        }
        Ok(current)
    }

    /// Declare that the transaction read `oid` at `serial` and depends on
    /// it. This is `checkCurrentSerialInTransaction` of ZODB.
    ///
    /// The vote takes a shared lock on `oid` and checks that `serial` is
    /// still current. A stale serial fails the vote with `ReadConflict`.
    /// The lock stays until `finish` or `abort`, so no other transaction
    /// can change `oid` before this one finishes.
    pub fn check_current_serial(&mut self, oid: Oid, serial: Tid) -> Result<()> {
        self.check_thread()?;
        if self.locked() {
            return Err(ZoeError::Protocol("check_current_serial after vote"));
        }
        self.read_current.insert(oid, serial);
        Ok(())
    }
}

/// Check that a transaction can write `oid`. `Oid(u64::MAX)` is refused
/// with `Protocol`, because the next oid must stay greater than every
/// written oid.
fn check_oid(oid: Oid) -> Result<()> {
    if oid == Oid(u64::MAX) {
        return Err(ZoeError::Protocol("oid u64::MAX is reserved"));
    }
    Ok(())
}

/// Check that a pickle of `size` bytes for `oid` fits in a frame. A refusal
/// is `TooLarge` with the limit `Record`.
pub(super) fn check_pickle_frame(oid: Oid, size: usize) -> Result<()> {
    check_frame(size, format::MAX_FRAME_DATA, |size, max| {
        ZoeError::TooLarge {
            oid,
            limit: SizeLimit::Record,
            size,
            max,
        }
    })
}

/// Check that the row of a value of `size` bytes fits in a frame, as
/// `check_pickle_frame` does for a pickle. The row of an ephemeral key
/// holds its expiry before the value, and the bound leaves room for it in
/// each flavour. A refusal is `KvTooLarge`.
fn check_kv_frame(size: usize) -> Result<()> {
    let max = format::MAX_FRAME_DATA - format::KV_U64_LEN;
    check_frame(size, max, |size, max| ZoeError::KvTooLarge {
        limit: SizeLimit::Record,
        size,
        max,
    })
}

/// Check that a text delta fits in a frame, as `check_pickle_frame` does
/// for a pickle. `size` is the length of its payload, the language
/// included. A refusal is `TextTooLarge`.
fn check_text_frame(size: usize) -> Result<()> {
    check_frame(size, format::MAX_FRAME_DATA, |size, max| {
        ZoeError::TextTooLarge {
            limit: SizeLimit::Record,
            size,
            max,
        }
    })
}

/// Fail with the error that `refuse` gives for `size` and `max` when `size`
/// is over `max`.
fn check_frame(size: usize, max: usize, refuse: impl Fn(u64, u64) -> ZoeError) -> Result<()> {
    if size > max {
        return Err(refuse(size as u64, max as u64));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::BlobRecord;
    use crate::crypt::{DataKey, FrameKey};
    use crate::format::{Compression, Frames, KeySpace, MAX_FRAME_DATA};
    use crate::store::Options;
    use crate::vfs::MemVfs;

    /// Open a store in memory whose size limits are over the bound of a
    /// frame.
    fn store() -> Store {
        let options = Options {
            max_record_size: Some(u64::MAX),
            max_transaction_size: Some(u64::MAX),
            ..Options::default()
        };
        Store::open_full(MemVfs::new(), crate::clock::SystemClock, options).unwrap()
    }

    /// Return the size and the limit of the refusal `error` of a record
    /// limit.
    fn refusal(error: ZoeError) -> (u64, u64) {
        match error {
            ZoeError::TooLarge {
                oid: Oid(1),
                limit: SizeLimit::Record,
                size,
                max,
            }
            | ZoeError::KvTooLarge {
                limit: SizeLimit::Record,
                size,
                max,
            }
            | ZoeError::TextTooLarge {
                limit: SizeLimit::Record,
                size,
                max,
            } => (size, max),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn data_over_the_bound_of_a_frame_is_refused() {
        let store = store();
        let txn = store.tpc_begin(b"", b"", b"").unwrap();
        let max = MAX_FRAME_DATA;
        let over = (max as u64 + 1, max as u64);

        assert_eq!(txn.check_pickle_size(Oid(1), max).unwrap(), max as u64);
        let error = txn.check_pickle_size(Oid(1), max + 1).unwrap_err();
        assert_eq!(refusal(error), over);

        let key = format::text::text_prefix(Oid(1), "text", 1);
        let stored = txn.check_text_size(&key, max, 0).unwrap();
        assert_eq!(stored, (key.len() + max) as u64);
        let error = txn.check_text_size(&key, max + 1, 0).unwrap_err();
        assert_eq!(refusal(error), over);

        // The row of an ephemeral key holds the 8 bytes of its expiry.
        let max = max - 8;
        let over = (max as u64 + 1, max as u64);
        let row = format::kv_key(b"name", b"key");
        for flavour in [Flavour::Ephemeral, Flavour::Durable] {
            let stored = txn.check_kv_size(flavour, &row, max).unwrap();
            assert_eq!(stored, (row.len() + max) as u64);
            let error = txn.check_kv_size(flavour, &row, max + 1).unwrap_err();
            assert_eq!(refusal(error), over);
        }
    }

    #[test]
    fn a_restore_over_the_bound_of_a_frame_is_refused() {
        let store = store();
        let txn = store.tpc_begin_restore(Tid(100), b"", b"", b"").unwrap();
        let max = MAX_FRAME_DATA;
        let over = (max as u64 + 1, max as u64);

        assert_eq!(txn.check_restore(Oid(1), max).unwrap(), Tid::ZERO);
        let error = txn.check_restore(Oid(1), max + 1).unwrap_err();
        assert_eq!(refusal(error), over);

        // `store` in a restore transaction.
        assert_eq!(txn.check_pickle_size(Oid(1), max).unwrap(), 0);
        let error = txn.check_pickle_size(Oid(1), max + 1).unwrap_err();
        assert_eq!(refusal(error), over);
    }

    #[test]
    fn a_merge_over_the_bound_of_a_frame_gives_no_answer() {
        let store = store();
        let max = MAX_FRAME_DATA;

        let txn = store.tpc_begin(b"", b"", b"").unwrap();
        assert_eq!(txn.merged_len(Oid(1), max, 0, None), Some(max as u64));
        assert_eq!(txn.merged_len(Oid(1), max + 1, 0, None), None);
        txn.abort();

        let txn = store.tpc_begin_restore(Tid(100), b"", b"", b"").unwrap();
        assert_eq!(txn.merged_len(Oid(1), max, 0, None), Some(0));
        assert_eq!(txn.merged_len(Oid(1), max + 1, 0, None), None);
    }

    /// A value of a table has at most 3 GiB. The bytes around the data of a
    /// frame do not depend on its length, so short data gives them. The longest case is a record with a blob that
    /// a pack kept, in the window of a later pack, in an encrypted store.
    #[test]
    fn the_bound_leaves_room_for_the_frames_around_a_record() {
        let data = b"data";
        let key = FrameKey::with_seed(&DataKey::from_bytes([1; 32]), [2; 32], 0);
        let frames = Frames::sealed(0, Arc::new(key));
        let encode = |space, payload: &[u8]| {
            frames.encode(space, &[0; 16], Tid::ZERO, payload, Compression::None)
        };
        let blob = format::blob::encode_blob(&BlobRecord {
            hash: [3; 32],
            size: 1,
        });
        let record = encode(KeySpace::Records, data);
        let blob = encode(KeySpace::Blobs, &blob);
        let kept = format::window::encode_kept(Tid(1), &record, Some(&blob));
        let kept = encode(KeySpace::PackKept, &kept);
        let window = encode(KeySpace::PackWindow, &kept);

        let around = window.len() - data.len();
        assert!(MAX_FRAME_DATA + around <= 3 << 30, "{around}");
    }
}
