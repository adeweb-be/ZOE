//! The outbox and the derivations (prototype of ADR 0064).
//!
//! A message commits with its transaction, in the table `outbox`. A
//! consumer reads the messages of its topic after its position, and moves
//! its position forward with an acknowledgement. A sweep step removes the
//! messages that every live consumer passed.
//!
//! A derivation is a value that code computes from one record: the key is
//! the oid, the tid, a kind and a name. Its write is outside any
//! transaction: no record, no lock, no sync. Pack removes the derivations
//! of each record that it removes.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use redb::{Database, ReadableDatabase, ReadableTable};

use crate::error::{Result, ZoeError};
use crate::format::{self, KeySpace};
use crate::redb::outbox::{CONSUMERS, DERIVATIONS, OUTBOX};
use crate::store::Store;
use crate::types::{Oid, Tid};

/// The largest payload of a message.
pub(crate) const MAX_MESSAGE: usize = 1 << 20;

/// The largest value of a derivation.
pub const MAX_DERIVATION: usize = 16 << 20;

/// The bytes of a value in one part of a derivation.
pub const PART: usize = 32_000;

/// The most messages that one read gives.
pub const READ_LIMIT: usize = 1_000;

/// The bytes after which a read stops.
const READ_BYTES: usize = 1 << 20;

/// The state byte of a live consumer.
const LIVE: u8 = 0;

/// The state byte of a dropped consumer.
const DROPPED: u8 = 1;

/// Subscribe and the sweep take this lock, so that a sweep does not
/// remove a message that a new consumer starts before.
static CONSUMERS_LOCK: Mutex<()> = Mutex::new(());

/// Return the key of a message: the length of the topic, the topic, the
/// tid and the index of the message in its transaction.
pub(crate) fn message_key(topic: &[u8], tid: Tid, index: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + topic.len() + 12);
    key.push(topic.len() as u8);
    key.extend_from_slice(topic);
    key.extend_from_slice(&tid.0.to_be_bytes());
    key.extend_from_slice(&index.to_be_bytes());
    key
}

/// Return the key of a consumer: the length of the topic, the topic and
/// the name. The topic of length 0 is the feed.
fn consumer_key(topic: &[u8], name: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + topic.len() + name.len());
    key.push(topic.len() as u8);
    key.extend_from_slice(topic);
    key.extend_from_slice(name);
    key
}

/// Return the key of the part `part` of a derivation.
fn derivation_key(oid: Oid, tid: Tid, kind: &[u8], name: &[u8], part: u32) -> Vec<u8> {
    let mut key = derivation_prefix(oid, tid, kind);
    key.push(name.len() as u8);
    key.extend_from_slice(name);
    key.extend_from_slice(&part.to_be_bytes());
    key
}

/// Return the start of the keys of the derivations of `kind` of a record.
fn derivation_prefix(oid: Oid, tid: Tid, kind: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(17 + kind.len() + 260);
    key.extend_from_slice(&oid.0.to_be_bytes());
    key.extend_from_slice(&tid.0.to_be_bytes());
    key.push(kind.len() as u8);
    key.extend_from_slice(kind);
    key
}

fn backend(error: impl std::error::Error + Send + Sync + 'static) -> ZoeError {
    ZoeError::Backend(Box::new(error))
}

fn refused(message: impl Into<String>) -> ZoeError {
    ZoeError::Backend(message.into().into())
}

/// The payload of a consumer row: its position and its state.
fn consumer_payload(position: Tid, state: u8) -> [u8; 9] {
    let mut out = [0u8; 9];
    out[..8].copy_from_slice(&position.0.to_le_bytes());
    out[8] = state;
    out
}

fn decode_consumer(key: &[u8], bytes: &[u8]) -> Result<(Tid, u8)> {
    let frame = format::decode_frame(KeySpace::OutboxConsumers, key, bytes)
        .map_err(|_| refused("a consumer row fails its checksum"))?;
    let data = &frame.data;
    if data.len() != 9 || data[8] > DROPPED {
        return Err(refused("a consumer row of a bad length"));
    }
    let position = u64::from_le_bytes(data[..8].try_into().expect("eight bytes"));
    Ok((Tid(position), data[8]))
}

fn check_name(what: &str, name: &[u8], min: usize) -> Result<()> {
    if name.len() < min || name.len() > 255 {
        return Err(refused(format!("a {what} has {min} to 255 bytes")));
    }
    Ok(())
}

/// A message that a consumer reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    /// The tid of its transaction.
    pub tid: Tid,
    /// Its index in its transaction.
    pub index: u32,
    /// Its payload.
    pub payload: Vec<u8>,
}

/// A consumer, as the list of the consumers gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Consumer {
    /// Its topic. The empty topic is the feed.
    pub topic: Vec<u8>,
    /// Its name.
    pub name: Vec<u8>,
    /// Its position.
    pub position: Tid,
    /// True when the sweep dropped it.
    pub dropped: bool,
}

/// What one sweep step did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OutboxSwept {
    /// The messages that the step removed.
    pub removed: u64,
    /// The consumers that the step dropped.
    pub dropped: u64,
}

impl Store {
    fn outbox_database(&self) -> Result<Arc<Database>> {
        self.writable()?;
        self.backend
            .redb_database()
            .ok_or_else(|| refused("this backend has no outbox"))
    }

    /// Subscribe the consumer `name` to `topic`, at the last published tid.
    /// A live consumer keeps its position. A dropped one starts again at
    /// the last published tid. Return the position.
    pub fn outbox_subscribe(&self, topic: &[u8], name: &[u8]) -> Result<Tid> {
        check_name("topic", topic, 0)?;
        check_name("consumer name", name, 1)?;
        let db = self.outbox_database()?;
        let _guard = crate::lock(&CONSUMERS_LOCK);
        let key = consumer_key(topic, name);
        let write = db.begin_write().map_err(backend)?;
        let position = {
            let mut rows = write.open_table(CONSUMERS).map_err(backend)?;
            let existing = match rows.get(key.as_slice()).map_err(backend)? {
                Some(bytes) => Some(decode_consumer(&key, bytes.value())?),
                None => None,
            };
            match existing {
                Some((position, LIVE)) => position,
                _ => {
                    let position = self.last_transaction();
                    let frame = format::encode_frame(
                        KeySpace::OutboxConsumers,
                        &key,
                        format::MAIN_BRANCH,
                        Tid::ZERO,
                        &consumer_payload(position, LIVE),
                    );
                    rows.insert(key.as_slice(), frame.as_slice())
                        .map_err(backend)?;
                    position
                }
            }
        };
        write.commit().map_err(backend)?;
        Ok(position)
    }

    /// Remove the consumer `name` of `topic`. Return true when it existed.
    pub fn outbox_unsubscribe(&self, topic: &[u8], name: &[u8]) -> Result<bool> {
        let db = self.outbox_database()?;
        let _guard = crate::lock(&CONSUMERS_LOCK);
        let key = consumer_key(topic, name);
        let write = db.begin_write().map_err(backend)?;
        let removed = {
            let mut rows = write.open_table(CONSUMERS).map_err(backend)?;
            rows.remove(key.as_slice()).map_err(backend)?.is_some()
        };
        write.commit().map_err(backend)?;
        Ok(removed)
    }

    /// Return the position of the consumer `name` of `topic`. An unknown
    /// consumer and a dropped one fail.
    fn consumer_position(&self, db: &Database, topic: &[u8], name: &[u8]) -> Result<Tid> {
        let key = consumer_key(topic, name);
        let read = db.begin_read().map_err(backend)?;
        let rows = match read.open_table(CONSUMERS) {
            Ok(rows) => rows,
            Err(redb::TableError::TableDoesNotExist(_)) => {
                return Err(refused("unknown consumer"));
            }
            Err(e) => return Err(backend(e)),
        };
        let Some(bytes) = rows.get(key.as_slice()).map_err(backend)? else {
            return Err(refused("unknown consumer"));
        };
        match decode_consumer(&key, bytes.value())? {
            (position, LIVE) => Ok(position),
            _ => Err(refused("consumer dropped")),
        }
    }

    /// Read the messages of `topic` after `after`, or after the position of
    /// the consumer `name`: at most `limit`, and about 1 MiB of payload,
    /// in the order of the commits. Only published commits count. The read
    /// does not move the position.
    pub fn outbox_read(
        &self,
        topic: &[u8],
        name: &[u8],
        after: Option<Tid>,
        limit: usize,
    ) -> Result<Vec<Message>> {
        let db = self.outbox_database()?;
        let position = self.consumer_position(&db, topic, name)?;
        let from = after.unwrap_or(position);
        let last = self.last_transaction();
        if from >= last {
            return Ok(Vec::new());
        }
        // The table of the log indexes no message. The read folds first.
        self.fold()?;
        let read = db.begin_read().map_err(backend)?;
        let rows = match read.open_table(OUTBOX) {
            Ok(rows) => rows,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(backend(e)),
        };
        let start = message_key(topic, Tid(from.0 + 1), 0);
        let end = message_key(topic, last, u32::MAX);
        let mut out = Vec::new();
        let mut bytes = 0usize;
        for row in rows
            .range(start.as_slice()..=end.as_slice())
            .map_err(backend)?
        {
            let (key, value) = row.map_err(backend)?;
            let key = key.value();
            let frame = format::decode_frame(KeySpace::Outbox, key, value.value())
                .map_err(|_| refused("a message fails its checksum"))?;
            let at = 1 + topic.len();
            let tid = Tid(u64::from_be_bytes(
                key[at..at + 8].try_into().expect("eight bytes"),
            ));
            let index = u32::from_be_bytes(key[at + 8..at + 12].try_into().expect("four bytes"));
            bytes += frame.data.len();
            out.push(Message {
                tid,
                index,
                payload: frame.data.into_owned(),
            });
            if out.len() >= limit.min(READ_LIMIT) || bytes >= READ_BYTES {
                break;
            }
        }
        Ok(out)
    }

    /// Move the position of the consumer `name` of `topic` to `tid`. A
    /// position never goes back. Return the new position.
    pub fn outbox_acknowledge(&self, topic: &[u8], name: &[u8], tid: Tid) -> Result<Tid> {
        let db = self.outbox_database()?;
        let tid = tid.min(self.last_transaction());
        let key = consumer_key(topic, name);
        let write = db.begin_write().map_err(backend)?;
        let position = {
            let mut rows = write.open_table(CONSUMERS).map_err(backend)?;
            let (position, state) = match rows.get(key.as_slice()).map_err(backend)? {
                Some(bytes) => decode_consumer(&key, bytes.value())?,
                None => return Err(refused("unknown consumer")),
            };
            if state != LIVE {
                return Err(refused("consumer dropped"));
            }
            if tid > position {
                let frame = format::encode_frame(
                    KeySpace::OutboxConsumers,
                    &key,
                    format::MAIN_BRANCH,
                    Tid::ZERO,
                    &consumer_payload(tid, LIVE),
                );
                rows.insert(key.as_slice(), frame.as_slice())
                    .map_err(backend)?;
                tid
            } else {
                position
            }
        };
        write.commit().map_err(backend)?;
        Ok(position)
    }

    /// Return the consumers of every topic.
    pub fn outbox_consumers(&self) -> Result<Vec<Consumer>> {
        let db = self.outbox_database()?;
        let read = db.begin_read().map_err(backend)?;
        let rows = match read.open_table(CONSUMERS) {
            Ok(rows) => rows,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(backend(e)),
        };
        let mut out = Vec::new();
        for row in rows.iter().map_err(backend)? {
            let (key, value) = row.map_err(backend)?;
            let key = key.value();
            let (position, state) = decode_consumer(key, value.value())?;
            let len = key[0] as usize;
            out.push(Consumer {
                topic: key[1..1 + len].to_vec(),
                name: key[1 + len..].to_vec(),
                position,
                dropped: state == DROPPED,
            });
        }
        Ok(out)
    }

    /// Run one sweep step: drop each live consumer whose oldest message
    /// that it did not pass is older than `max_age`, then remove at most
    /// `limit` messages that every live consumer of their topic passed. A
    /// topic without a live consumer keeps no message.
    pub fn outbox_sweep(&self, limit: usize, max_age: Duration) -> Result<OutboxSwept> {
        let db = self.outbox_database()?;
        let _guard = crate::lock(&CONSUMERS_LOCK);
        let cutoff = crate::clock::timestamp(
            self.clock
                .now()
                .checked_sub(max_age)
                .unwrap_or(SystemTime::UNIX_EPOCH),
        );
        let mut swept = OutboxSwept::default();
        let write = db.begin_write().map_err(backend)?;
        {
            let mut consumers = write.open_table(CONSUMERS).map_err(backend)?;
            let mut messages = write.open_table(OUTBOX).map_err(backend)?;
            // The lowest position of the live consumers of each topic.
            let mut lowest: std::collections::BTreeMap<Vec<u8>, Tid> = Default::default();
            let mut drop = Vec::new();
            for row in consumers.iter().map_err(backend)? {
                let (key, value) = row.map_err(backend)?;
                let key = key.value().to_vec();
                let (position, state) = decode_consumer(&key, value.value())?;
                if state != LIVE {
                    continue;
                }
                let topic = key[1..1 + key[0] as usize].to_vec();
                if topic.is_empty() {
                    continue;
                }
                // The oldest message that the consumer did not pass.
                let start = message_key(&topic, Tid(position.0 + 1), 0);
                let oldest = messages
                    .range(start.as_slice()..)
                    .map_err(backend)?
                    .next()
                    .transpose()
                    .map_err(backend)?
                    .map(|(k, _)| k.value().to_vec())
                    .filter(|k| k.starts_with(&key[..1 + topic.len()]));
                if let Some(k) = oldest {
                    let at = 1 + topic.len();
                    let tid = Tid(u64::from_be_bytes(k[at..at + 8].try_into().expect("tid")));
                    if tid < cutoff {
                        drop.push((key.clone(), position));
                        continue;
                    }
                }
                let entry = lowest.entry(topic).or_insert(position);
                *entry = (*entry).min(position);
            }
            for (key, position) in drop {
                let frame = format::encode_frame(
                    KeySpace::OutboxConsumers,
                    &key,
                    format::MAIN_BRANCH,
                    Tid::ZERO,
                    &consumer_payload(position, DROPPED),
                );
                consumers
                    .insert(key.as_slice(), frame.as_slice())
                    .map_err(backend)?;
                swept.dropped += 1;
            }
            // Remove the passed messages, in key order.
            let mut remove = Vec::new();
            for row in messages.iter().map_err(backend)? {
                if remove.len() >= limit {
                    break;
                }
                let (key, _) = row.map_err(backend)?;
                let key = key.value();
                let len = key[0] as usize;
                let topic = &key[1..1 + len];
                let tid = Tid(u64::from_be_bytes(
                    key[1 + len..1 + len + 8].try_into().expect("tid"),
                ));
                let passed = match lowest.get(topic) {
                    Some(&position) => tid <= position,
                    None => true,
                };
                if passed {
                    remove.push(key.to_vec());
                }
            }
            for key in &remove {
                messages.remove(key.as_slice()).map_err(backend)?;
            }
            swept.removed = remove.len() as u64;
        }
        write.commit().map_err(backend)?;
        Ok(swept)
    }

    /// Check that the record `oid`, `tid` exists and holds data.
    fn derived_record(&self, oid: Oid, tid: Tid) -> Result<()> {
        match self.load_serial(oid, tid) {
            Ok(_) => Ok(()),
            Err(ZoeError::NotFound { .. }) => Err(refused(
                "no record: the record does not exist or is a deletion",
            )),
            Err(e) => Err(e),
        }
    }

    /// Put the derivation `kind`, `name` of the record `oid`, `tid`: the
    /// value `value`, in parts. The write is its own, outside any
    /// transaction, without a sync. With `keep`, the write removes the
    /// values of the same oid and kind whose record died more than `keep`
    /// before now.
    pub fn derivation_put(
        &self,
        oid: Oid,
        tid: Tid,
        kind: &[u8],
        name: &[u8],
        value: &[u8],
        keep: Option<Duration>,
    ) -> Result<()> {
        check_name("kind", kind, 1)?;
        check_name("name", name, 0)?;
        if value.len() > MAX_DERIVATION {
            return Err(refused("a derivation has at most 16 MiB"));
        }
        let db = self.outbox_database()?;
        self.derived_record(oid, tid)?;
        let old = match keep {
            Some(keep) => self.dead_derivations(&db, oid, kind, keep)?,
            None => Vec::new(),
        };
        let mut write = db.begin_write().map_err(backend)?;
        write
            .set_durability(redb::Durability::None)
            .map_err(backend)?;
        {
            let mut rows = write.open_table(DERIVATIONS).map_err(backend)?;
            remove_value(&mut rows, oid, tid, kind, name)?;
            let mut first = Vec::with_capacity(8 + PART.min(value.len()));
            first.extend_from_slice(&(value.len() as u64).to_le_bytes());
            let head = value.len().min(PART);
            first.extend_from_slice(&value[..head]);
            let compression = self.compression();
            let mut put = |part: u32, payload: &[u8]| -> Result<()> {
                let key = derivation_key(oid, tid, kind, name, part);
                let frame = format::encode_frame_with(
                    KeySpace::Derivations,
                    &key,
                    format::MAIN_BRANCH,
                    Tid::ZERO,
                    payload,
                    compression,
                );
                rows.insert(key.as_slice(), frame.as_slice())
                    .map_err(backend)?;
                Ok(())
            };
            put(0, &first)?;
            for (n, chunk) in value[head..].chunks(PART).enumerate() {
                put(n as u32 + 1, chunk)?;
            }
            for (old_tid, old_name) in old {
                remove_value(&mut rows, oid, old_tid, kind, &old_name)?;
            }
        }
        write.commit().map_err(backend)?;
        Ok(())
    }

    /// Return the values of `kind` of `oid` whose record died more than
    /// `keep` before now: a record dies at the tid of the next record of
    /// its oid.
    fn dead_derivations(
        &self,
        db: &Database,
        oid: Oid,
        kind: &[u8],
        keep: Duration,
    ) -> Result<Vec<(Tid, Vec<u8>)>> {
        let cutoff = crate::clock::timestamp(
            self.clock
                .now()
                .checked_sub(keep)
                .unwrap_or(SystemTime::UNIX_EPOCH),
        );
        let listed = list_values(db, oid, kind)?;
        let mut tids: Vec<Tid> = listed.iter().map(|(tid, _, _)| *tid).collect();
        tids.dedup();
        let mut out = Vec::new();
        for tid in tids {
            // The next record of the oid after `tid`.
            let death = match self.backend.load_before_next(oid, Tid(tid.0 + 1))? {
                (_, Some(next)) => next,
                (_, None) => continue,
            };
            if death < cutoff {
                for (t, name, _) in &listed {
                    if *t == tid {
                        out.push((tid, name.clone()));
                    }
                }
            }
        }
        Ok(out)
    }

    /// Return the value of the derivation `kind`, `name` of the record
    /// `oid`, `tid`, or `None`. A damaged part fails.
    pub fn derivation_get(
        &self,
        oid: Oid,
        tid: Tid,
        kind: &[u8],
        name: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let db = self.outbox_database()?;
        let read = db.begin_read().map_err(backend)?;
        let rows = match read.open_table(DERIVATIONS) {
            Ok(rows) => rows,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(backend(e)),
        };
        let first_key = derivation_key(oid, tid, kind, name, 0);
        let Some(first) = rows.get(first_key.as_slice()).map_err(backend)? else {
            return Ok(None);
        };
        let frame = format::decode_frame(KeySpace::Derivations, &first_key, first.value())
            .map_err(|_| refused("corrupt derivation"))?;
        if frame.data.len() < 8 {
            return Err(refused("corrupt derivation"));
        }
        let length = u64::from_le_bytes(frame.data[..8].try_into().expect("eight bytes")) as usize;
        let mut value = Vec::with_capacity(length);
        value.extend_from_slice(&frame.data[8..]);
        let mut part = 1u32;
        while value.len() < length {
            let key = derivation_key(oid, tid, kind, name, part);
            let Some(bytes) = rows.get(key.as_slice()).map_err(backend)? else {
                return Err(refused("corrupt derivation: a part is missing"));
            };
            let frame = format::decode_frame(KeySpace::Derivations, &key, bytes.value())
                .map_err(|_| refused("corrupt derivation"))?;
            value.extend_from_slice(&frame.data);
            part += 1;
        }
        if value.len() != length {
            return Err(refused("corrupt derivation: a bad length"));
        }
        Ok(Some(value))
    }

    /// Return the derivations of `kind` of `oid`: the tid, the name and
    /// the length of each, at most 1,000, newest tid first.
    pub fn derivation_list(&self, oid: Oid, kind: &[u8]) -> Result<Vec<(Tid, Vec<u8>, u64)>> {
        let db = self.outbox_database()?;
        let mut listed = list_values(&db, oid, kind)?;
        listed.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        listed.truncate(1_000);
        Ok(listed)
    }

    /// Remove the derivation `kind`, `name` of the record `oid`, `tid`.
    /// Return true when it existed.
    pub fn derivation_delete(&self, oid: Oid, tid: Tid, kind: &[u8], name: &[u8]) -> Result<bool> {
        let db = self.outbox_database()?;
        let mut write = db.begin_write().map_err(backend)?;
        write
            .set_durability(redb::Durability::None)
            .map_err(backend)?;
        let removed = {
            let mut rows = write.open_table(DERIVATIONS).map_err(backend)?;
            remove_value(&mut rows, oid, tid, kind, name)?
        };
        write.commit().map_err(backend)?;
        Ok(removed)
    }

    /// Remove at most `limit` parts of the derivations of `kind`, in key
    /// order. Return the count of the removed parts.
    pub fn derivation_drop(&self, kind: &[u8], limit: usize) -> Result<u64> {
        let db = self.outbox_database()?;
        let mut write = db.begin_write().map_err(backend)?;
        write
            .set_durability(redb::Durability::None)
            .map_err(backend)?;
        let removed = {
            let mut rows = write.open_table(DERIVATIONS).map_err(backend)?;
            let mut keys = Vec::new();
            for row in rows.iter().map_err(backend)? {
                if keys.len() >= limit {
                    break;
                }
                let (key, _) = row.map_err(backend)?;
                let key = key.value();
                let len = key[16] as usize;
                if &key[17..17 + len] == kind {
                    keys.push(key.to_vec());
                }
            }
            for key in &keys {
                rows.remove(key.as_slice()).map_err(backend)?;
            }
            keys.len() as u64
        };
        write.commit().map_err(backend)?;
        Ok(removed)
    }

    /// Return the size in bytes of the stored frames of the derivations,
    /// and the count of their parts.
    pub fn derivation_bytes(&self) -> Result<(u64, u64)> {
        let db = self.outbox_database()?;
        let read = db.begin_read().map_err(backend)?;
        let rows = match read.open_table(DERIVATIONS) {
            Ok(rows) => rows,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok((0, 0)),
            Err(e) => return Err(backend(e)),
        };
        let (mut bytes, mut parts) = (0u64, 0u64);
        for row in rows.iter().map_err(backend)? {
            let (key, value) = row.map_err(backend)?;
            bytes += (key.value().len() + value.value().len()) as u64;
            parts += 1;
        }
        Ok((bytes, parts))
    }
}

/// Return the derivations of `kind` of `oid`: the tid, the name and the
/// length of each, in key order.
fn list_values(db: &Database, oid: Oid, kind: &[u8]) -> Result<Vec<(Tid, Vec<u8>, u64)>> {
    let read = db.begin_read().map_err(backend)?;
    let rows = match read.open_table(DERIVATIONS) {
        Ok(rows) => rows,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(backend(e)),
    };
    let start = oid.0.to_be_bytes();
    let mut out = Vec::new();
    for row in rows.range(&start[..]..).map_err(backend)? {
        let (key, value) = row.map_err(backend)?;
        let key = key.value();
        if !key.starts_with(&start) {
            break;
        }
        let len = key[16] as usize;
        if &key[17..17 + len] != kind {
            continue;
        }
        let name_len = key[17 + len] as usize;
        let name = &key[18 + len..18 + len + name_len];
        let part = u32::from_be_bytes(key[key.len() - 4..].try_into().expect("four bytes"));
        if part != 0 {
            continue;
        }
        let tid = Tid(u64::from_be_bytes(key[8..16].try_into().expect("tid")));
        let frame = format::decode_frame(KeySpace::Derivations, key, value.value())
            .map_err(|_| refused("corrupt derivation"))?;
        let length = u64::from_le_bytes(frame.data[..8].try_into().expect("eight bytes"));
        out.push((tid, name.to_vec(), length));
    }
    Ok(out)
}

/// Remove every part of the derivation `kind`, `name` of the record `oid`,
/// `tid`. Return true when a part existed.
fn remove_value(
    rows: &mut redb::Table<&[u8], &[u8]>,
    oid: Oid,
    tid: Tid,
    kind: &[u8],
    name: &[u8],
) -> Result<bool> {
    let mut part = 0u32;
    loop {
        let key = derivation_key(oid, tid, kind, name, part);
        if rows.remove(key.as_slice()).map_err(backend)?.is_none() {
            return Ok(part > 0);
        }
        part += 1;
    }
}
