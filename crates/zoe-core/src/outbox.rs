//! The transactional outbox: messages that commit with their transaction,
//! and named consumers that read them at least once (ADR 0064, sections 1
//! to 5).
//!
//! A transaction stages a message with `Txn::outbox_put`. The leader of the
//! commit batch writes the messages of each member after its text deltas:
//! the op 10 of an entry of the log, or the rows of `outbox` in a direct
//! batch. So a message commits or aborts with its transaction. The key of
//! a message is its topic, the tid of its commit and its index among the
//! messages of its transaction (`format::outbox::message_key`).
//!
//! A consumer is a name on a topic, with a position: the tid of the last
//! transaction whose messages it passed. Its row in `outbox_consumers`
//! holds the position and the state. A consumer of the empty topic is a
//! named consumer of the feed: its position is a tid of the transaction
//! rows. A subscribe, an acknowledgement and an unsubscribe are each one
//! backend write of their own, outside the commit sequencer, with a sync.
//!
//! A transaction stages at most `TXN_MESSAGES` messages and `TXN_BYTES`
//! bytes of payloads, the bounds of one read. A read gives whole
//! transactions only, so a consumer that acknowledges the tid of the last
//! message that it handled passes no message (the amendment of ADR 0064).
//!
//! A read gives only the messages of published commits: those at or
//! before the tid that `Store::set_published` gives, or the last tid of the
//! store without it. The sweep step (`Store::sweep`) removes the messages
//! that every live consumer of their topic passed, drops the consumers that
//! `outbox-max-age` bounds, and so keeps the outbox bounded. A subscribe
//! and a sweep step take one mutex of the store, so a removal never takes a
//! message after the position that a subscribe gives.
//!
//! A standby gets the consumers of its leader from the stream (ADR 0075).
//! Their rows come with a tid: each subscription with a position before
//! that tid is in the rows. So the sweep step of a standby removes messages
//! up to that tid only, and it drops no consumer.

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use xxhash_rust::xxh3::xxh3_64;

use crate::backend::{Bytes, WriteTxn};
use crate::clock::timestamp;
use crate::error::{Result, ZoeError};
pub use crate::format::outbox::ConsumerState;
use crate::format::outbox::{
    self, MAX_NAME_LEN, MessageKey, consumer_key, decode_consumer, encode_consumer,
    split_consumer_key, split_message_key,
};
use crate::format::{Frames, KeySpace};
use crate::guard::SizeLimit;
use crate::store::{Opened, Store};
use crate::stream::Note;
use crate::types::Tid;

/// The most messages that one read gives, when its first transaction does
/// not hold more.
pub const READ_LIMIT: usize = 1_000;

/// The most bytes of payloads that one read gives, when its first
/// transaction does not hold more.
pub const READ_BYTES: usize = 1 << 20;

/// The most messages that one transaction stages. One read holds them all.
pub const TXN_MESSAGES: usize = READ_LIMIT;

/// The most bytes of payloads that one transaction stages. One read holds
/// them all.
pub const TXN_BYTES: usize = READ_BYTES;

/// The most messages, or transactions for a consumer of the feed, that
/// the count of a consumer that is behind gives.
pub const BEHIND_LIMIT: u64 = 10_000;

/// The default of `outbox-max-age`: 7 days.
pub const DEFAULT_MAX_AGE: Duration = Duration::from_secs(604_800);

/// The most rows that one read of a scan holds.
const SCAN_CHUNK: usize = 64;

/// The most keys that one read of a count holds.
const KEY_CHUNK: usize = 1_024;

/// A function that gives the last published tid of a store.
pub type Published = Arc<dyn Fn() -> Tid + Send + Sync>;

/// The state of the outbox of an open store.
pub(crate) struct State {
    /// The mutex of the outbox (`Store::lock_outbox`). It holds the tid of
    /// the consumers that a standby got from its leader. It holds
    /// `Tid::ZERO` before the first of them, during a catch-up, and in a
    /// store that is no standby.
    mutex: Mutex<Tid>,
    /// The last published tid, as a skin gives it. `None` reads the last
    /// tid of the store.
    published: RwLock<Option<Published>>,
    /// The messages of the commits since the open.
    committed: AtomicU64,
    /// `outbox-max-age`.
    max_age: Duration,
}

impl State {
    /// Return the state of a store with `outbox-max-age` of `max_age`.
    pub(crate) fn new(max_age: Duration) -> Self {
        Self {
            mutex: Mutex::new(Tid::ZERO),
            published: RwLock::new(None),
            committed: AtomicU64::new(0),
            max_age,
        }
    }

    /// Count `messages` messages of a commit.
    pub(crate) fn committed(&self, messages: usize) {
        if messages > 0 {
            self.committed.fetch_add(messages as u64, Ordering::Relaxed);
        }
    }
}

/// The bound that refuses a message (`ZoeError::OutboxTooLarge`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OutboxLimit {
    /// A size limit of the store: `max-record-size` for the topic and the
    /// payload, or `max-transaction-size` for the payloads.
    Size(SizeLimit),
    /// The messages of one transaction: at most `TXN_MESSAGES`.
    Messages,
    /// The bytes of the payloads of one transaction: at most `TXN_BYTES`.
    Payloads,
}

impl OutboxLimit {
    /// Return the name of the thing that the bound measures.
    pub(crate) fn subject(self) -> &'static str {
        match self {
            OutboxLimit::Size(limit) => limit.subject(),
            OutboxLimit::Messages | OutboxLimit::Payloads => "transaction",
        }
    }

    /// Return the unit of the size and of the bound.
    pub(crate) fn unit(self) -> &'static str {
        match self {
            OutboxLimit::Size(_) => "bytes",
            OutboxLimit::Messages => "messages",
            OutboxLimit::Payloads => "bytes of payloads",
        }
    }

    /// Return the name of the bound: the configuration key of a size
    /// limit.
    pub(crate) fn bound(self) -> &'static str {
        match self {
            OutboxLimit::Size(limit) => limit.key(),
            OutboxLimit::Messages | OutboxLimit::Payloads => "the bound of the outbox",
        }
    }
}

/// Refuse a message that makes a transaction hold `messages` messages
/// with `payloads` bytes of payloads, over `TXN_MESSAGES` or `TXN_BYTES`.
/// A refusal is `OutboxTooLarge`.
pub(crate) fn check_transaction(messages: usize, payloads: usize) -> Result<()> {
    let refusal = |limit, size: usize, max: usize| ZoeError::OutboxTooLarge {
        limit,
        size: size as u64,
        max: max as u64,
    };
    if messages > TXN_MESSAGES {
        return Err(refusal(OutboxLimit::Messages, messages, TXN_MESSAGES));
    }
    if payloads > TXN_BYTES {
        return Err(refusal(OutboxLimit::Payloads, payloads, TXN_BYTES));
    }
    Ok(())
}

/// A message that a read gives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    /// The tid of the commit of the message.
    pub tid: Tid,
    /// The index of the message among the messages of its transaction.
    pub index: u32,
    /// The payload.
    pub payload: Vec<u8>,
}

/// What a subscribe gave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Subscribed {
    /// The position of the consumer.
    pub position: Tid,
    /// True when the subscribe made a dropped consumer live again. The
    /// skin logs one WARN line for it.
    pub revived: bool,
}

/// A consumer, as `Store::outbox_consumers` gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Consumer {
    /// The topic. The empty topic is the topic of a consumer of the feed.
    pub topic: String,
    /// The name of the consumer.
    pub name: String,
    /// The position.
    pub position: Tid,
    /// The state.
    pub state: ConsumerState,
    /// The messages after the position, or the transactions for a
    /// consumer of the feed, up to `BEHIND_LIMIT`. A dropped consumer has
    /// 0.
    pub behind: u64,
    /// The tid of the oldest of them, or `None`.
    pub oldest: Option<Tid>,
}

/// One finding of `Store::verify_outbox`. It names a message by its
/// topic, its tid and its index, and a consumer by its topic and its name,
/// never a payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxFinding {
    /// The topic, when the key gives it.
    pub topic: Option<String>,
    /// The tid of a message, when the key gives it.
    pub tid: Option<Tid>,
    /// The index of a message, when the key gives it.
    pub index: Option<u32>,
    /// The name of a consumer, when the key gives it.
    pub consumer: Option<String>,
    /// What is wrong.
    pub problem: String,
}

/// The report of `Store::verify_outbox`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OutboxCheck {
    /// The messages that read whole, by topic.
    pub topics: BTreeMap<String, u64>,
    /// The consumers whose rows read whole, in key order.
    pub consumers: Vec<Consumer>,
    /// The messages that a live consumer of their topic did not pass.
    pub pending: u64,
    /// The findings, consumers first, then messages, in key order.
    pub findings: Vec<OutboxFinding>,
}

/// Check a topic of a message: 1 to 255 bytes.
pub(crate) fn check_topic(topic: &str) -> Result<()> {
    if topic.is_empty() || topic.len() > MAX_NAME_LEN {
        return Err(ZoeError::InvalidOutbox(
            "a topic is empty or longer than 255 bytes",
        ));
    }
    Ok(())
}

/// Return the key of the consumer `name` of `topic`. A name of 0 or of
/// more than 255 bytes is `InvalidOutbox`.
fn key_of(topic: &str, name: &str) -> Result<Vec<u8>> {
    if name.is_empty() || name.len() > MAX_NAME_LEN {
        return Err(ZoeError::InvalidOutbox(
            "a consumer name is empty or longer than 255 bytes",
        ));
    }
    consumer_key(topic, name).ok_or(ZoeError::InvalidOutbox("a topic is longer than 255 bytes"))
}

/// Return the key of the message `index` of `tid` on `topic`.
fn message_key(topic: &str, tid: Tid, index: u32) -> Result<Vec<u8>> {
    outbox::message_key(MessageKey { topic, tid, index }).ok_or(ZoeError::InvalidOutbox(
        "a topic is empty or longer than 255 bytes",
    ))
}

/// Return the error of the damaged message under `key`.
pub(crate) fn corrupt_message(key: &[u8]) -> ZoeError {
    match split_message_key(key) {
        Some(parsed) => ZoeError::CorruptMessage {
            topic: parsed.topic.to_owned(),
            tid: parsed.tid,
            index: parsed.index,
        },
        None => ZoeError::CorruptMessage {
            topic: String::new(),
            tid: Tid::ZERO,
            index: 0,
        },
    }
}

/// Return the error of the damaged consumer under `key`.
pub(crate) fn corrupt_consumer(key: &[u8]) -> ZoeError {
    let (topic, consumer) = split_consumer_key(key).unwrap_or(("", ""));
    ZoeError::CorruptConsumer {
        topic: topic.to_owned(),
        consumer: consumer.to_owned(),
    }
}

/// Return `UnknownConsumer` of `name` on `topic`.
fn unknown(topic: &str, name: &str) -> ZoeError {
    ZoeError::UnknownConsumer {
        topic: topic.to_owned(),
        consumer: name.to_owned(),
    }
}

/// Return `ConsumerDropped` of `name` on `topic`.
fn dropped(topic: &str, name: &str) -> ZoeError {
    ZoeError::ConsumerDropped {
        topic: topic.to_owned(),
        consumer: name.to_owned(),
    }
}

/// Decode the frame of `space` under `key` with the frames of the store.
/// A frame of a newer format is `Format`, and a sealed frame of a store
/// opened without its key is `KeyRequired`. Any other refusal is the error
/// that `corrupt` gives.
pub(crate) fn decode(
    space: KeySpace,
    key: &[u8],
    bytes: &[u8],
    frames: &Frames,
    corrupt: impl FnOnce() -> ZoeError,
) -> Result<Vec<u8>> {
    match frames.decode(space, key, bytes) {
        Ok(frame) => Ok(frame.data.into_owned()),
        Err(error) => Err(error.or_damaged("a row of the outbox", corrupt())),
    }
}

/// Decode the consumer row `key` with its frame `bytes` of a store whose
/// frames are `frames`: its position and its state.
pub(crate) fn decode_row(
    key: &[u8],
    bytes: &[u8],
    frames: &Frames,
) -> Result<(Tid, ConsumerState)> {
    let payload = decode(KeySpace::OutboxConsumers, key, bytes, frames, || {
        corrupt_consumer(key)
    })?;
    decode_consumer(&payload).ok_or_else(|| corrupt_consumer(key))
}

/// Return the borrowed bound of `bound`.
fn borrowed(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    bound.as_ref().map(Vec::as_slice)
}

/// Return the lowest position of the live consumers of the feed, as
/// `write` sees them, or `None` when the feed has no live consumer. A pack
/// keeps every transaction row at or after it (ADR 0064, section 5). A
/// consumer row of the feed that does not read stops the pack: the pack
/// never removes a row that such a consumer can hold.
pub(crate) fn feed_floor(write: &dyn WriteTxn, frames: &Frames) -> Result<Option<Tid>> {
    let mut floor: Option<Tid> = None;
    for (key, bytes) in write.consumers()? {
        match split_consumer_key(&key) {
            Some(("", _)) => {}
            Some(_) => continue,
            // A key whose topic length is 0 is a key of the feed.
            None if key.first() == Some(&0) => return Err(corrupt_consumer(&key)),
            None => continue,
        }
        if let (position, ConsumerState::Live) = decode_row(&key, &bytes, frames)? {
            floor = Some(floor.map_or(position, |floor| floor.min(position)));
        }
    }
    Ok(floor)
}

/// The consumer rows that a sweep step reads in its write: each key with
/// its position and its state, or `None` for a row that does not read.
type Rows = HashMap<Bytes, Option<(Tid, ConsumerState)>>;

/// What the removal of a sweep step keeps of each topic: the lowest
/// position of its live consumers. A topic with a consumer row that does
/// not read keeps every message. Return `None` when a key does not parse:
/// its consumer can hold messages of any topic, so each topic keeps every
/// message.
fn floors(rows: &Rows) -> Option<BTreeMap<String, Tid>> {
    let mut floors: BTreeMap<String, Tid> = BTreeMap::new();
    for (key, row) in rows {
        let (topic, _) = split_consumer_key(key)?;
        let position = match row {
            Some((position, ConsumerState::Live)) => *position,
            Some((_, ConsumerState::Dropped)) => continue,
            None => Tid::ZERO,
        };
        floors
            .entry(topic.to_owned())
            .and_modify(|floor| *floor = (*floor).min(position))
            .or_insert(position);
    }
    Some(floors)
}

impl Store {
    /// Give the store the function that gives its last published tid. A
    /// skin that publishes the commits after their finish, as the hub of
    /// `zoe serve` does, sets it. Without it, the store reads its last
    /// tid. A read of the outbox gives no message after that tid, and a
    /// subscribe gives it.
    pub fn set_published(&self, published: Published) {
        *self
            .outbox
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(published);
    }

    /// Return the last published tid.
    pub(crate) fn published(&self) -> Tid {
        let published = self
            .outbox
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        match published {
            Some(published) => published(),
            None => self.last_transaction(),
        }
    }

    /// Return the messages of the commits of this open store: each message
    /// of each commit whose finish returned.
    pub fn messages_committed(&self) -> u64 {
        self.outbox.committed.load(Ordering::Relaxed)
    }

    /// Tell if the store has the table `outbox` or `outbox_consumers`, or
    /// a message in the backlog of the log.
    pub fn has_outbox(&self) -> Result<bool> {
        self.backend.has_outbox()
    }

    /// Subscribe the consumer `consumer` to `topic` (ADR 0064, section 2).
    ///
    /// A new consumer gets the last published tid as its position, and
    /// the call gives that tid: the consumer gets the messages of the
    /// commits after it. A live consumer keeps its position. A dropped
    /// consumer becomes live again at the last published tid, and
    /// `Subscribed::revived` tells it. The call is one backend write of its
    /// own, with a sync. A topic or a name of 0 or of more than 255 bytes
    /// is `InvalidOutbox`. A read-only store fails with `ReadOnly`.
    pub fn outbox_subscribe(&self, topic: &str, consumer: &str) -> Result<Subscribed> {
        check_topic(topic)?;
        self.subscribe(topic, consumer, None)
    }

    /// Subscribe the named consumer `consumer` of the feed (ADR 0064,
    /// section 5), as `outbox_subscribe` does. A new or a dropped consumer
    /// gets `from` as its position, or the last published tid without it.
    /// A `from` after the last published tid is `InvalidOutbox`. A `from`
    /// before the pack watermark whose row a pack removed is `FeedPacked`,
    /// and the call leaves the consumer as it was.
    pub fn feed_subscribe(&self, consumer: &str, from: Option<Tid>) -> Result<Subscribed> {
        self.subscribe("", consumer, from)
    }

    /// Subscribe `consumer` to `topic` at `from`, or at the last published
    /// tid. With `from`, check after the write that no pack removed the
    /// row at `from`: a pack that commits after the write keeps it.
    fn subscribe(&self, topic: &str, consumer: &str, from: Option<Tid>) -> Result<Subscribed> {
        self.writable()?;
        let key = key_of(topic, consumer)?;
        let _subscribing = self.lock_outbox();
        let published = self.published();
        let position = from.unwrap_or(published);
        if position > published {
            return Err(ZoeError::InvalidOutbox(
                "a tid after the last published tid",
            ));
        }
        let mut write = self.backend.begin_write()?;
        let before = match write.consumer(&key)? {
            Some(bytes) => Some(decode_row(&key, &bytes, self.backend.frames())?),
            None => None,
        };
        if let Some((position, ConsumerState::Live)) = before {
            return Ok(Subscribed {
                position,
                revived: false,
            });
        }
        write.put_consumer(&key, &encode_consumer(position, ConsumerState::Live))?;
        write.commit()?;
        self.note_consumers();
        if let Some(from) = from
            && self.packed_at(from)?
        {
            let mut write = self.backend.begin_write()?;
            match before {
                Some((position, state)) => {
                    write.put_consumer(&key, &encode_consumer(position, state))?
                }
                None => {
                    write.remove_consumer(&key)?;
                }
            }
            write.commit()?;
            self.note_consumers();
            return Err(ZoeError::FeedPacked {
                from,
                watermark: self.pack_watermark()?,
            });
        }
        Ok(Subscribed {
            position,
            revived: before.is_some(),
        })
    }

    /// Tell if a pack removed the row at `from`: `0 < from < W`, W the pack
    /// watermark, and the store holds no row at `from` (ADR 0062, section
    /// 6).
    fn packed_at(&self, from: Tid) -> Result<bool> {
        if from == Tid::ZERO || from >= self.pack_watermark()? {
            return Ok(false);
        }
        Ok(self.backend.iter_txns(from, from).next().is_none())
    }

    /// Return the messages of `topic` after `after`, or after the position
    /// of `consumer` when `after` is `None`, in key order (ADR 0064,
    /// section 2, and its amendment).
    ///
    /// The call gives whole transactions only. It adds the messages of the
    /// next transaction while the count stays at or below `limit` and
    /// `READ_LIMIT`, and the payloads at or below `READ_BYTES`. The first
    /// transaction always comes whole, also when it alone passes `limit`.
    /// So a read never ends inside the messages of one transaction.
    ///
    /// The call gives only the messages of published commits, does not
    /// wait, and does not move the position. A limit of 0 and a bad topic
    /// or name are `InvalidOutbox`. An unknown consumer is
    /// `UnknownConsumer`, and a dropped one `ConsumerDropped`. A message
    /// that fails its checksum, or a key outside the scan or out of
    /// order, is `CorruptMessage`.
    pub fn outbox_read(
        &self,
        topic: &str,
        consumer: &str,
        after: Option<Tid>,
        limit: usize,
    ) -> Result<Vec<Message>> {
        check_topic(topic)?;
        if limit == 0 {
            return Err(ZoeError::InvalidOutbox("a read limit of 0"));
        }
        let position = self.position(topic, consumer)?;
        let after = after.unwrap_or(position);
        self.messages_of(topic, after, self.published(), limit.min(READ_LIMIT))
    }

    /// Move the position of `consumer` of `topic` to `tid` when `tid` is
    /// after it, and never back. Return the position. The call is one
    /// backend write of its own, outside the commit sequencer, with a
    /// sync: a position that it gives survives a crash. A `tid` after the
    /// last published tid is `InvalidOutbox` and moves nothing. An unknown
    /// consumer is `UnknownConsumer`, and a dropped one `ConsumerDropped`.
    /// A read-only store fails with `ReadOnly`.
    pub fn outbox_acknowledge(&self, topic: &str, consumer: &str, tid: Tid) -> Result<Tid> {
        check_topic(topic)?;
        self.acknowledge(topic, consumer, tid)
    }

    /// Move the position of the named consumer `consumer` of the feed, as
    /// `outbox_acknowledge` does.
    pub fn feed_acknowledge(&self, consumer: &str, tid: Tid) -> Result<Tid> {
        self.acknowledge("", consumer, tid)
    }

    /// Move the position of `consumer` of `topic`, as
    /// `outbox_acknowledge` tells.
    fn acknowledge(&self, topic: &str, consumer: &str, tid: Tid) -> Result<Tid> {
        self.writable()?;
        let key = key_of(topic, consumer)?;
        if tid > self.published() {
            return Err(ZoeError::InvalidOutbox(
                "a tid after the last published tid",
            ));
        }
        let mut write = self.backend.begin_write()?;
        let position = match write.consumer(&key)? {
            None => return Err(unknown(topic, consumer)),
            Some(bytes) => match decode_row(&key, &bytes, self.backend.frames())? {
                (_, ConsumerState::Dropped) => return Err(dropped(topic, consumer)),
                (position, ConsumerState::Live) => position,
            },
        };
        if tid <= position {
            return Ok(position);
        }
        write.put_consumer(&key, &encode_consumer(tid, ConsumerState::Live))?;
        write.commit()?;
        self.note_consumers();
        Ok(tid)
    }

    /// Note a write of the consumers for the streams of the store.
    pub(crate) fn note_consumers(&self) {
        self.notes.state(Note::Consumers);
        self.notes.wake();
    }

    /// Remove `consumer` of `topic`. Return true when the consumer existed.
    /// The call is one backend write of its own, with a sync. A read-only
    /// store fails with `ReadOnly`.
    pub fn outbox_unsubscribe(&self, topic: &str, consumer: &str) -> Result<bool> {
        check_topic(topic)?;
        self.unsubscribe(topic, consumer)
    }

    /// Remove the named consumer `consumer` of the feed, as
    /// `outbox_unsubscribe` does.
    pub fn feed_unsubscribe(&self, consumer: &str) -> Result<bool> {
        self.unsubscribe("", consumer)
    }

    /// Remove `consumer` of `topic`.
    fn unsubscribe(&self, topic: &str, consumer: &str) -> Result<bool> {
        self.writable()?;
        let key = key_of(topic, consumer)?;
        let mut write = self.backend.begin_write()?;
        let removed = write.remove_consumer(&key)?;
        if removed {
            write.commit()?;
            self.note_consumers();
        }
        Ok(removed)
    }

    /// Return the position of the live consumer `consumer` of `topic`. An
    /// unknown consumer is `UnknownConsumer`, and a dropped one
    /// `ConsumerDropped`.
    pub fn outbox_position(&self, topic: &str, consumer: &str) -> Result<Tid> {
        check_topic(topic)?;
        self.position(topic, consumer)
    }

    /// Return the position of the live named consumer `consumer` of the
    /// feed, as `outbox_position` does.
    pub fn feed_position(&self, consumer: &str) -> Result<Tid> {
        self.position("", consumer)
    }

    /// Return the position of the live `consumer` of `topic`.
    fn position(&self, topic: &str, consumer: &str) -> Result<Tid> {
        let key = key_of(topic, consumer)?;
        let rows = self
            .backend
            .consumer_rows(Included(&key), Included(&key), 1)?;
        let Some((found, bytes)) = rows.into_iter().next() else {
            return Err(unknown(topic, consumer));
        };
        if found != key {
            return Err(corrupt_consumer(&key));
        }
        match decode_row(&key, &bytes, self.backend.frames())? {
            (position, ConsumerState::Live) => Ok(position),
            (_, ConsumerState::Dropped) => Err(dropped(topic, consumer)),
        }
    }

    /// Return the messages of `topic` after `after` and at or before
    /// `until`, in key order, in whole transactions: the first one, then
    /// each next one while the count stays at or below `limit` and the
    /// payloads at or below `READ_BYTES`.
    ///
    /// The scan merges the tables and the backlog of the log, and each
    /// commit comes whole from one of them. So the messages of one tid are
    /// one run of the scan, which ends at a key of another tid or at the
    /// end of the scan.
    fn messages_of(
        &self,
        topic: &str,
        after: Tid,
        until: Tid,
        limit: usize,
    ) -> Result<Vec<Message>> {
        let mut found: Vec<Message> = Vec::new();
        if after >= until {
            return Ok(found);
        }
        let last = message_key(topic, until, u32::MAX)?;
        let mut from: Bound<Vec<u8>> = Included(message_key(topic, Tid(after.0 + 1), 0)?);
        // The messages of the transaction that the scan reads now, and the
        // bytes of the payloads of `found` and of `current`.
        let mut current: Vec<Message> = Vec::new();
        let (mut bytes, mut current_bytes) = (0, 0);
        let mut previous: Option<Vec<u8>> = None;
        let frames = self.backend.frames();
        loop {
            let rows =
                self.backend
                    .outbox_rows(borrowed(&from), Included(&last), SCAN_CHUNK, true)?;
            let full = rows.len() == SCAN_CHUNK;
            for (key, frame) in rows {
                // A damaged page can give a key outside the scan or out of
                // order: it never reads as a message of the topic.
                let parsed = split_message_key(&key).filter(|parsed| {
                    parsed.topic == topic && parsed.tid > after && parsed.tid <= until
                });
                let in_order = previous.as_ref().is_none_or(|previous| key > *previous);
                let Some(parsed) = parsed.filter(|_| in_order) else {
                    return Err(ZoeError::CorruptMessage {
                        topic: topic.to_owned(),
                        tid: split_message_key(&key).map_or(Tid::ZERO, |key| key.tid),
                        index: split_message_key(&key).map_or(0, |key| key.index),
                    });
                };
                if current.first().is_some_and(|first| first.tid != parsed.tid) {
                    // The transaction before this key is whole. It fits:
                    // the check below ends the read at a transaction that
                    // does not fit.
                    bytes += current_bytes;
                    current_bytes = 0;
                    found.append(&mut current);
                    // No transaction fits after a full count, or after a
                    // first transaction that alone passes `READ_BYTES`.
                    if found.len() >= limit || bytes > READ_BYTES {
                        return Ok(found);
                    }
                }
                let payload = decode(KeySpace::Outbox, &key, &frame, frames, || {
                    corrupt_message(&key)
                })?;
                current_bytes += payload.len();
                current.push(Message {
                    tid: parsed.tid,
                    index: parsed.index,
                    payload,
                });
                // A transaction after the first one that passes a bound
                // stays for the next read.
                if !found.is_empty()
                    && (found.len() + current.len() > limit || bytes + current_bytes > READ_BYTES)
                {
                    return Ok(found);
                }
                previous = Some(key);
            }
            match &previous {
                Some(key) if full => from = Excluded(key.clone()),
                // The scan ended, so the last transaction is whole.
                _ => {
                    found.append(&mut current);
                    return Ok(found);
                }
            }
        }
    }

    /// Return the messages of `topic` in `level` after `after` and at or before
    /// `until`, up to `BEHIND_LIMIT`, and the tid of the oldest. The empty
    /// topic counts the transaction rows.
    fn behind(level: &Opened, topic: &str, after: Tid, until: Tid) -> Result<(u64, Option<Tid>)> {
        if after >= until {
            return Ok((0, None));
        }
        let (mut count, mut oldest) = (0, None);
        if topic.is_empty() {
            for row in level
                .iter_txns(Tid(after.0 + 1), until)
                .take(BEHIND_LIMIT as usize)
            {
                let row = row?;
                oldest.get_or_insert(row.tid);
                count += 1;
            }
            return Ok((count, oldest));
        }
        let last = message_key(topic, until, u32::MAX)?;
        let mut from: Bound<Vec<u8>> = Included(message_key(topic, Tid(after.0 + 1), 0)?);
        while count < BEHIND_LIMIT {
            let chunk = KEY_CHUNK.min((BEHIND_LIMIT - count) as usize);
            let rows = level.outbox_rows(borrowed(&from), Included(&last), chunk, false)?;
            let full = rows.len() == chunk;
            for (key, _) in &rows {
                if oldest.is_none() {
                    oldest = split_message_key(key).map(|key| key.tid);
                }
                count += 1;
            }
            match rows.last() {
                Some((key, _)) if full => from = Excluded(key.clone()),
                _ => break,
            }
        }
        Ok((count, oldest))
    }

    /// Return every row of `outbox_consumers` of `level`, in key order.
    fn consumer_rows(level: &Opened) -> Result<Vec<(Bytes, Bytes)>> {
        let mut rows: Vec<(Bytes, Bytes)> = Vec::new();
        loop {
            let from = match rows.last() {
                Some((key, _)) => Excluded(key.as_slice()),
                None => Unbounded,
            };
            let chunk = level.consumer_rows(from, Unbounded, KEY_CHUNK)?;
            let full = chunk.len() == KEY_CHUNK;
            rows.extend(chunk);
            if !full {
                return Ok(rows);
            }
        }
    }

    /// Return every consumer of the store, of the feed and of each topic,
    /// in key order, with the messages after the position of each live
    /// one (ADR 0064, section 5). A row that does not read is
    /// `CorruptConsumer`.
    pub fn outbox_consumers(&self) -> Result<Vec<Consumer>> {
        Self::consumers(&self.backend, self.published())
    }

    /// Return the consumers of each base of this fork, the nearest first: the
    /// rows of that base as they are now, also after the fork tid. A store
    /// that is not a fork has no base.
    ///
    /// The bases are in the order of `fork_bases`: entry `n` of each list is
    /// the same base. A base in memory has consumers and no folder. So this
    /// list goes on where `fork_bases` stops, and can be longer.
    ///
    /// `outbox_consumers` of a fork gives the consumers of the overlay alone,
    /// and never falls through to a base (ADR 0064, section 11). This call
    /// is for a caller that asks who wrote the data that the fork reads from
    /// a base.
    pub fn fork_base_consumers(&self) -> Result<Vec<Vec<Consumer>>> {
        let mut bases = Vec::new();
        let mut level: &Opened = &self.backend;
        while let Some(link) = &level.fork {
            level = &link.base;
            bases.push(Self::consumers(level, level.last_tid())?);
        }
        Ok(bases)
    }

    /// Return every consumer of `level`, in key order, with the messages at
    /// or before `until` after the position of each live one.
    fn consumers(level: &Opened, until: Tid) -> Result<Vec<Consumer>> {
        let mut consumers = Vec::new();
        for (key, bytes) in Self::consumer_rows(level)? {
            let (topic, name) = split_consumer_key(&key).ok_or_else(|| corrupt_consumer(&key))?;
            let (position, state) = decode_row(&key, &bytes, level.frames())?;
            let (behind, oldest) = match state {
                ConsumerState::Live => Self::behind(level, topic, position, until)?,
                ConsumerState::Dropped => (0, None),
            };
            consumers.push(Consumer {
                topic: topic.to_owned(),
                name: name.to_owned(),
                position,
                state,
                behind,
                oldest,
            });
        }
        Ok(consumers)
    }

    /// Return the key and the position of each live consumer that the
    /// bound of a dead consumer drops at `now` (ADR 0064, section 4): the
    /// oldest message of its topic after its position, or the oldest
    /// transaction row for a consumer of the feed, is older than
    /// `outbox-max-age` by the time of its tid. A row that does not read
    /// stays.
    pub(crate) fn stale_consumers(&self, now: SystemTime, until: Tid) -> Result<Vec<(Bytes, Tid)>> {
        let bound = timestamp(now.checked_sub(self.outbox.max_age).unwrap_or(UNIX_EPOCH));
        let mut stale = Vec::new();
        for (key, bytes) in Self::consumer_rows(&self.backend)? {
            let Some((topic, _)) = split_consumer_key(&key) else {
                continue;
            };
            let Ok((position, ConsumerState::Live)) =
                decode_row(&key, &bytes, self.backend.frames())
            else {
                continue;
            };
            if position >= until {
                continue;
            }
            let oldest = if topic.is_empty() {
                match self.backend.iter_txns(Tid(position.0 + 1), until).next() {
                    Some(row) => Some(row?.tid),
                    None => None,
                }
            } else {
                let from = message_key(topic, Tid(position.0 + 1), 0)?;
                let to = message_key(topic, until, u32::MAX)?;
                self.backend
                    .outbox_rows(Included(&from), Included(&to), 1, false)?
                    .first()
                    .and_then(|(key, _)| split_message_key(key).map(|key| key.tid))
            };
            if oldest.is_some_and(|oldest| oldest < bound) {
                stale.push((key, position));
            }
        }
        Ok(stale)
    }

    /// Take the mutex of the outbox, before `begin_write`. These hold it:
    ///
    /// - a subscribe, from its read of the last published tid to its commit;
    /// - a sweep step, from its first read to its commit;
    /// - a stream, while it reads the last published tid and the consumers;
    /// - the apply of a standby, while it writes consumers or a state.
    pub(crate) fn lock_outbox(&self) -> std::sync::MutexGuard<'_, Tid> {
        crate::lock(&self.outbox.mutex)
    }

    /// Run the part of a sweep step that the outbox needs, in `write`
    /// (ADR 0064, sections 3 and 4). `until` is the last published tid, or
    /// the tid of the consumers of a standby. `stale` holds the consumers
    /// that `stale_consumers` gave, and none on a standby. The caller reads
    /// both under the mutex of the outbox before the write begins.
    ///
    /// The step drops each consumer of `stale` that is live and whose
    /// position did not move since the read of the bound. Then it removes,
    /// in key order, at most `limit` messages that every live consumer of
    /// their topic passed, with the consumers of before the drops: the
    /// messages that only a dropped consumer held go at the next step. It
    /// reads the tables only, so a message of a commit that the log did
    /// not fold yet goes at a later step. A topic without a live consumer
    /// keeps no message at or before `until`. A key that does not parse
    /// stays, and so does each message of a topic with a consumer row that
    /// does not read. With a consumer key that does not parse, the step
    /// removes no message. Return the number of messages that it removed
    /// and the topic and the name of each consumer that it dropped.
    pub(crate) fn sweep_outbox(
        &self,
        write: &mut dyn WriteTxn,
        until: Tid,
        stale: Vec<(Bytes, Tid)>,
        limit: usize,
    ) -> Result<(usize, Vec<(String, String)>)> {
        let mut rows: Rows = HashMap::new();
        for (key, bytes) in write.consumers()? {
            let row = decode_row(&key, &bytes, self.backend.frames()).ok();
            rows.insert(key, row);
        }
        let floors = floors(&rows);
        let mut dropped = Vec::new();
        for (key, position) in stale {
            if rows.get(&key) != Some(&Some((position, ConsumerState::Live))) {
                continue;
            }
            write.put_consumer(&key, &encode_consumer(position, ConsumerState::Dropped))?;
            if let Some((topic, name)) = split_consumer_key(&key) {
                dropped.push((topic.to_owned(), name.to_owned()));
            }
        }
        let removed = match floors {
            Some(floors) => remove_passed(write, &floors, until, limit)?,
            None => 0,
        };
        Ok((removed, dropped))
    }

    /// Check every message and every consumer row, for `zoe verify` (ADR
    /// 0064, section 11).
    ///
    /// A finding names a message by its topic, its tid and its index, and
    /// a consumer by its topic and its name, never a payload. The findings
    /// are: a frame that fails its checksum, a consumer payload that does
    /// not decode, and a key that does not parse, by the xxh3-64 hash of
    /// the key. A scan that fails or gives a key out of order gives one
    /// finding and ends the scan of its table. The messages that read
    /// whole count by topic, and those that a live consumer of their topic
    /// did not pass count in `pending`.
    pub fn verify_outbox(&self) -> Result<OutboxCheck> {
        let mut check = OutboxCheck::default();
        if !self.backend.has_outbox()? {
            return Ok(check);
        }
        let until = self.published();
        let frames = self.backend.frames();
        let mut live: BTreeMap<String, Tid> = BTreeMap::new();
        match Self::consumer_rows(&self.backend) {
            Ok(rows) => {
                let mut previous: Option<&[u8]> = None;
                for (key, bytes) in &rows {
                    if previous.is_some_and(|previous| key.as_slice() <= previous) {
                        check.findings.push(of_scan(format!(
                            "a consumer key out of order, of hash {:#018x}",
                            xxh3_64(key)
                        )));
                        break;
                    }
                    previous = Some(key);
                    let Some((topic, name)) = split_consumer_key(key) else {
                        check.findings.push(of_scan(format!(
                            "a consumer key that does not parse, of hash {:#018x}",
                            xxh3_64(key)
                        )));
                        continue;
                    };
                    let (position, state) = match decode_row(key, bytes, frames) {
                        Ok(row) => row,
                        Err(error) => {
                            check.findings.push(OutboxFinding {
                                topic: Some(topic.to_owned()),
                                tid: None,
                                index: None,
                                consumer: Some(name.to_owned()),
                                problem: format!("the consumer does not read: {error}"),
                            });
                            continue;
                        }
                    };
                    let (behind, oldest) = match state {
                        ConsumerState::Live => {
                            live.entry(topic.to_owned())
                                .and_modify(|floor| *floor = (*floor).min(position))
                                .or_insert(position);
                            Self::behind(&self.backend, topic, position, until).unwrap_or((0, None))
                        }
                        ConsumerState::Dropped => (0, None),
                    };
                    check.consumers.push(Consumer {
                        topic: topic.to_owned(),
                        name: name.to_owned(),
                        position,
                        state,
                        behind,
                        oldest,
                    });
                }
            }
            Err(error) => check.findings.push(of_scan(format!(
                "the scan of the consumers failed: {error}"
            ))),
        }
        let mut from: Bound<Vec<u8>> = Unbounded;
        let mut previous: Option<Vec<u8>> = None;
        loop {
            let rows = match self
                .backend
                .outbox_rows(borrowed(&from), Unbounded, SCAN_CHUNK, true)
            {
                Ok(rows) => rows,
                Err(error) => {
                    check
                        .findings
                        .push(of_scan(format!("the scan of the messages failed: {error}")));
                    break;
                }
            };
            let full = rows.len() == SCAN_CHUNK;
            for (key, bytes) in rows {
                if previous.as_ref().is_some_and(|previous| key <= *previous) {
                    check.findings.push(of_scan(format!(
                        "a message key out of order, of hash {:#018x}",
                        xxh3_64(&key)
                    )));
                    return Ok(check);
                }
                match split_message_key(&key) {
                    None => check.findings.push(of_scan(format!(
                        "a message key that does not parse, of hash {:#018x}",
                        xxh3_64(&key)
                    ))),
                    Some(parsed) => match frames.decode(KeySpace::Outbox, &key, &bytes).map(drop) {
                        Ok(()) => {
                            *check.topics.entry(parsed.topic.to_owned()).or_default() += 1;
                            if live
                                .get(parsed.topic)
                                .is_some_and(|floor| *floor < parsed.tid)
                            {
                                check.pending += 1;
                            }
                        }
                        Err(error) => check.findings.push(OutboxFinding {
                            topic: Some(parsed.topic.to_owned()),
                            tid: Some(parsed.tid),
                            index: Some(parsed.index),
                            consumer: None,
                            problem: format!("the message does not read: {error:?}"),
                        }),
                    },
                }
                previous = Some(key);
            }
            match &previous {
                Some(key) if full => from = Excluded(key.clone()),
                _ => break,
            }
        }
        Ok(check)
    }
}

/// Return a finding that names no message and no consumer.
fn of_scan(problem: String) -> OutboxFinding {
    OutboxFinding {
        topic: None,
        tid: None,
        index: None,
        consumer: None,
        problem,
    }
}

/// Remove from `write`, in key order, at most `limit` messages at or
/// before the floor of their topic in `floors`, or at or before `until`
/// for a topic without a floor. Return the number of messages removed.
fn remove_passed(
    write: &mut dyn WriteTxn,
    floors: &BTreeMap<String, Tid>,
    until: Tid,
    limit: usize,
) -> Result<usize> {
    let mut removed = 0;
    let mut from: Bound<Vec<u8>> = Unbounded;
    while removed < limit {
        let Some(first) = write.message_keys(borrowed(&from), Unbounded, 1)?.pop() else {
            break;
        };
        let Some(parsed) = split_message_key(&first) else {
            from = Excluded(first);
            continue;
        };
        let topic = parsed.topic.to_owned();
        let floor = floors.get(&topic).copied().unwrap_or(until).min(until);
        // The last key of the topic.
        let end = message_key(&topic, Tid::MAX, u32::MAX)?;
        if parsed.tid > floor {
            from = Excluded(end);
            continue;
        }
        let last = message_key(&topic, floor, u32::MAX)?;
        let want = limit - removed;
        let keys = write.message_keys(Included(&first), Included(&last), want)?;
        for key in &keys {
            if split_message_key(key).is_some_and(|key| key.topic == topic && key.tid <= floor) {
                write.remove_message(key)?;
                removed += 1;
            }
        }
        from = match keys.last() {
            // The read stopped at its limit: the topic can hold more.
            Some(key) if keys.len() == want => Excluded(key.clone()),
            _ => Excluded(end),
        };
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_consumer_key_that_does_not_parse_keeps_the_messages_of_each_topic() {
        let key = |topic: &str, name: &str| consumer_key(topic, name).unwrap();
        let live = |tid: u64| Some((Tid(tid), ConsumerState::Live));
        let mut rows: Rows = HashMap::new();
        rows.insert(key("a", "one"), live(7));
        rows.insert(key("a", "two"), live(5));
        rows.insert(key("b", "one"), None);
        let expected = BTreeMap::from([("a".to_owned(), Tid(5)), ("b".to_owned(), Tid::ZERO)]);
        assert_eq!(floors(&rows), Some(expected));
        // The length of the topic runs past the end of the key.
        rows.insert(vec![200, b'a', b'x'], live(9));
        assert_eq!(floors(&rows), None);
    }

    #[test]
    fn a_transaction_passes_at_its_bounds_and_not_past_them() {
        check_transaction(TXN_MESSAGES, TXN_BYTES).unwrap();
        let error = check_transaction(TXN_MESSAGES + 1, 0).unwrap_err();
        assert!(matches!(
            error,
            ZoeError::OutboxTooLarge {
                limit: OutboxLimit::Messages,
                size: 1_001,
                max: 1_000
            }
        ));
        assert_eq!(
            error.to_string(),
            "message refused: transaction of 1001 messages, over the bound of the outbox \
             (1000 messages)"
        );
        let error = check_transaction(1, TXN_BYTES + 1).unwrap_err();
        assert!(matches!(
            error,
            ZoeError::OutboxTooLarge {
                limit: OutboxLimit::Payloads,
                ..
            }
        ));
        assert_eq!(
            error.to_string(),
            "message refused: transaction of 1048577 bytes of payloads, over the bound of the \
             outbox (1048576 bytes of payloads)"
        );
        let size = ZoeError::OutboxTooLarge {
            limit: OutboxLimit::Size(SizeLimit::Record),
            size: 95,
            max: 90,
        };
        assert_eq!(
            size.to_string(),
            "message refused: record of 95 bytes, over max-record-size (90 bytes)"
        );
    }
}
