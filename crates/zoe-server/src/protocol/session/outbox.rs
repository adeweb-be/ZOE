//! The calls of the extension `outbox` on a consumer (ADR 0064, sections 2
//! and 9). `outbox_put` stages a message in the transaction of the
//! connection (`transaction.rs`).
//!
//! Each call here runs outside the transaction of the connection, also
//! while a transaction is open. `outbox_read` runs on the read pool.
//! `outbox_subscribe`, `outbox_acknowledge` and `outbox_unsubscribe` run on
//! a thread of their own: each is one backend write of the store, which
//! waits for the writer of the store.
//!
//! `topic`, `consumer` and a payload are bin, a tid is 8 bytes. A topic or
//! a consumer that is not UTF-8 fails with `ValueError`. A read-only
//! connection or store refuses the writes with `ReadOnlyError`. A log line
//! holds no payload.

use rmpv::Value;
use zoe_core::Tid;
use zoe_wire::p64;

use super::Fault;
use super::args::{Args, bin_of, optional_tid, u64_of};
use super::session::Session;

impl Session {
    /// Subscribe a consumer: `outbox_subscribe(topic, consumer)` gives its
    /// position, 8 bytes. A subscribe of a dropped consumer makes it live
    /// again and logs one WARN line.
    pub(super) fn outbox_subscribe(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [topic, consumer] = args.exactly::<2>()?;
        let (topic, consumer) = (topic_of(topic)?, consumer_of(consumer)?);
        if self.read_only() {
            return Err(Fault::read_only());
        }
        let subscribed = self.store.outbox_subscribe(topic, consumer)?;
        if subscribed.revived {
            revived(&self.storage.name, topic, consumer);
        }
        Ok(p64(subscribed.position.0))
    }

    /// Read messages: `outbox_read(topic, consumer, after, limit)` gives
    /// `[[tid, index, payload], ...]`. `after` is nil, for the position of
    /// the consumer, or 8 bytes.
    pub(super) fn outbox_read(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [topic, consumer, after, limit] = args.exactly::<4>()?;
        let (topic, consumer) = (topic_of(topic)?, consumer_of(consumer)?);
        let (after, limit) = (optional_tid(after)?, limit_of(limit)?);
        let messages = self.store.outbox_read(topic, consumer, after, limit)?;
        Ok(Value::Array(
            messages
                .into_iter()
                .map(|message| {
                    Value::Array(vec![
                        p64(message.tid.0),
                        Value::from(message.index),
                        Value::Binary(message.payload),
                    ])
                })
                .collect(),
        ))
    }

    /// Move the position of a consumer:
    /// `outbox_acknowledge(topic, consumer, tid)` gives the position.
    pub(super) fn outbox_acknowledge(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [topic, consumer, tid] = args.exactly::<3>()?;
        let (topic, consumer) = (topic_of(topic)?, consumer_of(consumer)?);
        let tid = Tid(u64_of(tid)?);
        if self.read_only() {
            return Err(Fault::read_only());
        }
        let position = self.store.outbox_acknowledge(topic, consumer, tid)?;
        Ok(p64(position.0))
    }

    /// Remove a consumer: `outbox_unsubscribe(topic, consumer)`.
    pub(super) fn outbox_unsubscribe(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [topic, consumer] = args.exactly::<2>()?;
        let (topic, consumer) = (topic_of(topic)?, consumer_of(consumer)?);
        if self.read_only() {
            return Err(Fault::read_only());
        }
        self.store.outbox_unsubscribe(topic, consumer)?;
        Ok(Value::Nil)
    }
}

/// Log the WARN line of a subscribe that made the dropped consumer
/// `consumer` of `topic` of the storage `storage` live again (ADR 0064,
/// section 4). The empty topic is the topic of the feed.
pub(crate) fn revived(storage: &str, topic: &str, consumer: &str) {
    tracing::warn!(
        storage,
        topic,
        consumer,
        "a subscribe made a dropped consumer of the outbox live again"
    );
}

/// A topic: bin, the UTF-8 bytes of the text.
pub(super) fn topic_of(value: &Value) -> Result<&str, Fault> {
    std::str::from_utf8(bin_of(value, "topic of the outbox")?)
        .map_err(|_| Fault::value_error("the topic of the outbox is not UTF-8"))
}

/// A consumer: bin, the UTF-8 bytes of the text.
fn consumer_of(value: &Value) -> Result<&str, Fault> {
    std::str::from_utf8(bin_of(value, "consumer of the outbox")?)
        .map_err(|_| Fault::value_error("the consumer of the outbox is not UTF-8"))
}

/// The limit of a read: an int, 0 or more. The core refuses 0.
fn limit_of(value: &Value) -> Result<usize, Fault> {
    match value {
        Value::Integer(n) => n
            .as_u64()
            .map(|limit| usize::try_from(limit).unwrap_or(usize::MAX))
            .ok_or_else(|| Fault::value_error("the limit of a read is negative")),
        _ => Err(Fault::type_error("the limit of a read is not an int")),
    }
}
