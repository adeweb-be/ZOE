//! The declarations of the outbox and of the derivations (ADR 0064,
//! section "What format 5 declares"; ADR 0067). This module is a red
//! zone.
//!
//! Numbers in keys are big-endian, so the byte order of the keys is the
//! order of their numbers. Numbers in payloads are little-endian. Each
//! value is a frame: version 1, the branch id of the store, the previous
//! serial 0, and the flag 0, or `0x01` in a store with the row
//! `encryption`.
//!
//! `outbox` holds the messages, with the tag 10. Its key is the length of
//! the topic (1 byte, 1 to 255), the topic (UTF-8), the tid of the commit
//! (`u64`) and the index of the message among the messages of its
//! transaction, in the order of the calls (`u32`, from 0). The payload is
//! the message, 0 to 1,048,576 bytes, with the codec of `compression`
//! when that is smaller. The op 10 of an entry of the log holds a message
//! (`declared::op`).
//!
//! `outbox_consumers` holds the consumers, with the tag 11. Its key is the
//! length of the topic (1 byte, 0 to 255; 0 for a named consumer of the
//! feed), the topic (UTF-8) and the name of the consumer (UTF-8, 1 to 255
//! bytes). The payload, with the codec 0, is 9 bytes: the position, a tid
//! (`u64`), then the state (1 byte): 0 live, 1 dropped.
//!
//! `derivations` holds the parts of the values, with the tag 12. Its key
//! is the oid (`u64`), the tid (`u64`), the length of the kind (1 byte, 1
//! to 255), the kind (UTF-8), the length of the name (1 byte, 0 to 255),
//! the name (UTF-8) and the number of the part (`u32`, from 0). A value of
//! L bytes, 0 to 16,777,216, has max(1, ⌈L / 32,000⌉) parts. The payload
//! of part 0 is L (`u64`), then the first min(L, 32,000) bytes of the
//! value. The payload of part n holds the bytes from n × 32,000. Every part
//! but the last holds 32,000 bytes of the value, so a value of k × 32,000
//! bytes has k parts. A missing or an extra part is a corruption of the
//! value. Each part has the codec of `compression` when that is smaller.
//!
//! This build has both mechanisms: `crate::outbox` writes `outbox` and
//! `outbox_consumers`, and `crate::derivation` writes `derivations`.

use crate::types::{Oid, Tid};

/// The table of the messages.
pub const MESSAGES: &str = "outbox";

/// The table of the consumers.
pub const CONSUMERS: &str = "outbox_consumers";

/// The table of the parts of the values of the derivations.
pub const DERIVATIONS: &str = "derivations";

/// The most bytes of a topic, of the name of a consumer, of a kind and of
/// the name of a derivation: their lengths are one byte.
pub const MAX_NAME_LEN: usize = 255;

/// The most bytes of a message.
pub const MAX_MESSAGE_LEN: usize = 1_048_576;

/// The length of the payload of a consumer.
pub const CONSUMER_LEN: usize = 9;

/// The most bytes of the value of a derivation.
pub const MAX_VALUE_LEN: usize = 16_777_216;

/// The bytes of the value in each part of a derivation but the last.
pub const PART_LEN: usize = 32_000;

/// Append `name` to `key` after its length in one byte. `name` has at
/// least `min` and at most 255 bytes, or the call gives `None`.
fn push_name(key: &mut Vec<u8>, name: &str, min: usize) -> Option<()> {
    let len = u8::try_from(name.len()).ok()?;
    if name.len() < min {
        return None;
    }
    key.push(len);
    key.extend_from_slice(name.as_bytes());
    Some(())
}

/// Read a name after its length in one byte from the start of `rest`, and
/// move `rest` past it. A name shorter than `min` bytes, a length that
/// runs past `rest`, or a name that is not UTF-8 gives `None`.
fn take_name<'a>(rest: &mut &'a [u8], min: usize) -> Option<&'a str> {
    let (&len, after) = rest.split_first()?;
    let len = usize::from(len);
    if len < min {
        return None;
    }
    let (name, after) = after.split_at_checked(len)?;
    *rest = after;
    std::str::from_utf8(name).ok()
}

/// Read `N` bytes from the start of `rest`, and move `rest` past them.
fn take<const N: usize>(rest: &mut &[u8]) -> Option<[u8; N]> {
    let (bytes, after) = rest.split_first_chunk::<N>()?;
    *rest = after;
    Some(*bytes)
}

/// The parts of a key of `outbox`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageKey<'a> {
    /// The topic.
    pub topic: &'a str,
    /// The tid of the commit of the message.
    pub tid: Tid,
    /// The index of the message among the messages of its transaction.
    pub index: u32,
}

/// Return the key of `outbox` of a message. A topic of 0 bytes or of more
/// than 255 bytes gives `None`.
pub fn message_key(key: MessageKey<'_>) -> Option<Vec<u8>> {
    let mut bytes = Vec::with_capacity(1 + key.topic.len() + 12);
    push_name(&mut bytes, key.topic, 1)?;
    bytes.extend_from_slice(&key.tid.0.to_be_bytes());
    bytes.extend_from_slice(&key.index.to_be_bytes());
    Some(bytes)
}

/// Read a key of `outbox`. A key that breaks the rules of the format gives
/// `None`.
pub fn split_message_key(key: &[u8]) -> Option<MessageKey<'_>> {
    let mut rest = key;
    let topic = take_name(&mut rest, 1)?;
    let tid = Tid(u64::from_be_bytes(take(&mut rest)?));
    let index = u32::from_be_bytes(take(&mut rest)?);
    rest.is_empty().then_some(MessageKey { topic, tid, index })
}

/// Return the key of `outbox_consumers` of the consumer `name` of
/// `topic`. The empty topic is the topic of a named consumer of the feed.
/// A topic of more than 255 bytes, or a name of 0 or of more than 255
/// bytes, gives `None`.
pub fn consumer_key(topic: &str, name: &str) -> Option<Vec<u8>> {
    let mut key = Vec::with_capacity(1 + topic.len() + name.len());
    push_name(&mut key, topic, 0)?;
    if !(1..=MAX_NAME_LEN).contains(&name.len()) {
        return None;
    }
    key.extend_from_slice(name.as_bytes());
    Some(key)
}

/// Read a key of `outbox_consumers`: the topic and the name of the
/// consumer. A key that breaks the rules of the format gives `None`.
pub fn split_consumer_key(key: &[u8]) -> Option<(&str, &str)> {
    let mut rest = key;
    let topic = take_name(&mut rest, 0)?;
    if !(1..=MAX_NAME_LEN).contains(&rest.len()) {
        return None;
    }
    Some((topic, std::str::from_utf8(rest).ok()?))
}

/// The state of a consumer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConsumerState {
    /// The consumer holds its position: the byte 0.
    Live,
    /// The consumer lost its position: the byte 1.
    Dropped,
}

/// Encode the payload of a consumer: its position, then its state.
pub fn encode_consumer(position: Tid, state: ConsumerState) -> [u8; CONSUMER_LEN] {
    let mut payload = [0; CONSUMER_LEN];
    payload[..8].copy_from_slice(&position.0.to_le_bytes());
    payload[8] = match state {
        ConsumerState::Live => 0,
        ConsumerState::Dropped => 1,
    };
    payload
}

/// Decode the payload of a consumer. A payload of another length, or
/// another state byte, gives `None`.
pub fn decode_consumer(payload: &[u8]) -> Option<(Tid, ConsumerState)> {
    let payload: &[u8; CONSUMER_LEN] = payload.try_into().ok()?;
    let state = match payload[8] {
        0 => ConsumerState::Live,
        1 => ConsumerState::Dropped,
        _ => return None,
    };
    let position = Tid(u64::from_le_bytes(payload[..8].try_into().unwrap()));
    Some((position, state))
}

/// The parts of a key of `derivations`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DerivationKey<'a> {
    /// The oid of the record.
    pub oid: Oid,
    /// The tid of the record.
    pub tid: Tid,
    /// The kind of the derivation: 1 to 255 bytes.
    pub kind: &'a str,
    /// The name of the derivation: 0 to 255 bytes.
    pub name: &'a str,
    /// The number of the part, from 0.
    pub part: u32,
}

/// Return the key of `derivations` of a part. A kind of 0 bytes, or a kind
/// or a name of more than 255 bytes, gives `None`.
pub fn derivation_key(key: DerivationKey<'_>) -> Option<Vec<u8>> {
    let mut bytes = Vec::with_capacity(16 + 2 + key.kind.len() + key.name.len() + 4);
    bytes.extend_from_slice(&key.oid.0.to_be_bytes());
    bytes.extend_from_slice(&key.tid.0.to_be_bytes());
    push_name(&mut bytes, key.kind, 1)?;
    push_name(&mut bytes, key.name, 0)?;
    bytes.extend_from_slice(&key.part.to_be_bytes());
    Some(bytes)
}

/// Read a key of `derivations`. A key that breaks the rules of the format
/// gives `None`.
pub fn split_derivation_key(key: &[u8]) -> Option<DerivationKey<'_>> {
    let mut rest = key;
    let oid = Oid(u64::from_be_bytes(take(&mut rest)?));
    let tid = Tid(u64::from_be_bytes(take(&mut rest)?));
    let kind = take_name(&mut rest, 1)?;
    let name = take_name(&mut rest, 0)?;
    let part = u32::from_be_bytes(take(&mut rest)?);
    rest.is_empty().then_some(DerivationKey {
        oid,
        tid,
        kind,
        name,
        part,
    })
}

/// Return the payloads of the parts of `value`, from part 0. A value of
/// more than 16,777,216 bytes gives `None`.
pub fn derivation_parts(value: &[u8]) -> Option<Vec<Vec<u8>>> {
    if value.len() > MAX_VALUE_LEN {
        return None;
    }
    let mut chunks = value.chunks(PART_LEN);
    let first = chunks.next().unwrap_or_default();
    let mut part = Vec::with_capacity(8 + first.len());
    part.extend_from_slice(&(value.len() as u64).to_le_bytes());
    part.extend_from_slice(first);
    let mut parts = vec![part];
    parts.extend(chunks.map(<[u8]>::to_vec));
    Some(parts)
}

/// Return the value of a derivation from the payloads of its parts, from
/// part 0. A length over the bound, a missing part, an extra part, or a
/// part with another number of bytes than its place gives, gives `None`.
pub fn join_derivation_parts<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> Option<Vec<u8>> {
    let mut parts = parts.into_iter();
    let mut first = parts.next()?;
    let len = usize::try_from(u64::from_le_bytes(take(&mut first)?)).ok()?;
    if len > MAX_VALUE_LEN {
        return None;
    }
    let mut value = Vec::with_capacity(len);
    let mut part = first;
    loop {
        let want = (len - value.len()).min(PART_LEN);
        if part.len() != want {
            return None;
        }
        value.extend_from_slice(part);
        if value.len() == len {
            return parts.next().is_none().then_some(value);
        }
        part = parts.next()?;
    }
}
