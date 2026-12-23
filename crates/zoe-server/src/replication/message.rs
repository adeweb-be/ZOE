//! The messages of the stream of a store between two servers (ADR 0075,
//! section 2), as msgpack in the frames of `zoe_wire::frame`.
//!
//! A message of the reader is an array: its kind, then its values. A
//! message of the leader is `[number, message]`. The numbers start at 1 and
//! go up by one. `hello` and `welcome` hold a map, and a reader ignores a
//! key that it does not know, so that a later version can add one.
//! `docs/reference/protocol.md` lists the messages and their values.
//!
//! A large transaction and a long list of rows come in several messages,
//! of about `PART_BYTES` each, so neither side needs a frame of the size of
//! a transaction. One record is always whole.
//!
//! The decoder has the bounds of a ZEO frame for the depth and for the
//! number of values. It never panics.

use rmpv::Value;
use zoe_core::{
    BlobRecord, Commit, ConsumerState, DurableRow, Flavour, Identity, Item, LiveText, Mark, Oid,
    Rows, RowsOf, Standby, Term, TextDelta, Tid,
};
use zoe_wire::frame::{self, TooLong};
use zoe_wire::{p64, u64_of};

use crate::protocol::decode_value;

/// The version of the stream. A leader refuses a reader of an older one. A
/// reader reads this version and the one before it.
pub(crate) const VERSION: u64 = 1;

/// The oldest version of a leader that this build reads.
pub(crate) const OLDEST: u64 = 1;

/// The longest message of a reader, in bytes. A storage name, a format
/// name and some numbers fit.
pub(crate) const MAX_READER_FRAME: u32 = 64 << 10;

/// The bytes of items past which a message ends.
const PART_BYTES: usize = 1 << 20;

/// The most items of one message. With it, a message stays below the bound
/// of the values of a frame.
const PART_ITEMS: usize = 4096;

/// A message of a reader: a standby, or a backup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum FromReader {
    /// The first message.
    Hello(Hello),
    /// The number of the last message that the reader made durable.
    Confirm(u64),
    /// A standby in sync asks for the lead. The leader answers with `yours`
    /// or `stays`.
    Lead,
}

/// The first message of a reader.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Hello {
    /// The version of the stream.
    pub(crate) version: u64,
    /// The format name of the build of the reader.
    pub(crate) format: String,
    /// The storage name.
    pub(crate) storage: String,
    /// The identity of the store of the reader. A backup has none, and
    /// neither has a store that still takes the identity of its leader.
    pub(crate) identity: Option<Identity>,
    /// The term of the reader, 0 before the first promotion.
    pub(crate) term: u64,
    /// The last tid that the reader holds, `Tid::ZERO` for none.
    pub(crate) last: Tid,
    /// True for a standby. A backup is none, so no commit waits for it.
    pub(crate) standby: bool,
    /// True for a server that asks its peer for the state of its store, and
    /// wants no stream. The answer is always a refusal, whose code is the
    /// role of the server.
    pub(crate) asks: bool,
}

/// The answer to `hello`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Welcome {
    /// The version of the stream.
    pub(crate) version: u64,
    /// The identity of the store of the leader. A server without a store
    /// has none, and a refusal that read no store neither.
    pub(crate) identity: Option<Identity>,
    /// Each term of the leader with the last tid before it, in rising
    /// order.
    pub(crate) terms: Vec<Term>,
    /// The last tid of the leader.
    pub(crate) last: Tid,
    /// The pack watermark of the leader.
    pub(crate) watermark: Tid,
    /// True when the store of the leader is encrypted.
    pub(crate) encrypted: bool,
    /// The row `standby` of the store of the server.
    pub(crate) standby: Option<Standby>,
    /// The row `solo` of the store of the server.
    pub(crate) solo: Option<Tid>,
    /// What follows.
    pub(crate) follows: Follows,
}

/// What follows a `welcome`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Follows {
    /// The transactions after the last tid of the reader.
    Follow,
    /// The reader first removes its transactions after this tid. Then the
    /// transactions after it follow.
    Cut(Tid),
    /// The whole store.
    Copy,
    /// Nothing: the leader closes the connection.
    Refused(Refusal),
}

/// Why a leader refuses a reader: a stable code, and a text for a person.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) code: String,
    pub(crate) text: String,
}

impl Refusal {
    pub(crate) fn new(code: &str, text: impl Into<String>) -> Self {
        Self {
            code: code.to_owned(),
            text: text.into(),
        }
    }
}

/// The row of a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Head {
    pub(crate) user: Vec<u8>,
    pub(crate) description: Vec<u8>,
    pub(crate) extension: Vec<u8>,
}

/// A message of the leader.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum FromLeader {
    Welcome(Welcome),
    /// A part of a transaction. The parts of one transaction come one
    /// after the other.
    Transaction {
        tid: Tid,
        /// The row of the transaction, in the first part only.
        head: Option<Head>,
        items: Vec<Item>,
        /// True for the last part.
        last: bool,
    },
    /// A part of a blob file. Every part comes in order, before the
    /// transaction or the kept revision of the blob. A blob of no bytes has
    /// no part.
    Blob {
        oid: Oid,
        tid: Tid,
        /// The number of bytes of the blob before this part.
        offset: u64,
        bytes: Vec<u8>,
    },
    /// The new end of a sequence.
    Sequence {
        name: String,
        end: u64,
    },
    /// Rows outside a transaction.
    Rows(Rows),
    /// A pack of the leader ended.
    Packed {
        tid: Tid,
        garbage: bool,
    },
    /// The last published tid of the leader.
    Beat(Tid),
    /// The answer to `lead`: the store of the leader is a standby now, and
    /// ends at this tid.
    Yours(Tid),
    /// The answer to `lead`: the leader keeps the lead, for this reason.
    Stays(String),
}

/// Return the messages of `commit`: one, or several for a large
/// transaction.
pub(crate) fn transaction(commit: Commit) -> impl Iterator<Item = FromLeader> {
    let tid = commit.tid;
    let mut head = Some(Head {
        user: commit.user,
        description: commit.description,
        extension: commit.extension,
    });
    Parts::new(commit.items).map(move |(items, last)| FromLeader::Transaction {
        tid,
        head: head.take(),
        items,
        last,
    })
}

/// Return the messages of `rows`: one, or several for a long list. The
/// consumers are always one message, because a standby takes them only
/// whole. The bound of the values of a frame then holds about 16,000 of
/// them.
pub(crate) fn rows(rows: Rows) -> impl Iterator<Item = FromLeader> {
    let Rows {
        of,
        name,
        mut replace,
        tid,
        items,
    } = rows;
    let mut parts = Parts::new(items);
    parts.whole = of == RowsOf::Consumers;
    parts.map(move |(items, _)| {
        FromLeader::Rows(Rows {
            of,
            name: name.clone(),
            replace: std::mem::take(&mut replace),
            tid,
            items,
        })
    })
}

/// The items of one message at a time, with true for the last ones. A list
/// without an item gives one empty message.
struct Parts {
    items: std::iter::Peekable<std::vec::IntoIter<Item>>,
    /// True to give all the items in one message.
    whole: bool,
    ended: bool,
}

impl Parts {
    fn new(items: Vec<Item>) -> Self {
        Self {
            items: items.into_iter().peekable(),
            whole: false,
            ended: false,
        }
    }
}

impl Iterator for Parts {
    type Item = (Vec<Item>, bool);

    fn next(&mut self) -> Option<Self::Item> {
        if self.ended {
            return None;
        }
        let (mut part, mut size) = (Vec::new(), 0);
        let whole = self.whole;
        while (whole || part.len() < PART_ITEMS)
            && let Some(item) = self
                .items
                .next_if(|item| whole || part.is_empty() || size + item.size() <= PART_BYTES)
        {
            size += item.size();
            part.push(item);
        }
        self.ended = self.items.peek().is_none();
        Some((part, self.ended))
    }
}

impl FromReader {
    /// Return the frame of the message.
    pub(crate) fn frame(self) -> Result<Vec<u8>, TooLong> {
        let value = match self {
            Self::Hello(hello) => Value::Array(vec![
                "hello".into(),
                map([
                    ("version", hello.version.into()),
                    ("format", hello.format.into()),
                    ("storage", hello.storage.into()),
                    ("identity", identity(hello.identity)),
                    ("term", hello.term.into()),
                    ("last", p64(hello.last.0)),
                    ("standby", hello.standby.into()),
                    ("asks", hello.asks.into()),
                ]),
            ]),
            Self::Confirm(number) => Value::Array(vec!["confirm".into(), number.into()]),
            Self::Lead => Value::Array(vec!["lead".into()]),
        };
        encode(&value)
    }

    /// Read the message in the payload of a frame. The error says what is
    /// wrong, and holds no byte of the payload.
    pub(crate) fn decode(payload: &[u8]) -> Result<Self, String> {
        let mut fields = Fields::of(decode_value(payload)?)?;
        let message = match fields.text()?.as_str() {
            "hello" => {
                let mut map = Map::of(fields.next()?)?;
                Self::Hello(Hello {
                    version: number(map.take("version")?)?,
                    format: text(map.take("format")?)?,
                    storage: text(map.take("storage")?)?,
                    identity: identity_of(map.take("identity")?)?,
                    term: number(map.take("term")?)?,
                    last: Tid(id(&map.take("last")?)?),
                    standby: boolean(&map.take("standby")?)?,
                    asks: match map.optional("asks") {
                        Value::Nil => false,
                        asks => boolean(&asks)?,
                    },
                })
            }
            "confirm" => Self::Confirm(fields.number()?),
            "lead" => Self::Lead,
            _ => return Err("the kind of the message is unknown".to_owned()),
        };
        fields.end()?;
        Ok(message)
    }
}

impl FromLeader {
    /// Return the frame of the message, with its number `number`.
    pub(crate) fn frame(self, number: u64) -> Result<Vec<u8>, TooLong> {
        encode(&Value::Array(vec![number.into(), self.value()]))
    }

    fn value(self) -> Value {
        Value::Array(match self {
            Self::Welcome(welcome) => vec!["welcome".into(), welcome.value()],
            Self::Transaction {
                tid,
                head,
                items,
                last,
            } => vec![
                "transaction".into(),
                p64(tid.0),
                head.map_or(Value::Nil, |head| {
                    Value::Array(vec![
                        head.user.into(),
                        head.description.into(),
                        head.extension.into(),
                    ])
                }),
                items.into_iter().map(item).collect(),
                last.into(),
            ],
            Self::Blob {
                oid,
                tid,
                offset,
                bytes,
            } => vec![
                "blob".into(),
                p64(oid.0),
                p64(tid.0),
                offset.into(),
                bytes.into(),
            ],
            Self::Sequence { name, end } => vec!["sequence".into(), name.into(), end.into()],
            Self::Rows(rows) => vec![
                "rows".into(),
                table(rows.of).into(),
                rows.name.map_or(Value::Nil, Value::from),
                rows.replace.into(),
                p64(rows.tid.0),
                rows.items.into_iter().map(item).collect(),
            ],
            Self::Packed { tid, garbage } => {
                vec!["packed".into(), p64(tid.0), garbage.into()]
            }
            Self::Beat(tid) => vec!["beat".into(), p64(tid.0)],
            Self::Yours(tid) => vec!["yours".into(), p64(tid.0)],
            Self::Stays(reason) => vec!["stays".into(), reason.into()],
        })
    }

    /// Read the number and the message in the payload of a frame. The error
    /// says what is wrong, and holds no byte of the payload.
    pub(crate) fn decode(payload: &[u8]) -> Result<(u64, Self), String> {
        let mut outer = Fields::of(decode_value(payload)?)?;
        let sent = outer.number()?;
        let mut fields = Fields::of(outer.next()?)?;
        outer.end()?;
        let message = match fields.text()?.as_str() {
            "welcome" => Self::Welcome(Welcome::of(Map::of(fields.next()?)?)?),
            "transaction" => Self::Transaction {
                tid: fields.tid()?,
                head: match fields.next()? {
                    Value::Nil => None,
                    head => {
                        let mut head = Fields::of(head)?;
                        let row = Head {
                            user: head.bytes()?,
                            description: head.bytes()?,
                            extension: head.bytes()?,
                        };
                        head.end()?;
                        Some(row)
                    }
                },
                items: fields.items()?,
                last: fields.boolean()?,
            },
            "blob" => Self::Blob {
                oid: fields.oid()?,
                tid: fields.tid()?,
                offset: fields.number()?,
                bytes: fields.bytes()?,
            },
            "sequence" => Self::Sequence {
                name: fields.text()?,
                end: fields.number()?,
            },
            "rows" => Self::Rows(Rows {
                of: table_of(&fields.text()?)?,
                name: match fields.next()? {
                    Value::Nil => None,
                    name => Some(text(name)?),
                },
                replace: fields.boolean()?,
                tid: fields.tid()?,
                items: fields.items()?,
            }),
            "packed" => Self::Packed {
                tid: fields.tid()?,
                garbage: fields.boolean()?,
            },
            "beat" => Self::Beat(fields.tid()?),
            "yours" => Self::Yours(fields.tid()?),
            "stays" => Self::Stays(fields.text()?),
            _ => return Err("the kind of the message is unknown".to_owned()),
        };
        fields.end()?;
        Ok((sent, message))
    }
}

impl Welcome {
    fn value(self) -> Value {
        let follows = match self.follows {
            Follows::Follow => vec!["follow".into()],
            Follows::Cut(tid) => vec!["cut".into(), p64(tid.0)],
            Follows::Copy => vec!["copy".into()],
            Follows::Refused(refusal) => {
                vec!["refused".into(), refusal.code.into(), refusal.text.into()]
            }
        };
        let terms = self.terms.into_iter();
        map([
            ("version", self.version.into()),
            ("identity", identity(self.identity)),
            (
                "terms",
                terms
                    .map(|term| Value::Array(vec![term.term.into(), p64(term.before.0)]))
                    .collect(),
            ),
            ("last", p64(self.last.0)),
            ("watermark", p64(self.watermark.0)),
            ("encrypted", self.encrypted.into()),
            ("standby", standby(self.standby)),
            ("solo", self.solo.map_or(Value::Nil, |tid| p64(tid.0))),
            ("follows", Value::Array(follows)),
        ])
    }

    fn of(mut map: Map) -> Result<Self, String> {
        let mut follows = Fields::of(map.take("follows")?)?;
        let what = match follows.text()?.as_str() {
            "follow" => Follows::Follow,
            "cut" => Follows::Cut(follows.tid()?),
            "copy" => Follows::Copy,
            "refused" => Follows::Refused(Refusal {
                code: follows.text()?,
                text: follows.text()?,
            }),
            _ => return Err("what follows is unknown".to_owned()),
        };
        follows.end()?;
        let Value::Array(terms) = map.take("terms")? else {
            return Err("the terms are not an array".to_owned());
        };
        let terms = terms.into_iter().map(|term| {
            let mut term = Fields::of(term)?;
            let read = Term {
                term: term.number()?,
                before: term.tid()?,
            };
            term.end()?;
            Ok(read)
        });
        Ok(Self {
            version: number(map.take("version")?)?,
            identity: identity_of(map.take("identity")?)?,
            terms: terms.collect::<Result<_, String>>()?,
            last: Tid(id(&map.take("last")?)?),
            watermark: Tid(id(&map.take("watermark")?)?),
            encrypted: boolean(&map.take("encrypted")?)?,
            standby: standby_of(map.optional("standby"))?,
            solo: match map.optional("solo") {
                Value::Nil => None,
                tid => Some(Tid(id(&tid)?)),
            },
            follows: what,
        })
    }
}

/// Return the frame of `value`.
fn encode(value: &Value) -> Result<Vec<u8>, TooLong> {
    let mut payload = Vec::new();
    rmpv::encode::write_value(&mut payload, value).expect("a write to a vector does not fail");
    let head = frame::header(payload.len())?;
    payload.splice(..0, head);
    Ok(payload)
}

fn map<const N: usize>(pairs: [(&str, Value); N]) -> Value {
    Value::Map(pairs.map(|(key, value)| (key.into(), value)).into())
}

fn identity(identity: Option<Identity>) -> Value {
    identity.map_or(Value::Nil, |identity| {
        Value::Binary(identity.as_bytes().to_vec())
    })
}

fn standby(standby: Option<Standby>) -> Value {
    match standby {
        None => Value::Nil,
        Some(Standby::Copying) => "copying".into(),
        Some(Standby::Complete) => "complete".into(),
    }
}

fn standby_of(value: Value) -> Result<Option<Standby>, String> {
    if value.is_nil() {
        return Ok(None);
    }
    match text(value)?.as_str() {
        "copying" => Ok(Some(Standby::Copying)),
        "complete" => Ok(Some(Standby::Complete)),
        _ => Err("the state of a standby is unknown".to_owned()),
    }
}

fn table(of: RowsOf) -> &'static str {
    match of {
        RowsOf::Ephemeral => "ephemeral",
        RowsOf::Durable => "durable",
        RowsOf::Outbox => "outbox",
        RowsOf::Consumers => "consumers",
        RowsOf::Marks => "marks",
        RowsOf::Kept => "kept",
        RowsOf::Vectors => "vectors",
        RowsOf::Derivations => "derivations",
        RowsOf::Watermark => "watermark",
    }
}

fn table_of(name: &str) -> Result<RowsOf, String> {
    Ok(match name {
        "ephemeral" => RowsOf::Ephemeral,
        "durable" => RowsOf::Durable,
        "outbox" => RowsOf::Outbox,
        "consumers" => RowsOf::Consumers,
        "marks" => RowsOf::Marks,
        "kept" => RowsOf::Kept,
        "vectors" => RowsOf::Vectors,
        "derivations" => RowsOf::Derivations,
        "watermark" => RowsOf::Watermark,
        _ => return Err("the table of the rows is unknown".to_owned()),
    })
}

fn blob(blob: Option<BlobRecord>) -> Value {
    blob.map_or(Value::Nil, |blob| {
        Value::Array(vec![blob.hash.to_vec().into(), blob.size.into()])
    })
}

/// Return `item` as an array: its kind, then its values.
fn item(item: Item) -> Value {
    Value::Array(match item {
        Item::Record {
            oid,
            data,
            blob: record,
        } => vec![
            "record".into(),
            p64(oid.0),
            data.map_or(Value::Nil, Value::from),
            blob(record),
        ],
        Item::Ephemeral {
            name,
            key,
            expiry,
            value,
        } => vec![
            "ephemeral".into(),
            name.into(),
            key.into(),
            expiry.into(),
            value.into(),
        ],
        Item::Durable(row) => vec![
            "durable".into(),
            row.name.into(),
            row.key.into(),
            row.payload.into(),
        ],
        Item::Removed { flavour, name, key } => vec![
            "removed".into(),
            match flavour {
                Flavour::Ephemeral => "ephemeral",
                Flavour::Durable => "durable",
            }
            .into(),
            name.into(),
            key.into(),
        ],
        Item::Text(delta) => vec![
            "text".into(),
            p64(delta.catalog.0),
            delta.index.into(),
            delta.rid.map_or(Value::Nil, Value::from),
            delta.text.map_or(Value::Nil, |live| {
                Value::Array(vec![live.language.into(), live.text.into()])
            }),
        ],
        Item::Message {
            topic,
            tid,
            index,
            payload,
        } => vec![
            "message".into(),
            topic.into(),
            p64(tid.0),
            index.into(),
            payload.into(),
        ],
        Item::Mark(mark) => vec![
            "mark".into(),
            p64(mark.oid.0),
            p64(mark.tid.0),
            mark.owner.into(),
            p64(mark.set.0),
        ],
        Item::Unmark { oid, tid, owner } => {
            vec!["unmark".into(), p64(oid.0), p64(tid.0), owner.into()]
        }
        Item::Consumer {
            topic,
            name,
            position,
            state,
        } => vec![
            "consumer".into(),
            topic.into(),
            name.into(),
            p64(position.0),
            match state {
                ConsumerState::Live => "live",
                ConsumerState::Dropped => "dropped",
            }
            .into(),
        ],
        Item::Kept {
            oid,
            tid,
            pack,
            data,
            blob: record,
        } => vec![
            "kept".into(),
            p64(oid.0),
            p64(tid.0),
            p64(pack.0),
            data.into(),
            blob(record),
        ],
        Item::Vectors {
            catalog,
            index,
            rid,
            tid,
            model,
            payloads,
        } => vec![
            "vectors".into(),
            p64(catalog.0),
            index.into(),
            rid.into(),
            p64(tid.0),
            model.into(),
            payloads.into_iter().map(Value::from).collect(),
        ],
        Item::Derivation {
            oid,
            tid,
            kind,
            name,
            value,
        } => vec![
            "derivation".into(),
            p64(oid.0),
            p64(tid.0),
            kind.into(),
            name.into(),
            value.into(),
        ],
        Item::Watermark(tid) => vec!["watermark".into(), p64(tid.0)],
    })
}

/// Read the item that `item` wrote.
fn item_of(value: Value) -> Result<Item, String> {
    let mut fields = Fields::of(value)?;
    let item = match fields.text()?.as_str() {
        "record" => Item::Record {
            oid: fields.oid()?,
            data: match fields.next()? {
                Value::Nil => None,
                data => Some(bytes(data)?),
            },
            blob: fields.blob()?,
        },
        "ephemeral" => Item::Ephemeral {
            name: fields.text()?,
            key: fields.bytes()?,
            expiry: fields.number()?,
            value: fields.bytes()?,
        },
        "durable" => Item::Durable(DurableRow {
            name: fields.text()?,
            key: fields.bytes()?,
            payload: fields.bytes()?,
        }),
        "removed" => Item::Removed {
            flavour: match fields.text()?.as_str() {
                "ephemeral" => Flavour::Ephemeral,
                "durable" => Flavour::Durable,
                _ => return Err("the flavour of a namespace is unknown".to_owned()),
            },
            name: fields.text()?,
            key: fields.bytes()?,
        },
        "text" => Item::Text(TextDelta {
            catalog: fields.oid()?,
            index: fields.text()?,
            rid: match fields.next()? {
                Value::Nil => None,
                rid => Some(rid_of(&rid)?),
            },
            text: match fields.next()? {
                Value::Nil => None,
                live => {
                    let mut live = Fields::of(live)?;
                    let text = LiveText {
                        language: live.text()?,
                        text: live.text()?,
                    };
                    live.end()?;
                    Some(text)
                }
            },
        }),
        "message" => Item::Message {
            topic: fields.text()?,
            tid: fields.tid()?,
            index: u32::try_from(fields.number()?)
                .map_err(|_| "the index of a message is too large".to_owned())?,
            payload: fields.bytes()?,
        },
        "mark" => Item::Mark(Mark {
            oid: fields.oid()?,
            tid: fields.tid()?,
            owner: fields.text()?,
            set: fields.tid()?,
        }),
        "unmark" => Item::Unmark {
            oid: fields.oid()?,
            tid: fields.tid()?,
            owner: fields.text()?,
        },
        "consumer" => Item::Consumer {
            topic: fields.text()?,
            name: fields.text()?,
            position: fields.tid()?,
            state: match fields.text()?.as_str() {
                "live" => ConsumerState::Live,
                "dropped" => ConsumerState::Dropped,
                _ => return Err("the state of a consumer is unknown".to_owned()),
            },
        },
        "kept" => Item::Kept {
            oid: fields.oid()?,
            tid: fields.tid()?,
            pack: fields.tid()?,
            data: fields.bytes()?,
            blob: fields.blob()?,
        },
        "vectors" => Item::Vectors {
            catalog: fields.oid()?,
            index: fields.text()?,
            rid: rid_of(&fields.next()?)?,
            tid: fields.tid()?,
            model: fields.text()?,
            payloads: match fields.next()? {
                Value::Array(rows) => rows.into_iter().map(bytes).collect::<Result<_, _>>()?,
                _ => return Err("the vectors are not an array".to_owned()),
            },
        },
        "derivation" => Item::Derivation {
            oid: fields.oid()?,
            tid: fields.tid()?,
            kind: fields.text()?,
            name: fields.text()?,
            value: fields.bytes()?,
        },
        "watermark" => Item::Watermark(fields.tid()?),
        _ => return Err("the kind of an item is unknown".to_owned()),
    };
    fields.end()?;
    Ok(item)
}

fn text(value: Value) -> Result<String, String> {
    match value {
        Value::String(text) => text.into_str().ok_or("a text is not UTF-8".to_owned()),
        _ => Err("a text is missing".to_owned()),
    }
}

fn bytes(value: Value) -> Result<Vec<u8>, String> {
    match value {
        Value::Binary(bytes) => Ok(bytes),
        _ => Err("bytes are missing".to_owned()),
    }
}

fn number(value: Value) -> Result<u64, String> {
    value.as_u64().ok_or("a number is missing".to_owned())
}

fn boolean(value: &Value) -> Result<bool, String> {
    value.as_bool().ok_or("a bool is missing".to_owned())
}

/// Read an oid or a tid.
fn id(value: &Value) -> Result<u64, String> {
    match value {
        Value::Binary(_) => u64_of(value).ok_or("an id is not 8 bytes".to_owned()),
        _ => Err("an id is missing".to_owned()),
    }
}

fn rid_of(value: &Value) -> Result<i32, String> {
    let rid = value.as_i64().and_then(|rid| i32::try_from(rid).ok());
    rid.ok_or("a rid is not a number of 32 bits".to_owned())
}

fn identity_of(value: Value) -> Result<Option<Identity>, String> {
    match value {
        Value::Nil => Ok(None),
        value => {
            let bytes = bytes(value)?.try_into();
            let bytes = bytes.map_err(|_| "an identity is not 16 bytes".to_owned())?;
            Ok(Some(Identity::from_bytes(bytes)))
        }
    }
}

/// The values of an array that a decoder did not read yet.
struct Fields(std::vec::IntoIter<Value>);

impl Fields {
    fn of(value: Value) -> Result<Self, String> {
        match value {
            Value::Array(values) => Ok(Self(values.into_iter())),
            _ => Err("a message or an item is not an array".to_owned()),
        }
    }

    fn next(&mut self) -> Result<Value, String> {
        self.0
            .next()
            .ok_or("a message or an item is too short".to_owned())
    }

    fn end(&self) -> Result<(), String> {
        match self.0.len() {
            0 => Ok(()),
            _ => Err("a message or an item is too long".to_owned()),
        }
    }

    fn text(&mut self) -> Result<String, String> {
        text(self.next()?)
    }

    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        bytes(self.next()?)
    }

    fn number(&mut self) -> Result<u64, String> {
        number(self.next()?)
    }

    fn boolean(&mut self) -> Result<bool, String> {
        boolean(&self.next()?)
    }

    fn oid(&mut self) -> Result<Oid, String> {
        id(&self.next()?).map(Oid)
    }

    fn tid(&mut self) -> Result<Tid, String> {
        id(&self.next()?).map(Tid)
    }

    fn blob(&mut self) -> Result<Option<BlobRecord>, String> {
        let value = self.next()?;
        if value.is_nil() {
            return Ok(None);
        }
        let mut record = Self::of(value)?;
        let hash = record.bytes()?;
        let blob = BlobRecord {
            hash: hash
                .try_into()
                .map_err(|_| "a hash is not 32 bytes".to_owned())?,
            size: record.number()?,
        };
        record.end()?;
        Ok(Some(blob))
    }

    fn items(&mut self) -> Result<Vec<Item>, String> {
        match self.next()? {
            Value::Array(items) => items.into_iter().map(item_of).collect(),
            _ => Err("the items are not an array".to_owned()),
        }
    }
}

/// The pairs of a map.
struct Map(Vec<(Value, Value)>);

impl Map {
    fn of(value: Value) -> Result<Self, String> {
        match value {
            Value::Map(pairs) => Ok(Self(pairs)),
            _ => Err("the values of the message are not a map".to_owned()),
        }
    }

    /// Take the value of `key`.
    fn take(&mut self, key: &str) -> Result<Value, String> {
        let at = self
            .0
            .iter()
            .position(|(name, _)| name.as_str() == Some(key));
        at.map(|at| self.0.swap_remove(at).1)
            .ok_or_else(|| format!("the key {key} is missing"))
    }

    /// Take the value of `key`, and nil when the sender does not give it.
    fn optional(&mut self, key: &str) -> Value {
        self.take(key).unwrap_or(Value::Nil)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn items() -> Vec<Item> {
        let blob = BlobRecord {
            hash: [7; 32],
            size: 1 << 40,
        };
        let live = LiveText {
            language: "en".to_owned(),
            text: "some words".to_owned(),
        };
        let delta = |rid, text| {
            Item::Text(TextDelta {
                catalog: Oid(1),
                index: "text".to_owned(),
                rid,
                text,
            })
        };
        vec![
            Item::Record {
                oid: Oid(1),
                data: Some(b"a pickle".to_vec()),
                blob: Some(blob),
            },
            Item::Record {
                oid: Oid(2),
                data: None,
                blob: None,
            },
            Item::Ephemeral {
                name: "sessions".to_owned(),
                key: b"k".to_vec(),
                expiry: u64::MAX,
                value: vec![],
            },
            Item::Durable(DurableRow {
                name: "registry".to_owned(),
                key: vec![],
                payload: vec![1; 300],
            }),
            Item::Removed {
                flavour: Flavour::Ephemeral,
                name: "sessions".to_owned(),
                key: b"k".to_vec(),
            },
            Item::Removed {
                flavour: Flavour::Durable,
                name: "registry".to_owned(),
                key: b"k".to_vec(),
            },
            delta(Some(-7), Some(live)),
            delta(Some(i32::MIN), None),
            delta(None, None),
            Item::Message {
                topic: "mail".to_owned(),
                tid: Tid(3),
                index: u32::MAX,
                payload: b"m".to_vec(),
            },
            Item::Mark(Mark {
                oid: Oid(1),
                tid: Tid(2),
                owner: "history".to_owned(),
                set: Tid(3),
            }),
            Item::Unmark {
                oid: Oid(1),
                tid: Tid(2),
                owner: "history".to_owned(),
            },
            Item::Consumer {
                topic: String::new(),
                name: "sync".to_owned(),
                position: Tid(9),
                state: ConsumerState::Dropped,
            },
            Item::Kept {
                oid: Oid(1),
                tid: Tid(2),
                pack: Tid(3),
                data: b"old".to_vec(),
                blob: Some(blob),
            },
            Item::Vectors {
                catalog: Oid(1),
                index: "text".to_owned(),
                rid: 4,
                tid: Tid(5),
                model: "m".to_owned(),
                payloads: vec![vec![1, 2], vec![]],
            },
            Item::Derivation {
                oid: Oid(1),
                tid: Tid(5),
                kind: "thumbnail".to_owned(),
                name: "small".to_owned(),
                value: b"v".to_vec(),
            },
            Item::Watermark(Tid(u64::MAX)),
        ]
    }

    fn welcome(follows: Follows) -> FromLeader {
        FromLeader::Welcome(Welcome {
            version: VERSION,
            identity: Some(Identity::from_bytes([3; 16])),
            terms: vec![
                Term {
                    term: 1,
                    before: Tid(5),
                },
                Term {
                    term: 2,
                    before: Tid(9),
                },
            ],
            last: Tid(10),
            watermark: Tid(4),
            encrypted: true,
            standby: Some(Standby::Copying),
            solo: Some(Tid(6)),
            follows,
        })
    }

    fn of_leader() -> Vec<FromLeader> {
        vec![
            welcome(Follows::Follow),
            welcome(Follows::Cut(Tid(8))),
            welcome(Follows::Copy),
            welcome(Follows::Refused(Refusal::new("tls", "a text"))),
            FromLeader::Transaction {
                tid: Tid(1),
                head: Some(Head {
                    user: b"u".to_vec(),
                    description: b"d".to_vec(),
                    extension: vec![],
                }),
                items: items(),
                last: false,
            },
            FromLeader::Transaction {
                tid: Tid(1),
                head: None,
                items: vec![],
                last: true,
            },
            FromLeader::Blob {
                oid: Oid(1),
                tid: Tid(1),
                offset: 1 << 33,
                bytes: vec![1; 70_000],
            },
            FromLeader::Sequence {
                name: "intids".to_owned(),
                end: u64::MAX,
            },
            FromLeader::Rows(Rows {
                of: RowsOf::Durable,
                name: Some("registry".to_owned()),
                replace: true,
                tid: Tid(3),
                items: items(),
            }),
            FromLeader::Packed {
                tid: Tid(1),
                garbage: false,
            },
            FromLeader::Beat(Tid(1)),
            FromLeader::Yours(Tid(9)),
            FromLeader::Stays("a reason".to_owned()),
        ]
    }

    fn of_reader() -> Vec<FromReader> {
        let hello = |identity| {
            FromReader::Hello(Hello {
                version: VERSION,
                format: "a format".to_owned(),
                storage: "1".to_owned(),
                identity,
                term: 2,
                last: Tid(7),
                standby: true,
                asks: true,
            })
        };
        vec![
            hello(None),
            hello(Some(Identity::from_bytes([9; 16]))),
            FromReader::Confirm(u64::MAX),
            FromReader::Lead,
        ]
    }

    /// Check the length of `frame`, and return its payload.
    fn payload(frame: &[u8]) -> &[u8] {
        let (head, payload) = frame.split_first_chunk::<4>().unwrap();
        assert_eq!(frame::length(*head) as usize, payload.len());
        payload
    }

    #[test]
    fn each_message_reads_back() {
        for (number, message) in (1..).zip(of_leader()) {
            let frame = message.clone().frame(number).unwrap();
            assert_eq!(FromLeader::decode(payload(&frame)), Ok((number, message)));
        }
        for message in of_reader() {
            let frame = message.clone().frame().unwrap();
            assert_eq!(FromReader::decode(payload(&frame)), Ok(message));
        }
        for state in [None, Some(Standby::Copying), Some(Standby::Complete)] {
            assert_eq!(standby_of(standby(state)), Ok(state));
        }
        let tables = [
            RowsOf::Ephemeral,
            RowsOf::Durable,
            RowsOf::Outbox,
            RowsOf::Consumers,
            RowsOf::Marks,
            RowsOf::Kept,
            RowsOf::Vectors,
            RowsOf::Derivations,
            RowsOf::Watermark,
        ];
        for of in tables {
            assert_eq!(table_of(table(of)), Ok(of));
        }
    }

    #[test]
    fn a_cut_or_a_changed_message_is_an_error_or_another_message() {
        let leader = of_leader().into_iter().map(|m| m.frame(1).unwrap());
        let reader = of_reader().into_iter().map(|m| m.frame().unwrap());
        for frame in leader.chain(reader) {
            let whole = payload(&frame);
            for end in (0..whole.len()).step_by(whole.len() / 500 + 1) {
                assert!(FromLeader::decode(&whole[..end]).is_err());
                assert!(FromReader::decode(&whole[..end]).is_err());
            }
            for at in 0..whole.len().min(2_000) {
                for byte in [0x00, 0x90, 0xc0, 0xc6, 0xdd, 0xff] {
                    let mut changed = whole.to_vec();
                    changed[at] = byte;
                    let _ = FromLeader::decode(&changed);
                    let _ = FromReader::decode(&changed);
                }
            }
        }
    }

    #[test]
    fn a_reader_ignores_a_key_that_it_does_not_know() {
        let later = Value::Array(vec![
            "hello".into(),
            map([
                ("later", 1.into()),
                ("version", 9.into()),
                ("format", "f".into()),
                ("storage", "1".into()),
                ("identity", Value::Nil),
                ("term", 0.into()),
                ("last", p64(0)),
                ("standby", false.into()),
            ]),
        ]);
        let frame = encode(&later).unwrap();
        let Ok(FromReader::Hello(hello)) = FromReader::decode(payload(&frame)) else {
            panic!("a hello");
        };
        assert_eq!((hello.version, hello.asks), (9, false));
    }

    #[test]
    fn a_large_transaction_comes_in_parts() {
        let record = |oid| Item::Record {
            oid: Oid(oid),
            data: Some(vec![0; 300 << 10]),
            blob: None,
        };
        let commit = |items| Commit {
            tid: Tid(4),
            user: b"u".to_vec(),
            description: vec![],
            extension: vec![],
            items,
        };
        let parts: Vec<_> = transaction(commit((0..8).map(record).collect())).collect();
        let mut oids = Vec::new();
        for (n, part) in parts.iter().enumerate() {
            let FromLeader::Transaction {
                tid,
                head,
                items,
                last,
            } = part
            else {
                panic!("a part of a transaction");
            };
            assert_eq!((*tid, head.is_some()), (Tid(4), n == 0));
            assert_eq!(*last, n + 1 == parts.len());
            assert!(items.iter().map(Item::size).sum::<usize>() <= PART_BYTES);
            oids.extend(items.iter().map(|item| match item {
                Item::Record { oid, .. } => oid.0,
                _ => panic!("a record"),
            }));
        }
        assert_eq!(oids, (0..8).collect::<Vec<_>>());
        assert_eq!(parts.len(), 3);
        // A transaction without a write is one message.
        assert_eq!(transaction(commit(vec![])).count(), 1);
    }

    #[test]
    fn only_the_first_part_of_the_rows_replaces() {
        let row = |n: usize| {
            Item::Durable(DurableRow {
                name: "registry".to_owned(),
                key: n.to_be_bytes().to_vec(),
                payload: vec![],
            })
        };
        let all = Rows {
            of: RowsOf::Durable,
            name: None,
            replace: true,
            tid: Tid(1),
            items: (0..PART_ITEMS + 1).map(row).collect(),
        };
        let parts: Vec<_> = rows(all)
            .map(|part| match part {
                FromLeader::Rows(rows) => (rows.replace, rows.items.len()),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(parts, [(true, PART_ITEMS), (false, 1)]);
    }

    #[test]
    fn the_consumers_are_one_message() {
        let consumer = |n: usize| Item::Consumer {
            topic: "mail".to_owned(),
            name: format!("{n:0255}"),
            position: Tid(1),
            state: ConsumerState::Live,
        };
        let all = Rows {
            of: RowsOf::Consumers,
            name: None,
            replace: true,
            tid: Tid(1),
            items: (0..PART_ITEMS + 1).map(consumer).collect(),
        };
        let mut parts = rows(all.clone());
        let Some(message) = parts.next() else {
            panic!("no message");
        };
        assert_eq!(message, FromLeader::Rows(all));
        assert!(parts.next().is_none());
        // The reader takes a frame of this length.
        let frame = message.clone().frame(1).unwrap();
        assert_eq!(FromLeader::decode(&frame[4..]).unwrap(), (1, message));
    }
}
