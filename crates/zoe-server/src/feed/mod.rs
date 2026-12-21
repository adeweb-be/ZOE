//! The feed (ADR 0062): `GET /feed?storage=NAME&from=TID` on the admin
//! port streams the transactions of a storage after the tid `from`, one
//! JSON object per line (`message`), in tid order, each once.
//! `GET /feed?storage=NAME&consumer=NAME` starts after the position of a
//! named consumer of the feed (ADR 0064, section 5), which the admin calls
//! create and move.
//!
//! A stream reads the transaction rows of the store after its position,
//! up to the last tid that the hub published, never past it. When it
//! reaches that tid, it waits for the next publication (`Invalidations::
//! watch`). So it first gives the rows that the store holds, then each
//! later commit after the hub published it, and never a commit that the
//! hub did not publish. The hub holds no queue for a stream and never
//! waits for one.
//!
//! A stream reads in slices on the read pool. A slice holds at most
//! `SLICE_TRANSACTIONS` transactions, and it stops after the transaction
//! that brings its lines past `SLICE_BYTES`. The task of the stream then
//! writes the lines, and holds no thread of the read pool while it waits
//! for the consumer. So a slow consumer only lags: it never stops a commit,
//! the hub or a ZEO client.
//!
//! The server sends an empty line when it sent no line for `HEARTBEAT`. A
//! stream ends after its last whole line when the stop signal comes, when
//! the consumer closes its side or sends a byte, when the store closes,
//! when a read of the store fails, and when a write waits `WRITE_WAIT` for
//! the consumer. The consumer then connects again with the tid of the last
//! message that it handled.
//!
//! At most `--feed-connections` streams run at once, for all the storages
//! together. A stream does not hold a place of the probes.
//!
//! The code reaches its tasks, its blocking threads and the time only
//! through `Runtime`, and takes a stream of bytes. So the simulator runs
//! it.

pub(crate) mod message;
pub(crate) mod tail;

use std::num::NonZeroUsize;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use serde_json::{Value as Json, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use zoe_core::{Store, Tid, ZoeError};

use crate::admin::{Reply, Status};
use crate::protocol::metrics::{Exported, Metrics};
use crate::protocol::{Pool, Stopping};
use crate::runtime::Runtime;

/// The most transactions of one slice.
const SLICE_TRANSACTIONS: usize = 1024;

/// The bytes of lines past which a slice stops, after the transaction that
/// passes them.
const SLICE_BYTES: usize = 1 << 20;

/// The most bytes of whole lines in one write.
const WRITE_CHUNK: usize = 64 * 1024;

/// The time without a line after which the server sends an empty line.
const HEARTBEAT: Duration = Duration::from_secs(15);

/// The longest time that a write waits for the consumer. Then the stream
/// ends.
const WRITE_WAIT: Duration = Duration::from_secs(60);

/// The content type of a refusal.
const JSON: &str = "application/json";

/// The feeds of the storages of a server.
pub(crate) struct Feeds {
    /// The metrics of each storage: its name, its hub, its counters and a
    /// weak reference to its store. The feeds hold no store.
    storages: Vec<Exported>,
    /// The read pool of the server.
    pool: Pool,
    /// The stop signal of the server.
    stopping: Stopping,
    /// The places of the streams, for all the storages together.
    places: Arc<Semaphore>,
}

impl Feeds {
    /// The feeds of `storages`, which read on `pool`. At most `streams`
    /// streams run at once. A stream ends when `stopping` tells that the
    /// server stops.
    pub(crate) fn new(
        storages: Vec<Exported>,
        pool: Pool,
        stopping: Stopping,
        streams: NonZeroUsize,
    ) -> Self {
        Self {
            storages,
            pool,
            stopping,
            places: Arc::new(Semaphore::new(streams.get().min(Semaphore::MAX_PERMITS))),
        }
    }
}

/// A request for a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Query {
    /// The storage name.
    pub(crate) storage: String,
    /// Where the stream starts.
    pub(crate) start: Start,
}

/// Where a stream starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Start {
    /// After this tid.
    From(Tid),
    /// After the position of this named consumer of the feed.
    Consumer(String),
}

/// Return the query of a request for `/feed`, or the reply that refuses
/// it. `method` and `target` come from the request line of `head`, the
/// whole request head. `more` tells if bytes came after the head.
pub(crate) fn request(method: &str, target: &str, head: &[u8], more: bool) -> Result<Query, Reply> {
    if method != "GET" {
        return Err(Reply {
            headers: "Allow: GET\r\n",
            ..refusal(
                Status::MethodNotAllowed,
                "method_not_allowed",
                "/feed takes only GET",
                Json::Null,
            )
        });
    }
    let bad = |message: String| refusal(Status::BadRequest, "bad_request", &message, Json::Null);
    if more || has_body(head) {
        return Err(bad("a request for /feed has no body".to_owned()));
    }
    let query = target.split_once('?').map_or("", |(_, query)| query);
    parse(query).map_err(bad)
}

/// Return the value of each header `name` of the request head `head`,
/// without the spaces around it. The case of `name` does not count.
pub(crate) fn header_values(head: &[u8], name: &str) -> Vec<String> {
    String::from_utf8_lossy(head)
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(':'))
        .filter(|(key, _)| key.trim().eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim().to_owned())
        .collect()
}

/// Tell if the request head `head` announces a body: a `Content-Length`
/// other than 0, or a `Transfer-Encoding`.
pub(crate) fn has_body(head: &[u8]) -> bool {
    !header_values(head, "transfer-encoding").is_empty()
        || header_values(head, "content-length")
            .iter()
            .any(|value| value != "0")
}

/// Read the query of a request for `/feed`, in the form encoding of HTML
/// forms. `storage` is necessary, with `from` or `consumer`, not both. An
/// unknown or a repeated parameter is an error.
fn parse(query: &str) -> Result<Query, String> {
    let (mut storage, mut from, mut consumer) = (None, None, None);
    for pair in query.split('&').filter(|_| !query.is_empty()) {
        let (name, value) = pair
            .split_once('=')
            .ok_or_else(|| format!("the parameter {pair:?} has no value"))?;
        let name = decode(name)?;
        let value = decode(value)?;
        let slot = match name.as_str() {
            "storage" => &mut storage,
            "from" => &mut from,
            "consumer" => &mut consumer,
            _ => return Err(format!("unknown parameter {name:?}")),
        };
        if slot.replace(value).is_some() {
            return Err(format!("the parameter {name} comes twice"));
        }
    }
    let storage = storage
        .filter(|name| !name.is_empty())
        .ok_or("the parameter storage is necessary")?;
    let start = match (from, consumer) {
        (Some(_), Some(_)) => return Err("from and consumer exclude each other".to_owned()),
        (None, None) => return Err("the parameter from or consumer is necessary".to_owned()),
        (None, Some(consumer)) if consumer.is_empty() => {
            return Err("the parameter consumer names no consumer".to_owned());
        }
        (None, Some(consumer)) => Start::Consumer(consumer),
        (Some(from), None) => Start::From(Tid::parse(&from).ok_or_else(|| {
            format!("from {from:?} is not a tid in ZODB form: 0x and 1 to 16 hex digits")
        })?),
    };
    Ok(Query { storage, start })
}

/// Decode one name or value of the form encoding: `+` is a space, and
/// `%XX` a byte. The bytes must be UTF-8.
pub(crate) fn decode(text: &str) -> Result<String, String> {
    let bad = || format!("{text:?} is not form encoded");
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.bytes();
    while let Some(byte) = rest.next() {
        match byte {
            b'+' => bytes.push(b' '),
            b'%' => {
                let digits = [rest.next().ok_or_else(bad)?, rest.next().ok_or_else(bad)?];
                let digits = std::str::from_utf8(&digits).map_err(|_| bad())?;
                bytes.push(u8::from_str_radix(digits, 16).map_err(|_| bad())?);
            }
            byte => bytes.push(byte),
        }
    }
    String::from_utf8(bytes).map_err(|_| bad())
}

/// Return a refusal: the status, and a JSON object with the stable code
/// `error`, the text `message` and the keys of `more`, an object or null.
pub(crate) fn refusal(status: Status, error: &str, message: &str, more: Json) -> Reply {
    let mut body = json!({ "error": error, "message": message });
    if let (Json::Object(body), Json::Object(more)) = (&mut body, more) {
        body.extend(more);
    }
    Reply {
        content_type: JSON,
        ..Reply::text(status, format!("{body}\n"))
    }
}

/// The refusal of a request before the stores are open.
pub(crate) fn starting() -> Reply {
    refusal(
        Status::Unavailable,
        "starting",
        "the stores are not all open",
        Json::Null,
    )
}

/// Why a read of the store gives no result.
#[derive(Debug)]
enum Failure {
    /// The store closed.
    Closed,
    /// The read failed.
    Store(ZoeError),
}

/// Where a stream begins, or why it does not.
#[derive(Debug, PartialEq, Eq)]
enum Begin {
    /// After this tid.
    At(Tid),
    /// A pack removed the row of the start tid.
    Packed(Packed),
    /// The storage has no named consumer of the feed of this name.
    Unknown,
    /// The sweep dropped the named consumer.
    Dropped,
}

/// Return where a stream of `store` that starts at `start` begins: at the
/// tid `from`, or at the position of a named consumer, which is unknown or
/// dropped. Then check the start tid with `check_start`.
fn begin(store: &Weak<Store>, start: &Start) -> Result<Begin, Failure> {
    let from = match start {
        Start::From(from) => *from,
        Start::Consumer(name) => {
            let opened = store.upgrade().ok_or(Failure::Closed)?;
            match opened.feed_position(name) {
                Ok(position) => position,
                Err(ZoeError::UnknownConsumer { .. }) => return Ok(Begin::Unknown),
                Err(ZoeError::ConsumerDropped { .. }) => return Ok(Begin::Dropped),
                Err(error) => return Err(Failure::Store(error)),
            }
        }
    };
    Ok(match check_start(store, from)? {
        None => Begin::At(from),
        Some(packed) => Begin::Packed(packed),
    })
}

/// What a start tid before the pack watermark gives.
#[derive(Debug, PartialEq, Eq)]
struct Packed {
    /// The oldest tid that the store holds, or `None` when it holds no row.
    first: Option<Tid>,
    /// The pack watermark.
    watermark: Tid,
}

/// Check the start tid `from` of a stream of `store` (ADR 0062, section
/// 6). Return `Packed` when `0 < from < W`, W the pack watermark, and the
/// store holds no row at `from`: a pack removed it.
fn check_start(store: &Weak<Store>, from: Tid) -> Result<Option<Packed>, Failure> {
    let store = store.upgrade().ok_or(Failure::Closed)?;
    if from == Tid::ZERO {
        return Ok(None);
    }
    let watermark = store.pack_watermark().map_err(Failure::Store)?;
    if from >= watermark {
        return Ok(None);
    }
    let mut row = store
        .iterator(Some(from), Some(from))
        .map_err(Failure::Store)?;
    // A row that does not read is a row: the stream gives its error.
    if row.next().is_some() {
        return Ok(None);
    }
    let first = store
        .txn_rows()
        .next()
        .transpose()
        .map_err(Failure::Store)?
        .map(|row| row.tid);
    Ok(Some(Packed { first, watermark }))
}

/// The lines of one slice of a stream.
struct Slice {
    /// The tid and the line of each transaction, in tid order.
    lines: Vec<(Tid, Vec<u8>)>,
    /// The position after the slice: the tid of its last line, or the end
    /// of its range when it read every row of the range.
    next: Tid,
}

/// Read the slice of the transactions of `store` after `after`, up to
/// `until` and never past it.
fn read_slice(store: &Weak<Store>, after: Tid, until: Tid) -> Result<Slice, Failure> {
    let store = store.upgrade().ok_or(Failure::Closed)?;
    let mut lines = Vec::new();
    let Some(start) = after.0.checked_add(1) else {
        return Ok(Slice { lines, next: until });
    };
    let mut bytes = 0;
    for transaction in store
        .iterator(Some(Tid(start)), Some(until))
        .map_err(Failure::Store)?
    {
        let transaction = transaction.map_err(Failure::Store)?;
        let line = message::line(&transaction);
        bytes += line.len();
        lines.push((transaction.tid, line));
        if lines.len() >= SLICE_TRANSACTIONS || bytes > SLICE_BYTES {
            return Ok(Slice {
                lines,
                next: transaction.tid,
            });
        }
    }
    Ok(Slice { lines, next: until })
}

/// The place of an open stream: its place in the bound of the feeds, and
/// its count in the gauge of its storage.
struct Open {
    metrics: Arc<Metrics>,
    _place: OwnedSemaphorePermit,
}

impl Open {
    fn new(metrics: &Arc<Metrics>, place: OwnedSemaphorePermit) -> Self {
        metrics.feed_clients.fetch_add(1, Ordering::Relaxed);
        Self {
            metrics: Arc::clone(metrics),
            _place: place,
        }
    }
}

impl Drop for Open {
    /// Leave the gauge, then give the place back.
    fn drop(&mut self) {
        self.metrics.feed_clients.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Why a stream ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// The stop signal came.
    Stop,
    /// The consumer closed its side, sent a byte, or the connection
    /// failed.
    Consumer,
    /// A write waited `WRITE_WAIT` for the consumer.
    Slow,
    /// The store closed.
    Closed,
    /// A read of the store failed.
    Failed,
}

impl End {
    fn text(self) -> &'static str {
        match self {
            Self::Stop => "the server stops",
            Self::Consumer => "the consumer closed the connection",
            Self::Slow => "the consumer read nothing for 60 seconds",
            Self::Closed => "the store closed",
            Self::Failed => "a read of the store failed",
        }
    }
}

/// Serve the request `query` of the client `peer` on `stream`: send its
/// refusal, or the head of a stream and the lines of the stream until it
/// ends. `feeds` is `None` until every store is open.
pub(crate) async fn serve<S>(
    stream: S,
    peer: String,
    query: Query,
    feeds: Option<Arc<Feeds>>,
    runtime: Arc<dyn Runtime>,
) where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (reader, writer) = tokio::io::split(stream);
    let mut connection = Connection {
        reader,
        writer,
        runtime,
    };
    let Some(feeds) = feeds else {
        connection.refuse(&starting()).await;
        return;
    };
    let unavailable =
        |error: &str, message: &str| refusal(Status::Unavailable, error, message, Json::Null);
    if feeds.stopping.is_set() {
        connection
            .refuse(&unavailable("stopping", "the server stops"))
            .await;
        return;
    }
    let Some(storage) = feeds
        .storages
        .iter()
        .find(|storage| storage.name == query.storage)
    else {
        let message = format!("the server serves no storage {:?}", query.storage);
        let reply = refusal(Status::NotFound, "unknown_storage", &message, Json::Null);
        connection.refuse(&reply).await;
        return;
    };
    let Ok(place) = Arc::clone(&feeds.places).try_acquire_owned() else {
        let reply = Reply {
            headers: "Retry-After: 1\r\n",
            ..unavailable("busy", "the streams of the feed are at their bound")
        };
        connection.refuse(&reply).await;
        return;
    };
    let start = query.start;
    let store = storage.store.clone();
    let checked = feeds
        .pool
        .run(&*connection.runtime, move || begin(&store, &start))
        .await;
    let from = match checked {
        Some(Ok(Begin::At(from))) => from,
        Some(Ok(Begin::Unknown)) => {
            let reply = refusal(
                Status::NotFound,
                "unknown_consumer",
                "the storage has no named consumer of the feed of this name",
                Json::Null,
            );
            connection.refuse(&reply).await;
            return;
        }
        Some(Ok(Begin::Dropped)) => {
            let reply = refusal(
                Status::Gone,
                "consumer_dropped",
                "the sweep dropped the consumer: it fell behind by more than outbox-max-age; \
                 subscribe it again",
                Json::Null,
            );
            connection.refuse(&reply).await;
            return;
        }
        Some(Ok(Begin::Packed(packed))) => {
            let first = packed.first.map(Tid::repr);
            let reply = refusal(
                Status::Gone,
                "packed",
                "a pack removed the transaction of from: start from first, or from 0x00",
                json!({ "first": first, "watermark": packed.watermark.repr() }),
            );
            connection.refuse(&reply).await;
            return;
        }
        Some(Err(Failure::Closed)) => {
            connection
                .refuse(&unavailable("stopping", "the store closed"))
                .await;
            return;
        }
        Some(Err(Failure::Store(error))) => {
            tracing::warn!(
                storage = storage.name.as_str(),
                "the feed cannot read the store: {error}"
            );
            let message = format!("a read of the store failed: {error}");
            connection
                .refuse(&unavailable("unavailable", &message))
                .await;
            return;
        }
        None => return,
    };
    let mut published = storage.hub.watch();
    let last = *published.borrow_and_update();
    let open = Open::new(&storage.metrics, place);
    let head = format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: application/x-ndjson\r\n\
         Cache-Control: no-store\r\n\
         Connection: close\r\n\
         Zoe-Last-Tid: {}\r\n\r\n",
        last.repr()
    );
    if connection.write(head.as_bytes()).await.is_err() {
        return;
    }
    tracing::info!(
        storage = storage.name.as_str(),
        client = peer.as_str(),
        from = from.repr().as_str(),
        "a stream of the feed starts"
    );
    let mut follow = Follow {
        connection,
        storage,
        pool: &feeds.pool,
        stopping: feeds.stopping.clone(),
        position: from,
        sent: None,
        messages: 0,
    };
    let end = follow.run(&mut published).await;
    let Follow {
        mut connection,
        sent,
        messages,
        ..
    } = follow;
    drop(open);
    tracing::info!(
        storage = storage.name.as_str(),
        client = peer.as_str(),
        from = from.repr().as_str(),
        last_tid = sent.unwrap_or(from).repr().as_str(),
        messages,
        "a stream of the feed ends: {}",
        end.text()
    );
    let _ = connection.writer.shutdown().await;
}

/// The two halves of the connection of a stream, and its runtime.
struct Connection<S> {
    reader: ReadHalf<S>,
    writer: WriteHalf<S>,
    runtime: Arc<dyn Runtime>,
}

impl<S: AsyncRead + AsyncWrite + Send> Connection<S> {
    /// Write `bytes`. Fail when the consumer closes its side or sends a
    /// byte, when the write fails, and when it waits `WRITE_WAIT`.
    async fn write(&mut self, bytes: &[u8]) -> Result<(), End> {
        let mut byte = [0; 1];
        tokio::select! {
            biased;
            _ = self.reader.read(&mut byte) => Err(End::Consumer),
            written = self.writer.write_all(bytes) => written.map_err(|_| End::Consumer),
            () = self.runtime.sleep(WRITE_WAIT) => Err(End::Slow),
        }
    }

    /// Send `reply` and close.
    async fn refuse(&mut self, reply: &Reply) {
        if self.write(&reply.bytes(false)).await.is_ok() {
            let _ = self.writer.shutdown().await;
        }
    }
}

/// A stream that runs: it reads the rows after its position and writes
/// their lines.
struct Follow<'a, S> {
    connection: Connection<S>,
    storage: &'a Exported,
    pool: &'a Pool,
    stopping: Stopping,
    /// The tid after which the next slice reads.
    position: Tid,
    /// The tid of the last message that the stream wrote.
    sent: Option<Tid>,
    /// The messages that the stream wrote.
    messages: u64,
}

impl<S: AsyncRead + AsyncWrite + Send + 'static> Follow<'_, S> {
    /// Write the lines of each transaction after the position, up to the
    /// published tid of `published`, then wait for the next publication.
    /// Return why the stream ends.
    async fn run(&mut self, published: &mut tokio::sync::watch::Receiver<Tid>) -> End {
        let runtime = Arc::clone(&self.connection.runtime);
        let mut last_line = runtime.now();
        loop {
            if self.stopping.is_set() {
                return End::Stop;
            }
            let until = *published.borrow_and_update();
            if self.position < until {
                let store = self.storage.store.clone();
                let after = self.position;
                let slice = match self
                    .pool
                    .run(&*runtime, move || read_slice(&store, after, until))
                    .await
                {
                    Some(Ok(slice)) => slice,
                    Some(Err(Failure::Closed)) => return End::Closed,
                    Some(Err(Failure::Store(error))) => {
                        tracing::warn!(
                            storage = self.storage.name.as_str(),
                            "the feed cannot read the store: {error}"
                        );
                        return End::Failed;
                    }
                    None => {
                        tracing::warn!(
                            storage = self.storage.name.as_str(),
                            "a read of the feed failed"
                        );
                        return End::Failed;
                    }
                };
                if let Err(end) = self.send(&slice.lines).await {
                    return end;
                }
                if !slice.lines.is_empty() {
                    last_line = runtime.now();
                }
                self.position = slice.next;
                continue;
            }
            let quiet = HEARTBEAT.saturating_sub(runtime.now().saturating_sub(last_line));
            let mut byte = [0; 1];
            tokio::select! {
                biased;
                () = self.stopping.wait() => return End::Stop,
                _ = self.connection.reader.read(&mut byte) => return End::Consumer,
                changed = published.changed() => {
                    if changed.is_err() {
                        return End::Closed;
                    }
                }
                () = runtime.sleep(quiet) => {
                    if let Err(end) = self.connection.write(b"\n").await {
                        return end;
                    }
                    last_line = runtime.now();
                }
            }
        }
    }

    /// Write `lines` in writes of whole lines. Stop before a write when the
    /// stop signal came.
    async fn send(&mut self, lines: &[(Tid, Vec<u8>)]) -> Result<(), End> {
        let mut rest = lines;
        while !rest.is_empty() {
            if self.stopping.is_set() {
                return Err(End::Stop);
            }
            let mut size = 0;
            let count = rest
                .iter()
                .take_while(|(_, line)| {
                    let first = size == 0;
                    size += line.len();
                    first || size <= WRITE_CHUNK
                })
                .count();
            let (chunk, later) = rest.split_at(count);
            let bytes: Vec<u8> = chunk
                .iter()
                .flat_map(|(_, line)| line.iter().copied())
                .collect();
            self.connection.write(&bytes).await?;
            self.messages += chunk.len() as u64;
            self.storage
                .metrics
                .feed_messages
                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
            self.sent = chunk.last().map(|(tid, _)| *tid);
            rest = later;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(text: &str) -> Result<Query, String> {
        parse(text)
    }

    #[test]
    fn the_query_takes_storage_and_from_in_the_form_encoding() {
        assert_eq!(
            query("storage=1&from=0x00"),
            Ok(Query {
                storage: "1".to_owned(),
                start: Start::From(Tid(0)),
            })
        );
        assert_eq!(
            query("from=0x03f1a2b3c4d5e6f7&storage=main+db%2F1"),
            Ok(Query {
                storage: "main db/1".to_owned(),
                start: Start::From(Tid(0x03f1_a2b3_c4d5_e6f7)),
            })
        );
        assert_eq!(
            query("storage=1&consumer=mirror"),
            Ok(Query {
                storage: "1".to_owned(),
                start: Start::Consumer("mirror".to_owned()),
            })
        );
        for bad in [
            "",
            "storage=1",
            "from=0x00",
            "storage=&from=0x00",
            "storage=1&from=12",
            "storage=1&from=0x",
            "storage=1&from=0x00000000000000001",
            "storage=1&from=0x00&storage=1",
            "storage=1&from=0x00&other=1",
            "storage=1&from=0x00&consumer=indexer",
            "storage=1&consumer=",
            "storage=1&consumer=a&consumer=b",
            "storage=1&from",
            "storage=1&&from=0x00",
            "storage=%zz&from=0x00",
            "storage=%ff&from=0x00",
        ] {
            assert!(query(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_request_for_the_feed_takes_get_without_a_body() {
        let head = b"GET /feed?storage=1&from=0x00 HTTP/1.1\r\nHost: zoe\r\n\r\n";
        assert!(request("GET", "/feed?storage=1&from=0x00", head, false).is_ok());
        let refused = request("GET", "/feed?storage=1&from=0x00", head, true).unwrap_err();
        assert_eq!(refused.status, Status::BadRequest);
        let head = b"GET /feed?storage=1&from=0x00 HTTP/1.1\r\nContent-Length: 3\r\n\r\n";
        assert!(request("GET", "/feed?storage=1&from=0x00", head, false).is_err());
        let head = b"GET /feed?storage=1&from=0x00 HTTP/1.1\r\ncontent-length: 0\r\n\r\n";
        assert!(request("GET", "/feed?storage=1&from=0x00", head, false).is_ok());
        let head = b"GET /feed?storage=1&from=0x00 HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n";
        assert!(request("GET", "/feed?storage=1&from=0x00", head, false).is_err());
        let refused = request("HEAD", "/feed?storage=1&from=0x00", head, false).unwrap_err();
        assert_eq!(refused.status, Status::MethodNotAllowed);
        assert_eq!(refused.headers, "Allow: GET\r\n");
        let body: Json = serde_json::from_str(&refused.body).unwrap();
        assert_eq!(body["error"], "method_not_allowed");
    }

    #[test]
    fn a_refusal_is_a_json_object_with_its_keys() {
        let reply = refusal(
            Status::Gone,
            "packed",
            "gone",
            json!({ "first": null, "watermark": "0x05" }),
        );
        let body: Json = serde_json::from_str(&reply.body).unwrap();
        assert_eq!(
            body,
            json!({ "error": "packed", "message": "gone", "first": null, "watermark": "0x05" })
        );
        let bytes = String::from_utf8(reply.bytes(false)).unwrap();
        assert!(bytes.starts_with("HTTP/1.1 410 Gone\r\n"), "{bytes}");
        assert!(
            bytes.contains("\r\nContent-Type: application/json\r\n"),
            "{bytes}"
        );
    }

    #[test]
    fn a_start_before_the_watermark_is_refused_only_without_its_row() {
        let dir = std::env::temp_dir().join(format!("zoe-feed-start-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(Store::open(&dir).unwrap());
        let weak = Arc::downgrade(&store);
        let commit = |serial: Tid| {
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.store(
                zoe_core::Oid(0),
                serial,
                b"\x80\x03cm\nC\nq\x00.\x80\x03}q\x01.",
            )
            .unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap()
        };
        let first = commit(Tid::ZERO);
        let second = commit(first);
        assert!(check_start(&weak, first).unwrap().is_none());
        store.pack(second).unwrap();
        assert_eq!(
            check_start(&weak, first).unwrap(),
            Some(Packed {
                first: Some(second),
                watermark: second,
            })
        );
        assert!(check_start(&weak, Tid::ZERO).unwrap().is_none());
        assert!(check_start(&weak, second).unwrap().is_none());
        // A tid between two rows is no row.
        if first.0 + 1 < second.0 {
            assert!(check_start(&weak, Tid(first.0 + 1)).unwrap().is_some());
        }
        let slice = read_slice(&weak, Tid::ZERO, second).unwrap();
        assert_eq!(slice.next, second);
        assert_eq!(
            slice.lines.iter().map(|(tid, _)| *tid).collect::<Vec<_>>(),
            [second]
        );
        drop(store);
        assert!(matches!(check_start(&weak, first), Err(Failure::Closed)));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
