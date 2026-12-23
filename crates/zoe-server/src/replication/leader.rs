//! The leader side of the stream: one task for each connection of the
//! replication port, and one storage for each connection.
//!
//! `port` answers the `hello` of a server that does not lead, and of a peer
//! that only asks. After the `hello` of a reader, the task takes a share of
//! the place of the packs, so no pack starts until the end of the copy. It
//! answers `welcome`, then gives the parts of `zoe_core::Stream`: the
//! transactions, the state, and each new commit after its sync. When the
//! stream goes back to the tables, the task takes a share again.
//!
//! **The bounds.** At most `STREAMS` connections stream one storage at
//! once. The bounds of `protocol::newcomer` hold until the `hello`. A step
//! of a stream reads about `STEP_BYTES` on a thread of the pool of the
//! port, which has one thread for each stream, so no load waits for a
//! stream. The task then writes the step, and holds no thread while it
//! waits for the reader. So a slow reader makes no commit wait. It makes a
//! pack wait during a copy only. A write that waits `WRITE_WAIT` ends the
//! connection. The task holds one step and one blob part in memory. A
//! transaction is whole in a step, also when it is larger.
//!
//! **The state** comes from one snapshot of the tables. While the snapshot
//! is open, the file of the store grows with each commit. `WRITE_WAIT`
//! bounds a reader that stops there.
//!
//! **The terms** (`terms::answer`). A standby that does not go on from its
//! last tid can hold commits that this server does not have. The answer is
//! then `cut` or a refusal, and no stream follows. The last tid of a standby
//! counts as confirmed only when the answer is `follow`.
//!
//! **The reader** sends only `confirm` after its `hello`, and a standby also
//! `lead`. Any other bytes end the connection. The answer to `lead` goes out
//! when the stream has nothing to give, so it comes after the last
//! transaction. A reader that says `standby` is the standby of a server with
//! a peer: its confirmations go to `leading`, and it gets each commit after
//! its sync. Each other reader, such as a backup, gets a commit only after
//! the standby confirmed it: a failover can lose the others. The leader does
//! not use the confirmations of these readers. A reader whose client
//! certificate is read-only cannot say `standby`: its confirmation would
//! publish a commit that no other server holds.
//!
//! The task holds no store while it waits. The code reaches its tasks, its
//! threads and the time only through `Runtime`, and takes a stream of
//! bytes. So the simulator can run it.

use std::io;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, WriteHalf};
use tokio::sync::{Notify, watch};
use zoe_core::{
    BlobReader, BlobRecord, FORMAT_NAME, Item, Oid, Rows, RowsOf, Store, Stream, Streamed, Tid,
    ZoeError, fill,
};

use super::leading::{Confirmations, Standby, What, Word};
use super::message::{
    self, Follows, FromLeader, FromReader, Hello, MAX_READER_FRAME, Refusal, VERSION, Welcome,
};
use super::port::{Port, refusing, unknown};
use super::terms;
use crate::protocol::metrics::Metrics;
use crate::protocol::newcomer::{self, Newcomer};
use crate::protocol::{NamedStorage, Place, Places, Pool, Stopping, frame};
use crate::runtime::Runtime;

/// The most streams of one storage at once: a standby, a backup, and the
/// connections of the two that did not end yet.
pub(crate) const STREAMS: u32 = 4;

/// The bytes after which a step of a stream ends.
const STEP_BYTES: usize = 1 << 20;

/// The bytes of one part of a blob.
const BLOB_PART: usize = 256 << 10;

/// The most bytes of one write.
const WRITE_CHUNK: usize = 64 << 10;

/// The longest time that a write waits for the reader. Then the connection
/// ends.
const WRITE_WAIT: Duration = Duration::from_secs(60);

/// The time between two messages `beat`.
const BEAT: Duration = Duration::from_secs(1);

/// The storages of a server that leads, as its replication port gives them.
pub(crate) struct Leader {
    storages: Vec<Served>,
    /// The end of the lead. Each stream then ends.
    ending: Stopping,
}

/// A storage of the replication port. It holds no store.
struct Served {
    name: String,
    store: Weak<Store>,
    metrics: Arc<Metrics>,
    /// The last published tid.
    published: watch::Receiver<Tid>,
    /// The place of the packs. A copy holds a share of it.
    packs: Places,
    /// The places of the streams.
    streams: Places,
    /// The confirmations of the standby, when the server has a peer.
    confirmations: Option<Arc<Confirmations>>,
}

impl Leader {
    /// Return the streams of `storages`, which end when `ending` tells it.
    pub(crate) fn new(storages: &[Arc<NamedStorage>], ending: Stopping) -> Self {
        let served = storages.iter().map(|storage| {
            let (name, store, metrics, published, packs) = storage.replicated();
            Served {
                name,
                store,
                metrics,
                published,
                packs,
                streams: Places::new(STREAMS as usize),
                confirmations: storage.confirmations().cloned(),
            }
        });
        Self {
            storages: served.collect(),
            ending,
        }
    }
}

/// Why a connection ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The stop signal came.
    Stop,
    /// The reader closed its side, or the connection failed.
    Reader,
    /// The reader sent bytes that are no message of a reader.
    Bad,
    /// A write waited `WRITE_WAIT` for the reader.
    Slow,
    /// A pack removed something that the reader does not hold yet.
    Packed,
    /// The store closed.
    Closed,
    /// A read of the store failed.
    Failed,
}

impl End {
    fn text(self) -> &'static str {
        match self {
            Self::Stop => "the server stops",
            Self::Reader => "the reader closed the connection",
            Self::Bad => "the reader sent bytes that are no message",
            Self::Slow => "the reader read nothing for 60 seconds",
            Self::Packed => "a pack removed transactions that the reader does not hold",
            Self::Closed => "the store closed",
            Self::Failed => "a read of the store failed",
        }
    }
}

/// What the TLS of a connection says about its reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Security {
    /// The connection has no TLS.
    Plain,
    /// The bytes go through TLS. With `read_only`, the client certificate
    /// gives no right to write.
    Tls { read_only: bool },
}

/// The wait for the end of the messages of the reader.
type Incoming = Pin<Box<dyn Future<Output = End> + Send>>;

/// The standby at the other side of a connection, from its `welcome` on.
type Seat = Arc<OnceLock<Arc<Standby>>>;

/// Serve the reader `peer` on `stream` until the connection ends, or until
/// `stopping` tells that the server stops. The connection has the bounds
/// of `newcomer` until its `hello`.
pub(crate) async fn serve<S>(
    stream: S,
    peer: String,
    security: Security,
    port: Arc<Port>,
    mut newcomer: Newcomer,
    mut stopping: Stopping,
    runtime: Arc<dyn Runtime>,
) where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (mut reader, writer) = tokio::io::split(stream);
    let first = tokio::select! {
        biased;
        () = stopping.wait() => return,
        first = frame::read(&mut reader, MAX_READER_FRAME) => first,
        () = newcomer.late(&*runtime) => {
            newcomer::log_late(&peer);
            return;
        }
    };
    newcomer.arrived();
    let hello = match first {
        Ok(Some(payload)) => match FromReader::decode(&payload) {
            Ok(FromReader::Hello(hello)) => hello,
            Ok(FromReader::Confirm(_) | FromReader::Lead) | Err(_) => {
                tracing::warn!(client = peer.as_str(), "{}: closing", End::Bad.text());
                return;
            }
        },
        // A frame that is too long is no message.
        Err(error) if error.kind() == io::ErrorKind::InvalidData => {
            tracing::warn!(client = peer.as_str(), "{}: closing", End::Bad.text());
            return;
        }
        Ok(None) | Err(_) => return,
    };
    let answer = match refused(&hello, security) {
        Some(refusal) => Err(refusing(refusal, None)),
        None => port.answer(&hello, &*runtime, &mut stopping).await,
    };
    let find = |leader: &Arc<Leader>| {
        let mut storages = leader.storages.iter();
        storages.position(|served| served.name == hello.storage)
    };
    let place = answer.and_then(|leader| {
        let n = find(&leader).ok_or_else(|| refusing(unknown(&hello.storage), None))?;
        let full = "the streams of the storage are at their bound";
        let place = leader.storages[n].streams.take();
        let place = place.ok_or_else(|| refusing(Refusal::new("busy", full), None))?;
        Ok((leader, n, place))
    });
    let now = runtime.now();
    let standby = Seat::default();
    let mut connection = Connection {
        writer,
        incoming: Box::pin(incoming(reader, Arc::clone(&standby))),
        standby,
        runtime,
        stopping,
        number: 0,
        beaten: now,
        published: None,
        follows: false,
    };
    let (leader, n, _place) = match place {
        Ok(place) => place,
        Err(welcome) => {
            connection.refuse(*welcome, &peer, hello.asks).await;
            return;
        }
    };
    let served = &leader.storages[n];
    connection.published = Some(served.published.clone());
    // The clients of a server that stops need the confirmations of its
    // standby. So a stream ends with the lead, not with the port.
    connection.stopping = leader.ending.connection();
    let _open = Open::new(&served.metrics);
    let mut link = Link {
        connection,
        served,
        pool: &port.pool,
        live: false,
    };
    let last = hello.last;
    let tls = security != Security::Plain;
    let end = match link.welcome(hello, tls, &peer).await {
        Ok(Some((stream, woken, share))) => {
            tracing::info!(
                storage = served.name.as_str(),
                client = peer.as_str(),
                from = stream.position().repr().as_str(),
                "a stream of the replication port starts"
            );
            link.run(stream, &woken, share).await
        }
        Ok(None) => return,
        Err(end) => end,
    };
    if let Some(standby) = link.connection.standby.get() {
        standby.leave();
    }
    let from = last.repr();
    match end {
        End::Bad | End::Slow | End::Packed => tracing::warn!(
            storage = served.name.as_str(),
            client = peer.as_str(),
            from = from.as_str(),
            "a stream of the replication port ends: {}",
            end.text()
        ),
        _ => tracing::info!(
            storage = served.name.as_str(),
            client = peer.as_str(),
            from = from.as_str(),
            "a stream of the replication port ends: {}",
            end.text()
        ),
    }
    let _ = link.connection.writer.shutdown().await;
}

/// Return the refusal of `hello` that needs no store.
fn refused(hello: &Hello, security: Security) -> Option<Refusal> {
    let ours = String::from_utf8_lossy(FORMAT_NAME);
    if hello.version < VERSION {
        Some(Refusal::new(
            "version",
            format!(
                "the server speaks the version {VERSION} of the stream, and the reader the \
                 version {}: upgrade the reader first",
                hello.version
            ),
        ))
    } else if hello.format != ours {
        Some(Refusal::new(
            "format",
            format!(
                "the store has the format {ours:?}, and the reader has {:?}",
                hello.format
            ),
        ))
    } else if (hello.standby || hello.asks) && security == (Security::Tls { read_only: true }) {
        Some(Refusal::new(
            "read_only",
            "the client certificate of the standby is read-only: the CA of --tls-client-ca must \
             sign it, because a standby confirms the commits of its leader, and can replace it",
        ))
    } else {
        None
    }
}

/// Read the messages of the reader until its side ends, or until it sends
/// something else than `confirm` and, for a standby, `lead`. The
/// confirmations of `standby` count.
async fn incoming<R: AsyncRead + Unpin>(mut reader: R, standby: Seat) -> End {
    loop {
        match frame::read(&mut reader, MAX_READER_FRAME).await {
            Ok(Some(payload)) => match FromReader::decode(&payload) {
                Ok(FromReader::Confirm(number)) => {
                    if standby
                        .get()
                        .is_some_and(|standby| !standby.confirm(number))
                    {
                        return End::Bad;
                    }
                }
                Ok(FromReader::Lead) => match standby.get() {
                    Some(standby) => standby.asks_lead(),
                    None => return End::Bad,
                },
                Ok(FromReader::Hello(_)) | Err(_) => return End::Bad,
            },
            Err(error) if error.kind() == io::ErrorKind::InvalidData => return End::Bad,
            Ok(None) | Err(_) => return End::Reader,
        }
    }
}

/// The count of an open stream in the gauge of its storage.
struct Open(Arc<Metrics>);

impl Open {
    fn new(metrics: &Arc<Metrics>) -> Self {
        metrics.replication_streams.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(metrics))
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.replication_streams.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The connection of a reader: the messages that go out, and the wait for
/// those that come in.
struct Connection<S> {
    writer: WriteHalf<S>,
    incoming: Incoming,
    standby: Seat,
    runtime: Arc<dyn Runtime>,
    stopping: Stopping,
    /// The number of the last message.
    number: u64,
    /// The time of the last `beat`.
    beaten: Duration,
    /// The last published tid of the storage. A connection without a
    /// storage sends no `beat`.
    published: Option<watch::Receiver<Tid>>,
    /// The reader is a standby. It gets a `beat` after each publication too,
    /// because its clients see only what the last one gave.
    follows: bool,
}

impl<S: AsyncRead + AsyncWrite + Send + 'static> Connection<S> {
    /// Write `message`, then a `beat` when one is due.
    async fn send(&mut self, message: FromLeader) -> Result<(), End> {
        self.send_all(std::iter::once(message), None).await
    }

    /// Write `messages`, whose last one ends `what`, and each `beat` that is
    /// due.
    async fn send_all(
        &mut self,
        messages: impl Iterator<Item = FromLeader> + Send,
        mut what: Option<What>,
    ) -> Result<(), End> {
        let mut messages = messages.peekable();
        while let Some(message) = messages.next() {
            let ends = if messages.peek().is_none() {
                what.take()
            } else {
                None
            };
            if let Some(standby) = self.standby.get() {
                standby.writes(self.number + 1, ends);
            }
            self.write(message).await?;
            if let Some(standby) = self.standby.get() {
                standby.wrote(self.number);
            }
            if self.runtime.now().saturating_sub(self.beaten) >= BEAT {
                self.beat().await?;
            }
        }
        Ok(())
    }

    async fn beat(&mut self) -> Result<(), End> {
        self.beaten = self.runtime.now();
        let published = self.published.as_mut();
        let published = published.map(|last| *last.borrow_and_update());
        let Some(last) = published else {
            return Ok(());
        };
        if let Some(standby) = self.standby.get() {
            standby.writes(self.number + 1, None);
        }
        self.write(FromLeader::Beat(last)).await
    }

    /// Write the frame of `message`. The end of the reader, the stop and a
    /// wait of `WRITE_WAIT` end the write.
    async fn write(&mut self, message: FromLeader) -> Result<(), End> {
        self.number += 1;
        let frame = message.frame(self.number).map_err(|error| {
            tracing::error!("a message of the replication port: {error}");
            End::Failed
        })?;
        for chunk in frame.chunks(WRITE_CHUNK) {
            // The flush gives the bytes of a TLS stream to its socket.
            let written = async {
                self.writer.write_all(chunk).await?;
                self.writer.flush().await
            };
            tokio::select! {
                biased;
                () = self.stopping.wait() => return Err(End::Stop),
                end = &mut self.incoming => return Err(end),
                written = written => written.map_err(|_| End::Reader)?,
                () = self.runtime.sleep(WRITE_WAIT) => return Err(End::Slow),
            }
        }
        Ok(())
    }

    /// Wait for `work`. Send each `beat` that is due meanwhile. The end of
    /// the reader and the stop end the wait.
    async fn wait<T>(&mut self, work: impl Future<Output = T> + Send) -> Result<T, End> {
        let mut work = std::pin::pin!(work);
        loop {
            let since = self.runtime.now().saturating_sub(self.beaten);
            tokio::select! {
                biased;
                () = self.stopping.wait() => return Err(End::Stop),
                end = &mut self.incoming => return Err(end),
                output = &mut work => return Ok(output),
                () = moved(&mut self.published), if self.follows => {}
                () = self.runtime.sleep(BEAT.saturating_sub(since)) => {}
            }
            self.beat().await?;
        }
    }

    /// Send `welcome`, which no stream follows, and close. With `asks`, the
    /// reader wanted no stream.
    async fn refuse(&mut self, welcome: Welcome, peer: &str, asks: bool) {
        match &welcome.follows {
            Follows::Refused(refusal) if !asks => tracing::warn!(
                client = peer,
                "the replication port refuses a reader: {}",
                refusal.text
            ),
            Follows::Cut(end) => tracing::info!(
                client = peer,
                end = end.repr().as_str(),
                "the store of a reader holds commits that this server does not have: it must \
                 remove them first"
            ),
            _ => {}
        }
        if self.write(FromLeader::Welcome(welcome)).await.is_ok() {
            let _ = self.writer.shutdown().await;
        }
    }
}

/// Why a read of the store gives nothing.
enum Failure {
    /// The store closed.
    Closed,
    Store(ZoeError),
}

impl From<ZoeError> for Failure {
    fn from(error: ZoeError) -> Self {
        Self::Store(error)
    }
}

/// The start of a stream: its `welcome`, and the stream unless the welcome
/// refuses it.
type Started = (Welcome, Option<Stream>);

/// Check `hello` against `store`, and open the stream of its reader, unless
/// the reader must cut its store first. `woken` gets a permit after each
/// write of the store. The transactions that a standby holds count as
/// confirmed from here when it goes on from its last one: it got a commit
/// that waits only after a whole state.
fn start(
    store: &Weak<Store>,
    hello: &Hello,
    tls: bool,
    woken: &Arc<Notify>,
) -> Result<Started, Failure> {
    let store = store.upgrade().ok_or(Failure::Closed)?;
    let identity = store.identity();
    let encrypted = store.is_encrypted();
    let ours = hello.identity.is_none_or(|theirs| theirs == identity);
    let mut welcome = Welcome {
        version: VERSION,
        identity: Some(identity),
        terms: store.terms(),
        last: store.last_transaction(),
        watermark: store.pack_watermark()?,
        encrypted,
        standby: store.standby(),
        solo: store.solo(),
        follows: Follows::Copy,
    };
    let refusal = if store.fork_info().is_some() {
        Some(Refusal::new("fork", "a fork gives no stream"))
    } else if encrypted && !tls {
        Some(Refusal::new(
            "tls",
            "the store is encrypted: its stream needs TLS on the replication port",
        ))
    } else if !ours {
        Some(Refusal::new(
            "identity",
            "the store of the reader is another store",
        ))
    } else {
        None
    };
    if let Some(refusal) = refusal {
        welcome.follows = Follows::Refused(refusal);
        return Ok((welcome, None));
    }
    welcome.follows = terms::answer(&welcome.terms, hello, |tid| store.stream_goes_on(tid))?;
    let from = match welcome.follows {
        Follows::Follow => hello.last,
        Follows::Copy => Tid::ZERO,
        Follows::Cut(_) | Follows::Refused(_) => return Ok((welcome, None)),
    };
    if hello.standby {
        store.confirm(from);
    }
    let woken = Arc::clone(woken);
    let mut stream = store.stream(from, Arc::new(move || woken.notify_one()))?;
    if hello.standby {
        stream.announce();
    } else {
        stream.confirmed_only();
    }
    Ok((welcome, Some(stream)))
}

/// Read the next parts of `stream`.
fn step(
    store: &Weak<Store>,
    mut stream: Stream,
) -> Result<(Stream, Option<Vec<Streamed>>), Failure> {
    let store = store.upgrade().ok_or(Failure::Closed)?;
    let parts = store.stream_next(&mut stream, STEP_BYTES)?;
    Ok((stream, parts))
}

/// Open the blob of `oid` at `tid`. Return `None` when a pack removed it.
fn open_blob(store: &Weak<Store>, oid: Oid, tid: Tid) -> Result<Option<BlobReader>, Failure> {
    let store = store.upgrade().ok_or(Failure::Closed)?;
    match store.open_blob(oid, tid) {
        Ok(reader) => Ok(Some(reader)),
        Err(_) if store.pack_watermark()? >= tid => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Read the next part of the blob of `oid` at `tid`. The reader checks the
/// size and the hash of the blob at the end of the file.
fn read_blob(mut reader: BlobReader, oid: Oid, tid: Tid) -> Result<(BlobReader, Vec<u8>), Failure> {
    let mut bytes = vec![0; BLOB_PART];
    let read = fill(&mut reader, &mut bytes).map_err(|error| match error.kind() {
        io::ErrorKind::InvalidData => ZoeError::CorruptBlob { oid, tid },
        _ => error.into(),
    })?;
    bytes.truncate(read);
    Ok((reader, bytes))
}

/// Wait until the storage publishes a tid after the one of the last `beat`.
async fn moved(published: &mut Option<watch::Receiver<Tid>>) {
    if let Some(published) = published
        && published.changed().await.is_ok()
    {
        return;
    }
    std::future::pending().await
}

/// Wait for the answer to `standby` when it asks for the lead. Another
/// reader gets none.
async fn word(standby: Option<&Standby>) -> Word {
    match standby {
        Some(standby) => standby.word().await,
        None => std::future::pending().await,
    }
}

/// A connection with the storage that it streams.
struct Link<'a, S> {
    connection: Connection<S>,
    served: &'a Served,
    pool: &'a Pool,
    /// The next part comes after the end of a state.
    live: bool,
}

impl<S: AsyncRead + AsyncWrite + Send + 'static> Link<'_, S> {
    /// Run `work`, a read of the store, on a thread of the port.
    async fn read<T: Send + 'static>(
        &mut self,
        work: impl FnOnce(&Weak<Store>) -> Result<T, Failure> + Send + 'static,
    ) -> Result<T, End> {
        let store = self.served.store.clone();
        let runtime = Arc::clone(&self.connection.runtime);
        let run = self.pool.run(&*runtime, move || work(&store));
        match self.connection.wait(run).await? {
            Some(Ok(output)) => Ok(output),
            Some(Err(Failure::Closed)) => Err(End::Closed),
            Some(Err(Failure::Store(error))) => {
                tracing::error!(
                    storage = self.served.name.as_str(),
                    "a stream of the replication port cannot read the store: {error}"
                );
                Err(End::Failed)
            }
            // The read panicked, or the runtime stops.
            None => Err(End::Failed),
        }
    }

    /// Take a share of the place of the packs, open the stream that `hello`
    /// asks for and send its `welcome`. Return `None` after a refusal. The
    /// share comes first, so no pack runs between the check of the last tid
    /// of the reader and the first read.
    async fn welcome(
        &mut self,
        hello: Hello,
        tls: bool,
        peer: &str,
    ) -> Result<Option<(Stream, Arc<Notify>, Place)>, End> {
        let share = self.connection.wait(self.served.packs.share()).await?;
        let woken = Arc::new(Notify::new());
        let wake = Arc::clone(&woken);
        let standby = hello.standby;
        let (welcome, stream) = self
            .read(move |store| start(store, &hello, tls, &wake))
            .await?;
        if let Some(stream) = stream {
            if standby && let Some(confirmations) = &self.served.confirmations {
                let seat = &self.connection.standby;
                seat.get_or_init(|| Arc::new(confirmations.join(stream.position())));
            }
            self.connection.send(FromLeader::Welcome(welcome)).await?;
            self.connection.follows = standby;
            return Ok(Some((stream, woken, share)));
        }
        self.connection.refuse(welcome, peer, false).await;
        Ok(None)
    }

    /// Send the parts of the stream until the connection ends. `share` is
    /// the share of the place of the packs.
    async fn run(&mut self, mut stream: Stream, woken: &Notify, share: Place) -> End {
        let mut share = Some(share);
        loop {
            match self.next(stream, &mut share, woken).await {
                Ok(next) => stream = next,
                Err(end) => return end,
            }
        }
    }

    /// Read one step of `stream` and send it, or wait for the next write of
    /// the store when nothing waits.
    async fn next(
        &mut self,
        stream: Stream,
        share: &mut Option<Place>,
        woken: &Notify,
    ) -> Result<Stream, End> {
        if share.is_none() && !stream.is_live() {
            *share = Some(self.connection.wait(self.served.packs.share()).await?);
        }
        let was_live = stream.is_live();
        let (stream, parts) = self.read(move |store| step(store, stream)).await?;
        let parts = parts.ok_or(End::Packed)?;
        // A live stream with no part can go back to the tables. Then the
        // next step gives a part. Otherwise nothing waits, or the stream
        // waits for a confirmation.
        let goes_back = was_live && !stream.is_live();
        let waits = parts.is_empty() && !goes_back;
        self.live = was_live;
        for part in parts {
            self.part(part).await?;
        }
        if let Some(standby) = self.connection.standby.get() {
            standby.gave(stream.position());
            if self.live && !stream.is_live() {
                standby.went_back();
            }
        }
        // The blobs of the step are sent too, so a pack can run.
        if stream.is_live() {
            *share = None;
        }
        if waits {
            let standby = self.connection.standby.get().cloned();
            let work = async {
                tokio::select! {
                    biased;
                    () = woken.notified() => None,
                    word = word(standby.as_deref()) => Some(word),
                }
            };
            if let Some(word) = self.connection.wait(work).await? {
                let message = match word {
                    Word::Yours(tid) => FromLeader::Yours(tid),
                    Word::Stays(reason) => FromLeader::Stays(reason),
                };
                self.connection.send(message).await?;
            }
        }
        Ok(stream)
    }

    /// Send the messages of `part`, after the blobs that it names.
    async fn part(&mut self, part: Streamed) -> Result<(), End> {
        match part {
            Streamed::Commit(commit) => {
                let tid = commit.tid;
                for item in &commit.items {
                    if let Item::Record {
                        oid,
                        blob: Some(blob),
                        ..
                    } = item
                    {
                        self.blob(*oid, tid, *blob).await?;
                    }
                }
                // The state holds a part of the writes of a transaction that
                // is not live, so its end confirms the transaction.
                let what = self.live.then_some(What::Commit(tid));
                let messages = message::transaction(commit);
                self.connection.send_all(messages, what).await?;
            }
            Streamed::Rows(rows) => self.rows(rows).await?,
            Streamed::Sequence { name, end } => {
                let what = What::Sequence {
                    name: name.clone(),
                    end,
                };
                let message = std::iter::once(FromLeader::Sequence { name, end });
                self.connection.send_all(message, Some(what)).await?;
            }
            Streamed::Packed { tid, garbage } => {
                let message = FromLeader::Packed { tid, garbage };
                self.connection.send(message).await?;
            }
        }
        Ok(())
    }

    async fn rows(&mut self, rows: Rows) -> Result<(), End> {
        for item in &rows.items {
            if let Item::Kept {
                oid,
                tid,
                blob: Some(blob),
                ..
            } = item
            {
                self.blob(*oid, *tid, *blob).await?;
            }
        }
        let ends = rows.of == RowsOf::Watermark && !rows.items.is_empty();
        let what = ends.then_some(What::State(rows.tid));
        self.live |= ends;
        let messages = message::rows(rows);
        self.connection.send_all(messages, what).await
    }

    /// Send the blob of `oid` at `tid` in parts. No thread waits for the
    /// reader between two parts.
    async fn blob(&mut self, oid: Oid, tid: Tid, record: BlobRecord) -> Result<(), End> {
        if record.size == 0 {
            return Ok(());
        }
        let reader = self.read(move |store| open_blob(store, oid, tid)).await?;
        let mut reader = reader.ok_or(End::Packed)?;
        let mut offset = 0;
        loop {
            let (next, bytes) = self.read(move |_| read_blob(reader, oid, tid)).await?;
            reader = next;
            let read = bytes.len();
            if read > 0 {
                let message = FromLeader::Blob {
                    oid,
                    tid,
                    offset,
                    bytes,
                };
                self.connection.send(message).await?;
                offset += read as u64;
            }
            // A short part is the last one.
            if read < BLOB_PART {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_certificate_that_can_write_makes_a_peer() {
        let refusal = |standby, asks, security| {
            let hello = Hello {
                version: VERSION,
                format: String::from_utf8_lossy(FORMAT_NAME).into_owned(),
                storage: "1".to_owned(),
                identity: None,
                term: 0,
                last: Tid::ZERO,
                standby,
                asks,
            };
            refused(&hello, security).map(|refusal| refusal.code)
        };
        let writer = Security::Tls { read_only: false };
        let reader = Security::Tls { read_only: true };
        for security in [Security::Plain, writer] {
            assert_eq!(refusal(true, false, security), None, "{security:?}");
            assert_eq!(refusal(false, true, security), None, "{security:?}");
        }
        let code = Some("read_only");
        assert_eq!(refusal(true, false, reader).as_deref(), code);
        assert_eq!(refusal(false, true, reader).as_deref(), code, "a question");
        assert_eq!(refusal(false, false, reader), None, "a backup");
    }
}
