//! The simulated network: TCP connections between a client and the
//! server, with a delay on each frame, seeded losses, partitions and
//! closes. A client connects to the ZEO port or to the admin port.
//!
//! A connection keeps the order of its bytes, as TCP does. A lost frame
//! breaks the connection: both ends see a reset, as when TCP gives up. A
//! partition cuts one client from the server for a time: its frames
//! arrive after the partition ends, as TCP sends them again, and its
//! connects time out. A close ends both directions of a connection after
//! the bytes in flight, as a proxy that closes it does. The network
//! traces each frame with its method.
//!
//! In a run of a pair, a client connects to one of the two servers
//! (`connect_node`), and a server to the replication port of its peer
//! (`connect_link`). The connections that the server `n` opens to its peer
//! belong to the client `link(n)`. So a partition of that client cuts one
//! direction of the link: the other server still connects to this one. A
//! connection of the link holds at most `WINDOW` bytes on the way in each
//! direction, as the buffers of the sockets do, so a leader waits for a
//! slow standby.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use rmpv::Value;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use zoe_client::liveness::BOUND;

use super::pair;
use super::server::{self, Closing};
use super::world::{NetFault, Owner, Shared, State, Timer, killed, sleep};

/// The longest time that a connect waits for a server that a partition
/// cuts off.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// The shortest and the longest partition.
const PARTITION: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(3));

/// The first of the clients of the connections between two servers.
const LINKS: usize = usize::MAX - 1;

/// Return the client of the connections that the server `node` of a pair
/// opens to its peer.
pub(crate) fn link(node: usize) -> usize {
    LINKS + node
}

/// Tell if the connections of `client` are those of a server to its peer.
pub(crate) fn is_link(client: usize) -> bool {
    client >= LINKS
}

/// The most bytes that a connection of the link holds in one direction.
const WINDOW: usize = 256 << 10;

/// One direction of a connection.
#[derive(Default)]
pub(crate) struct Pipe {
    buf: VecDeque<u8>,
    eof: bool,
    reader: Option<Waker>,
    /// The bytes that the sender wrote and the reader did not read, on a
    /// connection of the link.
    held: usize,
    /// The sender that waits for room.
    writer: Option<Waker>,
    /// The frames that the sender wrote.
    frames: usize,
    /// The arrival time of the last bytes, so that the bytes keep their
    /// order.
    last: Duration,
    /// The bytes of the frame that the sender writes, for the trace.
    framing: Vec<u8>,
}

impl Pipe {
    /// Add `bytes` to the frame that the sender writes. Return the name of
    /// each frame that they complete.
    fn frames(&mut self, bytes: &[u8]) -> Vec<String> {
        self.framing.extend_from_slice(bytes);
        let mut names = Vec::new();
        while let Some(head) = self.framing.first_chunk::<4>() {
            let len = zoe_wire::frame::length(*head) as usize;
            let Some(payload) = self.framing.get(4..4 + len) else {
                break;
            };
            names.push(name(payload));
            self.framing.drain(..4 + len);
            self.frames += 1;
        }
        names
    }
}

/// Return the name of a frame of the stream between two servers: the kind
/// of the message.
fn link_name(payload: &[u8]) -> Option<String> {
    let Ok(Value::Array(parts)) = rmpv::decode::read_value(&mut &payload[..]) else {
        return None;
    };
    // A message of the leader comes after its number.
    let message = match parts.as_slice() {
        [Value::Integer(_), Value::Array(message)] => message,
        message => message,
    };
    Some(message.first()?.as_str()?.to_owned())
}

/// Return the name of a frame in the trace: the method of a message, or
/// the text of a protocol frame.
fn name(payload: &[u8]) -> String {
    if let Ok(Value::Array(parts)) = rmpv::decode::read_value(&mut &payload[..])
        && let [id, flags, method, _] = parts.as_slice()
        && let Some(method) = method.as_str()
    {
        return match (id.as_i64(), flags.as_i64()) {
            (Some(-1), _) => "heartbeat".to_owned(),
            (_, Some(2)) => format!("{method} error"),
            _ => method.to_owned(),
        };
    }
    if payload.len() <= 8 && payload.iter().all(u8::is_ascii_alphanumeric) {
        return String::from_utf8_lossy(payload).into_owned();
    }
    link_name(payload).unwrap_or_else(|| "?".to_owned())
}

/// A connection between a client and one generation of the server.
pub(crate) struct Conn {
    pub(crate) client: usize,
    /// The names of the two ends in the trace: the side that connected, and
    /// the server that accepted.
    ends: (String, String),
    /// The generation of the server that accepted.
    pub(crate) generation: u32,
    /// The generation of the server that connected, on the link of a pair.
    pub(crate) dialer: Option<u32>,
    /// The connection goes to the admin port: its bytes are HTTP, not
    /// frames of ZEO.
    admin: bool,
    to_client: Pipe,
    to_server: Pipe,
    /// A reset broke the connection.
    pub(crate) reset: bool,
    /// The network closed the connection: a write fails, and a read ends
    /// after the bytes in flight.
    closed: bool,
}

impl Conn {
    fn new(client: usize, ends: (String, String), generation: u32, admin: bool) -> Self {
        Self {
            client,
            ends,
            generation,
            dialer: None,
            admin,
            to_client: Pipe::default(),
            to_server: Pipe::default(),
            reset: false,
            closed: false,
        }
    }

    fn pipe(&mut self, to_client: bool) -> &mut Pipe {
        if to_client {
            &mut self.to_client
        } else {
            &mut self.to_server
        }
    }

    /// Return the wakers of the tasks that wait on the connection.
    fn wakers(&mut self) -> Vec<Waker> {
        [&mut self.to_client, &mut self.to_server]
            .into_iter()
            .flat_map(|pipe| [pipe.reader.take(), pipe.writer.take()])
            .flatten()
            .collect()
    }

    /// Tell if the connection is one of the process `generation`.
    pub(crate) fn is_of(&self, generation: u32) -> bool {
        self.generation == generation || self.dialer == Some(generation)
    }

    /// Return the frames that the side that connected wrote.
    pub(crate) fn frames_to_server(&self) -> usize {
        self.to_server.frames
    }

    /// Tell if the connection still carries bytes.
    pub(crate) fn open(&self) -> bool {
        !self.reset && !self.closed
    }
}

/// Deliver `bytes` to the reader of one direction of `conn`.
fn deliver(state: &mut State, conn: u64, to_client: bool, bytes: Vec<u8>) -> Option<Waker> {
    let conn = state.conns.get_mut(&conn)?;
    if conn.reset {
        return None;
    }
    let pipe = conn.pipe(to_client);
    pipe.buf.extend(bytes);
    pipe.reader.take()
}

/// End one direction of `conn`.
fn eof(state: &mut State, conn: u64, to_client: bool) -> Option<Waker> {
    let conn = state.conns.get_mut(&conn)?;
    let pipe = conn.pipe(to_client);
    pipe.eof = true;
    pipe.reader.take()
}

/// Break `conn`: both ends see a reset. Return the wakers to call.
pub(crate) fn reset(state: &mut State, id: u64) -> Vec<Waker> {
    let Some(conn) = state.conns.get_mut(&id) else {
        return Vec::new();
    };
    if conn.reset {
        return Vec::new();
    }
    conn.reset = true;
    conn.wakers()
}

/// Run `timer` when it is one of the network or a wake of a task. Return
/// the wakers to call, or give another timer back.
pub(crate) fn fire(state: &mut State, timer: Timer) -> Result<Vec<Waker>, Timer> {
    let woken = match timer {
        Timer::Wake(waker) => vec![waker],
        Timer::Deliver {
            conn,
            to_client,
            bytes,
        } => deliver(state, conn, to_client, bytes).into_iter().collect(),
        Timer::Eof { conn, to_client } => eof(state, conn, to_client).into_iter().collect(),
        Timer::Reset { conn } => {
            if state.conns.get(&conn).is_some_and(|conn| !conn.reset) {
                state.trace(format!("net breaks connection {conn}"));
            }
            reset(state, conn)
        }
        Timer::Heal { client } => {
            if state.partitioned(client).is_none() && state.partitions.remove(&client).is_some() {
                state.trace(format!("net heals the partition of {}", who(client)));
            }
            Vec::new()
        }
        Timer::Restart
        | Timer::Flush { .. }
        | Timer::Start { .. }
        | Timer::Promote { .. }
        | Timer::GoesOn { .. }
        | Timer::Lease(_) => return Err(timer),
    };
    Ok(woken)
}

/// Return the name of `client` in the trace.
fn who(client: usize) -> String {
    if is_link(client) {
        format!("the link of {}", pair::name(client - LINKS))
    } else {
        format!("c{client}")
    }
}

/// Cut `client` from the server for `length`. A cut of more than the bound
/// of `zoe_client::liveness` also breaks its connections at that bound, as
/// the system does, unless the cut is `silent`: something between the two
/// ends then keeps their connections open.
pub(crate) fn cut(state: &mut State, client: usize, length: Duration, silent: bool) {
    let until = state.now + length;
    let until = state
        .partitioned(client)
        .map_or(until, |end| end.max(until));
    state.partitions.insert(client, until);
    state.trace(format!(
        "net cuts {} for {} ms{}",
        who(client),
        length.as_millis(),
        if silent { ", and tells nobody" } else { "" }
    ));
    state.at(until, Timer::Heal { client });
    if length > BOUND && !silent {
        let conns = state.conns.iter();
        let open = conns.filter(|(_, conn)| conn.client == client && conn.open());
        for conn in open.map(|(id, _)| *id).collect::<Vec<_>>() {
            state.after(BOUND, Timer::Reset { conn });
        }
    }
}

/// Return the time when a frame that a connection of `client` sends now
/// arrives, after `latency`. A frame of a client that a partition cuts
/// arrives after the partition ends.
fn arrival(state: &State, client: usize, latency: Duration) -> Duration {
    let at = state.now + latency;
    match state.partitioned(client) {
        Some(until) => at.max(until + latency),
        None => at,
    }
}

/// Start the faults that the plan puts at the frame `frame`.
fn start_faults(state: &mut State, frame: u64) {
    for fault in state.fault_plan.remove(&frame).unwrap_or_default() {
        match fault {
            NetFault::Partition => partition(state),
            NetFault::Close => close(state),
        }
    }
}

/// Cut one client, chosen by the seed, from the server for a time.
fn partition(state: &mut State) {
    let clients = state.clients.max(1) as u64;
    let client = state.rng.below(clients) as usize;
    let length = state.rng.between(PARTITION.0, PARTITION.1);
    let until = state.now + length;
    let until = state
        .partitioned(client)
        .map_or(until, |end| end.max(until));
    state.partitions.insert(client, until);
    state.trace(format!(
        "net cuts c{client} from the server for {} ms",
        (until - state.now).as_millis()
    ));
    state.at(until, Timer::Heal { client });
}

/// Close one open connection, chosen by the seed.
fn close(state: &mut State) {
    let open: Vec<u64> = state
        .conns
        .iter()
        .filter(|(_, conn)| conn.open())
        .map(|(id, _)| *id)
        .collect();
    if open.is_empty() {
        return;
    }
    let id = open[state.rng.below(open.len() as u64) as usize];
    let now = state.now;
    let latency = state.latency();
    let Some(conn) = state.conns.get_mut(&id) else {
        return;
    };
    conn.closed = true;
    let name = conn.ends.0.clone();
    let writers = [conn.to_client.writer.take(), conn.to_server.writer.take()];
    let mut ends = Vec::new();
    for to_client in [true, false] {
        let pipe = conn.pipe(to_client);
        let at = (now + latency).max(pipe.last);
        pipe.last = at;
        ends.push((at, to_client));
    }
    for (at, to_client) in ends {
        state.at(
            at,
            Timer::Eof {
                conn: id,
                to_client,
            },
        );
    }
    for writer in writers.into_iter().flatten() {
        state.at(now, Timer::Wake(writer));
    }
    state.trace(format!("net closes connection {id} of {name}"));
}

/// One end of a connection.
#[derive(Clone)]
pub(crate) struct SimStream {
    pub(crate) shared: Arc<Shared>,
    pub(crate) conn: u64,
    pub(crate) client_side: bool,
}

impl SimStream {
    /// Send `bytes` to the other end, after a delay. A lost frame breaks
    /// the connection at the time that it would arrive.
    fn send(&self, state: &mut State, bytes: Vec<u8>) {
        let to_client = !self.client_side;
        let Some(conn) = state.conns.get_mut(&self.conn) else {
            return;
        };
        let client = conn.client;
        let (dialer, server) = conn.ends.clone();
        let admin = conn.admin;
        // The bytes of the admin port are not frames: they count for no
        // fault of the plan.
        let names = if admin {
            Vec::new()
        } else {
            conn.pipe(to_client).frames(&bytes)
        };
        let (from, to) = if to_client {
            (&server, &dialer)
        } else {
            (&dialer, &server)
        };
        if admin {
            let lines = bytes.iter().filter(|&&byte| byte == b'\n').count();
            state.trace(format!(
                "net {from}>{to} admin {} bytes, {lines} line ends",
                bytes.len()
            ));
        }
        let mut planned = Vec::new();
        for name in names {
            state.frames += 1;
            planned.push(state.frames);
            state.trace(format!("net {from}>{to} {name}"));
        }
        let latency = state.latency_of(client);
        let lost = {
            let loss = if state.pair.has_word() {
                0.0
            } else {
                state.faults.loss
            };
            state.rng.chance(loss)
        };
        let arrives = arrival(state, client, latency);
        let Some(conn) = state.conns.get_mut(&self.conn) else {
            return;
        };
        let pipe = conn.pipe(to_client);
        let at = arrives.max(pipe.last);
        pipe.last = at;
        let timer = if lost {
            state.trace(format!(
                "net loses a frame of connection {} of {dialer}",
                self.conn
            ));
            Timer::Reset { conn: self.conn }
        } else {
            Timer::Deliver {
                conn: self.conn,
                to_client,
                bytes,
            }
        };
        state.at(at, timer);
        for frame in planned {
            start_faults(state, frame);
        }
    }
}

impl AsyncRead for SimStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut state = self.shared.lock();
        let Some(conn) = state.conns.get_mut(&self.conn) else {
            return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
        };
        if conn.reset {
            return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
        }
        let pipe = conn.pipe(self.client_side);
        if !pipe.buf.is_empty() {
            let n = pipe.buf.len().min(buf.remaining());
            let bytes: Vec<u8> = pipe.buf.drain(..n).collect();
            buf.put_slice(&bytes);
            pipe.held = pipe.held.saturating_sub(n);
            if let Some(writer) = pipe.writer.take() {
                writer.wake();
            }
            return Poll::Ready(Ok(()));
        }
        if pipe.eof {
            return Poll::Ready(Ok(()));
        }
        pipe.reader = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl AsyncWrite for SimStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut state = self.shared.lock();
        let mut n = buf.len();
        match state.conns.get_mut(&self.conn) {
            Some(conn) if conn.reset => {
                return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
            }
            Some(conn) if conn.closed => {
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            Some(conn) if is_link(conn.client) => {
                let pipe = conn.pipe(!self.client_side);
                n = n.min(WINDOW.saturating_sub(pipe.held));
                if n == 0 && !buf.is_empty() {
                    pipe.writer = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                pipe.held += n;
            }
            Some(_) => {}
            None => return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into())),
        }
        self.send(&mut state, buf[..n].to_vec());
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.end();
        Poll::Ready(Ok(()))
    }
}

impl SimStream {
    /// End the direction that this end writes, after the bytes in flight.
    fn end(&self) {
        let mut state = self.shared.lock();
        let Some(client) = state.conns.get(&self.conn).map(|conn| conn.client) else {
            return;
        };
        let latency = state.latency_of(client);
        self.end_after(&mut state, client, latency);
    }

    /// End the direction that this end writes, `latency` after now and after
    /// the bytes in flight.
    fn end_after(&self, state: &mut State, client: usize, latency: Duration) {
        let to_client = !self.client_side;
        let arrives = arrival(state, client, latency);
        if let Some(conn) = state.conns.get_mut(&self.conn) {
            let pipe = conn.pipe(to_client);
            let at = arrives.max(pipe.last);
            pipe.last = at;
            state.at(
                at,
                Timer::Eof {
                    conn: self.conn,
                    to_client,
                },
            );
        }
    }
}

/// One end of a connection of the link. Its drop closes that side of the
/// connection, as the drop of a socket does. A process that dies closes
/// nothing here: the driver breaks its connections.
pub(crate) struct LinkStream(SimStream);

impl AsyncRead for LinkStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for LinkStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.end();
        Poll::Ready(Ok(()))
    }
}

impl Drop for LinkStream {
    fn drop(&mut self) {
        if !killed() {
            self.0.end();
        }
    }
}

/// Closes the connection of a client at its drop, as the drop of the socket
/// does. A server that stops drops the socket of a client that did not
/// register yet, and writes nothing. A process that dies closes nothing
/// here: the driver breaks its connections.
struct Closes(SimStream);

impl Drop for Closes {
    fn drop(&mut self) {
        if killed() {
            return;
        }
        let mut state = self.0.shared.lock();
        if let Some(client) = state.conns.get(&self.0.conn).map(|conn| conn.client) {
            self.0.end_after(&mut state, client, Duration::ZERO);
        }
    }
}

/// Connect `client` to the server. The server gets a connection task of
/// its current generation, as an accept gives it.
pub(crate) async fn connect(shared: &Arc<Shared>, client: usize) -> io::Result<SimStream> {
    connect_to(shared, client, false).await
}

/// Connect `client` to the admin port of the server. The server gets a
/// task of its current generation that serves the connection, as the
/// admin port starts it.
pub(crate) async fn connect_admin(shared: &Arc<Shared>, client: usize) -> io::Result<SimStream> {
    connect_to(shared, client, true).await
}

/// Wait for the way to a server and back, as a connect of `client` does.
/// Fail after `CONNECT_TIMEOUT` when a partition cuts `client`, whose name
/// is `name`.
async fn reach(shared: &Arc<Shared>, client: usize, name: &str) -> io::Result<()> {
    let delay = shared.lock().latency_of(client);
    sleep(shared, delay).await;
    let cut = {
        let state = shared.lock();
        state.partitioned(client).map(|until| until - state.now)
    };
    if let Some(left) = cut {
        sleep(shared, left.min(CONNECT_TIMEOUT)).await;
        shared.lock().trace(format!("{name} connect times out"));
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(())
}

/// Trace that a connect of `name` finds no port, and return its error.
fn refused(state: &mut State, name: &str) -> io::Error {
    state.trace(format!("{name} connect refused"));
    io::ErrorKind::ConnectionRefused.into()
}

/// Return the two ends of the connection `conn`: the one of the side that
/// connected, and the one of the server.
fn ends(shared: &Arc<Shared>, conn: u64) -> (SimStream, SimStream) {
    let end = |client_side| SimStream {
        shared: Arc::clone(shared),
        conn,
        client_side,
    };
    (end(true), end(false))
}

/// Connect `client` to the ZEO port of the server, or to its admin port
/// when `admin` is true.
async fn connect_to(shared: &Arc<Shared>, client: usize, admin: bool) -> io::Result<SimStream> {
    let name = format!("c{client}");
    reach(shared, client, &name).await?;
    let mut state = shared.lock();
    let served = match (&state.server.storages, &state.server.health) {
        (Some(storages), Some(health)) if state.server.up => {
            (Arc::clone(storages), Arc::clone(health))
        }
        _ => return Err(refused(&mut state, &name)),
    };
    let generation = state.server.generation;
    let names = (name.clone(), "s".to_owned());
    let conn = state.new_conn(Conn::new(client, names, generation, admin));
    let port = if admin { " to the admin port" } else { "" };
    state.trace(format!("{name} connects{port}: connection {conn}"));
    let (near, far) = ends(shared, conn);
    let (storages, health) = served;
    let task = if admin {
        server::accept_admin(shared, client, conn, generation, far, health)
    } else {
        let closing = Closing::never();
        server::accept(shared, client, conn, generation, far, storages, closing)
    };
    state.spawn(&shared.ready, Owner::Server(generation), task);
    Ok(near)
}

/// Connect `client` to the ZEO port of the server `node` of a pair. A
/// server that does not serve it refuses the connection.
pub(crate) async fn connect_node(
    shared: &Arc<Shared>,
    client: usize,
    node: usize,
) -> io::Result<SimStream> {
    let name = format!("c{client}");
    reach(shared, client, &name).await?;
    let mut state = shared.lock();
    let Some((generation, storages, closing)) = state.pair.zeo_port(client, node) else {
        return Err(refused(&mut state, &name));
    };
    let names = (name.clone(), pair::name(node));
    let conn = state.new_conn(Conn::new(client, names, generation, false));
    let to = pair::name(node);
    state.trace(format!("{name} connects to {to}: connection {conn}"));
    let (near, far) = ends(shared, conn);
    let closes = Closes(far.clone());
    let serve = server::accept(shared, client, conn, generation, far, storages, closing);
    let task = Box::pin(async move {
        let _closes = closes;
        serve.await;
    });
    state.spawn(&shared.ready, Owner::Server(generation), task);
    Ok(near)
}

/// Connect the process `dialer` of the server `from` of a pair to the
/// replication port of the server `node`.
pub(crate) async fn connect_link(
    shared: &Arc<Shared>,
    (from, dialer): (usize, u32),
    node: usize,
) -> io::Result<LinkStream> {
    let name = pair::name(from);
    reach(shared, link(from), &name).await?;
    let mut state = shared.lock();
    let Some((generation, port)) = state.pair.replication_port(node) else {
        return Err(refused(&mut state, &name));
    };
    let names = (name.clone(), pair::name(node));
    let mut conn = Conn::new(link(from), names, generation, false);
    conn.dialer = Some(dialer);
    let conn = state.new_conn(conn);
    let to = pair::name(node);
    state.trace(format!(
        "{name} connects to its peer {to}: connection {conn}"
    ));
    let (near, far) = ends(shared, conn);
    let now = state.clock_of(generation);
    let peer = (name, LinkStream(far));
    let task = server::accept_link(shared, conn, generation, now, peer, port);
    state.spawn(&shared.ready, Owner::Server(generation), task);
    Ok(LinkStream(near))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(payload: &[u8]) -> Vec<u8> {
        crate::protocol::frame::encode(payload).unwrap()
    }

    fn message(id: i64, flags: i64, method: &str) -> Vec<u8> {
        let message = Value::Array(vec![
            Value::from(id),
            Value::from(flags),
            Value::from(method),
            Value::Array(Vec::new()),
        ]);
        let mut bytes = Vec::new();
        rmpv::encode::write_value(&mut bytes, &message).unwrap();
        bytes
    }

    #[test]
    fn the_trace_names_each_frame_that_the_bytes_complete() {
        let mut pipe = Pipe::default();
        let bytes = [
            frame(b"M5"),
            frame(&message(1, 0, "register")),
            frame(&message(-1, 0, ".reply")),
            frame(&message(2, 2, ".reply")),
        ]
        .concat();
        // The bytes come in two writes that cut a frame.
        let (first, second) = bytes.split_at(9);
        assert_eq!(pipe.frames(first), ["M5"]);
        assert_eq!(
            pipe.frames(second),
            ["register", "heartbeat", ".reply error"]
        );
        assert!(pipe.framing.is_empty());
        assert_eq!(pipe.frames, 4);
        assert_eq!(name(&[0xff, 0x00, 0x01]), "?");
    }

    #[test]
    fn the_trace_names_the_messages_of_the_link() {
        let framed = |message: Value| {
            let mut payload = Vec::new();
            rmpv::encode::write_value(&mut payload, &message).unwrap();
            let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
            [&length[..], &payload].concat()
        };
        let confirm = framed(Value::Array(vec!["confirm".into(), 7.into()]));
        let beat = Value::Array(vec!["beat".into(), Value::Binary(vec![0; 8])]);
        let beat = framed(Value::Array(vec![3.into(), beat]));
        let mut pipe = Pipe::default();
        assert_eq!(pipe.frames(&[confirm, beat].concat()), ["confirm", "beat"]);
    }
}
