//! The reader side of the stream: the connection to the replication port of
//! a leader, its `hello` and `welcome`, and the parts that follow.
//!
//! The leader sends a `beat` each second, also while it waits for a pack or
//! for a read of its store. So a leader that sends no byte for `SILENCE` is
//! gone, and the read fails.
//!
//! `connect` makes the stream of bytes of production. The rest reaches the
//! time only through `Runtime`, and takes a stream of bytes.
//!
//! A message has no bound of its own below the longest frame, because a
//! record is always whole. Its buffer grows as its bytes come.

use std::io;
use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::time::timeout;
use zoe_client::runtime::{Stream, Tokio as Network};
use zoe_client::{Endpoint, Tls, TlsOptions};
use zoe_core::{Commit, Item, Oid, Streamed, Tid};
use zoe_wire::frame::{self, RESERVE};

use super::message::{
    Follows, FromLeader, FromReader, Head, Hello, OLDEST, Refusal, VERSION, Welcome,
};
use crate::runtime::{Runtime, Tokio};

/// The longest time of a connection of a backup to one address, with its TLS
/// handshake.
const CONNECT: Duration = Duration::from_secs(30);

/// The longest time of a connection of a server to one address of its peer,
/// with its TLS handshake. After a break of the network, a try can hang. The
/// leader goes alone meanwhile, so the next try must come before that.
pub(super) const TRY: Duration = Duration::from_secs(3);

/// The longest time without a byte of the leader, and the longest write to
/// it.
const SILENCE: Duration = Duration::from_secs(60);

/// A part of a stream.
#[derive(Debug, PartialEq)]
pub(crate) enum Part {
    /// A part of a blob, before its transaction or its kept revision.
    Blob {
        oid: Oid,
        tid: Tid,
        offset: u64,
        bytes: Vec<u8>,
    },
    /// Another part of the stream. A transaction is whole.
    Streamed(Streamed),
    /// The last published tid of the leader.
    Beat(Tid),
    /// The leader gave the lead away. Its store ends at this tid.
    Yours(Tid),
    /// The leader keeps the lead, for this reason.
    Stays(String),
}

/// Return where to connect for `address`, a `HOST:PORT`: each address that
/// the host resolves to, with TLS as `tls` gives it. The certificate of the
/// server must be valid for the host. The call reads files and blocks.
pub(crate) fn endpoints(address: &str, tls: Option<&TlsOptions>) -> Result<Vec<Endpoint>, String> {
    let endpoints = address
        .to_socket_addrs()
        .map_err(|error| format!("the address does not resolve: {error}"))?
        .map(Endpoint::new);
    let Some(tls) = tls else {
        return Ok(endpoints.collect());
    };
    let tls = Tls::load(tls)?;
    let host = address.rsplit_once(':').map_or(address, |(host, _)| host);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    endpoints
        .map(|endpoint| endpoint.tls(tls.clone(), host))
        .collect::<Result<_, _>>()
        .map_err(|error| error.to_string())
}

/// Connect to the first of `endpoints` that takes the connection, with its
/// TLS handshake, within `limit` for each of them.
///
/// The endpoints are the addresses of one server. A name such as
/// `localhost` can resolve to an IPv6 and an IPv4 address, and the server
/// listens on one of them only.
pub(crate) async fn connect(
    endpoints: &[Endpoint],
    limit: Duration,
) -> Result<Box<dyn Stream>, String> {
    let mut failed = "the server has no address".to_owned();
    for endpoint in endpoints {
        failed = match timeout(limit, endpoint.connect(&Network)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(error)) => format!("cannot connect: {error}"),
            Err(_) => format!("the connection took more than {} seconds", limit.as_secs()),
        };
    }
    Err(failed)
}

/// Wait for `work`, at most `SILENCE`. Return `None` when it takes longer.
async fn within<T>(runtime: &dyn Runtime, work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        output = work => Some(output),
        () = runtime.sleep(SILENCE) => None,
    }
}

/// An open stream of a leader.
pub(crate) struct Reader {
    stream: ReadHalf<Box<dyn Stream>>,
    runtime: Arc<dyn Runtime>,
    /// The number of the last message.
    number: u64,
}

/// The way back to the leader: what a standby confirms.
pub(crate) struct Confirms {
    stream: WriteHalf<Box<dyn Stream>>,
    runtime: Arc<dyn Runtime>,
}

impl Confirms {
    /// Tell the leader that the store holds, with a sync, each message up
    /// to `number`.
    pub(crate) async fn confirm(&mut self, number: u64) -> Result<(), String> {
        self.send(FromReader::Confirm(number)).await
    }

    /// Ask the leader for the lead.
    pub(crate) async fn lead(&mut self) -> Result<(), String> {
        self.send(FromReader::Lead).await
    }

    async fn send(&mut self, message: FromReader) -> Result<(), String> {
        let frame = message.frame().map_err(|error| error.to_string())?;
        let sent = async {
            self.stream.write_all(&frame).await?;
            self.stream.flush().await
        };
        match within(&*self.runtime, sent).await {
            Some(sent) => sent.map_err(|error| closed(&error)),
            None => Err("the server does not read".to_owned()),
        }
    }
}

/// Return `welcome` unless it refuses the reader. The error gives the text
/// of the refusal.
fn accepted(welcome: Welcome) -> Result<Welcome, String> {
    match welcome.follows {
        Follows::Refused(refusal) => Err(refused(&refusal)),
        _ => Ok(welcome),
    }
}

/// Return the text of `refusal` for a person.
pub(super) fn refused(refusal: &Refusal) -> String {
    format!("the server refuses the stream: {}", refusal.text)
}

impl Reader {
    /// Connect to the server that has the addresses `endpoints`, and start
    /// the stream as `start` does, for a reader that confirms nothing. A
    /// `welcome` that refuses the reader is an error.
    pub(crate) async fn open(
        endpoints: &[Endpoint],
        hello: Hello,
    ) -> Result<(Self, Welcome), String> {
        let stream = connect(endpoints, CONNECT).await?;
        let (reader, _, welcome) = Self::start(stream, hello, Arc::new(Tokio)).await?;
        Ok((reader, accepted(welcome)?))
    }

    /// Send `hello` on `stream` and return the stream with its `welcome`,
    /// also one that refuses the reader. A version of the stream that this
    /// build does not read is an error.
    pub(crate) async fn start(
        stream: Box<dyn Stream>,
        hello: Hello,
        runtime: Arc<dyn Runtime>,
    ) -> Result<(Self, Confirms, Welcome), String> {
        let (read, write) = tokio::io::split(stream);
        let mut confirms = Confirms {
            stream: write,
            runtime: Arc::clone(&runtime),
        };
        let mut reader = Self {
            stream: read,
            runtime,
            number: 0,
        };
        confirms.send(FromReader::Hello(hello)).await?;
        let welcome = match reader.message().await? {
            FromLeader::Welcome(welcome) => welcome,
            _ => return Err("the server sent no welcome".to_owned()),
        };
        let refuses = matches!(welcome.follows, Follows::Refused(_));
        if !refuses && !(OLDEST..=VERSION).contains(&welcome.version) {
            return Err(format!(
                "the server speaks the version {} of the stream, and this build reads the \
                 versions {OLDEST} to {VERSION}",
                welcome.version
            ));
        }
        Ok((reader, confirms, welcome))
    }

    /// The number of the last message, which a standby confirms.
    pub(crate) fn number(&self) -> u64 {
        self.number
    }

    /// Return the next part of the stream.
    pub(crate) async fn next(&mut self) -> Result<Part, String> {
        Ok(match self.numbered().await? {
            FromLeader::Transaction {
                tid,
                head: Some(head),
                items,
                last,
            } => {
                let commit = self.commit(tid, head, items, last).await?;
                Part::Streamed(Streamed::Commit(commit))
            }
            FromLeader::Blob {
                oid,
                tid,
                offset,
                bytes,
            } => Part::Blob {
                oid,
                tid,
                offset,
                bytes,
            },
            FromLeader::Sequence { name, end } => Part::Streamed(Streamed::Sequence { name, end }),
            FromLeader::Rows(rows) => Part::Streamed(Streamed::Rows(rows)),
            FromLeader::Packed { tid, garbage } => {
                Part::Streamed(Streamed::Packed { tid, garbage })
            }
            FromLeader::Beat(last) => Part::Beat(last),
            FromLeader::Yours(last) => Part::Yours(last),
            FromLeader::Stays(reason) => Part::Stays(reason),
            FromLeader::Welcome(_) => return Err("the server sent a second welcome".to_owned()),
            _ => return Err("a part of a transaction has no first part".to_owned()),
        })
    }

    /// Return the transaction `tid`, whose first part has `head` and
    /// `items`, with the items of the parts that follow until `last`.
    async fn commit(
        &mut self,
        tid: Tid,
        head: Head,
        mut items: Vec<Item>,
        mut last: bool,
    ) -> Result<Commit, String> {
        while !last {
            match self.message().await? {
                FromLeader::Transaction {
                    tid: same,
                    head: None,
                    items: more,
                    last: ends,
                } if same == tid => {
                    items.extend(more);
                    last = ends;
                }
                _ => return Err("a transaction ends before its last part".to_owned()),
            }
        }
        Ok(Commit {
            tid,
            user: head.user,
            description: head.description,
            extension: head.extension,
            items,
        })
    }

    /// Return the next message that is no `beat`.
    async fn message(&mut self) -> Result<FromLeader, String> {
        loop {
            let message = self.numbered().await?;
            if !matches!(message, FromLeader::Beat(_)) {
                return Ok(message);
            }
        }
    }

    /// Return the next message, and check its number.
    async fn numbered(&mut self) -> Result<FromLeader, String> {
        let payload = self.frame().await?;
        let (number, message) = FromLeader::decode(&payload)
            .map_err(|error| format!("the server sent a bad message: {error}"))?;
        if number != self.number + 1 {
            return Err(format!(
                "the server sent the message {number} after the message {}",
                self.number
            ));
        }
        self.number = number;
        Ok(message)
    }

    /// Read the payload of the next frame.
    async fn frame(&mut self) -> Result<Vec<u8>, String> {
        let mut head = Vec::with_capacity(4);
        self.fill(&mut head, 4).await?;
        // `fill` read 4 bytes.
        let len = frame::length([head[0], head[1], head[2], head[3]]) as usize;
        let mut payload = Vec::with_capacity(len.min(RESERVE));
        self.fill(&mut payload, len).await?;
        Ok(payload)
    }

    /// Read bytes into `out` until it holds `len` bytes.
    async fn fill(&mut self, out: &mut Vec<u8>, len: usize) -> Result<(), String> {
        while out.len() < len {
            let mut rest = (&mut self.stream).take((len - out.len()) as u64);
            match within(&*self.runtime, rest.read_buf(out)).await {
                Some(Ok(0)) => return Err(closed(&io::ErrorKind::UnexpectedEof.into())),
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(closed(&error)),
                None => {
                    return Err(format!(
                        "the server sent nothing for {} seconds",
                        SILENCE.as_secs()
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Return the text of a connection that ended with `error`.
fn closed(error: &io::Error) -> String {
    match error.kind() {
        io::ErrorKind::UnexpectedEof => "the server closed the connection before the end of the \
                                         stream: its log gives the reason"
            .to_owned(),
        _ => format!("the connection to the server failed: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn a_reader_tries_each_address_of_the_server() {
        let bind = || TcpListener::bind("127.0.0.1:0").unwrap();
        let nobody = bind().local_addr().unwrap();
        let server = bind();
        let endpoints = [nobody, server.local_addr().unwrap()].map(Endpoint::new);
        // The server closes the connection, so the open fails after the
        // connection and not in it.
        let closes = std::thread::spawn(move || drop(server.accept().unwrap()));
        let hello = Hello {
            version: VERSION,
            format: String::new(),
            storage: "1".to_owned(),
            identity: None,
            term: 0,
            last: Tid::ZERO,
            standby: false,
            asks: false,
        };
        let error = Reader::open(&endpoints, hello).await.err().unwrap();
        assert!(!error.starts_with("cannot connect"), "{error}");
        closes.join().unwrap();
    }
}
