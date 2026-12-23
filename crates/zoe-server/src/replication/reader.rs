//! The reader side of the stream: the connection to the replication port of
//! a leader, its `hello` and `welcome`, and the parts that follow.
//!
//! The leader sends a `beat` each second, also while it waits for a pack or
//! for a read of its store. So a leader that sends no byte for `SILENCE` is
//! gone, and the read fails.
//!
//! A message has no bound of its own below the longest frame, because a
//! record is always whole. Its buffer grows as its bytes come.

use std::io;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;
use zoe_client::Endpoint;
use zoe_client::runtime::{Stream, Tokio};
use zoe_core::{Commit, Item, Oid, Rows, Tid};
use zoe_wire::frame::{self, RESERVE};

use super::message::{Follows, FromLeader, FromReader, Head, Hello, OLDEST, VERSION, Welcome};

/// The longest time of the connection and of its TLS handshake.
const CONNECT: Duration = Duration::from_secs(30);

/// The longest time without a byte of the leader.
const SILENCE: Duration = Duration::from_secs(60);

/// A part of a stream. A transaction is whole.
#[derive(Debug, PartialEq)]
pub(crate) enum Part {
    /// A part of a blob, before its transaction or its kept revision.
    Blob {
        oid: Oid,
        tid: Tid,
        offset: u64,
        bytes: Vec<u8>,
    },
    Commit(Commit),
    Sequence {
        name: String,
        end: u64,
    },
    Rows(Rows),
    /// A pack of the leader ended.
    Packed,
}

/// Open the connection to `endpoint`, with its TLS handshake.
async fn connect(endpoint: &Endpoint) -> Result<Box<dyn Stream>, String> {
    match timeout(CONNECT, endpoint.connect(&Tokio)).await {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(error)) => Err(format!("cannot connect: {error}")),
        Err(_) => Err(format!(
            "the connection took more than {} seconds",
            CONNECT.as_secs()
        )),
    }
}

/// An open stream of a leader.
pub(crate) struct Reader {
    stream: Box<dyn Stream>,
    /// The number of the last message.
    number: u64,
}

impl Reader {
    /// Connect to the first of `endpoints` that takes the connection, send
    /// `hello` and return the stream with its `welcome`. A `welcome` that
    /// refuses the reader is an error, and so is a version of the stream
    /// that this build does not read.
    ///
    /// The endpoints are the addresses of one server. A name such as
    /// `localhost` can resolve to an IPv6 and an IPv4 address, and the
    /// server listens on one of them only.
    pub(crate) async fn open(
        endpoints: &[Endpoint],
        hello: Hello,
    ) -> Result<(Self, Welcome), String> {
        let mut stream = Err("the server has no address".to_owned());
        for endpoint in endpoints {
            stream = connect(endpoint).await;
            if stream.is_ok() {
                break;
            }
        }
        let mut reader = Self {
            stream: stream?,
            number: 0,
        };
        let hello = FromReader::Hello(hello)
            .frame()
            .map_err(|error| error.to_string())?;
        let sent = async {
            reader.stream.write_all(&hello).await?;
            reader.stream.flush().await
        };
        sent.await.map_err(|error| closed(&error))?;
        let welcome = match reader.message().await? {
            FromLeader::Welcome(welcome) => welcome,
            _ => return Err("the server sent no welcome".to_owned()),
        };
        if let Follows::Refused(refusal) = welcome.follows {
            return Err(format!("the server refuses the stream: {}", refusal.text));
        }
        if !(OLDEST..=VERSION).contains(&welcome.version) {
            return Err(format!(
                "the server speaks the version {} of the stream, and this build reads the \
                 versions {OLDEST} to {VERSION}",
                welcome.version
            ));
        }
        Ok((reader, welcome))
    }

    /// Return the next part of the stream.
    pub(crate) async fn next(&mut self) -> Result<Part, String> {
        Ok(match self.message().await? {
            FromLeader::Transaction {
                tid,
                head: Some(head),
                items,
                last,
            } => Part::Commit(self.commit(tid, head, items, last).await?),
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
            FromLeader::Sequence { name, end } => Part::Sequence { name, end },
            FromLeader::Rows(rows) => Part::Rows(rows),
            FromLeader::Packed { .. } => Part::Packed,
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

    /// Return the next message that is no `beat`, and check its number.
    async fn message(&mut self) -> Result<FromLeader, String> {
        loop {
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
            if !matches!(message, FromLeader::Beat(_)) {
                return Ok(message);
            }
        }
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
            match timeout(SILENCE, rest.read_buf(out)).await {
                Ok(Ok(0)) => return Err(closed(&io::ErrorKind::UnexpectedEof.into())),
                Ok(Ok(_)) => {}
                Ok(Err(error)) => return Err(closed(&error)),
                Err(_) => {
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
        };
        let error = Reader::open(&endpoints, hello).await.err().unwrap();
        assert!(!error.starts_with("cannot connect"), "{error}");
        closes.join().unwrap();
    }
}
