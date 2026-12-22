//! A blocking client of the admin port of `zoe serve`: the probes,
//! `/metrics`, `/feed` and the calls under `/admin/` (ADR 0062).
//!
//! `zoe feed`, `zoe admin`, the tail of `zoe mcp`, Loupe and `zoe-bench`
//! use it, so a rule of the port has one place on their side. [`call`]
//! sends one request, and gives the status and the body of its reply.
//! [`Connection`] gives the same steps one by one, for a stream of
//! `/feed`: the connect, the request with the head of its reply
//! ([`Reply`]), then the lines ([`Lines`]). A [`Stop`] ends each of these
//! waits from another thread, but not the connect.
//!
//! The module is not a part of the ZEO client. It runs on `std::net` in
//! the thread of its caller. It has no runtime, no task and no TLS, as the
//! port has none.
//!
//! The bounds: 10 seconds for the connect to each address and for the
//! write of a request, the `wait` of the request for each read of its
//! reply, and 60 seconds without a byte of a stream. A head holds at most
//! 64 KiB, a body 64 MiB and a line 1 GiB.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::time::Duration;

/// The longest wait for the head of a stream of `/feed`.
pub const HEAD_WAIT: Duration = Duration::from_secs(10);

/// The longest time of the connect to one address, and of the write of a
/// request.
const CONNECT_WAIT: Duration = Duration::from_secs(10);

/// The longest time without a byte of a stream. The server sends an empty
/// line after 15 seconds without a message.
const QUIET: Duration = Duration::from_secs(60);

/// The most bytes of the head of a reply, and of the body of a refusal.
const MAX_HEAD: u64 = 64 * 1024;

/// The most bytes of a body.
const MAX_BODY: u64 = 64 * 1024 * 1024;

/// The most bytes of a line of a stream. A line names each object of its
/// transaction, so a large transaction gives a long line.
const MAX_LINE: u64 = 1024 * 1024 * 1024;

/// A request that failed before its reply was whole.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// No address of the admin address took the connect.
    #[error("{message}")]
    Connect {
        /// The admin address, and the failure of its last address.
        message: String,
        /// The failure of the last address.
        source: io::Error,
    },

    /// The request did not go out.
    #[error("the request does not go out: {0}")]
    Send(io::Error),

    /// A read of the head failed, or gave no byte for the wait of the
    /// request.
    #[error("the reply does not read: {0}")]
    ReadHead(io::Error),

    /// The head is not a head of HTTP, is cut, or is over its bound.
    #[error("{0}")]
    Head(String),

    /// A read of the body failed, or gave no byte for the wait of the
    /// request.
    #[error("{0}")]
    ReadBody(io::Error),

    /// The body is shorter than its `Content-Length`, or over its bound.
    #[error("{0}")]
    Body(String),
}

impl From<Error> for io::Error {
    fn from(error: Error) -> Self {
        match error {
            Error::Connect { source, .. } => source,
            Error::Send(source) | Error::ReadHead(source) | Error::ReadBody(source) => source,
            Error::Head(_) | Error::Body(_) => io::Error::new(io::ErrorKind::InvalidData, error),
        }
    }
}

/// A request of the admin port. It has no body.
#[derive(Clone, Copy, Debug)]
pub struct Request<'a> {
    /// The method: `GET` or `POST`.
    pub method: &'a str,
    /// The path and the query. The values of the query are in the form
    /// encoding ([`form_encode`]).
    pub target: &'a str,
    /// The value of the header `Host`. On a loopback address, the port
    /// refuses each value that is not the name of a loopback address or
    /// `zoe` (ADR 0062, the third amendment).
    pub host: &'a str,
    /// The longest wait for each read of the reply, or `None` to wait
    /// without a bound.
    pub wait: Option<Duration>,
}

/// Send `request` to the admin port `admin`, `HOST:PORT`. Return the
/// status and the body of the reply.
pub fn call(admin: &str, request: &Request<'_>) -> Result<(u16, Vec<u8>), Error> {
    let reply = Connection::open(admin)?.send(request)?;
    Ok((reply.status, reply.body()?))
}

/// Return `text` in the form encoding of a query: each byte that is not a
/// letter, a digit or one of `-._~` as `%XX`.
pub fn form_encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// A connection to the admin port, before its request.
pub struct Connection {
    stream: TcpStream,
}

impl Connection {
    /// Connect to the first address of `admin`, `HOST:PORT`, that takes
    /// the connect. A name such as `localhost` can resolve to an IPv6 and
    /// an IPv4 address, and the server listens on one of them only.
    pub fn open(admin: &str) -> Result<Self, Error> {
        let addresses = admin.to_socket_addrs().map_err(|source| Error::Connect {
            message: format!("{admin}: the address does not resolve: {source}"),
            source,
        })?;
        let mut failure = Error::Connect {
            message: format!("{admin}: the address does not resolve"),
            source: io::ErrorKind::NotFound.into(),
        };
        for address in addresses {
            match TcpStream::connect_timeout(&address, CONNECT_WAIT) {
                Ok(stream) => {
                    stream
                        .set_write_timeout(Some(CONNECT_WAIT))
                        .map_err(|source| Error::Connect {
                            message: format!("{admin}: {source}"),
                            source,
                        })?;
                    return Ok(Self { stream });
                }
                Err(source) => {
                    failure = Error::Connect {
                        message: format!("{admin}: the connect to {address} failed: {source}"),
                        source,
                    };
                }
            }
        }
        Err(failure)
    }

    /// Return a handle that ends the connection from another thread. It
    /// also ends the write of the request and the read of the reply.
    pub fn stop_handle(&self) -> io::Result<Stop> {
        self.stream.try_clone().map(Stop)
    }

    /// Send `request`, and read the head of its reply.
    pub fn send(mut self, request: &Request<'_>) -> Result<Reply, Error> {
        let Request {
            method,
            target,
            host,
            wait,
        } = request;
        self.stream.set_read_timeout(*wait).map_err(Error::Send)?;
        let length = if *method == "POST" {
            "Content-Length: 0\r\n"
        } else {
            ""
        };
        let head = format!(
            "{method} {target} HTTP/1.1\r\nHost: {host}\r\n{length}Connection: close\r\n\r\n"
        );
        self.stream
            .write_all(head.as_bytes())
            .map_err(Error::Send)?;
        Reply::read(BufReader::new(self.stream))
    }
}

/// A handle that ends a connection from another thread.
pub struct Stop(TcpStream);

impl Stop {
    /// End the connection. A read that waits then gives the end of the
    /// stream.
    pub fn stop(&self) {
        let _ = self.0.shutdown(Shutdown::Both);
    }
}

/// The head of a reply, before its body or its lines.
pub struct Reply {
    /// The status of the reply.
    pub status: u16,
    /// The names and the values of the headers, in the order of the reply.
    headers: Vec<(String, String)>,
    reader: BufReader<TcpStream>,
}

impl Reply {
    /// Read the status line and the headers of a reply.
    fn read(mut reader: BufReader<TcpStream>) -> Result<Self, Error> {
        let mut head = reader.by_ref().take(MAX_HEAD);
        let mut line = String::new();
        head.read_line(&mut line).map_err(unread_head)?;
        let status = line
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .ok_or_else(|| Error::Head(format!("not an HTTP reply: {:?}", line.trim_end())))?;
        let mut headers = Vec::new();
        loop {
            line.clear();
            head.read_line(&mut line).map_err(unread_head)?;
            // The end of the stream or the bound of the head.
            if !line.ends_with('\n') {
                return Err(Error::Head("the head of the reply is cut".to_owned()));
            }
            let field = line.trim_end();
            if field.is_empty() {
                break;
            }
            if let Some((name, value)) = field.split_once(':') {
                headers.push((name.trim().to_owned(), value.trim().to_owned()));
            }
        }
        Ok(Self {
            status,
            headers,
            reader,
        })
    }

    /// Return the value of the header `name`, in any case, if any.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(found, _)| found.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// Return the value of the header `Content-Length`, if any.
    fn length(&self) -> Option<u64> {
        self.header("content-length")?.parse().ok()
    }

    /// Read the body, up to its `Content-Length`, or to the end of the
    /// stream without one. A shorter body is an error.
    pub fn body(self) -> Result<Vec<u8>, Error> {
        let length = self.length();
        let mut body = Vec::new();
        // One byte past the bound tells that the body is over it.
        self.reader
            .take(length.unwrap_or(u64::MAX).min(MAX_BODY + 1))
            .read_to_end(&mut body)
            .map_err(Error::ReadBody)?;
        let read = body.len() as u64;
        if read > MAX_BODY {
            return Err(Error::Body(format!(
                "the body of the reply is longer than {MAX_BODY} bytes"
            )));
        }
        match length {
            Some(length) if read < length => Err(Error::Body(format!(
                "the body of the reply is cut: {read} of {length} bytes"
            ))),
            _ => Ok(body),
        }
    }

    /// Read the body of a refusal as far as it comes, at most 64 KiB. The
    /// caller has the status, so a failed read or a cut body is no error.
    pub fn refusal(self) -> Vec<u8> {
        let bound = self.length().unwrap_or(MAX_HEAD).min(MAX_HEAD);
        let mut body = Vec::new();
        let _ = self.reader.take(bound).read_to_end(&mut body);
        body
    }

    /// Return the lines of a stream of `/feed`.
    pub fn lines(self) -> io::Result<Lines> {
        self.reader.get_ref().set_read_timeout(Some(QUIET))?;
        Ok(Lines {
            reader: self.reader,
            line: Vec::new(),
        })
    }
}

/// Return the error of a failed read of a head.
fn unread_head(error: io::Error) -> Error {
    if error.kind() == io::ErrorKind::InvalidData {
        // The bytes are not text, so they are not a head.
        return Error::Head(format!("the reply does not read: {error}"));
    }
    Error::ReadHead(error)
}

/// The lines of a stream of `/feed`.
pub struct Lines {
    reader: BufReader<TcpStream>,
    line: Vec<u8>,
}

impl Lines {
    /// Return the next line with its `\n`, after the empty lines, which are
    /// the heartbeats of the server. Return `None` at the end of the
    /// stream, after a line that the end cut, and after a [`Stop`].
    ///
    /// The call fails when no byte comes for 60 seconds, when a read fails,
    /// and when the line is over its bound.
    pub fn next_line(&mut self) -> io::Result<Option<&[u8]>> {
        loop {
            if !read_line(&mut self.reader, &mut self.line, MAX_LINE)? {
                return Ok(None);
            }
            if self.line != b"\n" {
                return Ok(Some(&self.line));
            }
        }
    }
}

/// Read the next line of `reader` into `line`, with its `\n`. Return
/// `false` when the stream ends before the end of the line. A line of more
/// than `bound` bytes is an error.
fn read_line(reader: &mut impl BufRead, line: &mut Vec<u8>, bound: u64) -> io::Result<bool> {
    line.clear();
    reader.by_ref().take(bound).read_until(b'\n', line)?;
    if line.ends_with(b"\n") {
        return Ok(true);
    }
    if line.len() as u64 == bound {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a line is longer than {bound} bytes"),
        ));
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread::{self, JoinHandle};

    use super::*;

    /// Serve one connect of an admin port: read the head of the request,
    /// then write each piece of `reply` on its own. Close the stream after
    /// the last piece, or keep it open until the client closes it when
    /// `open` is set. Return the address, and the head of the request
    /// through the thread.
    fn serve(reply: Vec<Vec<u8>>, open: bool) -> (String, JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_nodelay(true).unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") && reader.read_line(&mut head).unwrap() > 0 {}
            for piece in reply {
                // The client can close the stream before the last piece.
                if stream.write_all(&piece).is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(10));
            }
            if open {
                let _ = reader.read_to_end(&mut Vec::new());
            }
            head
        });
        (address, server)
    }

    /// Return the request `GET target` for the port `host`.
    fn get<'a>(host: &'a str, target: &'a str) -> Request<'a> {
        Request {
            method: "GET",
            target,
            host,
            wait: Some(Duration::from_secs(30)),
        }
    }

    /// Return what [`call`] gives for the reply `reply`.
    fn called(reply: &[u8]) -> Result<(u16, Vec<u8>), Error> {
        let (address, server) = serve(vec![reply.to_vec()], false);
        let called = call(&address, &get(&address, "/metrics"));
        server.join().unwrap();
        called
    }

    #[test]
    fn a_reply_gives_its_status_and_its_body() {
        let reply = b"HTTP/1.1 409 Conflict\r\nContent-Length: 2\r\n\r\n{}";
        assert_eq!(called(reply).unwrap(), (409, b"{}".to_vec()));
        // Without a length, the body ends with the stream.
        let reply = b"HTTP/1.1 200 OK\r\n\r\nzoe_syncs 1\n";
        assert_eq!(called(reply).unwrap(), (200, b"zoe_syncs 1\n".to_vec()));
        for reply in [
            &b"HTTP/1.1 200 OK\r\n"[..],
            b"HTTP/1.1 200 OK\r\nContent-Le",
            b"M5\n",
            b"\xff\xfe 200\r\n\r\n",
            b"",
        ] {
            let called = called(reply);
            assert!(matches!(called, Err(Error::Head(_))), "{called:?}");
        }
    }

    #[test]
    fn a_request_names_its_host_and_a_post_its_length() {
        let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec();
        for (method, length) in [("GET", ""), ("POST", "Content-Length: 0\r\n")] {
            let (address, server) = serve(vec![reply.clone()], false);
            let request = Request {
                method,
                ..get("zoe", "/admin/clients?storage=1")
            };
            assert_eq!(call(&address, &request).unwrap(), (200, Vec::new()));
            assert_eq!(
                server.join().unwrap(),
                format!(
                    "{method} /admin/clients?storage=1 HTTP/1.1\r\nHost: zoe\r\n{length}Connection: close\r\n\r\n"
                )
            );
        }
    }

    #[test]
    fn a_head_that_comes_in_pieces_is_read_whole() {
        let pieces = [
            "HT",
            "TP/1.1 20",
            "0 OK\r",
            "\nZoe-Last-",
            "Tid: 0x10\r\nContent-Length: 4\r\n\r",
            "\nbo",
            "dy",
        ];
        let pieces = pieces.map(|piece| piece.as_bytes().to_vec()).to_vec();
        let (address, server) = serve(pieces, false);
        let connection = Connection::open(&address).unwrap();
        let reply = connection.send(&get(&address, "/readyz")).unwrap();
        assert_eq!(reply.status, 200);
        assert_eq!(reply.header("zoe-last-tid"), Some("0x10"));
        assert_eq!(reply.body().unwrap(), b"body");
        server.join().unwrap();
    }

    #[test]
    fn a_head_over_the_bound_is_an_error() {
        let bound = usize::try_from(MAX_HEAD).unwrap();
        let mut reply = b"HTTP/1.1 200 OK\r\nX: ".to_vec();
        reply.resize(reply.len() + bound, b'a');
        reply.extend_from_slice(b"\r\nContent-Length: 0\r\n\r\n");
        // The server writes the whole head, so the bound ends the read.
        let (address, server) = serve(vec![reply], true);
        let called = call(&address, &get(&address, "/metrics"));
        assert!(matches!(called, Err(Error::Head(_))), "{called:?}");
        server.join().unwrap();
    }

    #[test]
    fn a_body_shorter_than_its_length_is_an_error() {
        let called = called(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n{}");
        let Err(Error::Body(message)) = called else {
            panic!("a cut body fails: {called:?}");
        };
        assert!(message.contains("2 of 10 bytes"), "{message}");
    }

    #[test]
    fn a_stop_ends_a_stream_that_waits() {
        let reply = b"HTTP/1.1 200 OK\r\n\r\n\n{\"tid\":\"0x01\"}\n\n".to_vec();
        let (address, server) = serve(vec![reply], true);
        let connection = Connection::open(&address).unwrap();
        let stop = connection.stop_handle().unwrap();
        let reply = connection.send(&get(&address, "/feed")).unwrap();
        let mut lines = reply.lines().unwrap();
        // The heartbeats before and after the message are not lines.
        let message = &b"{\"tid\":\"0x01\"}\n"[..];
        assert_eq!(lines.next_line().unwrap(), Some(message));
        let (send, ended) = mpsc::channel();
        let reader = thread::spawn(move || {
            let end = lines.next_line().map(|line| line.map(<[u8]>::to_vec));
            send.send(end).unwrap();
        });
        // Without the stop, the read waits.
        let waits = ended.recv_timeout(Duration::from_millis(200));
        assert!(waits.is_err(), "{waits:?}");
        stop.stop();
        let end = ended.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(end.unwrap(), None);
        reader.join().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn a_line_over_the_bound_is_an_error_and_a_cut_line_is_the_end() {
        let mut line = Vec::new();
        let mut reader = &b"four\nfive5\ncut"[..];
        assert!(read_line(&mut reader, &mut line, 5).unwrap());
        assert_eq!(line, b"four\n");
        assert!(read_line(&mut reader, &mut line, 5).is_err());
        let mut reader = &b"cut"[..];
        assert!(!read_line(&mut reader, &mut line, 5).unwrap());
    }

    #[test]
    fn a_storage_name_is_form_encoded() {
        assert_eq!(form_encode("1"), "1");
        assert_eq!(form_encode("a b&c=d"), "a%20b%26c%3Dd");
        assert_eq!(form_encode("é"), "%C3%A9");
    }
}
