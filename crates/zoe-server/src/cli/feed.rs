//! `zoe feed`: print the feed of a storage of `zoe serve` (ADR 0062,
//! section 10).
//!
//! The command sends `GET /feed` to the admin port of the server, and
//! prints each message of the stream on a line of stdout, byte for byte as
//! the server sent it. It flushes stdout after each line, and prints no
//! empty line. When the stream ends, or no byte comes for `QUIET`, it
//! connects again from the tid of the last line that it printed. It waits
//! `FIRST_WAIT` before it connects again, and doubles the wait after each
//! connect that fails or gets 503, up to `LONGEST_WAIT`. A message resets
//! the wait.
//!
//! With `--consumer NAME` in the place of `--after`, the command reads the
//! feed of a named consumer (ADR 0064, section 5): each stream starts at
//! the position that the server stores for it. The command acknowledges
//! the tid of the last line that it printed with
//! `POST /admin/acknowledge`, at most once a second (`ACK_EVERY`) and at
//! the end of each stream. An acknowledgement that the server refuses
//! with 400, 404 or 410 ends the command with 1. One that does not
//! connect is sent again with the next one.
//!
//! A reply 400, 404 or 410 ends the command with 1, and its message names
//! the error and its keys. A reader that closes stdout ends the command
//! with 0.
//!
//! The console script of the wheel has no feed: its extension is built
//! without the feature `serve`. There, the command fails with 1 and names
//! the `zoe` binary.

use clap::Args;
use zoe_core::Tid;

use super::Failure;

/// The options of `zoe feed`.
#[derive(Debug, Args)]
pub(super) struct FeedArgs {
    /// The address of the admin port of the server, as HOST:PORT.
    #[arg(long, env = "ZOE_ADMIN", value_name = "HOST:PORT", value_parser = admin_address)]
    admin: String,

    /// The storage name of the feed. The default is 1, the name of the
    /// store of zoe serve --path.
    #[arg(
        long,
        env = "ZOE_STORAGE_NAME",
        value_name = "NAME",
        default_value = "1"
    )]
    storage_name: String,

    /// The tid after which the feed starts, in ZODB form, such as 0x00 or
    /// 0x03f1a2b3c4d5e6f7: the tid of the last message that the consumer
    /// handled. 0x00 gives every transaction that the store holds.
    #[arg(
        long,
        env = "ZOE_AFTER",
        value_name = "TID",
        value_parser = tid,
        required_unless_present = "consumer",
        conflicts_with = "consumer"
    )]
    after: Option<Tid>,

    /// The named consumer of the feed whose position the feed starts
    /// after, in the place of --after. zoe admin subscribe creates it. The
    /// command acknowledges each line that it printed, at most once a
    /// second and at the end of each stream.
    #[arg(long, env = "ZOE_CONSUMER", value_name = "NAME")]
    consumer: Option<String>,
}

/// Read the value of `--admin`: `HOST:PORT`, with a port number.
pub(super) fn admin_address(value: &str) -> Result<String, String> {
    match value.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() && port.parse::<u16>().is_ok() => {
            Ok(value.to_owned())
        }
        _ => Err(format!("{value:?} is not HOST:PORT")),
    }
}

/// Read a tid in ZODB form.
pub(super) fn tid(value: &str) -> Result<Tid, String> {
    Tid::parse(value)
        .ok_or_else(|| format!("{value:?} is not a tid in ZODB form: 0x and 1 to 16 hex digits"))
}

/// Print the feed until a refusal, a failure of stdout or the end of the
/// process.
#[cfg(feature = "serve")]
pub(super) fn run(args: &FeedArgs, out: &mut dyn std::io::Write) -> Result<(), Failure> {
    client::run(args, out)
}

/// Fail: this build has no feed.
#[cfg(not(feature = "serve"))]
pub(super) fn run(_args: &FeedArgs, _out: &mut dyn std::io::Write) -> Result<(), Failure> {
    Err(Failure::Message(
        "this build has no feed; run the `zoe` binary".to_owned(),
    ))
}

#[cfg(feature = "serve")]
pub(super) mod client {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpStream, ToSocketAddrs};
    use std::time::{Duration, Instant};

    use serde_json::Value as Json;
    use zoe_core::Tid;

    use super::super::Failure;
    use super::super::admin::client::{Called, send};
    use super::FeedArgs;

    /// The shortest time between two acknowledgements of a named consumer
    /// while a stream runs.
    const ACK_EVERY: Duration = Duration::from_secs(1);

    /// The longest time without a byte of the stream. Then the command
    /// connects again. The server sends an empty line after 15 seconds
    /// without a line.
    const QUIET: Duration = Duration::from_secs(60);

    /// The wait before a connect after the first one.
    const FIRST_WAIT: Duration = Duration::from_secs(1);

    /// The longest wait before a connect.
    const LONGEST_WAIT: Duration = Duration::from_secs(30);

    /// The longest time of a connect, and of the read of the head of a
    /// reply.
    const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

    /// The longest head of a reply that the command reads, in bytes.
    const MAX_HEAD: u64 = 64 * 1024;

    /// What one connect gives.
    enum Connect {
        /// The stream ended after this many messages.
        Ended(u64),
        /// The connect failed, or the server is busy, starting or stopping.
        Failed,
    }

    /// The acknowledgements of a named consumer of the feed.
    struct Acks {
        /// The path of the call without its tid.
        path: String,
        /// The last tid that the server took.
        acked: Option<Tid>,
        /// The time of the last call.
        sent: Option<Instant>,
    }

    impl Acks {
        /// Acknowledge `tid` when `ACK_EVERY` passed since the last call.
        fn tick(&mut self, admin: &str, tid: Tid) -> Result<(), Failure> {
            if self.sent.is_some_and(|sent| sent.elapsed() < ACK_EVERY) {
                return Ok(());
            }
            self.send(admin, tid)
        }

        /// Acknowledge `after` when the server did not take it yet.
        fn flush(&mut self, admin: &str, after: Option<Tid>) -> Result<(), Failure> {
            match after {
                Some(tid) if self.acked != Some(tid) => self.send(admin, tid),
                _ => Ok(()),
            }
        }

        /// Acknowledge `tid`. A refusal 400, 404 or 410 fails; any other
        /// failure leaves the tid for the next call.
        fn send(&mut self, admin: &str, tid: Tid) -> Result<(), Failure> {
            self.sent = Some(Instant::now());
            match send(admin, "POST", &format!("{}&tid={}", self.path, tid.repr())) {
                Called::Done(_) => {
                    self.acked = Some(tid);
                    Ok(())
                }
                Called::Refused(400 | 404 | 410, message) => Err(Failure::Message(message)),
                Called::Refused(..) | Called::Failed(_) => Ok(()),
            }
        }
    }

    /// Print the feed of `args` to `out`, and connect again after each end
    /// of a stream.
    pub(super) fn run(args: &FeedArgs, out: &mut dyn Write) -> Result<(), Failure> {
        let mut after = args.after;
        let mut acks = args.consumer.as_deref().map(|consumer| Acks {
            path: format!(
                "/admin/acknowledge?storage={}&consumer={}",
                encode(&args.storage_name),
                encode(consumer)
            ),
            acked: None,
            sent: None,
        });
        let mut wait = None;
        loop {
            if let Some(wait) = wait {
                std::thread::sleep(wait);
            }
            let connected = connect(args, &mut after, acks.as_mut(), out);
            // The end of each stream acknowledges the last line, also when
            // stdout closed.
            let acked = acks
                .as_mut()
                .map_or(Ok(()), |acks| acks.flush(&args.admin, after));
            let connected = connected?;
            acked?;
            wait = match connected {
                Connect::Ended(messages) if messages > 0 => Some(FIRST_WAIT),
                Connect::Ended(_) | Connect::Failed => {
                    Some(wait.map_or(FIRST_WAIT, |wait: Duration| (wait * 2).min(LONGEST_WAIT)))
                }
            };
        }
    }

    /// Return the query of the feed of `storage` after `after`.
    fn query(storage: &str, after: Tid) -> String {
        format!("storage={}&from={}", encode(storage), after.repr())
    }

    /// Return the query of the feed of `storage` after the position of the
    /// named consumer `consumer`.
    fn consumer_query(storage: &str, consumer: &str) -> String {
        format!("storage={}&consumer={}", encode(storage), encode(consumer))
    }

    /// Return `value` in the form encoding of a query: each byte other
    /// than a letter, a digit, `-`, `.`, `_` and `~` as `%XX`.
    pub(in crate::cli) fn encode(value: &str) -> String {
        let mut text = String::new();
        for byte in value.bytes() {
            if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
                text.push(char::from(byte));
            } else {
                text.push_str(&format!("%{byte:02X}"));
            }
        }
        text
    }

    /// Connect once, and print the lines of the stream until it ends. Move
    /// `after` to the tid of each line that it prints, and acknowledge it
    /// with `acks` for a named consumer. A stream of a named consumer
    /// starts at its stored position, so the last line is acknowledged
    /// before the next connect.
    fn connect(
        args: &FeedArgs,
        after: &mut Option<Tid>,
        mut acks: Option<&mut Acks>,
        out: &mut dyn Write,
    ) -> Result<Connect, Failure> {
        let query = match (&args.consumer, *after) {
            (Some(consumer), _) => consumer_query(&args.storage_name, consumer),
            (None, Some(after)) => query(&args.storage_name, after),
            (None, None) => return Err(Failure::Message("--after is necessary".to_owned())),
        };
        let Some(mut stream) = open(&args.admin) else {
            return Ok(Connect::Failed);
        };
        let request = format!(
            "GET /feed?{query} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
            args.admin
        );
        if stream.write_all(request.as_bytes()).is_err() {
            return Ok(Connect::Failed);
        }
        let mut reader = BufReader::new(stream);
        let Some((status, _)) = read_head(&mut reader) else {
            return Ok(Connect::Failed);
        };
        match status {
            200 => {}
            400 | 404 | 410 => return Err(Failure::Message(refusal(status, &mut reader))),
            _ => return Ok(Connect::Failed),
        }
        if reader.get_ref().set_read_timeout(Some(QUIET)).is_err() {
            return Ok(Connect::Failed);
        }
        let mut messages = 0;
        let mut line = Vec::new();
        loop {
            line.clear();
            match reader.read_until(b'\n', &mut line) {
                Ok(_) if line.ends_with(b"\n") => {}
                // The end of the stream, a line that the end cut, a time
                // without a byte, or a failed read.
                Ok(_) | Err(_) => return Ok(Connect::Ended(messages)),
            }
            if line == b"\n" {
                continue;
            }
            let tid = tid_of(&line).ok_or_else(|| {
                Failure::Message(format!(
                    "the server sent a line that is not a message: {}",
                    String::from_utf8_lossy(&line).trim_end()
                ))
            })?;
            out.write_all(&line)?;
            out.flush()?;
            *after = Some(tid);
            messages += 1;
            if let Some(acks) = acks.as_deref_mut() {
                acks.tick(&args.admin, tid)?;
            }
        }
    }

    /// Connect to the first address of `admin` that takes the connect.
    pub(in crate::cli) fn open(admin: &str) -> Option<TcpStream> {
        let addresses = admin.to_socket_addrs().ok()?;
        for address in addresses {
            if let Ok(stream) = TcpStream::connect_timeout(&address, CONNECT_TIMEOUT) {
                stream.set_read_timeout(Some(CONNECT_TIMEOUT)).ok()?;
                stream.set_write_timeout(Some(CONNECT_TIMEOUT)).ok()?;
                return Some(stream);
            }
        }
        None
    }

    /// Read the head of a reply. Return its status and the tid of its
    /// header `Zoe-Last-Tid`, or `None` when the head does not come whole.
    fn read_head(reader: &mut BufReader<TcpStream>) -> Option<(u16, Option<Tid>)> {
        let mut head = reader.by_ref().take(MAX_HEAD);
        let mut line = String::new();
        head.read_line(&mut line).ok()?;
        let status = line.split(' ').nth(1)?.parse().ok()?;
        let mut last = None;
        loop {
            line.clear();
            if head.read_line(&mut line).ok()? == 0 {
                return None;
            }
            let line = line.trim_end();
            if line.is_empty() {
                return Some((status, last));
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("zoe-last-tid")
            {
                last = Tid::parse(value.trim());
            }
        }
    }

    /// A stream of the feed that the server started.
    pub(in crate::cli) struct Stream {
        /// The last tid that the hub published when the stream started.
        pub(in crate::cli) last: Tid,
        reader: BufReader<TcpStream>,
        line: Vec<u8>,
    }

    /// What a request for a stream gives.
    pub(in crate::cli) enum Opened {
        /// The stream of the lines.
        Stream(Stream),
        /// The server refused the request with this status: the message
        /// of the refusal.
        Refused(u16, String),
        /// The connect failed, the head did not come whole, or the server
        /// is busy, starting or stopping.
        Failed,
    }

    /// Ask `admin` for the feed of `storage` after `after`.
    pub(in crate::cli) fn stream(admin: &str, storage: &str, after: Tid) -> Opened {
        let Some(mut stream) = open(admin) else {
            return Opened::Failed;
        };
        let request = format!(
            "GET /feed?{} HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n",
            query(storage, after)
        );
        if stream.write_all(request.as_bytes()).is_err() {
            return Opened::Failed;
        }
        let mut reader = BufReader::new(stream);
        match read_head(&mut reader) {
            Some((200, Some(last))) if reader.get_ref().set_read_timeout(Some(QUIET)).is_ok() => {
                Opened::Stream(Stream {
                    last,
                    reader,
                    line: Vec::new(),
                })
            }
            Some((status @ (400 | 404 | 410), _)) => {
                Opened::Refused(status, refusal(status, &mut reader))
            }
            _ => Opened::Failed,
        }
    }

    impl Stream {
        /// Return the next message of the stream with its tid, after the
        /// heartbeats. Return `None` at the end of the stream, after a line
        /// that the end cut, after `QUIET` without a byte and after a failed
        /// read. A line that is not a message is an error.
        pub(in crate::cli) fn next(&mut self) -> Option<Result<(Tid, String), String>> {
            loop {
                self.line.clear();
                match self.reader.read_until(b'\n', &mut self.line) {
                    Ok(_) if self.line.ends_with(b"\n") => {}
                    Ok(_) | Err(_) => return None,
                }
                if self.line == b"\n" {
                    continue;
                }
                let text = String::from_utf8_lossy(&self.line).into_owned();
                return Some(match tid_of(&self.line) {
                    Some(tid) => Ok((tid, text)),
                    None => Err(format!(
                        "the server sent a line that is not a message: {}",
                        text.trim_end()
                    )),
                });
            }
        }
    }

    /// Return the message of a refusal with `status`: its error, its
    /// message and its other keys, from the JSON object of its body.
    fn refusal(status: u16, reader: &mut BufReader<TcpStream>) -> String {
        let mut body = Vec::new();
        let _ = reader.by_ref().take(MAX_HEAD).read_to_end(&mut body);
        let Ok(Json::Object(object)) = serde_json::from_slice::<Json>(&body) else {
            return format!(
                "the server refused the feed with {status}: {}",
                String::from_utf8_lossy(&body).trim_end()
            );
        };
        let text = |key: &str| match object.get(key) {
            Some(Json::String(text)) => text.clone(),
            Some(other) => other.to_string(),
            None => String::new(),
        };
        let mut message = format!(
            "the server refused the feed with {status} {}: {}",
            text("error"),
            text("message")
        );
        for (key, value) in &object {
            if key != "error" && key != "message" {
                message.push_str(&format!("; {key} {value}"));
            }
        }
        message
    }

    /// Return the tid of a message line.
    fn tid_of(line: &[u8]) -> Option<Tid> {
        let message: Json = serde_json::from_slice(line).ok()?;
        Tid::parse(message.get("tid")?.as_str()?)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn the_query_encodes_the_storage_name() {
            assert_eq!(query("1", Tid(0)), "storage=1&from=0x00");
            assert_eq!(
                query("main db/2", Tid(0x0100)),
                "storage=main%20db%2F2&from=0x0100"
            );
            assert_eq!(
                consumer_query("main db/2", "a b"),
                "storage=main%20db%2F2&consumer=a%20b"
            );
        }

        #[test]
        fn a_line_gives_its_tid() {
            let line = b"{\"tid\":\"0x03f1a2b3c4d5e6f7\",\"user\":\"\",\"description\":\"\",\"extension\":{},\"objects\":[]}\n";
            assert_eq!(tid_of(line), Some(Tid(0x03f1_a2b3_c4d5_e6f7)));
            assert_eq!(tid_of(b"{}\n"), None);
            assert_eq!(tid_of(b"not json\n"), None);
        }

        #[test]
        fn the_wait_doubles_up_to_its_bound() {
            let mut wait = FIRST_WAIT;
            for _ in 0..10 {
                wait = (wait * 2).min(LONGEST_WAIT);
            }
            assert_eq!(wait, LONGEST_WAIT);
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::super::{Cli, Command};

    fn feed(args: &[&str]) -> Result<super::FeedArgs, clap::Error> {
        let line = ["zoe", "feed"].iter().chain(args);
        match Cli::try_parse_from(line)?.command {
            Command::Feed(args) => Ok(args),
            other => panic!("not feed: {other:?}"),
        }
    }

    #[test]
    fn feed_needs_an_admin_address_and_a_start_tid() {
        assert!(feed(&[]).is_err());
        assert!(feed(&["--admin", "127.0.0.1:8081"]).is_err());
        assert!(feed(&["--after", "0x00"]).is_err());
        let args = feed(&["--admin", "127.0.0.1:8081", "--after", "0x00"]).unwrap();
        assert_eq!(args.storage_name, "1");
        assert_eq!(args.after, Some(zoe_core::Tid(0)));
        let args = feed(&[
            "--admin",
            "localhost:8081",
            "--storage-name",
            "main",
            "--after",
            "0x0100",
        ])
        .unwrap();
        assert_eq!(
            (args.admin.as_str(), args.storage_name.as_str()),
            ("localhost:8081", "main")
        );
        assert_eq!(args.after, Some(zoe_core::Tid(0x0100)));
        for bad in [
            &["--admin", "nowhere", "--after", "0x00"][..],
            &["--admin", ":8081", "--after", "0x00"],
            &["--admin", "127.0.0.1:8081", "--after", "12"],
            &[
                "--admin",
                "127.0.0.1:8081",
                "--after",
                "0x00000000000000001",
            ],
        ] {
            assert!(feed(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn consumer_takes_the_place_of_after() {
        let args = feed(&["--admin", "127.0.0.1:8081", "--consumer", "mirror"]).unwrap();
        assert_eq!(
            (args.after, args.consumer.as_deref()),
            (None, Some("mirror"))
        );
        let both = [
            "--admin",
            "127.0.0.1:8081",
            "--consumer",
            "m",
            "--after",
            "0x00",
        ];
        assert!(feed(&both).is_err());
    }
}
