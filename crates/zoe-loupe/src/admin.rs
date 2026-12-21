//! The operations screen of a server: the reads of the admin port and the
//! calls that write.
//!
//! [`Admin`] reads the admin port of `zoe serve` for one storage (ADR
//! 0062): the registered connections (`GET /admin/clients`), the locks of
//! the voted transactions (`GET /admin/locks`), the state of the
//! maintenance mode (`GET /readyz`), and the bytes, the quota and the last
//! scrub of the store (`GET /metrics`). Each read is one request of a
//! blocking HTTP client on `std::net`, as the live tail sends it. It gives
//! the reply of the server unchanged, with the ids in ZODB form.
//!
//! The calls that write need a connection that is not read-only, expert
//! mode, and the word of the operation typed by the operator ([`check`]):
//! [`pack`] sends the ZEO call `pack` on the connection of Loupe;
//! [`drain`] and [`resume`] send `POST /admin/drain` and
//! `POST /admin/resume` to the admin port. Loupe checks the connection
//! itself before it sends anything: the server lets a connection that
//! registered read-only by its own choice pack, as `zeopack` needs.

use std::io::{BufReader, Read, Write as _};
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Deserializer, Serialize};
use zoe_core::Oid;

use crate::ids::serialize_oid;
use crate::operations::Write;
use crate::tail::{connect, form_encode, read_head};
use crate::{Error, Result, Server, parse_oid};

/// The longest wait for the reply of a read of the admin port.
const READ_WAIT: Duration = Duration::from_secs(60);

/// The longest wait for the reply of the lock table in a dry run and in
/// the preview of an undo. The dry run or the preview then gives the
/// failure, and the operator can try it again.
pub(crate) const DRY_RUN_WAIT: Duration = Duration::from_secs(5);

/// The mode of a lock on an object that the transaction writes, as
/// `GET /admin/locks` gives it.
pub(crate) const EXCLUSIVE: &str = "exclusive";

/// The longest wait for the reply of a drain, which waits until the
/// storage is quiet, at most the timeout of the drain on the server.
const DRAIN_WAIT: Duration = Duration::from_secs(600);

/// The most bytes of a reply body that a read takes.
const MAX_BODY: u64 = 64 * 1024 * 1024;

/// The seconds of a day, for the time of a pack.
const DAY: f64 = 86_400.0;

/// The admin port of a server, for one storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Admin {
    /// The admin address, `HOST:PORT`.
    address: String,
    /// The name of the storage.
    storage: String,
}

/// A registered connection of the storage, as `GET /admin/clients` gives
/// it. In JSON for the window, the keys are camelCase.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Client {
    /// The number of the connection in its storage.
    pub connection: u64,
    /// The label of the client, else the address of the peer.
    pub client: String,
    /// The address of the peer.
    pub address: Option<String>,
    /// True when the connection registered read-only.
    #[serde(alias = "read_only")]
    pub read_only: bool,
    /// The time of the register, in seconds since the Unix epoch.
    pub connected: f64,
    /// The open transaction of the connection, or `None`.
    pub transaction: Option<Transaction>,
}

/// The open transaction of a connection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Transaction {
    /// `open`, `voting` (the vote waits for its locks or takes them) or
    /// `voted` (the transaction holds its locks).
    pub state: String,
    /// The time of `tpc_begin`, in seconds since the Unix epoch.
    pub since: f64,
    /// The seconds since `tpc_begin`, at the reply.
    pub age: f64,
}

/// A lock of a voted transaction, as `GET /admin/locks` gives it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Lock {
    /// The locked object. In JSON, in ZODB form.
    #[serde(serialize_with = "serialize_oid", deserialize_with = "deserialize_oid")]
    pub oid: Oid,
    /// `exclusive` for an object that the transaction writes, `shared` for
    /// an object that it read current.
    pub mode: String,
    /// The number of the connection that holds the lock.
    pub connection: u64,
    /// The label of that client, else the address of its peer.
    pub client: String,
    /// The time at which the vote of the holder passed, in seconds since
    /// the Unix epoch.
    pub since: f64,
    /// The seconds since that vote, at the reply.
    pub age: f64,
}

/// The state of the maintenance mode of the storage, as `/readyz` shows
/// it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Maintenance {
    /// The storage serves.
    Serving,
    /// A drain waits until the storage is quiet.
    Draining,
    /// The storage is drained: it refuses each new connection and
    /// transaction until a resume.
    Drained,
}

/// The gauges of the store in `/metrics`. A gauge that the reply does not
/// hold is `None`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StoreMetrics {
    /// `zoe_store_bytes`: the bytes that the store holds, as its quota
    /// counts them.
    pub store_bytes: Option<f64>,
    /// `zoe_quota_bytes`: the quota of the store, 0 without a quota.
    pub quota_bytes: Option<f64>,
    /// `zoe_scrub_faults`: the faults of the last whole walk of the scrub.
    pub scrub_faults: Option<f64>,
    /// `zoe_scrub_last_end_seconds`: the end of the last whole walk of the
    /// scrub, in seconds since the Unix epoch, 0 before the first one.
    pub scrub_last_end: Option<f64>,
}

/// Read an oid in ZODB form.
fn deserialize_oid<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Oid, D::Error> {
    let text = String::deserialize(deserializer)?;
    parse_oid(&text).map_err(serde::de::Error::custom)
}

/// The body of `GET /admin/clients`.
#[derive(Deserialize)]
struct Clients {
    clients: Vec<Client>,
}

/// The body of `GET /admin/locks`.
#[derive(Deserialize)]
struct Locks {
    locks: Vec<Lock>,
    /// True when the voted transactions hold more locks than `locks`
    /// lists. A server without the bound of the reply does not send it.
    #[serde(default)]
    truncated: bool,
    /// The number of the locks of the voted transactions.
    #[serde(default)]
    count: Option<u64>,
}

impl Admin {
    /// Return the admin port at `address`, `HOST:PORT`, for the storage
    /// `storage`.
    pub fn new(address: impl Into<String>, storage: impl Into<String>) -> Self {
        Admin {
            address: address.into(),
            storage: storage.into(),
        }
    }

    /// Return the admin address.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Return the name of the storage.
    pub fn storage(&self) -> &str {
        &self.storage
    }

    /// Return the registered connections of the storage, in the order of
    /// their register. A storage that the server does not serve is
    /// `Server`.
    pub fn clients(&self) -> Result<Vec<Client>> {
        let body = self.call("GET", "/admin/clients", READ_WAIT)?;
        let reply: Clients = self.parse(&body)?;
        Ok(reply.clients)
    }

    /// Return the locks of the voted transactions of the storage, in oid
    /// order.
    ///
    /// The server lists at most 10,000 locks (ADR 0062, the second
    /// amendment). A reply that it cuts is `Server`, with the number of
    /// the locks: a list that misses locks would tell the operator and a
    /// dry run that an object is free.
    pub fn locks(&self) -> Result<Vec<Lock>> {
        self.locks_within(READ_WAIT)
    }

    /// Return the locks as `locks` does, and wait at most `wait` for the
    /// reply.
    pub(crate) fn locks_within(&self, wait: Duration) -> Result<Vec<Lock>> {
        let body = self.call("GET", "/admin/locks", wait)?;
        let reply: Locks = self.parse(&body)?;
        if reply.truncated {
            let count = reply
                .count
                .map_or_else(|| "more".to_owned(), |count| count.to_string());
            return Err(self.failed(format!(
                "the lock table holds {count} locks of voted transactions, more than the {} that \
                 the reply lists",
                reply.locks.len()
            )));
        }
        Ok(reply.locks)
    }

    /// Return the state of the maintenance mode of the storage, from the
    /// line of the storage in `/readyz`. A reply without that line, as
    /// before the stores open and from the stop on, is `Server`.
    pub fn maintenance(&self) -> Result<Maintenance> {
        let (_, body) = self.request("GET", "/readyz", READ_WAIT)?;
        let prefix = format!("{}: ", self.storage);
        let line = body
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .ok_or_else(|| self.failed(format!("/readyz has no line of {:?}", self.storage)))?;
        Ok(match line {
            "draining" => Maintenance::Draining,
            "drained" => Maintenance::Drained,
            _ => Maintenance::Serving,
        })
    }

    /// Return the gauges of the store of the storage in `/metrics`.
    pub fn metrics(&self) -> Result<StoreMetrics> {
        let (status, body) = self.request("GET", "/metrics", READ_WAIT)?;
        if status != 200 {
            return Err(self.failed(format!("/metrics gave {status}")));
        }
        let gauge = |name: &str| sample(&body, name, &self.storage);
        Ok(StoreMetrics {
            store_bytes: gauge("zoe_store_bytes"),
            quota_bytes: gauge("zoe_quota_bytes"),
            scrub_faults: gauge("zoe_scrub_faults"),
            scrub_last_end: gauge("zoe_scrub_last_end_seconds"),
        })
    }

    /// Send the admin call `path` with the storage in its query, and
    /// return its JSON body. A status other than 200 is `Server`, with the
    /// `error` and the `message` of the reply.
    fn call(&self, method: &str, path: &str, wait: Duration) -> Result<String> {
        let target = format!("{path}?storage={}", form_encode(&self.storage));
        let (status, body) = self.request(method, &target, wait)?;
        if status != 200 {
            let refusal: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
            let text = |key: &str| refusal[key].as_str().unwrap_or_default().to_owned();
            return Err(self.failed(format!(
                "{method} {path} gave {status} {}: {}",
                text("error"),
                text("message")
            )));
        }
        Ok(body)
    }

    /// Read the JSON body `body`.
    fn parse<T: for<'de> Deserialize<'de>>(&self, body: &str) -> Result<T> {
        serde_json::from_str(body)
            .map_err(|error| self.failed(format!("the reply does not read: {error}")))
    }

    /// Send one request without a body, and return the status and the body
    /// of its reply. The reply may take `wait`.
    fn request(&self, method: &str, target: &str, wait: Duration) -> Result<(u16, String)> {
        let mut stream = connect(&self.address).map_err(|message| Error::Connect {
            address: self.address.clone(),
            message,
        })?;
        let io = |error: std::io::Error| self.failed(error.to_string());
        stream.set_read_timeout(Some(wait)).map_err(io)?;
        write!(
            stream,
            "{method} {target} HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n"
        )
        .map_err(io)?;
        let mut reader = BufReader::new(stream);
        let head = read_head(&mut reader).map_err(|message| self.failed(message))?;
        let mut body = Vec::new();
        reader
            .take(head.length.unwrap_or(MAX_BODY).min(MAX_BODY))
            .read_to_end(&mut body)
            .map_err(io)?;
        Ok((head.status, String::from_utf8_lossy(&body).into_owned()))
    }

    /// Return the error of a failed request: `Server`, with the admin
    /// address.
    fn failed(&self, message: String) -> Error {
        Error::Server {
            address: self.address.clone(),
            message,
        }
    }
}

/// Return the value of the gauge `name` of the storage `storage` in the
/// text of `/metrics`, or `None`.
fn sample(metrics: &str, name: &str, storage: &str) -> Option<f64> {
    let label = storage
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    let prefix = format!("{name}{{storage=\"{label}\"}} ");
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .and_then(|value| value.trim().parse().ok())
}

/// Check that the operation `write` may run on the server of `server`
/// with the confirmation `confirm`: the connection is not read-only, else
/// `ReadOnly`; expert mode is on, else `NotExpert`; and `confirm` is the
/// word of the operation, else `NotConfirmed`. A classic ZEO server has no
/// expert mode.
pub fn check(server: &Server, write: Write, confirm: &str) -> Result<()> {
    if server.read_only() {
        return Err(Error::ReadOnly);
    }
    if !server.expert.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(Error::NotExpert);
    }
    if confirm != write.word() {
        return Err(Error::NotConfirmed { word: write.word() });
    }
    Ok(())
}

/// Pack the store of the server through the connection of `server`, with
/// the ZEO call `pack`: at the time `days` days before now, or at the last
/// tid for 0, as `zeopack -d` packs. The server packs at the last tid that
/// it published when the time is later. The call returns after the pack.
///
/// It checks the connection, expert mode and the word `pack` first
/// ([`check`]), and sends nothing when one fails. A `days` below 0 or not
/// finite is `Tool`.
pub fn pack(server: &Server, confirm: &str, days: f64) -> Result<()> {
    check(server, Write::Pack, confirm)?;
    if !days.is_finite() || days < 0.0 {
        return Err(Error::Tool {
            message: format!("the days of a pack must be 0 or more, not {days}"),
        });
    }
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs_f64();
    server.pack_at(now - days * DAY)
}

/// Drain the storage of `admin` through the admin port: `POST
/// /admin/drain`, with the timeout of the server. Return the reply, with
/// the report of the drain. The drain closes each connection of the
/// storage, the connection of `server` too.
///
/// It checks the connection of `server`, expert mode and the word `drain`
/// first ([`check`]), and sends nothing when one fails.
pub fn drain(server: &Server, admin: &Admin, confirm: &str) -> Result<serde_json::Value> {
    check(server, Write::Drain, confirm)?;
    let body = admin.call("POST", "/admin/drain", DRAIN_WAIT)?;
    admin.parse(&body)
}

/// Resume the storage of `admin` through the admin port: `POST
/// /admin/resume`. Return the reply. A storage that drains is `Server`,
/// with the `conflict` of the server.
///
/// It checks the connection of `server`, expert mode and the word
/// `resume` first ([`check`]), and sends nothing when one fails. The
/// connection may be closed: a drain closed it.
pub fn resume(server: &Server, admin: &Admin, confirm: &str) -> Result<serde_json::Value> {
    check(server, Write::Resume, confirm)?;
    let body = admin.call("POST", "/admin/resume", READ_WAIT)?;
    admin.parse(&body)
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Instant;

    use super::*;

    /// Return the admin port of a server that answers one request with
    /// the JSON body `body`, and the thread of that server.
    fn answering(body: &'static str) -> (Admin, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let admin = Admin::new(listener.local_addr().unwrap().to_string(), "1");
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap() > 0 && line != "\r\n" {
                line.clear();
            }
            let mut stream = reader.into_inner();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        (admin, server)
    }

    /// A lock of the replies of the tests.
    const LOCK: &str = r#"{"oid": "0x2a", "mode": "exclusive", "connection": 2,
        "client": "worker-2", "since": 1700000003.9, "age": 0.01}"#;

    #[test]
    fn a_reply_that_is_not_cut_gives_its_locks() {
        for body in [
            r#"{"locks": [LOCK], "truncated": false, "count": 1}"#,
            // A server without the bound of the reply.
            r#"{"locks": [LOCK]}"#,
        ] {
            let body: &'static str = Box::leak(body.replace("LOCK", LOCK).into_boxed_str());
            let (admin, server) = answering(body);
            let locks = admin.locks().unwrap();
            server.join().unwrap();
            assert_eq!(locks.len(), 1, "{body}");
            assert_eq!(locks[0].oid, Oid(0x2a));
            assert_eq!(locks[0].client, "worker-2");
        }
    }

    #[test]
    fn a_reply_that_is_cut_is_a_read_that_fails_with_the_count() {
        let body: &'static str = Box::leak(
            r#"{"locks": [LOCK], "truncated": true, "count": 1048576}"#
                .replace("LOCK", LOCK)
                .into_boxed_str(),
        );
        let (admin, server) = answering(body);
        let read = admin.locks_within(DRY_RUN_WAIT);
        server.join().unwrap();
        let Err(Error::Server { message, .. }) = read else {
            panic!("a cut reply fails: {read:?}");
        };
        assert!(message.contains("1048576 locks"), "{message}");
        assert!(message.contains("more than the 1 that"), "{message}");
    }

    #[test]
    fn a_read_of_the_locks_ends_with_an_error_after_its_wait() {
        // An admin port that takes the connect and never replies.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let admin = Admin::new(listener.local_addr().unwrap().to_string(), "1");
        let start = Instant::now();
        let read = admin.locks_within(Duration::from_millis(200));
        assert!(
            matches!(read, Err(Error::Server { .. })),
            "the read fails: {read:?}"
        );
        assert!(
            start.elapsed() < DRY_RUN_WAIT,
            "the read keeps its own wait: {:?}",
            start.elapsed()
        );
        drop(listener);
    }
}
