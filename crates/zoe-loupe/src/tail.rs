//! The live tail: the commits of a storage of a server as they come, from
//! the feed of its admin port (ADR 0062).
//!
//! [`Tail::start`] reads `GET /feed?storage=NAME&from=TID` on the admin
//! address, from the tid of its start, on a thread of its own. Each line of
//! the stream is the message of one transaction: its tid, its user, its
//! description, its extension and the class of each of its objects. The
//! tail keeps the newest [`TAIL_LIMIT`] commits in memory, and of each
//! commit the first [`OBJECT_LIMIT`] objects, in oid order, and its first
//! [`CLASS_LIMIT`] distinct classes, in name order, with the count of its
//! distinct classes. It holds no pickle bytes, because the feed carries
//! none.
//!
//! The tail shows each commit of the feed after its start once, in tid
//! order. It keeps the tid of the last commit that it holds. A pause
//! closes the stream, and the resume connects again after that tid at
//! once. So does the tail after a lost stream: the end of the stream, a
//! read that fails, or no byte for 60 seconds, as at a restart of the
//! server. It waits 500 ms before such a connect. It doubles the wait
//! after each stream or connect that gives no commit, up to 10 seconds,
//! and a commit sets it back to 500 ms. A commit comes once: the tail drops
//! a message whose tid is not after its last tid.
//!
//! The tail connects to each address of the admin address in turn, until
//! one takes the connect. A pause or a stop closes the stream from the
//! connect on, so it also ends the wait for the head of the reply. It
//! cannot end the resolve of the admin address or a connect: the thread of
//! a stopped tail then ends after at most 10 seconds for each address.
//!
//! A start tid that a pack removed gets 410 `packed`. The tail then reads
//! the feed from `0x00` and drops each message up to its last tid, so it
//! still shows each commit after it that the store holds. After a pause or
//! a lost stream during that replay, the next stream starts after the last
//! message of the replay, not at `0x00` again. A reply 400 or 404 stops
//! the tail with the error, and a resume tries again.
//!
//! The tail also counts the writes on GET of its commits, as the report of
//! a range counts them ([`WritesOnGet`]). A message whose extension is
//! `null`, an extension that the server could not read, counts as a
//! transaction without the mark, in [`WritesOnGet::unread`].

use std::collections::{BTreeSet, VecDeque};
use std::io::{BufRead, BufReader, Read, Write as _};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use zoe_core::{Oid, Tid};

use crate::ids::{serialize_oid, serialize_tid};
use crate::model::note;
use crate::report::{REQUEST_METHOD, WritesOnGet, is_get};
use crate::{Error, Result, parse_oid, parse_tid};

/// The most commits that a tail holds. It drops the oldest past it.
pub const TAIL_LIMIT: usize = 10_000;

/// The most objects of one commit that a tail holds, in oid order.
pub const OBJECT_LIMIT: usize = 100;

/// The most distinct classes of one commit that a tail holds, in name
/// order. The filter of a class of the window reads them, so it sees the
/// classes of every object of the commit, not only of the objects that the
/// tail holds. A commit with more distinct classes has a cut list: the
/// filter keeps it, because the class can be past the list.
pub const CLASS_LIMIT: usize = 64;

/// The class that the feed gives to a record whose class pickle does not
/// decode or names no class.
const UNKNOWN_CLASS: &str = "<unknown>";

/// The longest time that a connect to the admin port waits.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The longest time without a byte of the stream. The server sends an
/// empty line after 15 seconds without a message.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

/// The wait before the first connect after a lost stream.
const FIRST_WAIT: Duration = Duration::from_millis(500);

/// The longest wait before a connect.
const LAST_WAIT: Duration = Duration::from_secs(10);

/// The most bytes of the head of a reply, and of the body of an error.
const MAX_HEAD: u64 = 64 * 1024;

/// What a tail does now.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum TailStatus {
    /// It connects to the admin port.
    Connecting,
    /// It reads the stream of the feed.
    Following,
    /// The operator paused it. It has no stream.
    Paused,
    /// The stream ended or a connect failed. It connects again after a
    /// wait.
    Waiting,
    /// The server refused the request, for example for a storage that it
    /// does not serve. A resume tries again.
    Failed,
    /// The tail stopped for good.
    Stopped,
}

/// The state of a tail.
///
/// In JSON, the tids are ZODB-form strings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TailState {
    /// What the tail does now.
    pub status: TailStatus,
    /// The tid of the start: the tail shows the commits after it.
    #[serde(serialize_with = "serialize_tid")]
    pub after: Tid,
    /// The tid of the last commit that the tail holds, or the tid of the
    /// start before the first commit.
    #[serde(serialize_with = "serialize_tid")]
    pub last: Tid,
    /// The commits that the tail got since its start. It is the number of
    /// the newest commit.
    pub received: u64,
    /// The commits that the tail holds now.
    pub held: usize,
    /// The streams that started.
    pub connects: u64,
    /// The last error, while the tail waits or failed.
    pub error: Option<String>,
    /// The number of the state. Each change of the state adds one.
    pub version: u64,
}

/// A commit of the feed, as the tail holds it.
///
/// In JSON, the tid and the oids are ZODB-form strings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TailCommit {
    /// The number of the commit in the tail: 1 for the first commit after
    /// the start, then one more for each commit.
    pub seq: u64,
    /// The tid of the transaction.
    #[serde(serialize_with = "serialize_tid")]
    pub tid: Tid,
    /// The user of the transaction, as [`note`] gives it.
    pub user: String,
    /// The description of the transaction, as [`note`] gives it.
    pub description: String,
    /// The method of the request of the transaction: the str value of the
    /// key `zoe.request_method` of its extension, if any.
    pub method: Option<String>,
    /// The objects of the transaction.
    pub count: usize,
    /// The distinct classes of the objects of the transaction, in name
    /// order: at most [`CLASS_LIMIT`]. A deletion adds none.
    pub classes: Vec<String>,
    /// The distinct classes of the objects of the transaction. When it is
    /// more than the length of `classes`, that list is cut.
    pub class_count: usize,
    /// The first [`OBJECT_LIMIT`] objects of the transaction, in oid
    /// order.
    pub objects: Vec<TailObject>,
}

/// An object of a commit of the feed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TailObject {
    /// The oid of the object.
    #[serde(serialize_with = "serialize_oid")]
    pub oid: Oid,
    /// The class of its record at the tid of the commit, from its class
    /// pickle: `<unknown>` when the class pickle names no class. `None`
    /// for a deletion.
    pub class: Option<String>,
}

/// The live tail of a storage of a server. The drop stops it.
pub struct Tail {
    shared: Arc<Shared>,
}

/// The state that the thread of a tail and its callers share.
struct Shared {
    /// The admin address: `HOST:PORT`.
    admin: String,
    /// The name of the storage.
    storage: String,
    /// The tid of the start.
    after: Tid,
    inner: Mutex<Inner>,
    /// Each change of `inner` wakes the waiters.
    changed: Condvar,
}

/// The state of a tail under its mutex.
struct Inner {
    status: TailStatus,
    last: Tid,
    received: u64,
    connects: u64,
    error: Option<String>,
    version: u64,
    commits: VecDeque<TailCommit>,
    report: WritesOnGet,
    /// Set by a pause, and by a refusal of the server.
    paused: bool,
    /// The pauses since the start. The follower compares it, so a pause
    /// and a resume while it reads still count as a pause.
    pauses: u64,
    stopped: bool,
    /// A handle of the open stream, so that a pause or a stop closes it.
    stream: Option<TcpStream>,
}

impl Inner {
    /// Set the status and the error, and count a change.
    fn set(&mut self, status: TailStatus, error: Option<String>) {
        self.status = status;
        self.error = error;
        self.version += 1;
    }

    /// Close the open stream, so that its read ends.
    fn close_stream(&mut self) {
        if let Some(stream) = self.stream.take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Change the state with `change` and wake the waiters.
    fn update<T>(&self, change: impl FnOnce(&mut Inner) -> T) -> T {
        let result = change(&mut self.lock());
        self.changed.notify_all();
        result
    }
}

impl Tail {
    /// Start the tail of the storage `storage` of the server whose admin
    /// address is `admin`, `HOST:PORT`. The tail shows the commits after
    /// the tid `after`, as the feed gives them. It connects on a thread of
    /// its own, so the call does not wait for the server: the state gives
    /// the errors of the connects.
    ///
    /// The call fails with `Connect` when the system refuses the thread.
    pub fn start(admin: &str, storage: &str, after: Tid) -> Result<Tail> {
        let first = Tid(after.0.saturating_add(1));
        let shared = Arc::new(Shared {
            admin: admin.to_owned(),
            storage: storage.to_owned(),
            after,
            inner: Mutex::new(Inner {
                status: TailStatus::Connecting,
                last: after,
                received: 0,
                connects: 0,
                error: None,
                version: 0,
                commits: VecDeque::new(),
                report: WritesOnGet::new(first, after),
                paused: false,
                pauses: 0,
                stopped: false,
                stream: None,
            }),
            changed: Condvar::new(),
        });
        let follower = Arc::clone(&shared);
        std::thread::Builder::new()
            .name("loupe-tail".to_owned())
            .spawn(move || follow(&follower))
            .map_err(|error| Error::Connect {
                address: admin.to_owned(),
                message: format!("the thread of the tail does not start: {error}"),
            })?;
        Ok(Tail { shared })
    }

    /// Return the admin address of the tail.
    pub fn admin(&self) -> &str {
        &self.shared.admin
    }

    /// Return the name of the storage of the tail.
    pub fn storage(&self) -> &str {
        &self.shared.storage
    }

    /// Pause the tail: close its stream. After the call, the tail takes no
    /// new commit until [`resume`](Self::resume).
    pub fn pause(&self) {
        self.shared.update(|inner| {
            if inner.stopped || inner.paused {
                return;
            }
            inner.paused = true;
            inner.pauses += 1;
            inner.close_stream();
            inner.set(TailStatus::Paused, None);
        });
    }

    /// Resume the tail: connect again after its last tid at once. A tail
    /// that the server refused tries again.
    pub fn resume(&self) {
        self.shared.update(|inner| {
            if inner.stopped || !inner.paused {
                return;
            }
            inner.paused = false;
            inner.set(TailStatus::Connecting, None);
        });
    }

    /// Stop the tail for good: close its stream and end its thread.
    pub fn stop(&self) {
        self.shared.update(|inner| {
            if inner.stopped {
                return;
            }
            inner.stopped = true;
            inner.close_stream();
            inner.set(TailStatus::Stopped, None);
        });
    }

    /// Return the state of the tail.
    pub fn state(&self) -> TailState {
        let inner = self.shared.lock();
        TailState {
            status: inner.status,
            after: self.shared.after,
            last: inner.last,
            received: inner.received,
            held: inner.commits.len(),
            connects: inner.connects,
            error: inner.error.clone(),
            version: inner.version,
        }
    }

    /// Return the commits that the tail holds, oldest first.
    pub fn commits(&self) -> Vec<TailCommit> {
        self.since(0)
    }

    /// Return the commits that the tail holds after the number `seq`,
    /// oldest first.
    pub fn since(&self, seq: u64) -> Vec<TailCommit> {
        let inner = self.shared.lock();
        let first = inner.commits.front().map_or(0, |commit| commit.seq);
        let skip =
            usize::try_from(seq.saturating_add(1).saturating_sub(first)).unwrap_or(usize::MAX);
        inner.commits.iter().skip(skip).cloned().collect()
    }

    /// Return the writes on GET of the commits since the start: from the
    /// tid after the start to the last tid. It counts every commit since
    /// the start, also those that the tail no longer holds.
    pub fn report(&self) -> WritesOnGet {
        self.shared.lock().report.clone()
    }

    /// Wait until the number of the state is not `version`, at most
    /// `timeout`. Return the number of the state.
    pub fn wait(&self, version: u64, timeout: Duration) -> u64 {
        let inner = self.shared.lock();
        let (inner, _) = self
            .shared
            .changed
            .wait_timeout_while(inner, timeout, |inner| inner.version == version)
            .unwrap_or_else(PoisonError::into_inner);
        inner.version
    }
}

impl Drop for Tail {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The end of one connect to the feed.
enum Outcome {
    /// The stream ended, or its read failed with the error.
    Ended(Option<String>),
    /// The server refused the start tid with 410: a pack removed its row.
    Packed,
    /// The connect failed, or the server refused it for a time, as with
    /// 503. The tail tries again after a wait.
    Again(String),
    /// The server refused the request for good, as with 400 or 404.
    Refused(String),
}

/// Follow the feed of `shared` until the tail stops.
fn follow(shared: &Shared) {
    let mut wait = FIRST_WAIT;
    // The start of the next stream: the last tid of the tail. After a 410,
    // the tid of the last message of the replay from 0x00.
    let mut from = shared.after;
    loop {
        let pauses = {
            let mut inner = shared.lock();
            while inner.paused && !inner.stopped {
                inner = shared
                    .changed
                    .wait(inner)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            if inner.stopped {
                return;
            }
            if inner.status != TailStatus::Connecting {
                let error = inner.error.clone();
                inner.set(TailStatus::Connecting, error);
                shared.changed.notify_all();
            }
            inner.pauses
        };
        let outcome = read_feed(shared, &mut from, &mut wait);
        let mut inner = shared.lock();
        inner.stream = None;
        if inner.stopped {
            return;
        }
        if inner.paused || inner.pauses != pauses {
            // A pause closed the stream. The resume connects at once.
            continue;
        }
        let error = match outcome {
            Outcome::Packed => {
                from = Tid::ZERO;
                inner.set(TailStatus::Connecting, None);
                shared.changed.notify_all();
                continue;
            }
            Outcome::Refused(error) => {
                inner.paused = true;
                inner.set(TailStatus::Failed, Some(error));
                shared.changed.notify_all();
                continue;
            }
            Outcome::Ended(error) => error,
            Outcome::Again(error) => Some(error),
        };
        inner.set(TailStatus::Waiting, error);
        shared.changed.notify_all();
        // Wait before the next connect. A pause or a stop ends the wait.
        let deadline = Instant::now() + wait;
        while let Some(left) = deadline.checked_duration_since(Instant::now()) {
            if inner.stopped || inner.paused || inner.pauses != pauses {
                break;
            }
            inner = shared
                .changed
                .wait_timeout(inner, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        wait = (wait * 2).min(LAST_WAIT);
    }
}

/// Connect to the feed of `shared` after `from` and read its stream until
/// it ends. Add each new commit to the tail. Set `from` to the tid of each
/// message that the stream gives. A commit resets `wait`.
fn read_feed(shared: &Shared, from: &mut Tid, wait: &mut Duration) -> Outcome {
    let stream = match connect(&shared.admin) {
        Ok(stream) => stream,
        Err(error) => return Outcome::Again(error),
    };
    let Ok(handle) = stream.try_clone() else {
        return Outcome::Again("the stream does not open".to_owned());
    };
    // From here, a pause or a stop closes the stream, so it also ends the
    // write of the request and the read of the head.
    let registered = shared.update(|inner| {
        if inner.paused || inner.stopped {
            return false;
        }
        inner.stream = Some(handle);
        true
    });
    if !registered {
        return Outcome::Ended(None);
    }
    let request = format!(
        "GET /feed?storage={}&from={} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        form_encode(&shared.storage),
        from.repr(),
        shared.admin
    );
    if let Err(error) = (&stream).write_all(request.as_bytes()) {
        return Outcome::Again(format!("the request does not go out: {error}"));
    }
    let mut reader = BufReader::new(stream);
    let head = match read_head(&mut reader) {
        Ok(head) => head,
        Err(error) => return Outcome::Again(error),
    };
    if head.status != 200 {
        let error = refusal(&mut reader, &head);
        return match head.status {
            410 => Outcome::Packed,
            400 | 404 | 405 => Outcome::Refused(error),
            _ => Outcome::Again(error),
        };
    }
    let started = shared.update(|inner| {
        if inner.paused || inner.stopped {
            return false;
        }
        inner.connects += 1;
        inner.set(TailStatus::Following, None);
        true
    });
    if !started {
        return Outcome::Ended(None);
    }
    let mut line = Vec::new();
    loop {
        line.clear();
        match reader.read_until(b'\n', &mut line) {
            Ok(0) => return Outcome::Ended(None),
            Ok(_) => {}
            Err(error) => return Outcome::Ended(Some(format!("the stream failed: {error}"))),
        }
        // A cut line at the end of the stream is not a message.
        let Some(text) = line.strip_suffix(b"\n") else {
            return Outcome::Ended(None);
        };
        // An empty line is a heartbeat.
        if text.is_empty() {
            continue;
        }
        let message = match serde_json::from_slice::<Message>(text) {
            Ok(message) => message,
            Err(error) => {
                return Outcome::Ended(Some(format!("a line of the feed does not read: {error}")));
            }
        };
        let commit = match message.commit() {
            Ok(commit) => commit,
            Err(error) => {
                return Outcome::Ended(Some(format!("a line of the feed does not read: {error}")));
            }
        };
        let tid = commit.tid;
        let taken = shared.update(|inner| {
            if inner.paused || inner.stopped {
                return None;
            }
            Some(add(inner, commit))
        });
        match taken {
            None => return Outcome::Ended(None),
            Some(added) => {
                *from = tid;
                if added {
                    *wait = FIRST_WAIT;
                }
            }
        }
    }
}

/// Add `commit` to the tail, after its last commit. Drop it when its tid
/// is not after the last tid. Return `true` when the tail took it.
fn add(inner: &mut Inner, received: Received) -> bool {
    if received.tid <= inner.last {
        return false;
    }
    if received.unread {
        inner.report.unread += 1;
    }
    if let Some(method) = received.method.as_deref().filter(|method| is_get(method)) {
        let classes = received.all.iter().map(|object| {
            let class = object
                .class
                .clone()
                .filter(|class| class.as_str() != UNKNOWN_CLASS);
            (object.oid, class)
        });
        inner.report.add(
            received.tid,
            &received.user,
            &received.description,
            method,
            classes,
        );
    }
    inner.report.to = received.tid;
    inner.received += 1;
    inner.last = received.tid;
    let classes: BTreeSet<&str> = received
        .all
        .iter()
        .filter_map(|object| object.class.as_deref())
        .collect();
    let class_count = classes.len();
    let classes = classes
        .into_iter()
        .take(CLASS_LIMIT)
        .map(str::to_owned)
        .collect();
    let mut objects = received.all;
    let count = objects.len();
    objects.truncate(OBJECT_LIMIT);
    inner.commits.push_back(TailCommit {
        seq: inner.received,
        tid: received.tid,
        user: received.user,
        description: received.description,
        method: received.method,
        count,
        classes,
        class_count,
        objects,
    });
    while inner.commits.len() > TAIL_LIMIT {
        inner.commits.pop_front();
    }
    inner.version += 1;
    true
}

/// A message of the feed, as its line gives it.
#[derive(Deserialize)]
struct Message {
    tid: String,
    user: String,
    description: String,
    extension: serde_json::Value,
    objects: Vec<(String, Option<String>)>,
}

/// A message of the feed with its ids read.
struct Received {
    tid: Tid,
    user: String,
    description: String,
    method: Option<String>,
    /// True when the extension is `null`: the server could not read it.
    unread: bool,
    /// Every object of the transaction.
    all: Vec<TailObject>,
}

impl Message {
    /// Read the ids of the message.
    fn commit(self) -> Result<Received> {
        let tid = parse_tid(&self.tid)?;
        let all = self
            .objects
            .into_iter()
            .map(|(oid, class)| {
                Ok(TailObject {
                    oid: parse_oid(&oid)?,
                    class,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let method = self
            .extension
            .get(REQUEST_METHOD)
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        Ok(Received {
            tid,
            user: note(self.user.as_bytes()),
            description: note(self.description.as_bytes()),
            method,
            unread: self.extension.is_null(),
            all,
        })
    }
}

/// Connect to the first address of the admin address `admin` that takes
/// the connect. A name such as `localhost` can resolve to an IPv6 and an
/// IPv4 address, and the server listens on one of them only.
pub(crate) fn connect(admin: &str) -> std::result::Result<TcpStream, String> {
    let addresses = admin
        .to_socket_addrs()
        .map_err(|error| format!("{admin}: the address does not resolve: {error}"))?;
    let mut failure = format!("{admin}: the address does not resolve");
    for address in addresses {
        match TcpStream::connect_timeout(&address, CONNECT_TIMEOUT) {
            Ok(stream) => {
                stream
                    .set_read_timeout(Some(READ_TIMEOUT))
                    .and_then(|()| stream.set_write_timeout(Some(CONNECT_TIMEOUT)))
                    .map_err(|error| format!("{admin}: {error}"))?;
                return Ok(stream);
            }
            Err(error) => failure = format!("{admin}: the connect to {address} failed: {error}"),
        }
    }
    Err(failure)
}

/// The status line and the headers of a reply of the admin port.
pub(crate) struct Head {
    pub(crate) status: u16,
    /// The value of the header `Content-Length`, if any.
    pub(crate) length: Option<u64>,
}

/// Read the status line and the headers of a reply.
pub(crate) fn read_head(reader: &mut BufReader<TcpStream>) -> std::result::Result<Head, String> {
    let mut head = reader.by_ref().take(MAX_HEAD);
    let mut line = String::new();
    let failed = |error: std::io::Error| format!("the reply does not read: {error}");
    head.read_line(&mut line).map_err(failed)?;
    let status = line
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| format!("not an HTTP reply: {:?}", line.trim_end()))?;
    let mut length = None;
    loop {
        line.clear();
        if head.read_line(&mut line).map_err(failed)? == 0 {
            return Err("the head of the reply is cut".to_owned());
        }
        let field = line.trim_end();
        if field.is_empty() {
            return Ok(Head { status, length });
        }
        if let Some((name, value)) = field.split_once(':')
            && name.trim().eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().ok();
        }
    }
}

/// Return the text of a refusal of the admin port: its status and the
/// `error` and `message` of its JSON body. Read the body up to its
/// `Content-Length`, or to the end of the stream.
fn refusal(reader: &mut BufReader<TcpStream>, head: &Head) -> String {
    let status = head.status;
    let mut body = Vec::new();
    let limit = head.length.unwrap_or(MAX_HEAD).min(MAX_HEAD);
    let _ = reader.by_ref().take(limit).read_to_end(&mut body);
    let text = |json: &serde_json::Value, key: &str| {
        json.get(key)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    match serde_json::from_slice::<serde_json::Value>(&body) {
        Ok(json) => format!(
            "the feed refused the request with {status} {}: {}",
            text(&json, "error"),
            text(&json, "message")
        ),
        Err(_) => format!("the feed refused the request with {status}"),
    }
}

/// Return `text` in the form encoding of a query: each byte that is not a
/// letter, a digit or one of `-._~` as `%XX`.
pub(crate) fn form_encode(text: &str) -> String {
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

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::mpsc;

    use super::*;

    /// A line of the feed for the tid `tid` with the objects `objects`.
    fn line(tid: u64, method: Option<&str>, objects: &str) -> String {
        let extension = match method {
            Some(method) => format!("{{\"zoe.request_method\":\"{method}\"}}"),
            None => "{}".to_owned(),
        };
        format!(
            "{{\"tid\":\"{}\",\"user\":\"u\",\"description\":\"d\",\"extension\":{extension},\"objects\":[{objects}]}}\n",
            Tid(tid).repr()
        )
    }

    /// Wait until the state of `tail` passes `until`.
    fn follow(tail: &Tail, until: impl Fn(&TailState) -> bool) -> TailState {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let state = tail.state();
            if until(&state) {
                return state;
            }
            let left = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_else(|| panic!("the tail did not reach the state: {state:?}"));
            tail.wait(state.version, left);
        }
    }

    /// Serve each reply of `replies` to one connect of the admin port, in
    /// order. Send the request line of each connect to the channel. The
    /// stream of each reply but the last ends after the reply, so the tail
    /// connects again. The stream of the last reply stays open.
    fn admin(replies: Vec<String>) -> (String, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (send, requests) = mpsc::channel();
        std::thread::spawn(move || {
            let mut last = None;
            let count = replies.len();
            for (at, reply) in replies.into_iter().enumerate() {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut first = String::new();
                reader.read_line(&mut first).unwrap();
                let _ = send.send(first.trim_end().to_owned());
                stream.write_all(reply.as_bytes()).unwrap();
                if at + 1 < count {
                    let _ = stream.shutdown(Shutdown::Write);
                }
                last = Some(stream);
            }
            // Keep the last stream open until the tail goes.
            let _ = listener.accept();
            drop(last);
        });
        (address, requests)
    }

    fn stream(body: &str) -> String {
        format!("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\n\r\n{body}")
    }

    #[test]
    fn a_tail_holds_each_commit_once_and_connects_again_after_its_last_tid() {
        let mapping = "[\"0x01\",\"m.C\"]";
        let first = stream(&format!(
            "{}\n{}{}",
            line(0x10, Some("GET"), mapping),
            line(0x11, None, "[\"0x02\",null]"),
            // A cut line at the end is not a message.
            "{\"tid\""
        ));
        // The second stream gives the last commit again, then a new one.
        let second = stream(&format!(
            "{}{}",
            line(0x11, None, ""),
            line(
                0x12,
                Some("head"),
                &format!("{mapping},[\"0x03\",\"<unknown>\"]")
            )
        ));
        let (address, requests) = admin(vec![first, second]);
        let tail = Tail::start(&address, "a b", Tid(0x0f)).unwrap();
        let state = follow(&tail, |state| state.last == Tid(0x12));
        assert_eq!(state.received, 3);
        assert_eq!(state.connects, 2);
        let tids: Vec<Tid> = tail.commits().iter().map(|commit| commit.tid).collect();
        assert_eq!(tids, [Tid(0x10), Tid(0x11), Tid(0x12)]);
        assert_eq!(tail.since(2).len(), 1);
        assert_eq!(tail.commits()[1].objects[0].class, None);
        assert_eq!(
            requests.recv().unwrap(),
            "GET /feed?storage=a%20b&from=0x0f HTTP/1.1"
        );
        assert_eq!(
            requests.recv().unwrap(),
            "GET /feed?storage=a%20b&from=0x11 HTTP/1.1"
        );
        let report = tail.report();
        assert_eq!((report.from, report.to), (Tid(0x10), Tid(0x12)));
        assert_eq!(report.transactions, 2);
        // The record whose class does not decode counts nothing.
        assert_eq!(report.by_class["m.C"].count, 2);
        assert_eq!(report.by_class.len(), 1);
    }

    #[test]
    fn a_refusal_stops_the_tail_with_its_error() {
        let body = "{\"error\":\"unknown_storage\",\"message\":\"no storage x\"}";
        let refused = format!(
            "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let (address, _requests) = admin(vec![refused]);
        let tail = Tail::start(&address, "x", Tid(0)).unwrap();
        let state = follow(&tail, |state| state.status == TailStatus::Failed);
        let error = state.error.unwrap();
        assert!(
            error.contains("404 unknown_storage: no storage x"),
            "{error}"
        );
    }

    #[test]
    fn a_tail_holds_its_newest_commits_and_objects() {
        let mut inner = Inner {
            status: TailStatus::Following,
            last: Tid(0),
            received: 0,
            connects: 1,
            error: None,
            version: 0,
            commits: VecDeque::new(),
            report: WritesOnGet::new(Tid(1), Tid(0)),
            paused: false,
            pauses: 0,
            stopped: false,
            stream: None,
        };
        let object = |oid| TailObject {
            oid: Oid(oid),
            class: Some("m.C".to_owned()),
        };
        for tid in 1..=(TAIL_LIMIT as u64 + 2) {
            let all = if tid == 1 {
                (0..OBJECT_LIMIT as u64 + 1).map(object).collect()
            } else {
                Vec::new()
            };
            add(
                &mut inner,
                Received {
                    tid: Tid(tid),
                    user: String::new(),
                    description: String::new(),
                    method: Some("GET".to_owned()),
                    unread: false,
                    all,
                },
            );
        }
        assert_eq!(inner.commits.len(), TAIL_LIMIT);
        assert_eq!(inner.commits[0].seq, 3);
        assert_eq!(inner.received, TAIL_LIMIT as u64 + 2);
        // The report counts every commit since the start.
        assert_eq!(inner.report.records, OBJECT_LIMIT as u64 + 1);
        // A commit whose tid is not after the last tid is dropped.
        let last = inner.last;
        add(
            &mut inner,
            Received {
                tid: last,
                user: String::new(),
                description: String::new(),
                method: None,
                unread: false,
                all: Vec::new(),
            },
        );
        assert_eq!(inner.received, TAIL_LIMIT as u64 + 2);
    }

    #[test]
    fn a_commit_holds_its_first_objects_and_their_count() {
        let mut inner = Inner {
            status: TailStatus::Following,
            last: Tid(0),
            received: 0,
            connects: 1,
            error: None,
            version: 0,
            commits: VecDeque::new(),
            report: WritesOnGet::new(Tid(1), Tid(0)),
            paused: false,
            pauses: 0,
            stopped: false,
            stream: None,
        };
        // The first objects are deletions. The objects past them have
        // classes, and the last one has a class of its own.
        let all = (0..OBJECT_LIMIT as u64 + 5)
            .map(|oid| TailObject {
                oid: Oid(oid),
                class: match oid {
                    oid if oid < OBJECT_LIMIT as u64 => None,
                    oid if oid == OBJECT_LIMIT as u64 + 4 => Some("m.Late".to_owned()),
                    _ => Some("m.C".to_owned()),
                },
            })
            .collect();
        add(
            &mut inner,
            Received {
                tid: Tid(1),
                user: String::new(),
                description: String::new(),
                method: None,
                unread: true,
                all,
            },
        );
        assert_eq!(inner.commits[0].count, OBJECT_LIMIT + 5);
        assert_eq!(inner.commits[0].objects.len(), OBJECT_LIMIT);
        // The classes come from every object, in name order.
        assert_eq!(inner.commits[0].classes, ["m.C", "m.Late"]);
        assert_eq!(inner.commits[0].class_count, 2);
        assert_eq!(inner.report.unread, 1);
        let json = serde_json::to_value(&inner.commits[0]).unwrap();
        assert_eq!(json["tid"], "0x01");
        assert_eq!(json["class_count"], 2);
        assert_eq!(json["objects"][1]["oid"], "0x01");
    }

    #[test]
    fn a_commit_holds_at_most_its_first_classes_in_name_order() {
        let mut inner = Inner {
            status: TailStatus::Following,
            last: Tid(0),
            received: 0,
            connects: 1,
            error: None,
            version: 0,
            commits: VecDeque::new(),
            report: WritesOnGet::new(Tid(1), Tid(0)),
            paused: false,
            pauses: 0,
            stopped: false,
            stream: None,
        };
        let all = (0..CLASS_LIMIT as u64 + 10)
            .rev()
            .map(|oid| TailObject {
                oid: Oid(oid),
                class: Some(format!("m.C{oid:03}")),
            })
            .collect();
        add(
            &mut inner,
            Received {
                tid: Tid(1),
                user: String::new(),
                description: String::new(),
                method: None,
                unread: false,
                all,
            },
        );
        // The count of the distinct classes tells that the list is cut.
        assert_eq!(inner.commits[0].class_count, CLASS_LIMIT + 10);
        let classes = &inner.commits[0].classes;
        assert_eq!(classes.len(), CLASS_LIMIT);
        assert_eq!(classes[0], "m.C000");
        assert_eq!(
            classes[CLASS_LIMIT - 1],
            format!("m.C{:03}", CLASS_LIMIT - 1)
        );
    }

    #[test]
    fn a_tail_connects_to_each_address_of_its_admin_address() {
        let (address, _requests) = admin(vec![stream(&line(0x10, None, ""))]);
        // `localhost` can resolve to `::1` first, where nothing listens.
        let port = address.rsplit_once(':').unwrap().1;
        let tail = Tail::start(&format!("localhost:{port}"), "1", Tid(0x0f)).unwrap();
        let state = follow(&tail, |state| state.received == 1);
        assert_eq!(state.last, Tid(0x10));
    }

    /// Serve each reply of `replies` to one connect of the admin port, in
    /// order, as `admin` does. Keep each stream open until the tail goes,
    /// so only the tail ends a stream.
    fn admin_open(replies: Vec<String>) -> (String, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (send, requests) = mpsc::channel();
        std::thread::spawn(move || {
            let mut open = Vec::new();
            for reply in replies {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut first = String::new();
                reader.read_line(&mut first).unwrap();
                let _ = send.send(first.trim_end().to_owned());
                stream.write_all(reply.as_bytes()).unwrap();
                open.push(stream);
            }
            let _ = listener.accept();
            drop(open);
        });
        (address, requests)
    }

    #[test]
    fn a_resume_after_a_pause_in_the_replay_of_a_410_reads_after_the_replay() {
        let body = "{\"error\":\"packed\",\"message\":\"a pack removed the start tid\"}";
        let packed = format!(
            "HTTP/1.1 410 Gone\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        // The replay from 0x00 gives two commits up to the start, which the
        // tail drops, then a new one.
        let replay = stream(&format!(
            "{}{}{}",
            line(0x03, None, ""),
            line(0x04, None, ""),
            line(0x06, None, "")
        ));
        let (address, requests) = admin_open(vec![packed, replay, stream("")]);
        let tail = Tail::start(&address, "1", Tid(0x05)).unwrap();
        follow(&tail, |state| state.last == Tid(0x06));
        tail.pause();
        tail.resume();
        follow(&tail, |state| state.connects == 2);
        let lines: Vec<String> = requests.iter().take(3).collect();
        assert_eq!(
            lines,
            [
                "GET /feed?storage=1&from=0x05 HTTP/1.1",
                "GET /feed?storage=1&from=0x00 HTTP/1.1",
                "GET /feed?storage=1&from=0x06 HTTP/1.1",
            ]
        );
        assert_eq!(tail.state().received, 1);
    }

    #[test]
    fn a_storage_name_is_form_encoded() {
        assert_eq!(form_encode("1"), "1");
        assert_eq!(form_encode("a b&c=d"), "a%20b%26c%3Dd");
        assert_eq!(form_encode("é"), "%C3%A9");
    }
}
