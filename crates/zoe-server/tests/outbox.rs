//! Acceptance test of the outbox through `zoe serve` (ADR 0064, sections 1
//! to 5, 9 and 12).
//!
//! A connection that declares the extension `outbox` stages messages with
//! `outbox_put` in a transaction, and calls `outbox_subscribe`,
//! `outbox_read`, `outbox_acknowledge` and `outbox_unsubscribe` outside
//! any transaction. The native client of `zoe-client` makes the calls. Two
//! consumers of one topic each get every message of an acknowledged commit
//! at least once, in commit order, across a SIGKILL of the server and a
//! reconnect, and no message of a transaction that aborted. A connection
//! that does not declare the extension gets `ValueError` for each call, and
//! the connection stays open.
//!
//! A named consumer of the feed (section 5) subscribes with
//! `POST /admin/subscribe`, reads `GET /feed?consumer=NAME`, moves its
//! position with `POST /admin/acknowledge`, and resumes after its stored
//! position after a restart of the server. `zoe admin` and
//! `zoe feed --consumer` make the same calls. `/metrics` counts the
//! messages of the commits (`zoe_outbox_messages_total`).

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value as Json;
use zoe_client::{Client, Error, Options, Tokio};
use zoe_core::{Oid, Tid};

mod common;

use common::{
    Server, Value, assert_exit, fresh_dir, record, s, spawn_until_output, zoe, zoe_command,
};

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(30);

/// The extension of the outbox.
const OUTBOX: &str = "outbox";

/// The topic of the tests.
const TOPIC: &[u8] = b"jobs";

/// Open a native client of the storage `1` of `addr` that declares
/// `extensions`.
async fn open(addr: SocketAddr, extensions: &[&str]) -> Client {
    let options = Options {
        extensions: extensions.iter().map(|name| name.to_string()).collect(),
        ..Options::default()
    };
    Client::open(Arc::new(Tokio), addr, "1", &options)
        .await
        .unwrap()
}

/// Commit a record of `oid` over `serial` with the messages `payloads` on
/// `TOPIC` through `client`, or abort the transaction with `abort`. Return
/// the tid of the commit.
async fn commit(
    client: &Client,
    oid: Oid,
    serial: Tid,
    payloads: &[Vec<u8>],
    abort: bool,
) -> Option<Tid> {
    let mut txn = client.begin(b"", b"", b"").await.unwrap();
    txn.store(oid, serial, &record(b"value")).await.unwrap();
    for payload in payloads {
        txn.outbox_put(TOPIC, payload).await.unwrap();
    }
    if abort {
        txn.abort().await.unwrap();
        return None;
    }
    txn.vote().await.unwrap();
    Some(txn.finish().await.unwrap())
}

/// Read every message of `consumer` after its position, read after read,
/// and return the tid and the payload of each. Each commit of the tests
/// holds two messages, so a read of 4 messages ends at the end of a commit,
/// and the next read starts after its tid.
async fn read_all(client: &Client, consumer: &[u8]) -> Vec<(Tid, Vec<u8>)> {
    let mut messages = Vec::new();
    let mut after = None;
    loop {
        let read = client.outbox_read(TOPIC, consumer, after, 4).await.unwrap();
        let Some(&(last, _, _)) = read.last() else {
            return messages;
        };
        messages.extend(read.into_iter().map(|(tid, _, payload)| (tid, payload)));
        after = Some(last);
    }
}

/// The class of the exception of a server error, or a panic.
fn class_of<T: std::fmt::Debug>(result: Result<T, Error>) -> String {
    match result {
        Err(Error::Server { class, .. }) => class,
        other => panic!("not an error of the server: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_consumers_get_every_message_at_least_once_across_a_kill_and_a_reconnect() {
    let dir = fresh_dir("outbox-kill");
    let mut server = Server::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let client = open(server.addr, &[OUTBOX]).await;
    assert_eq!(client.extensions(), [OUTBOX]);
    let start = client.outbox_subscribe(TOPIC, b"mailer").await.unwrap();
    assert_eq!(
        client.outbox_subscribe(TOPIC, b"indexer").await.unwrap(),
        start
    );

    // Five commits of two messages each, and a transaction that aborts.
    let oid = client.new_oids(1).await.unwrap()[0];
    let mut serial = Tid(0);
    let mut sent = Vec::new();
    for round in 0..5u8 {
        let payloads = vec![vec![b'a', round], vec![b'b', round]];
        serial = commit(&client, oid, serial, &payloads, false)
            .await
            .unwrap();
        sent.extend(payloads.into_iter().map(|payload| (serial, payload)));
        if round == 2 {
            let lost = vec![b"aborted".to_vec()];
            assert!(commit(&client, oid, serial, &lost, true).await.is_none());
        }
    }
    let read = client
        .outbox_read(TOPIC, b"mailer", None, 1000)
        .await
        .unwrap();
    let indexes: Vec<u32> = read.iter().map(|&(_, index, _)| index).collect();
    assert_eq!(indexes, [0, 1].repeat(5));

    // The mailer handles the messages of the first three commits and
    // acknowledges them. The indexer handles all of them and acknowledges
    // none.
    let mut mailer = read_all(&client, b"mailer").await;
    assert_eq!(mailer, sent);
    let handled = sent[5].0;
    assert_eq!(
        client
            .outbox_acknowledge(TOPIC, b"mailer", handled)
            .await
            .unwrap(),
        handled
    );
    let mut indexer = read_all(&client, b"indexer").await;
    assert_eq!(indexer, sent);
    assert!(
        metrics(server.admin.unwrap()).contains("zoe_outbox_messages_total{storage=\"1\"} 10\n")
    );

    // Three more commits, then a SIGKILL right after the last finish.
    for round in 5..8u8 {
        let payloads = vec![vec![b'a', round], vec![b'b', round]];
        serial = commit(&client, oid, serial, &payloads, false)
            .await
            .unwrap();
        sent.extend(payloads.into_iter().map(|payload| (serial, payload)));
    }
    server.kill();
    drop(client);
    server.restart();
    let client = open(server.addr, &[OUTBOX]).await;

    // Each consumer reads from its stored position again.
    assert_eq!(
        client.outbox_subscribe(TOPIC, b"mailer").await.unwrap(),
        handled
    );
    assert_eq!(
        client.outbox_subscribe(TOPIC, b"indexer").await.unwrap(),
        start
    );
    let again = read_all(&client, b"mailer").await;
    assert_eq!(again, sent[6..]);
    mailer.extend(again);
    let again = read_all(&client, b"indexer").await;
    assert_eq!(again, sent);
    indexer.extend(again);

    // Each consumer got every message at least once, and no message of the
    // aborted transaction.
    let every: BTreeSet<_> = sent.iter().cloned().collect();
    for got in [&mailer, &indexer] {
        let got: BTreeSet<_> = got.iter().cloned().collect();
        assert_eq!(got, every);
    }

    // An unsubscribed consumer is unknown: `ValueError`.
    client.outbox_unsubscribe(TOPIC, b"indexer").await.unwrap();
    let refused = client.outbox_read(TOPIC, b"indexer", None, 10).await;
    assert_eq!(class_of(refused), "builtins.ValueError");
    // A tid after the last published tid moves nothing.
    let refused = client
        .outbox_acknowledge(TOPIC, b"mailer", Tid(u64::MAX))
        .await;
    assert_eq!(class_of(refused), "builtins.ValueError");
    assert_eq!(
        client.outbox_subscribe(TOPIC, b"mailer").await.unwrap(),
        handled
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_without_the_extension_gets_value_error() {
    let dir = fresh_dir("outbox-undeclared");
    let server = Server::path(&dir.join("store"));
    let declared = open(server.addr, &[OUTBOX]).await;
    declared.outbox_subscribe(TOPIC, b"mailer").await.unwrap();

    for extensions in [&[][..], &["kv"][..]] {
        let client = open(server.addr, extensions).await;
        // The client refuses the call and sends nothing.
        assert!(matches!(
            client.outbox_read(TOPIC, b"mailer", None, 10).await,
            Err(Error::Unsupported(_))
        ));
        let mut txn = client.begin(b"", b"", b"").await.unwrap();
        assert!(matches!(
            txn.outbox_put(TOPIC, b"x").await,
            Err(Error::Unsupported(_))
        ));
        txn.abort().await.unwrap();
        // The server refuses each call of the extension, and the
        // connection stays open.
        let (topic, consumer) = (Value::Binary(TOPIC.to_vec()), Value::Binary(b"m".to_vec()));
        let calls = [
            ("outbox_subscribe", vec![topic.clone(), consumer.clone()]),
            (
                "outbox_read",
                vec![topic.clone(), consumer.clone(), Value::Nil, Value::from(10)],
            ),
            (
                "outbox_acknowledge",
                vec![topic.clone(), consumer.clone(), Value::Binary(vec![0; 8])],
            ),
            ("outbox_unsubscribe", vec![topic.clone(), consumer.clone()]),
        ];
        for (method, args) in calls {
            assert_eq!(
                class_of(client.call(method, args).await),
                "builtins.ValueError",
                "{method}"
            );
        }
        client.ping().await.unwrap();
    }
    // The refused calls changed nothing.
    let consumers = declared.outbox_read(TOPIC, b"m", None, 10).await;
    assert_eq!(class_of(consumers), "builtins.ValueError");
    assert_eq!(
        declared
            .outbox_read(TOPIC, b"mailer", None, 10)
            .await
            .unwrap(),
        vec![]
    );
}

/// Send `METHOD PATH` to the admin port `admin`. Return the status and the
/// JSON body.
fn admin_call(admin: SocketAddr, method: &str, path: &str) -> (u16, Json) {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap())
}

/// Return the body of `GET /metrics` on the admin port `admin`.
fn metrics(admin: SocketAddr) -> String {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(
        stream,
        "GET /metrics HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    response.split_once("\r\n\r\n").unwrap().1.to_string()
}

/// Return `tid` in ZODB form, as the admin port gives it.
fn repr(tid: Tid) -> String {
    tid.repr()
}

/// A stream of the feed after its head.
struct Feed(BufReader<TcpStream>);

impl Feed {
    /// Send `GET /feed?QUERY` to `admin`. Return the stream, or the status
    /// and the JSON body of the refusal.
    fn open(admin: SocketAddr, query: &str) -> Result<Feed, (u16, Json)> {
        let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        write!(stream, "GET /feed?{query} HTTP/1.1\r\nHost: zoe\r\n\r\n").unwrap();
        let mut reader = BufReader::new(stream);
        let mut status = String::new();
        reader.read_line(&mut status).unwrap();
        let status: u16 = status.split(' ').nth(1).unwrap().parse().unwrap();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
        }
        if status != 200 {
            let mut body = Vec::new();
            reader.read_to_end(&mut body).unwrap();
            return Err((status, serde_json::from_slice(&body).unwrap()));
        }
        Ok(Feed(reader))
    }

    /// Return the tid of the next message, skipping the heartbeats, or
    /// `None` when none comes within `wait`.
    fn next(&mut self, wait: Duration) -> Option<Tid> {
        let deadline = Instant::now() + wait;
        let mut line = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return None;
            }
            self.0.get_ref().set_read_timeout(Some(left)).unwrap();
            match self.0.read_until(b'\n', &mut line) {
                Ok(0) => panic!("the stream ended"),
                Ok(_) if line == b"\n" => line.clear(),
                Ok(_) if line.ends_with(b"\n") => {
                    let message: Json = serde_json::from_slice(&line).unwrap();
                    return Some(tid_of(message["tid"].as_str().unwrap()));
                }
                Ok(_) => {}
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(error) => panic!("the stream failed: {error}"),
            }
        }
    }
}

/// Read a tid in ZODB form.
fn tid_of(text: &str) -> Tid {
    Tid(u64::from_str_radix(text.strip_prefix("0x").unwrap(), 16).unwrap())
}

/// Commit one record of a new oid through `client`. Return the tid.
async fn commit_one(client: &Client) -> Tid {
    let oid = client.new_oids(1).await.unwrap()[0];
    commit(client, oid, Tid(0), &[], false).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_consumer_of_the_feed_resumes_at_its_stored_tid_after_a_restart() {
    let dir = fresh_dir("outbox-feed-consumer");
    let mut server = Server::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let admin = server.admin.unwrap();
    let client = open(server.addr, &[]).await;
    let before = commit_one(&client).await;

    let (status, body) = admin_call(admin, "POST", "/admin/subscribe?storage=1&consumer=mirror");
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["consumer"], "mirror");
    assert_eq!(body["position"], repr(before));

    let tids = [
        commit_one(&client).await,
        commit_one(&client).await,
        commit_one(&client).await,
    ];
    let mut feed = Feed::open(admin, "storage=1&consumer=mirror").unwrap();
    for &tid in &tids {
        assert_eq!(feed.next(WAIT), Some(tid));
    }
    let path = format!(
        "/admin/acknowledge?storage=1&consumer=mirror&tid={}",
        repr(tids[1])
    );
    let (status, body) = admin_call(admin, "POST", &path);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["position"], repr(tids[1]));
    drop(feed);

    server.kill();
    drop(client);
    server.restart();
    let admin = server.admin.unwrap();
    let client = open(server.addr, &[]).await;
    let after = commit_one(&client).await;

    // The stream starts after the stored position.
    let mut feed = Feed::open(admin, "storage=1&consumer=mirror").unwrap();
    assert_eq!(feed.next(WAIT), Some(tids[2]));
    assert_eq!(feed.next(WAIT), Some(after));
    assert_eq!(feed.next(Duration::from_millis(300)), None);

    let (status, body) = admin_call(admin, "GET", "/admin/consumers?storage=1");
    assert_eq!(status, 200, "{body}");
    let consumers = body["consumers"].as_array().unwrap();
    assert_eq!(consumers.len(), 1, "{body}");
    assert_eq!(consumers[0]["topic"], "");
    assert_eq!(consumers[0]["consumer"], "mirror");
    assert_eq!(consumers[0]["position"], repr(tids[1]));
    assert_eq!(consumers[0]["state"], "live");
    assert_eq!(consumers[0]["behind"], 2);
    assert_eq!(consumers[0]["oldest"], repr(tids[2]));

    // The refusals.
    let refused = Feed::open(admin, "storage=1&consumer=nobody")
        .err()
        .unwrap();
    assert_eq!(refused.0, 404);
    assert_eq!(refused.1["error"], "unknown_consumer");
    let refused = Feed::open(admin, "storage=1&consumer=mirror&from=0x00")
        .err()
        .unwrap();
    assert_eq!(refused.0, 400);
    let path = "/admin/acknowledge?storage=1&consumer=mirror&tid=0x7fffffffffffffff";
    assert_eq!(admin_call(admin, "POST", path).0, 400);

    let (status, body) = admin_call(
        admin,
        "POST",
        "/admin/unsubscribe?storage=1&consumer=mirror",
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["removed"], true);
    let (_, body) = admin_call(admin, "GET", "/admin/consumers?storage=1");
    assert_eq!(body["consumers"], Json::Array(vec![]));
}

#[tokio::test(flavor = "multi_thread")]
async fn zoe_admin_and_zoe_feed_drive_a_named_consumer() {
    let dir = fresh_dir("outbox-cli");
    let server = Server::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let admin = server.admin.unwrap().to_string();
    let client = open(server.addr, &[]).await;
    let start = commit_one(&client).await;

    let output = zoe(
        &[
            "admin",
            "subscribe",
            "--admin",
            &admin,
            "--consumer",
            "mirror",
        ],
        &[],
    );
    assert_exit(&output, 0, "zoe admin subscribe");
    let reply: Json = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["position"], repr(start));

    // `zoe feed --consumer` prints the line of a commit and acknowledges
    // it.
    let tid = commit_one(&client).await;
    let mut command = zoe_command(&["feed", "--admin", &admin, "--consumer", "mirror"], &[]);
    command.stdout(Stdio::piped());
    let (mut child, mut stdout) = spawn_until_output(&mut command);
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    let message: Json = serde_json::from_str(&line).unwrap();
    assert_eq!(message["tid"], repr(tid));
    let deadline = Instant::now() + WAIT;
    loop {
        let output = zoe(
            &["admin", "consumers", "--admin", &admin],
            &[("ZOE_STORAGE_NAME", "1")],
        );
        assert_exit(&output, 0, "zoe admin consumers");
        let reply: Json = serde_json::from_slice(&output.stdout).unwrap();
        if reply["consumers"][0]["position"] == repr(tid) {
            break;
        }
        assert!(Instant::now() < deadline, "no acknowledgement: {reply}");
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();

    let output = zoe(
        &[
            "admin",
            "acknowledge",
            "--admin",
            &admin,
            "--consumer",
            "mirror",
            "--tid",
            &repr(start),
        ],
        &[],
    );
    assert_exit(&output, 0, "zoe admin acknowledge");
    let reply: Json = serde_json::from_slice(&output.stdout).unwrap();
    // The position never goes back.
    assert_eq!(reply["position"], repr(tid));

    let output = zoe(
        &["admin", "unsubscribe", "--admin", &admin],
        &[("ZOE_CONSUMER", "mirror")],
    );
    assert_exit(&output, 0, "zoe admin unsubscribe");
    let output = zoe(&["feed", "--admin", &admin, "--consumer", "mirror"], &[]);
    assert_exit(&output, 1, "zoe feed of an unknown consumer");
}
