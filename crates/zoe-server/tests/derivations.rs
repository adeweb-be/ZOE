//! Acceptance test of the derivations through `zoe serve` (ADR 0064,
//! sections 6 to 9, 11 and 12).
//!
//! A connection that declares the extension `derivations` calls
//! `derivation_put`, `derivation_get`, `derivation_list`,
//! `derivation_delete` and `derivation_drop` outside any transaction. The
//! native client of `zoe-client` makes the calls. A put sends no
//! invalidation to the other clients. A connection that does not declare
//! the extension gets `ValueError` for each call, and the connection stays
//! open. A read-only connection gets `ReadOnlyError` for each write.
//! `/metrics` counts the puts, the hits and the misses by kind
//! (`zoe_derivations_total`). `zoe verify` reads every part of every
//! value, gives the values and the bytes of each kind, and names a damaged
//! value by its oid, its tid, its kind and its name, never by its bytes.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use zoe_client::{Client, Error, Options, Tokio};
use zoe_core::{Oid, Tid, testing};

mod common;

use common::{Server, Value, fresh_dir, open_store, record, s, zoe};

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(30);

/// The extension of the derivations.
const DERIVATIONS: &str = "derivations";

/// The `len` bytes of a value that a test can find again in a text: a
/// marker, then 50 bytes that zstd does not shrink, again and again.
fn value(len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut bytes = Vec::with_capacity(len + 64);
    while bytes.len() < len {
        bytes.extend_from_slice(b"derived-value-");
        for _ in 0..50 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            bytes.push((state >> 56) as u8);
        }
    }
    bytes.truncate(len);
    bytes
}

/// Open a native client of the storage `1` of `addr` that declares
/// `extensions`, read-only or not.
async fn open(addr: SocketAddr, extensions: &[&str], read_only: bool) -> Client {
    let options = Options {
        read_only,
        extensions: extensions.iter().map(|name| name.to_string()).collect(),
        ..Options::default()
    };
    Client::open(Arc::new(Tokio), addr, "1", &options)
        .await
        .unwrap()
}

/// Commit `data` for a new oid through `client`. Return the oid and the
/// tid of the commit.
async fn commit_new(client: &Client, data: &[u8]) -> (Oid, Tid) {
    let oid = client.new_oids(1).await.unwrap()[0];
    let mut txn = client.begin(b"user", b"description", b"").await.unwrap();
    txn.store(oid, Tid(0), data).await.unwrap();
    txn.vote().await.unwrap();
    (oid, txn.finish().await.unwrap())
}

/// The class of the exception of a server error, or a panic.
fn class_of<T: std::fmt::Debug>(result: Result<T, Error>) -> String {
    match result {
        Err(Error::Server { class, .. }) => class,
        other => panic!("not an error of the server: {other:?}"),
    }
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

/// The value of the sample `zoe_derivations_total` of the storage `1`
/// with `kind` and `op`, or 0 when the text has none.
fn derivations_total(text: &str, kind: &str, op: &str) -> u64 {
    let sample = format!("zoe_derivations_total{{storage=\"1\",kind=\"{kind}\",op=\"{op}\"}} ");
    text.lines()
        .find_map(|line| line.strip_prefix(&sample))
        .map_or(0, |n| n.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_calls_run_through_zoe_serve_with_the_native_client() {
    let dir = fresh_dir("derivations-calls");
    let server = Server::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let client = open(server.addr, &[DERIVATIONS], false).await;
    assert_eq!(client.extensions(), [DERIVATIONS]);
    let (oid, tid) = commit_new(&client, &record(b"image")).await;

    // A value of three parts, an empty value, and a value of another name.
    let large = value(70_000);
    client
        .derivation_put(oid, tid, "thumb", b"large", &large, Some(86_400))
        .await
        .unwrap();
    client
        .derivation_put(oid, tid, "thumb", b"empty", b"", None)
        .await
        .unwrap();
    client
        .derivation_put(
            oid,
            tid,
            "thumb",
            "petite-\u{e9}".as_bytes(),
            b"small",
            None,
        )
        .await
        .unwrap();
    let get = |name: &'static [u8]| client.derivation_get(oid, tid, "thumb", name);
    assert_eq!(get(b"large").await.unwrap(), Some(large.clone()));
    assert_eq!(get(b"empty").await.unwrap(), Some(Vec::new()));
    assert_eq!(
        get("petite-\u{e9}".as_bytes()).await.unwrap(),
        Some(b"small".to_vec())
    );
    assert_eq!(get(b"none").await.unwrap(), None);
    assert_eq!(
        client
            .derivation_get(oid, tid, "other", b"large")
            .await
            .unwrap(),
        None
    );

    // A put replaces the value of its key.
    client
        .derivation_put(oid, tid, "thumb", b"empty", b"full", None)
        .await
        .unwrap();
    assert_eq!(get(b"empty").await.unwrap(), Some(b"full".to_vec()));

    // The list gives the tid, the name and the length of each value, in
    // the order of the names.
    let listed = client.derivation_list(oid, "thumb").await.unwrap();
    assert_eq!(
        listed,
        vec![
            (tid, b"empty".to_vec(), 4),
            (tid, b"large".to_vec(), 70_000),
            (tid, "petite-\u{e9}".as_bytes().to_vec(), 5),
        ]
    );
    assert_eq!(client.derivation_list(oid, "other").await.unwrap(), vec![]);

    client
        .derivation_delete(oid, tid, "thumb", b"empty")
        .await
        .unwrap();
    assert_eq!(get(b"empty").await.unwrap(), None);
    // A delete of a key without a value changes nothing.
    client
        .derivation_delete(oid, tid, "thumb", b"empty")
        .await
        .unwrap();

    // A drop removes at most its limit, and gives the number it removed.
    assert_eq!(client.derivation_drop("thumb", 1).await.unwrap(), 1);
    assert_eq!(client.derivation_drop("thumb", 1000).await.unwrap(), 1);
    assert_eq!(client.derivation_drop("thumb", 1000).await.unwrap(), 0);
    assert_eq!(client.derivation_list(oid, "thumb").await.unwrap(), vec![]);

    // A record that the store does not hold, a name that is not UTF-8 and a
    // bad kind fail with `ValueError`, and the connection stays open.
    let missing = Tid(tid.0 - 1);
    let refused = client
        .derivation_put(oid, missing, "thumb", b"large", b"x", None)
        .await;
    assert_eq!(class_of(refused), "builtins.ValueError");
    let refused = client
        .derivation_put(oid, tid, "thumb", b"\xff", b"x", None)
        .await;
    assert_eq!(class_of(refused), "builtins.ValueError");
    let refused = client.derivation_get(oid, tid, "", b"large").await;
    assert_eq!(class_of(refused), "builtins.ValueError");
    client.ping().await.unwrap();

    // The metrics count each put, each hit and each miss, by kind.
    let text = metrics(server.admin.unwrap());
    assert_eq!(derivations_total(&text, "thumb", "put"), 4, "{text}");
    assert_eq!(derivations_total(&text, "thumb", "hit"), 4, "{text}");
    assert_eq!(derivations_total(&text, "thumb", "miss"), 2, "{text}");
    assert_eq!(derivations_total(&text, "other", "miss"), 1, "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_put_sends_no_invalidation() {
    let dir = fresh_dir("derivations-invalidations");
    let server = Server::path(&dir.join("store"));
    let writer = open(server.addr, &[DERIVATIONS], false).await;
    let other = open(server.addr, &[DERIVATIONS], false).await;
    let mut invalidations = other.invalidations();
    let (oid, tid) = commit_new(&writer, &record(b"image")).await;
    let first = tokio::time::timeout(WAIT, invalidations.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((first.tid, first.oids), (tid, vec![oid]));

    for name in [b"one".as_slice(), b"two", b"three"] {
        writer
            .derivation_put(oid, tid, "thumb", name, &value(40_000), None)
            .await
            .unwrap();
    }
    writer
        .derivation_delete(oid, tid, "thumb", b"one")
        .await
        .unwrap();
    assert_eq!(writer.derivation_drop("thumb", 1000).await.unwrap(), 2);
    // The server sends the frames of a connection in order, so a reply to
    // the other client comes after any invalidation of the calls before.
    other.ping().await.unwrap();
    assert_eq!(invalidations.try_recv().unwrap(), None);
    assert_eq!(other.last_transaction(), tid);

    // A commit still sends its invalidation.
    let (_, later) = commit_new(&writer, &record(b"other")).await;
    let next = tokio::time::timeout(WAIT, invalidations.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.tid, later);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_without_the_extension_gets_value_error() {
    let dir = fresh_dir("derivations-undeclared");
    let server = Server::path(&dir.join("store"));
    let declared = open(server.addr, &[DERIVATIONS], false).await;
    let (oid, tid) = commit_new(&declared, &record(b"image")).await;
    declared
        .derivation_put(oid, tid, "thumb", b"large", b"value", None)
        .await
        .unwrap();

    for extensions in [&[][..], &["kv"][..]] {
        let client = open(server.addr, extensions, false).await;
        // The client refuses the call and sends nothing.
        assert!(matches!(
            client.derivation_get(oid, tid, "thumb", b"large").await,
            Err(Error::Unsupported(_))
        ));
        // The server refuses each call of the extension, and the
        // connection stays open.
        let (oid, tid) = (
            Value::Binary(oid.0.to_be_bytes().to_vec()),
            Value::Binary(tid.0.to_be_bytes().to_vec()),
        );
        let (kind, name) = (Value::from("thumb"), Value::Binary(b"large".to_vec()));
        let calls = [
            (
                "derivation_put",
                vec![
                    oid.clone(),
                    tid.clone(),
                    kind.clone(),
                    name.clone(),
                    Value::Binary(b"x".to_vec()),
                    Value::Nil,
                ],
            ),
            (
                "derivation_get",
                vec![oid.clone(), tid.clone(), kind.clone(), name.clone()],
            ),
            ("derivation_list", vec![oid.clone(), kind.clone()]),
            (
                "derivation_delete",
                vec![oid.clone(), tid.clone(), kind.clone(), name.clone()],
            ),
            ("derivation_drop", vec![kind.clone(), Value::from(10)]),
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
    assert_eq!(
        declared
            .derivation_get(oid, tid, "thumb", b"large")
            .await
            .unwrap(),
        Some(b"value".to_vec())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_connection_is_refused_the_writes() {
    let dir = fresh_dir("derivations-read-only");
    let server = Server::path(&dir.join("store"));
    let writer = open(server.addr, &[DERIVATIONS], false).await;
    let (oid, tid) = commit_new(&writer, &record(b"image")).await;
    writer
        .derivation_put(oid, tid, "thumb", b"large", b"value", None)
        .await
        .unwrap();

    let reader = open(server.addr, &[DERIVATIONS], true).await;
    assert!(reader.read_only());
    let read_only = "ZODB.POSException.ReadOnlyError";
    let put = reader
        .derivation_put(oid, tid, "thumb", b"other", b"x", None)
        .await;
    assert_eq!(class_of(put), read_only);
    let delete = reader.derivation_delete(oid, tid, "thumb", b"large").await;
    assert_eq!(class_of(delete), read_only);
    assert_eq!(
        class_of(reader.derivation_drop("thumb", 1000).await),
        read_only
    );

    // The reads work, and the refused writes changed nothing.
    assert_eq!(
        reader
            .derivation_get(oid, tid, "thumb", b"large")
            .await
            .unwrap(),
        Some(b"value".to_vec())
    );
    assert_eq!(
        reader.derivation_list(oid, "thumb").await.unwrap(),
        vec![(tid, b"large".to_vec(), 5)]
    );
    assert_eq!(
        reader
            .derivation_get(oid, tid, "thumb", b"other")
            .await
            .unwrap(),
        None
    );
}

#[test]
fn zoe_verify_reads_every_derivation_and_names_a_damaged_one_by_its_key() {
    let dir = fresh_dir("derivations-verify");
    let path = dir.join("store");
    let (oid, tid) = {
        let store = open_store(&path);
        let oid = testing::new_oid(&store);
        let tid = testing::commit(&store, oid, Tid::ZERO, &record(b"image"));
        store
            .derivation_put(oid, tid, "thumb", "large", &value(70_000), None)
            .unwrap();
        store
            .derivation_put(oid, tid, "thumb", "small", &value(100), None)
            .unwrap();
        store
            .derivation_put(oid, tid, "zoe.vectors.model", "0", &value(3_000), None)
            .unwrap();
        (oid, tid)
    };

    // A sound store: every value reads, and the report counts them.
    let sound = zoe(&["verify", "--path", s(&path), "--format", "json"], &[]);
    assert_eq!(sound.status.code(), Some(0), "{sound:?}");
    let report: serde_json::Value = serde_json::from_slice(&sound.stdout).unwrap();
    assert_eq!(
        report["derivations"],
        serde_json::json!({
            "thumb": {"values": 2, "bytes": 70_100},
            "zoe.vectors.model": {"values": 1, "bytes": 3_000},
        })
    );
    let text = zoe(&["verify", "--path", s(&path)], &[]);
    assert_eq!(text.status.code(), Some(0), "{text:?}");
    let stdout = String::from_utf8(text.stdout).unwrap();
    assert!(
        stdout.contains("derivations of \"thumb\": 2 values, 70100 bytes"),
        "{stdout}"
    );

    // A flipped bit in the second part of the large value.
    {
        let store = open_store(&path);
        let key = testing::derivation_key(oid, tid, "thumb", "large", 1);
        let mut frame = testing::read_derivation_frame(&store, &key).unwrap();
        let last = frame.len() - 1;
        frame[last] ^= 0x10;
        testing::write_derivation_frame(&store, &key, Some(&frame)).unwrap();
    }
    for format in ["text", "json"] {
        let damaged = zoe(&["verify", "--path", s(&path), "--format", format], &[]);
        assert_eq!(damaged.status.code(), Some(1), "{damaged:?}");
        let stdout = String::from_utf8_lossy(&damaged.stdout);
        let stderr = String::from_utf8_lossy(&damaged.stderr);
        for line in [&stdout, &stderr] {
            assert!(!line.contains("derived-value"), "a value in:\n{line}");
        }
        if format == "json" {
            let report: serde_json::Value = serde_json::from_slice(&damaged.stdout).unwrap();
            let findings = report["checksums"].as_array().unwrap();
            assert_eq!(findings.len(), 1, "{report}");
            assert_eq!(findings[0]["oid"], oid.0);
            assert_eq!(findings[0]["tid"], tid.0);
            let error = findings[0]["error"].as_str().unwrap();
            assert!(
                error.starts_with("derivation of kind \"thumb\" named \"large\""),
                "{error}"
            );
            // The damaged value no longer counts; the others still do.
            assert_eq!(
                report["derivations"]["thumb"],
                serde_json::json!({"values": 1, "bytes": 100})
            );
        } else {
            let line = format!(
                "oid {}, tid {}: derivation of kind \"thumb\" named \"large\"",
                oid.hex(),
                tid.hex()
            );
            assert!(stdout.contains(&line), "{stdout}");
        }
    }
}
