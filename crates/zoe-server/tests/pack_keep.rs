//! Acceptance test of the marks through `zoe serve` and `zoe pack` (ADR
//! 0066, section 7).
//!
//! A connection that declares the extension `marks` stages a keep and a
//! release with `keepRevision` and `releaseRevision` in a transaction. The
//! native client of `zoe-client` makes the calls. A marked revision loads
//! with `loadSerial` after a pack past its tid, and an unmarked revision
//! beside it goes. After the release, the next pack removes it. A keep of
//! a revision that is not there fails the vote with `POSKeyError`, and an
//! owner of 0 bytes with `ValueError`. A connection that does not declare
//! the extension gets `ValueError` for each call, and the connection stays
//! open. A read-only connection gets `ReadOnlyError` at the vote.
//!
//! `zoe pack --dry-run` counts the kept revisions and their bytes, `zoe
//! pack` moves them, and `zoe pack --keep=false` removes every mark and
//! every kept revision.

use std::sync::Arc;

use zoe_client::{Client, Error, Options, Tokio};
use zoe_core::{Oid, Store, Tid};

mod common;

use common::{Server, Value, assert_exit, fresh_dir, record, s, zoe};

/// The extension of the marks.
const MARKS: &str = "marks";

/// The owner of the marks of the tests.
const OWNER: &str = "versions";

/// Open a native client of the storage `1` of `server` that declares
/// `extensions`, read-only when `read_only` is true.
async fn open(server: &Server, extensions: &[&str], read_only: bool) -> Client {
    let options = Options {
        extensions: extensions.iter().map(|name| name.to_string()).collect(),
        read_only,
        ..Options::default()
    };
    Client::open(Arc::new(Tokio), server.addr, "1", &options)
        .await
        .unwrap()
}

/// The class of the exception of a server error, or a panic.
fn class_of<T: std::fmt::Debug>(result: Result<T, Error>) -> String {
    match result {
        Err(Error::Server { class, .. }) => class,
        other => panic!("not an error of the server: {other:?}"),
    }
}

/// Commit `value` for `oid` over `serial` through `client`, and return the
/// tid of the commit.
async fn commit(client: &Client, oid: Oid, serial: Tid, value: &[u8]) -> Tid {
    let mut txn = client.begin(b"", b"", b"").await.unwrap();
    txn.store(oid, serial, &record(value)).await.unwrap();
    txn.vote().await.unwrap();
    txn.finish().await.unwrap()
}

/// Pack the store of `client` at its last published tid.
async fn pack(client: &Client) {
    let packed = client
        .call("pack", vec![Value::F64(4.0e9), Value::Boolean(true)])
        .await;
    assert_eq!(packed.unwrap(), Value::Nil);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_marked_revision_loads_after_a_pack_and_goes_after_its_release() {
    let dir = fresh_dir("pack-keep-calls");
    let server = Server::path(&dir.join("store"));
    let client = open(&server, &[MARKS], false).await;
    assert_eq!(client.extensions(), [MARKS]);

    // Three revisions of an object that no reader reaches. The first one
    // gets a mark in a transaction of its own, and the third one gets a
    // mark in the transaction that writes it.
    let oid = client.new_oids(1).await.unwrap()[0];
    let first = commit(&client, oid, Tid(0), b"1").await;
    let second = commit(&client, oid, first, b"2").await;
    let mut txn = client.begin(b"", b"", b"").await.unwrap();
    txn.keep_revision(oid, Some(first), OWNER).await.unwrap();
    txn.store(oid, second, &record(b"3")).await.unwrap();
    txn.keep_revision(oid, None, OWNER).await.unwrap();
    txn.vote().await.unwrap();
    let third = txn.finish().await.unwrap();

    pack(&client).await;
    assert_eq!(client.load_serial(oid, first).await.unwrap(), record(b"1"));
    assert_eq!(client.load_serial(oid, third).await.unwrap(), record(b"3"));
    let gone = client.load_serial(oid, second).await;
    assert_eq!(class_of(gone), "ZODB.POSException.POSKeyError");

    // A keep of the removed revision fails the vote with `POSKeyError`,
    // and an empty owner with `ValueError`. Neither commits.
    for (tid, owner, class) in [
        (Some(second), OWNER, "ZODB.POSException.POSKeyError"),
        (Some(first), "", "builtins.ValueError"),
    ] {
        let mut txn = client.begin(b"", b"", b"").await.unwrap();
        txn.keep_revision(oid, tid, owner).await.unwrap();
        assert_eq!(class_of(txn.vote().await), class, "{owner:?}");
    }

    // After its release, the next pack removes the first revision. A
    // release of a mark that is not there is no error.
    let mut txn = client.begin(b"", b"", b"").await.unwrap();
    txn.release_revision(oid, first, OWNER).await.unwrap();
    txn.release_revision(oid, second, OWNER).await.unwrap();
    txn.vote().await.unwrap();
    txn.finish().await.unwrap();
    pack(&client).await;
    let gone = client.load_serial(oid, first).await;
    assert_eq!(class_of(gone), "ZODB.POSException.POSKeyError");
    assert_eq!(client.load_serial(oid, third).await.unwrap(), record(b"3"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_without_the_extension_gets_value_error() {
    let dir = fresh_dir("pack-keep-undeclared");
    let server = Server::path(&dir.join("store"));
    let declared = open(&server, &[MARKS], false).await;
    let oid = declared.new_oids(1).await.unwrap()[0];
    let tid = commit(&declared, oid, Tid(0), b"1").await;

    for extensions in [&[][..], &["kv"][..]] {
        let client = open(&server, extensions, false).await;
        // The client refuses the calls and sends nothing.
        let mut txn = client.begin(b"", b"", b"").await.unwrap();
        assert!(matches!(
            txn.keep_revision(oid, Some(tid), OWNER).await,
            Err(Error::Unsupported(_))
        ));
        assert!(matches!(
            txn.release_revision(oid, tid, OWNER).await,
            Err(Error::Unsupported(_))
        ));
        txn.abort().await.unwrap();
        // The server refuses each call of the extension, and the
        // connection stays open.
        let args = vec![
            Value::Binary(oid.0.to_be_bytes().to_vec()),
            Value::Binary(tid.0.to_be_bytes().to_vec()),
            Value::from(OWNER),
            Value::from(0),
        ];
        for method in ["keepRevision", "releaseRevision"] {
            assert_eq!(
                class_of(client.call(method, args.clone()).await),
                "builtins.ValueError",
                "{method}"
            );
        }
        client.ping().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_connection_gets_read_only_error_at_the_vote() {
    let dir = fresh_dir("pack-keep-read-only");
    let server = Server::path(&dir.join("store"));
    let writer = open(&server, &[MARKS], false).await;
    let oid = writer.new_oids(1).await.unwrap()[0];
    let tid = commit(&writer, oid, Tid(0), b"1").await;

    let reader = open(&server, &[MARKS], true).await;
    assert_eq!(reader.extensions(), [MARKS]);
    for keep in [true, false] {
        let mut txn = reader.begin(b"", b"", b"").await.unwrap();
        if keep {
            txn.keep_revision(oid, Some(tid), OWNER).await.unwrap();
        } else {
            txn.release_revision(oid, tid, OWNER).await.unwrap();
        }
        assert_eq!(
            class_of(txn.vote().await),
            "ZODB.POSException.ReadOnlyError"
        );
    }
}

/// Commit `value` for `oid` over `serial` in `store`, with a keep of each
/// revision of `keeps`, and return the tid of the commit.
fn commit_in(store: &Store, oid: Oid, serial: Tid, value: &[u8], keeps: &[Tid]) -> Tid {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(oid, serial, &record(value)).unwrap();
    for &tid in keeps {
        txn.keep(oid, Some(tid), OWNER).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Return the line of `report` that starts with `head`, after its spaces.
fn line<'a>(report: &'a str, head: &str) -> &'a str {
    report
        .lines()
        .map(str::trim_start)
        .find(|line| line.starts_with(head))
        .unwrap_or_else(|| panic!("no line {head:?} in {report}"))
}

#[test]
fn zoe_pack_moves_the_marked_revisions_and_keep_false_removes_them() {
    let dir = fresh_dir("pack-keep-cli");
    let path = dir.join("store");
    let (oid, first, second) = {
        let store = common::open_store(&path);
        let oid = store.new_oid().unwrap();
        let first = commit_in(&store, oid, Tid(0), b"1", &[]);
        let second = commit_in(&store, oid, first, b"2", &[first]);
        commit_in(&store, oid, second, b"3", &[]);
        (oid, first, second)
    };
    let pack = |args: &[&str]| {
        let mut all = vec!["pack", "--path", s(&path), "--days", "0"];
        all.extend_from_slice(args);
        zoe(&all, &[])
    };

    // The dry run counts the marked revision as kept, and changes nothing.
    let dry = pack(&["--dry-run"]);
    assert_exit(&dry, 0, "the dry run");
    let report = String::from_utf8(dry.stdout).unwrap();
    let size = record(b"1").len();
    let kept = format!("kept     1 marked revisions ({size} bytes), into the kept revisions");
    assert_eq!(line(&report, "kept "), kept, "{report}");
    assert_eq!(line(&report, "marks "), "marks    0", "{report}");

    // The pack keeps it in the kept revisions, where `loadSerial` reads it.
    let packed = pack(&[]);
    assert_exit(&packed, 0, "the pack");
    let report = String::from_utf8(packed.stdout).unwrap();
    assert_eq!(line(&report, "kept "), kept, "{report}");
    {
        let store = common::open_store(&path);
        assert_eq!(store.load_serial(oid, first).unwrap(), record(b"1"));
        assert!(store.load_serial(oid, second).is_err());
        assert_eq!(store.kept_revisions(None, 10).unwrap().len(), 1);
        assert_eq!(store.marks(None, 10).unwrap().len(), 1);
    }

    // With `--keep=false`, the pack removes the mark and the kept revision.
    // The twin `ZOE_KEEP` gives the same flag.
    let dry = zoe(
        &["pack", "--path", s(&path), "--days", "0", "--dry-run"],
        &[("ZOE_KEEP", "false")],
    );
    assert_exit(&dry, 0, "the dry run of --keep=false");
    let report = String::from_utf8(dry.stdout).unwrap();
    assert_eq!(line(&report, "marks "), "marks    1", "{report}");
    assert!(
        line(&report, "records ").starts_with("records  1 "),
        "{report}"
    );
    let packed = pack(&["--keep=false"]);
    assert_exit(&packed, 0, "the pack of --keep=false");
    let report = String::from_utf8(packed.stdout).unwrap();
    assert_eq!(line(&report, "marks "), "marks    1", "{report}");
    let store = common::open_store(&path);
    assert!(store.load_serial(oid, first).is_err());
    assert!(store.kept_revisions(None, 10).unwrap().is_empty());
    assert!(store.marks(None, 10).unwrap().is_empty());
}
