//! Acceptance test of `zoe backup --server` (ADR 0075, section 9; N15).
//!
//! `zoe backup --server HOST:PORT --to DIR` reads the stream of the
//! replication port of a running `zoe serve`, the address of its
//! `--replication-listen`, and writes the dump of ADR 0030. The clients
//! commit meanwhile. The dump holds each transaction up to its last tid,
//! and the state as of that tid: the sequences, the durable namespaces, the
//! marks and the kept revisions. It holds the text deltas, the vectors and
//! the blobs of its transactions. A restore gives the store at that tid. A
//! second backup writes the transactions after it.
//!
//! A chain holds dumps of `--path` and of `--server`. For a store that
//! nobody writes, the two dumps are the same bytes. The command takes one
//! of the two options. It fails with 1 and writes no dump when the server
//! refuses the stream or ends it too early.

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::Output;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use zoe_core::{Flavour, Oid, Passage, Store, TextDelta, Tid, TxnInfo, Vector, VectorEncoding};

mod common;

use common::commands::{backup, dump_files, verify_backup};
use common::deltas::{CATALOG, INDEX, ROOT, snapshot, transactions};
use common::files::files;
use common::records::{BLOB_RECORD, references};
use common::streams::stderr;
use common::{Conn, Server, Txn, assert_exit, commit_txn, fresh_dir, open_store, record, s, zoe};

/// The object that each commit of the server changes.
const COUNTER: Oid = Oid(2);
/// A blob that the root reaches.
const BLOB: Oid = Oid(3);
/// A blob that no object reaches. A mark keeps its first revision.
const KEPT: Oid = Oid(4);

/// The durable namespace of the tests, and the key of the counter in it.
const NAMESPACE: &str = "app";
const KEY: &[u8] = b"counter";

const MODEL: &str = "model-a";

/// Return the bytes of a blob that takes several messages of the stream.
fn blob(n: u8) -> Vec<u8> {
    (0..700_000u32).map(|at| (at % 251) as u8 ^ n).collect()
}

/// Return the record of the counter at `n`.
fn count(n: u64) -> Vec<u8> {
    record(n.to_string().as_bytes())
}

/// Return the serial of the current record of `oid`, or 0 without one.
fn serial(store: &Store, oid: Oid) -> Tid {
    store.load(oid).map_or(Tid::ZERO, |(_, tid)| tid)
}

/// Commit one round of changes in `store`: the counter at `n` in its record
/// and in the durable namespace, a blob, the text of rid 1 with its
/// vectors, a row of an ephemeral namespace and a value of a sequence.
fn round(store: &Store, n: u64) -> Tid {
    store.sequence("intids").next().unwrap();
    let before = snapshot(store);
    let (counter, held) = (serial(store, COUNTER), serial(store, BLOB));
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&blob(n as u8)).unwrap();
    let mut txn = store.tpc_begin(b"user", b"round", b"").unwrap();
    txn.store(COUNTER, counter, &count(n)).unwrap();
    txn.store_blob(BLOB, held, BLOB_RECORD, file).unwrap();
    let text = format!("words of the round {n}");
    txn.text_set(CATALOG, INDEX, 1, "en", &text, before)
        .unwrap();
    let value = n.to_string();
    txn.kv_set(Flavour::Durable, NAMESPACE, KEY, value.as_bytes(), None)
        .unwrap();
    let hour = Some(Duration::from_secs(3_600));
    txn.kv_set(Flavour::Ephemeral, "sessions", b"one", b"open", hour)
        .unwrap();
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    let vectors = [[n as f32, 0.5, -0.25, 1.0], [0.125, n as f32, 2.0, -1.0]];
    let passages = [(0, 5), (6, 8)].into_iter().zip(&vectors);
    let passages: Vec<Passage<'_>> = passages
        .map(|((start, end), vector)| Passage { start, end, vector })
        .collect();
    store
        .vector_put(
            CATALOG,
            INDEX,
            1,
            tid,
            MODEL,
            &passages,
            VectorEncoding::Float32,
        )
        .unwrap();
    tid
}

/// Make a store in `dir` that holds each kind of row of a dump, after a
/// pack: a mark, the kept revision of a blob, and the rows of a round.
fn create(dir: &Path) {
    let store = open_store(dir);
    let mut txn = store.tpc_begin(b"user", b"create", b"").unwrap();
    let root = references(&[CATALOG, COUNTER, BLOB]);
    txn.store(ROOT, Tid::ZERO, &root).unwrap();
    txn.store(CATALOG, Tid::ZERO, &references(&[])).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    // Another number than the last round: a text that does not change gives
    // no delta, and the vectors of a round need one.
    round(&store, 9);
    let mut kept = Tid::ZERO;
    for n in [101, 102] {
        let mut file = store.new_blob_file().unwrap();
        file.write_all(&blob(n)).unwrap();
        let mut txn = store.tpc_begin(b"", b"kept", b"").unwrap();
        txn.store_blob(KEPT, serial(&store, KEPT), BLOB_RECORD, file)
            .unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        if kept == Tid::ZERO {
            kept = tid;
        }
    }
    let mut txn = store.tpc_begin(b"", b"mark", b"").unwrap();
    txn.keep(KEPT, Some(kept), "versions").unwrap();
    txn.vote().unwrap();
    let marked = txn.finish().unwrap();
    // No object reaches the blob, so the pack keeps its marked revision
    // only, outside the records.
    store.pack(marked).unwrap();
    assert_eq!(store.kept_revisions(None, 10).unwrap().len(), 1);
    round(&store, 0);
}

/// Serve the store in `dir` with a replication port.
fn serve(dir: &Path) -> (Server, SocketAddr) {
    let args = ["--path", s(dir), "--replication-listen", "127.0.0.1:0"];
    let server = Server::start(&args, &[]);
    let port = server.replication.expect("no replication address");
    (server, port)
}

/// Run `zoe backup --server` with the replication port `port`.
fn backup_server(port: SocketAddr, dumps: &Path) -> Output {
    let port = port.to_string();
    zoe(&["backup", "--server", &port, "--to", s(dumps)], &[])
}

/// Restore `dumps` into the new store `target`, and open it.
fn restored(dumps: &Path, target: &Path) -> Store {
    let args = ["restore", "--from", s(dumps), "--path", s(target)];
    assert_exit(&zoe(&args, &[]), 0, "restore");
    open_store(target)
}

/// Return the bytes of the blob of `oid` at `tid`.
fn blob_of(store: &Store, oid: Oid, tid: Tid) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut blob = store.open_blob(oid, tid).unwrap();
    blob.read_to_end(&mut bytes).unwrap();
    bytes
}

/// What a transaction holds beside its records.
type Beside = (Vec<TextDelta>, Vec<Vector>, Option<Vec<u8>>);

/// Return the deltas, the vectors of rid 1 and the blob of `txn`.
fn beside(store: &Store, txn: &TxnInfo) -> Beside {
    let tid = txn.tid;
    let holds = txn.records.iter().any(|record| record.oid == BLOB);
    (
        store.text_deltas_at(tid).unwrap(),
        store.vectors(CATALOG, INDEX, 1, tid, MODEL).unwrap(),
        holds.then(|| blob_of(store, BLOB, tid)),
    )
}

/// Check that `copy` holds each transaction of `store` up to its own last
/// tid, with the deltas, the vectors and the blobs. Return their number.
fn same_transactions(store: &Store, copy: &Store) -> usize {
    let last = copy.last_transaction();
    let mut ours = transactions(store);
    ours.retain(|txn| txn.tid <= last);
    let theirs = transactions(copy);
    assert_eq!(ours.last().map(|txn| txn.tid), Some(last));
    assert_eq!(ours, theirs);
    let (mut vectors, mut blobs) = (0, 0);
    for txn in &ours {
        let held = beside(store, txn);
        vectors += held.1.len();
        blobs += usize::from(held.2.is_some());
        assert_eq!(held, beside(copy, txn), "the transaction {:?}", txn.tid);
    }
    assert!(vectors > 0 && blobs > 0, "{vectors} vectors, {blobs} blobs");
    ours.len()
}

/// Check that `copy` holds the state of `store`, whose last tid is its own.
fn same_state(store: &Store, copy: &Store) {
    assert_eq!(store.last_transaction(), copy.last_transaction());
    let durable = |store: &Store| store.kv_durable_rows(None, 1_000).unwrap().0;
    assert!(!durable(store).is_empty());
    assert_eq!(durable(store), durable(copy));
    let marks = store.marks(None, 10).unwrap();
    assert_eq!(marks.len(), 1);
    assert_eq!(marks, copy.marks(None, 10).unwrap());
    let kept = store.kept_revisions(None, 10).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept, copy.kept_revisions(None, 10).unwrap());
    let bytes = blob_of(copy, kept[0].oid, kept[0].tid);
    assert!(bytes == blob(101), "the blob of the kept revision differs");
    assert_eq!(
        store.pack_watermark().unwrap(),
        copy.pack_watermark().unwrap()
    );
    // A dump has no ephemeral namespace.
    let sessions = copy.kv_scan(Flavour::Ephemeral, "sessions", None, None, 10);
    assert_eq!(sessions.unwrap(), []);
    let given = store.sequence_end("intids").unwrap().unwrap();
    assert!(copy.sequence("intids").next().unwrap() >= given);
}

/// Check that the counter of `store` is the same number in its record and
/// in the durable namespace, and return it: one commit writes both, so they
/// differ when the state is not as of the last tid.
fn counter(store: &Store) -> u64 {
    let value = store
        .kv_get(Flavour::Durable, NAMESPACE, KEY)
        .unwrap()
        .expect("no counter");
    let n: u64 = String::from_utf8(value).unwrap().parse().unwrap();
    assert_eq!(store.load(COUNTER).unwrap().0, count(n), "the counter {n}");
    n
}

/// Commit the counter through `server` until `stop`, from 1. Tell each
/// number in `done` after its commit.
fn commits(server: SocketAddr, mut serial: Tid, stop: &AtomicBool, done: &AtomicU64) {
    let mut conn = Conn::open_with(server, "1", false, &["kv"]);
    let mut n = 0;
    while !stop.load(Ordering::Relaxed) {
        n += 1;
        let txn = Txn {
            description: b"counter".to_vec(),
            stores: vec![(COUNTER.0, serial.0, count(n))],
            writes: vec![(KEY.to_vec(), n.to_string().into_bytes())],
            ..Txn::default()
        };
        serial = Tid(commit_txn(&mut conn, &txn, NAMESPACE));
        done.store(n, Ordering::Relaxed);
    }
}

/// Stops the commits at its drop, also when the test fails: the scope of
/// the threads waits for them.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[test]
fn a_backup_of_a_server_under_commits_restores_the_store_at_its_last_tid() {
    let dir = fresh_dir("commits");
    let (source, dumps) = (dir.join("store"), dir.join("dumps"));
    create(&source);
    let last = open_store(&source).load(COUNTER).unwrap().1;
    let (mut server, port) = serve(&source);

    let (stop, done) = (AtomicBool::new(false), AtomicU64::new(0));
    let commits_after = |what: &str, n: u64| {
        let from = done.load(Ordering::Relaxed);
        common::wait_until(what, || done.load(Ordering::Relaxed) >= from + n);
    };
    let full = std::thread::scope(|scope| {
        let _stop = Stop(&stop);
        scope.spawn(|| commits(server.addr, last, &stop, &done));
        commits_after("commits before the backup", 20);
        // The commits go on during and after each backup.
        assert_exit(&backup_server(port, &dumps), 0, "full");
        let full = files(&dumps);
        commits_after("commits after the first backup", 20);
        assert_exit(&backup_server(port, &dumps), 0, "incremental");
        commits_after("commits after the second backup", 5);
        full
    });
    assert_eq!(dump_files(&dumps).len(), 2);

    // The first dump alone gives the store at its last tid.
    let first = dir.join("first");
    std::fs::create_dir(&first).unwrap();
    for (path, bytes) in &full {
        std::fs::write(first.join(path.file_name().unwrap()), bytes).unwrap();
    }
    let third = backup_server(port, &dumps);
    assert_exit(&third, 0, "after the commits");
    assert_eq!(dump_files(&dumps).len(), 3);
    let both = files(&dumps);
    for file in &full {
        assert!(both.contains(file), "{} changed", file.0.display());
    }
    // Nothing new: nothing written.
    assert_exit(&backup_server(port, &dumps), 0, "nothing new");
    assert_eq!(files(&dumps), both);
    let (status, _) = server.terminate(Duration::from_secs(60));
    assert_eq!(status.code(), Some(0));
    assert_exit(&verify_backup(&source, &dumps), 0, "verify");

    let store = open_store(&source);
    let copy = restored(&first, &dir.join("target-1"));
    let some = same_transactions(&store, &copy);
    let n = counter(&copy);
    assert!(n >= 20, "the first dump ends at the counter {n}");
    let copy = restored(&dumps, &dir.join("target-2"));
    assert!(same_transactions(&store, &copy) > some);
    same_state(&store, &copy);
    assert_eq!(counter(&copy), done.load(Ordering::Relaxed));
}

#[test]
fn a_chain_holds_dumps_of_a_path_and_of_a_server() {
    let dir = fresh_dir("chain");
    let (source, dumps, target) = (dir.join("store"), dir.join("dumps"), dir.join("target"));
    create(&source);
    backup(&source, &dumps, "full, of the path");
    let stop = |mut server: Server| {
        let (status, _) = server.terminate(Duration::from_secs(60));
        assert_eq!(status.code(), Some(0));
    };

    round(&open_store(&source), 1);
    let (server, port) = serve(&source);
    assert_exit(&backup_server(port, &dumps), 0, "of the server");
    // A full dump of the server too.
    let whole = dir.join("whole");
    assert_exit(&backup_server(port, &whole), 0, "full, of the server");
    stop(server);
    assert_eq!(dump_files(&dumps).len(), 2);

    // Nobody wrote to the store since, so the dumps of the path are the
    // same bytes.
    let of_path = dir.join("of-path");
    backup(&source, &of_path, "full, of the path again");
    let names = |dir: &Path| {
        let files = dump_files(dir).into_iter();
        files
            .map(|path| path.file_name().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&whole), names(&of_path));
    let bytes = |dir: &Path| std::fs::read(&dump_files(dir)[0]).unwrap();
    assert!(bytes(&whole) == bytes(&of_path), "the dumps differ");

    round(&open_store(&source), 2);
    backup(&source, &dumps, "of the path after the server");
    round(&open_store(&source), 3);
    let (server, port) = serve(&source);
    assert_exit(&backup_server(port, &dumps), 0, "of the server again");
    stop(server);
    assert_eq!(dump_files(&dumps).len(), 4);
    assert_exit(&verify_backup(&source, &dumps), 0, "verify");

    let store = open_store(&source);
    let copy = restored(&dumps, &target);
    same_transactions(&store, &copy);
    same_state(&store, &copy);
    assert_eq!(counter(&copy), 3);
}

#[test]
fn a_backup_after_a_pack_of_the_server_needs_a_new_chain() {
    let dir = fresh_dir("packed");
    let (source, dumps) = (dir.join("store"), dir.join("dumps"));
    create(&source);
    let (mut server, port) = serve(&source);
    assert_exit(&backup_server(port, &dumps), 0, "full");
    let before = files(&dumps);
    server.terminate(Duration::from_secs(60));
    {
        let store = open_store(&source);
        round(&store, 1);
        let last = round(&store, 2);
        store.pack(last).unwrap();
    }
    let (_server, port) = serve(&source);
    let refused = backup_server(port, &dumps);
    assert_exit(&refused, 1, "after a pack");
    assert!(stderr(&refused).contains("pack"), "{}", stderr(&refused));
    assert_eq!(files(&dumps), before);

    // A new directory gets a full dump.
    let new = dir.join("new");
    assert_exit(&backup_server(port, &new), 0, "a new chain");
    let copy = restored(&new, &dir.join("target"));
    assert_eq!(counter(&copy), 2);
}

#[test]
fn a_backup_that_gets_no_whole_stream_writes_no_dump() {
    let dir = fresh_dir("fails");
    let (source, dumps) = (dir.join("store"), dir.join("dumps"));
    create(&source);
    let (server, port) = serve(&source);

    let port = port.to_string();
    let name = ["--storage", "other"];
    let args = ["backup", "--server", &port, "--to", s(&dumps)];
    let unknown = zoe(&[&args[..], &name].concat(), &[]);
    assert_exit(&unknown, 1, "an unknown storage");
    assert!(
        stderr(&unknown).contains("other"),
        "the message names the storage: {}",
        stderr(&unknown)
    );

    // The ZEO port speaks another protocol.
    let zeo = backup_server(server.addr, &dumps);
    assert_exit(&zeo, 1, "the ZEO port");

    // A server that closes the connection after the first message.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read_exact(&mut [0; 4]);
        });
        let closed = backup_server(addr, &dumps);
        // The thread ends also when the command did not connect.
        drop(std::net::TcpStream::connect(addr));
        assert_exit(&closed, 1, "a server that closes");
    });
    assert_eq!(dump_files(&dumps), Vec::<std::path::PathBuf>::new());

    // The directory works for the next backup.
    assert_exit(&zoe(&args, &[]), 0, "a whole stream");
    assert_eq!(dump_files(&dumps).len(), 1);
}

#[test]
fn a_backup_takes_a_path_or_a_server() {
    let dir = fresh_dir("usage");
    let to = dir.join("dumps");
    let server = ["--server", "127.0.0.1:1"];
    let both = ["backup", "--path", s(&dir), "--to", s(&to)];
    assert_exit(&zoe(&[&both[..], &server].concat(), &[]), 2, "both");
    let neither = zoe(&["backup", "--to", s(&to)], &[]);
    assert_exit(&neither, 2, "neither");
    // The twins count.
    let args = [&["backup", "--to", s(&to)][..], &server].concat();
    let twin = zoe(&args, &[("ZOE_PATH", s(&dir))]);
    assert_exit(&twin, 2, "a server and ZOE_PATH");
    assert!(!to.exists());
}
