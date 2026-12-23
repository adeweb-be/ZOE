//! Acceptance test of the standby of `zoe serve` (ADR 0075, sections 2, 5,
//! 7 and 10; F27, N2).
//!
//! A server with `--peer` and an empty store copies the store of its
//! leader, and then follows its commits. The tests stop both servers and
//! compare the two stores row by row.
//!
//! - The stores are equal after a copy, after commits, after writes that
//!   the standby missed, after a pack, and after a kill of the standby at
//!   any time. A killed standby opens as a standby, and never as a store
//!   that serves.
//! - A standby that misses what a pack removed starts a new copy. Its old
//!   blob files go.
//! - A standby takes no client. `/healthz` gives 200 and `/readyz` gives
//!   503, and both say `standby`.
//! - Another store at the peer leaves the standby as it is.
//! - A server has one role: a standby beside a store that leads is refused.
//!   So is a store of a standby without a peer.
//! - The catalog mirrors and the text and vector indexes of a standby
//!   follow the applied commits, and the standby embeds nothing.
//! - A whole stopped standby is a source of a backup and of a fork. A
//!   standby that is not whole is no source of a backup, a fork, a
//!   conversion or an export.

use std::io::Write as _;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use zoe_catalog::testing::{self as catalog_testing, TextOp};
use zoe_core::testing::{assert_same, commit_txn, contents, differences};
use zoe_core::{Flavour, Oid, Options, Standby, Store, Tid, ZoeError};
use zoe_server::serve::{ServeOptions, StorageOptions};

#[path = "common/catalog.rs"]
mod catalog;
mod common;

use catalog::{
    add_item, commit_over_current, kv_set, model, policy, set_policy, settings, stub, text_set,
};
use common::admin::{get, get_status, metrics, request, sample};
use common::files::files;
use common::records::{BLOB_RECORD, references};
use common::streams::stderr;
use common::{
    Conn, Server, Value, assert_exit, commit, fresh_dir, last_tid, load, open_store, record, s,
    spawn_lock, wait_until, zoe,
};

const LOCAL: &str = "127.0.0.1:0";
const LABELS: &str = "storage=\"1\"";

/// The object that the clients change.
const COUNTER: u64 = 1;
const BLOB: u64 = 2;
/// An object that the root names in every other turn only.
const GARBAGE: u64 = 3;
const TEXTS: u64 = 4;
/// The bytes of the blob: more than one part, so that a kill can come
/// inside it.
const BLOB_BYTES: usize = 3 << 20;

/// The time that a server gets to stop.
const STOP: Duration = Duration::from_secs(60);

/// Open the store of a standby.
fn open_standby(path: &Path) -> Store {
    let _spawn = spawn_lock();
    let options = Options {
        open_standby: true,
        ..Options::default()
    };
    Store::open_with(path, options).unwrap()
}

/// Write each kind of row into `store`, in more than one transaction.
/// `turn` makes the writes differ.
fn write_everything(store: &Store, turn: u8) {
    let serial = |oid| store.load(Oid(oid)).map_or(Tid::ZERO, |(_, serial)| serial);
    let begin = || store.tpc_begin(b"user", b"a commit", b"").unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&vec![turn; BLOB_BYTES]).unwrap();
    let mut txn = begin();
    let mut linked = vec![Oid(COUNTER), Oid(BLOB), Oid(TEXTS)];
    if turn.is_multiple_of(2) {
        linked.push(Oid(GARBAGE));
    }
    txn.store(Oid(0), serial(0), &references(&linked)).unwrap();
    for oid in [COUNTER, GARBAGE, TEXTS] {
        txn.store(Oid(oid), serial(oid), &record(&[turn])).unwrap();
    }
    txn.store_blob(Oid(BLOB), serial(BLOB), BLOB_RECORD, file)
        .unwrap();
    commit_txn(txn);

    // The message comes after the position of the consumer, so no sweep of
    // the leader removes it.
    store.outbox_subscribe("mail", "sender").unwrap();
    let (blob, before) = (serial(BLOB), Tid(store.last_transaction().0 + 1));
    let mut txn = begin();
    let hour = Some(Duration::from_secs(3600));
    txn.kv_set(Flavour::Durable, "settings", b"turn", &[turn], None)
        .unwrap();
    txn.kv_set(Flavour::Ephemeral, "sessions", &[turn], b"value", hour)
        .unwrap();
    let text = format!("the text of the turn {turn}");
    txn.text_set(Oid(TEXTS), "SearchableText", 1, "en", &text, before)
        .unwrap();
    txn.outbox_put("mail", &[turn]).unwrap();
    txn.keep(Oid(BLOB), Some(blob), "history").unwrap();
    commit_txn(txn);

    store.sequence("intids").next().unwrap();
    // The last write is a commit, so a standby that holds it holds the
    // rest too.
    let mut txn = begin();
    let old = serial(COUNTER);
    txn.store(Oid(COUNTER), old, &record(b"the end")).unwrap();
    commit_txn(txn);
}

/// The directories and the peer of a pair of servers.
struct Pair {
    leader: PathBuf,
    standby: PathBuf,
    /// The replication port of the leader. It stays the same.
    port: String,
}

impl Pair {
    /// Make a leader whose store holds each kind of row.
    fn new(dir: &Path) -> Self {
        // The port of a listener that closed is free for the next one.
        let port = TcpListener::bind(LOCAL).unwrap().local_addr().unwrap();
        let pair = Self {
            leader: dir.join("leader"),
            standby: dir.join("standby"),
            port: port.to_string(),
        };
        write_everything(&open_store(&pair.leader), 0);
        pair
    }

    fn lead(&self) -> Server {
        let path = s(&self.leader);
        let port = self.port.as_str();
        let args = ["--path", path, "--replication-listen", port];
        Server::start(&[&args[..], &["--admin-listen", LOCAL]].concat(), &[])
    }

    fn follow(&self) -> Server {
        let server = Server::start(&self.follower(), &[]);
        assert!(server.standby);
        server
    }

    fn follower(&self) -> [&str; 8] {
        [
            "--path",
            s(&self.standby),
            "--peer",
            &self.port,
            "--replication-listen",
            LOCAL,
            "--admin-listen",
            LOCAL,
        ]
    }

    /// Stop both servers, and check that the two stores hold the same
    /// content.
    fn check(&self, leader: Server, standby: Server, context: &str) {
        stop(standby);
        stop(leader);
        let (leader, standby) = (open_store(&self.leader), open_standby(&self.standby));
        assert_eq!(standby.standby(), Some(Standby::Complete), "{context}");
        assert_eq!(standby.identity(), leader.identity(), "{context}");
        assert_same(&leader, &standby, true, context);
    }
}

fn stop(mut server: Server) {
    let (status, _) = server.terminate(STOP);
    assert!(status.success(), "{status}");
}

/// Return the tid in the gauge `name` of `admin`. The value of `sample` has
/// fewer digits.
fn tid(admin: SocketAddr, name: &str) -> u64 {
    let prefix = format!("{name}{{{LABELS}}} ");
    let metrics = metrics(admin);
    let line = metrics.lines().find_map(|line| line.strip_prefix(&prefix));
    line.map_or(0, |value| value.parse().unwrap())
}

/// Wait until `standby` holds the transaction `last` and says that it holds
/// the state before.
fn wait_for(standby: &Server, last: u64) {
    let admin = standby.admin.unwrap();
    wait_until("the standby holds the last commit", || {
        tid(admin, "zoe_replication_applied_tid") >= last
            && tid(admin, "zoe_replication_leader_tid") >= last
            && sample(admin, "zoe_replication_lag_tids", LABELS) == Some(0.0)
    });
}

/// Commit `times` transactions through `conn`. Return the last tid.
fn commits(conn: &mut Conn, times: u64) -> u64 {
    let (_, mut serial) = load(conn, COUNTER).unwrap();
    for n in 0..times {
        let data = record(format!("{serial} {n}").as_bytes());
        serial = commit(conn, 1, &[(COUNTER, serial, data)]).unwrap();
    }
    serial
}

/// Pack the store of `conn` at this time, with garbage collection.
fn pack(conn: &mut Conn) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let args = vec![Value::F64(now.as_secs_f64()), Value::Boolean(true)];
    conn.call("pack", args).unwrap();
}

#[test]
fn a_standby_holds_the_store_of_its_leader() {
    let dir = fresh_dir("standby-equal");
    let pair = Pair::new(&dir);
    let (leader, standby) = (pair.lead(), pair.follow());
    let mut conn = Conn::open_with(leader.addr, "1", false, &["kv", "text"]);
    commits(&mut conn, 20);
    let before = last_tid(&mut conn) + 1;
    let calls = vec![
        kv_set("settings", b"live", b"value"),
        text_set(TEXTS, "SearchableText", 2, "a live text", before),
    ];
    let data = record(b"with a key and a text");
    let last = commit_over_current(&mut conn, &[(COUNTER, data)], calls);
    wait_for(&standby, last);
    drop(conn);
    pair.check(leader, standby, "a copy and commits");

    // The standby misses these writes.
    write_everything(&open_store(&pair.leader), 1);
    let (leader, standby) = (pair.lead(), pair.follow());
    let mut conn = leader.client("1");
    wait_for(&standby, last_tid(&mut conn));
    // The standby finds a leader that starts again.
    let last = commits(&mut conn, 5);
    wait_for(&standby, last);
    drop(conn);
    stop(leader);
    let leader = pair.lead();
    let mut conn = leader.client("1");
    let last = commits(&mut conn, 5);
    wait_for(&standby, last);

    pack(&mut conn);
    let admin = standby.admin.unwrap();
    wait_until("the standby packs", || {
        tid(admin, "zoe_replication_packed_tid") > 0
    });
    let last = commits(&mut conn, 5);
    wait_for(&standby, last);
    drop(conn);
    pair.check(leader, standby, "a pack and commits");
    let packed = open_standby(&pair.standby);
    assert!(packed.pack_watermark().unwrap() > Tid::ZERO);
    assert!(packed.load(Oid(GARBAGE)).is_err());
}

#[test]
fn a_standby_that_a_kill_stops_goes_on() {
    let dir = fresh_dir("standby-kill");
    let pair = Pair::new(&dir);
    let leader = pair.lead();
    let mut conn = leader.client("1");
    for round in 0..12 {
        let mut standby = pair.follow();
        commits(&mut conn, 10);
        std::thread::sleep(Duration::from_millis(15 * round));
        standby.kill();
        // Without the first bytes of its leader, the store is still an
        // empty one of nobody.
        let store = open_standby(&pair.standby);
        let serves = store.standby().is_none();
        assert!(!serves || store.last_transaction() == Tid::ZERO);
        drop(store);
        if !serves {
            let _spawn = spawn_lock();
            let refused = Store::open(&pair.standby);
            assert!(matches!(refused, Err(ZoeError::Standby)));
        }
    }
    let standby = pair.follow();
    let last = commits(&mut conn, 5);
    wait_for(&standby, last);
    drop(conn);
    pair.check(leader, standby, "the kills");
}

#[test]
fn a_new_copy_replaces_a_standby_that_a_pack_left_behind() {
    let dir = fresh_dir("standby-renew");
    let pair = Pair::new(&dir);
    let (leader, standby) = (pair.lead(), pair.follow());
    let mut conn = leader.client("1");
    let last = commits(&mut conn, 1);
    wait_for(&standby, last);
    drop(conn);
    pair.check(leader, standby, "the first copy");
    let blob_files = || {
        let files = files(&pair.standby).into_iter().map(|(path, _)| path);
        let blobs = files.filter(|path| path.extension().is_some_and(|end| end == "blob"));
        blobs.collect::<Vec<_>>()
    };
    let old = blob_files();
    assert_eq!(old.len(), 1);

    let store = open_store(&pair.leader);
    for turn in 1..4 {
        write_everything(&store, turn);
    }
    // No mark keeps the old revisions of the blob.
    let marks = store.marks(None, usize::MAX).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for mark in marks {
        txn.release(mark.oid, mark.tid, &mark.owner).unwrap();
    }
    commit_txn(txn);
    store.pack(store.last_transaction()).unwrap();
    drop(store);
    let (leader, standby) = (pair.lead(), pair.follow());
    let mut conn = leader.client("1");
    let last = commits(&mut conn, 5);
    wait_for(&standby, last);
    drop(conn);
    pair.check(leader, standby, "a new copy");
    let new = blob_files();
    assert_eq!(new.len(), 1);
    assert_ne!(new, old);
}

#[test]
fn a_standby_takes_no_client_and_says_so_on_its_admin_port() {
    let dir = fresh_dir("standby-admin");
    let pair = Pair::new(&dir);
    let leader = pair.lead();
    let zeo = TcpListener::bind(LOCAL).unwrap().local_addr().unwrap();
    let listen = zeo.to_string();
    let args = [&pair.follower()[..], &["--listen", &listen]].concat();
    let standby = Server::start(&args, &[]);
    assert!(standby.standby);
    assert_eq!((standby.replication, standby.mcp), (None, None));
    let last = last_tid(&mut leader.client("1"));
    wait_for(&standby, last);
    assert!(TcpStream::connect(zeo).is_err());

    let admin = standby.admin.unwrap();
    assert_eq!(get(admin, "/healthz"), "1: standby\n");
    let ready = get_status(admin, "/readyz");
    assert_eq!(ready, (503, "1: standby\n".to_owned()));
    for (method, target) in [
        ("GET", "/feed?storage=1&from=0x00"),
        ("POST", "/admin/drain?storage=1"),
        ("GET", "/admin/consumers?storage=1"),
    ] {
        let (status, _, body) = request(admin, method, target);
        assert_eq!(status, 503, "{target}: {body}");
        assert!(body.contains("\"error\":\"standby\""), "{target}: {body}");
    }
    let role = |server: &Server| {
        let admin = server.admin.unwrap();
        sample(admin, "zoe_replication_role", LABELS)
    };
    assert_eq!((role(&leader), role(&standby)), (Some(1.0), Some(0.0)));
    let heard = sample(admin, "zoe_replication_last_message_seconds", LABELS);
    assert!(heard > Some(0.0));
    let applied = sample(leader.admin.unwrap(), "zoe_replication_applied_tid", LABELS);
    assert_eq!(applied, None, "a leader applies nothing");
}

#[test]
fn another_store_at_the_peer_leaves_the_standby_as_it_is() {
    let dir = fresh_dir("standby-other");
    let pair = Pair::new(&dir);
    let (leader, standby) = (pair.lead(), pair.follow());
    let last = commits(&mut leader.client("1"), 1);
    wait_for(&standby, last);
    pair.check(leader, standby, "the first copy");
    let before = contents(&open_standby(&pair.standby)).unwrap();

    let other = Pair {
        leader: dir.join("other"),
        standby: pair.standby.clone(),
        port: pair.port.clone(),
    };
    let store = open_store(&other.leader);
    write_everything(&store, 7);
    // The standby also misses what a pack removed.
    store.pack(store.last_transaction()).unwrap();
    drop(store);
    let (leader, standby) = (other.lead(), other.follow());
    // The standby sends its first try at once, and the leader refuses it.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        get_status(standby.admin.unwrap(), "/healthz"),
        (200, "1: standby\n".to_owned())
    );
    stop(standby);
    stop(leader);
    let after = contents(&open_standby(&pair.standby)).unwrap();
    let changed = differences(&before, &after);
    assert!(changed.is_empty(), "{changed:?}");
}

#[test]
fn a_server_has_one_role() {
    let dir = fresh_dir("standby-role");
    let pair = Pair::new(&dir);
    let (leader, standby) = (pair.lead(), pair.follow());
    let last = commits(&mut leader.client("1"), 1);
    wait_for(&standby, last);
    stop(standby);
    stop(leader);

    let serve = |args: &[&str]| zoe(&[&["serve", "--listen", LOCAL], args].concat(), &[]);
    // The store of a standby does not serve without its peer.
    let alone = serve(&["--path", s(&pair.standby)]);
    assert_exit(&alone, 1, "a standby without a peer");
    assert!(stderr(&alone).contains("standby"), "{}", stderr(&alone));
    // A standby and a leader in one server.
    let first = format!("first={}", s(&pair.standby));
    let second = format!("second={}", s(&pair.leader));
    let both = serve(&[
        "--storage",
        &first,
        "--storage",
        &second,
        "--peer",
        &pair.port,
        "--replication-listen",
        LOCAL,
    ]);
    assert_exit(&both, 1, "two roles");
    let said = stderr(&both);
    assert!(said.contains("first") && said.contains("second"), "{said}");

    // A leader can name its peer. An empty server waits for its peer.
    let args = ["--replication-listen", LOCAL, "--peer", &pair.port];
    let leads = Server::start(&[&["--path", s(&pair.leader)], &args[..]].concat(), &[]);
    assert!(!leads.standby);
    assert!(load(&mut leads.client("1"), COUNTER).is_ok());
    let empty = dir.join("empty");
    let waits = Server::start(&[&["--path", s(&empty)], &args[..]].concat(), &[]);
    assert!(waits.standby);
    stop(waits);
    // Without a peer, it is a new store as any other.
    assert_eq!(open_store(&empty).standby(), None);
}

#[test]
fn only_a_whole_standby_is_a_source() {
    let dir = fresh_dir("standby-source");
    let pair = Pair::new(&dir);
    let (leader, standby) = (pair.lead(), pair.follow());
    let last = commits(&mut leader.client("1"), 1);
    wait_for(&standby, last);
    pair.check(leader, standby, "the first copy");

    let path = s(&pair.standby);
    let (dumps, fork) = (dir.join("dumps"), dir.join("fork"));
    let (data_fs, blobs) = (dir.join("Data.fs"), dir.join("blobs"));
    let table = dir.join("table.parquet");
    let backup = ["backup", "--path", path, "--to", s(&dumps)];
    assert_exit(&zoe(&backup, &[]), 0, "a backup of a whole standby");
    let restored = dir.join("restored");
    let restore = ["restore", "--from", s(&dumps), "--path", s(&restored)];
    assert_exit(&zoe(&restore, &[]), 0, "a restore of its dump");
    let restored = open_store(&restored);
    assert_eq!(restored.last_transaction(), Tid(last));
    assert_eq!(restored.standby(), None);
    let forks = ["fork", path, s(&fork)];
    assert_exit(&zoe(&forks, &[]), 0, "a fork of a whole standby");
    std::fs::remove_dir_all(&dumps).unwrap();
    std::fs::remove_dir_all(&fork).unwrap();

    let store = open_standby(&pair.standby);
    let (identity, terms) = (store.identity(), store.terms());
    store
        .set_standby(Standby::Copying, identity, &terms)
        .unwrap();
    drop(store);
    let converts = ["convert", "--to-data-fs", s(&data_fs)];
    let converts = [
        &converts[..],
        &["--data-fs-blob-dir", s(&blobs), "--path", path],
    ];
    let exports = ["export", "--parquet", s(&table), "--path", path];
    let exports = [&exports[..], &["--class", "a.Class", "--attribute", "a"]];
    for args in [
        &backup[..],
        &forks[..],
        &converts.concat(),
        &exports.concat(),
    ] {
        let refused = zoe(args, &[]);
        assert_exit(&refused, 1, args[0]);
        let said = stderr(&refused);
        assert!(said.contains("not whole"), "{said}");
        for path in [&dumps, &fork, &data_fs, &blobs, &table] {
            assert!(!path.exists(), "{} wrote {}", args[0], path.display());
        }
    }
}

/// Return the value of `name` for the catalog `catalog` of `server`.
fn of_catalog(admin: SocketAddr, name: &str, catalog: u64) -> Option<f64> {
    sample(admin, name, &format!("{LABELS},catalog=\"{catalog:016x}\""))
}

#[test]
fn the_indexes_of_a_standby_follow_the_commits_of_its_leader() {
    const INDEX: &str = "SearchableText";
    let dir = fresh_dir("standby-indexes");
    let (path, copy) = (dir.join("leader"), dir.join("standby"));
    let store = open_store(&path);
    let mut entries = model(10);
    for i in 0..4 {
        add_item(&mut entries, i, "Document");
    }
    catalog_testing::commit(&store, &entries.records(), &[entries.key()], &[]).unwrap();
    let catalog = entries.oid();
    let texts = (0..4).map(|i| TextOp::Set {
        index: INDEX,
        rid: 1000 + 2 * i,
        language: "en",
        text: "a text of an entry",
    });
    let texts: Vec<_> = texts.collect();
    catalog_testing::commit_text(&store, catalog, &texts, Some(&settings(INDEX)), false).unwrap();
    set_policy(&store, catalog, &policy("stub-8"));
    drop(store);

    let local: SocketAddr = LOCAL.parse().unwrap();
    let serve = |path: &Path| {
        let storage = StorageOptions::new("1", path).embedding(stub());
        ServeOptions::with_storages([storage])
            .admin_listen(local)
            .replication_listen(local)
    };
    let leader = catalog::start(serve(&path));
    let port = leader.replication_addr().unwrap().to_string();
    let standby = catalog::start(serve(&copy).peer(port.as_str()));
    assert_eq!(standby.follows(), Some(port.as_str()));
    let admin = standby.admin_addr().unwrap();
    let followed = |last: u64| {
        wait_until("the indexes of the standby follow", || {
            tid(admin, "zoe_replication_applied_tid") >= last
                && of_catalog(admin, "zoe_catalog_mirror_ready", catalog) == Some(1.0)
                && of_catalog(admin, "zoe_catalog_mirror_lag_tids", catalog) == Some(0.0)
                && of_catalog(admin, "zoe_text_commit_lag_seconds", catalog) == Some(0.0)
                && of_catalog(admin, "zoe_vector_index_tid_lag", catalog) == Some(0.0)
        });
    };
    let mut conn = Conn::open_with(leader.addr(), "1", false, &["kv", "text"]);
    followed(last_tid(&mut conn));
    for n in 0..5 {
        let before = last_tid(&mut conn) + 1;
        let text = format!("a new text of the entry {n}");
        let call = text_set(catalog, INDEX, 1000, &text, before);
        followed(commit_over_current(&mut conn, &[], vec![call]));
    }
    // The leader embeds, and the standby does not.
    let embeds = |admin| metrics(admin).contains("zoe_vectors_puts_total{storage=\"1\"");
    wait_until("the leader embeds", || embeds(leader.admin_addr().unwrap()));
    assert!(!embeds(admin));
    drop(conn);
    standby.stop();
    leader.stop();
    assert!(copy.join("text").is_dir());
}
