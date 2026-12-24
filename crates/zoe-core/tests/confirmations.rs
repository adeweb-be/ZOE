//! Acceptance test of a store that waits for the confirmation of its
//! standby (ADR 0075, sections 3 and 4).
//!
//! The test takes the place of the server: it confirms the commits, writes
//! the row `solo` and publishes. No read and no fold takes a commit before
//! its confirmation, and in each crash image, a commit that a client saw is
//! a commit that the standby holds, or the store has the row `solo`.
//!
//! The store of a standby hides its commits from its readers in the same
//! way, until its leader published them (section 7). It then shows what the
//! leader showed at that tid. A write that shows a commit before that ends
//! the readers first.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use common::pairs::{Link, standby_options};
use common::stores::{held, options};
use zoe_core::testing::{commit, commit_root, commit_txn, new_oid, wait_until};
use zoe_core::vfs::{CrashImage, MemVfs};
use zoe_core::{Flavour, Oid, Options, Standby, Store, SystemClock, Tid, WriteLog, ZoeError};

/// The options of the store of a leader.
fn leading(write_log: WriteLog) -> Options {
    Options {
        await_standby: true,
        ..options(write_log)
    }
}

fn open(vfs: &MemVfs, write_log: WriteLog) -> Store {
    Store::open_full(vfs.clone(), SystemClock, leading(write_log)).unwrap()
}

/// What the readers of a store see: each read that takes no exact serial of
/// a commit.
#[derive(Debug, PartialEq)]
struct Seen {
    last: Tid,
    current: Vec<Option<(Vec<u8>, Tid)>>,
    /// The serial and the end of the revision before each tid.
    before: Vec<Option<(Tid, Option<Tid>)>>,
    histories: Vec<Vec<Tid>>,
    undo_log: Vec<Tid>,
    iterated: Vec<Tid>,
    rows: Vec<Tid>,
    walked: Vec<(Oid, Tid)>,
    durable: Vec<(Vec<u8>, Vec<u8>)>,
    ephemeral: Option<Vec<u8>>,
    dumped: usize,
    generation: Tid,
    text: Option<String>,
    marks: usize,
    messages: usize,
}

fn seen(store: &Store, oids: &[Oid]) -> Seen {
    let mut walked = Vec::new();
    let mut next = None;
    while let Some(record) = store.record_iternext(next).unwrap() {
        walked.push((record.oid, record.tid));
        next = record.next;
        if next.is_none() {
            break;
        }
    }
    let read = store.outbox_read("mail", "sender", Some(Tid::ZERO), 100);
    Seen {
        last: store.last_transaction(),
        current: oids.iter().map(|&oid| store.load(oid).ok()).collect(),
        before: oids
            .iter()
            .map(|&oid| {
                let loaded = store.load_before(oid, Tid::MAX).ok().flatten();
                loaded.map(|record| (record.serial, record.next))
            })
            .collect(),
        histories: oids
            .iter()
            .map(|&oid| {
                let history = store.history(oid, 10).unwrap_or_default();
                history.iter().map(|entry| entry.tid).collect()
            })
            .collect(),
        undo_log: tids(
            store
                .undo_log(Tid::MAX, 10)
                .unwrap()
                .iter()
                .map(|row| row.tid),
        ),
        iterated: tids(
            store
                .iterator(None, None)
                .unwrap()
                .map(|txn| txn.unwrap().tid),
        ),
        rows: tids(store.txn_rows().map(|row| row.unwrap().tid)),
        walked,
        durable: store
            .kv_scan(Flavour::Durable, "registry", None, None, 10)
            .unwrap(),
        ephemeral: store.kv_get(Flavour::Ephemeral, "sessions", b"s").unwrap(),
        dumped: store.kv_durable_rows(None, 10).unwrap().0.len(),
        generation: store.kv_generation("registry").unwrap(),
        text: store
            .text_before(Oid(0), "text", 7, Tid::MAX)
            .unwrap()
            .map(|live| live.text),
        marks: store.marks(None, 10).unwrap().len(),
        messages: read.unwrap().len(),
    }
}

fn tids(tids: impl Iterator<Item = Tid>) -> Vec<Tid> {
    tids.collect()
}

/// Commit a transaction that writes `oid` over `serial`, a new object and
/// one row of each other kind. Return its tid.
fn write_everything(store: &Store, oid: Oid, serial: Tid, new: Oid, text: &str) -> Tid {
    let mut txn = store.tpc_begin(b"user", b"a commit", b"").unwrap();
    txn.store(oid, serial, text.as_bytes()).unwrap();
    txn.store(new, Tid::ZERO, text.as_bytes()).unwrap();
    txn.kv_set(Flavour::Durable, "registry", b"key", text.as_bytes(), None)
        .unwrap();
    txn.kv_set(Flavour::Durable, "registry", text.as_bytes(), b"v", None)
        .unwrap();
    let ttl = Some(Duration::from_secs(3600));
    txn.kv_set(Flavour::Ephemeral, "sessions", b"s", text.as_bytes(), ttl)
        .unwrap();
    txn.outbox_put("mail", text.as_bytes()).unwrap();
    txn.text_set(Oid(0), "text", 7, "en", text, Tid::MAX)
        .unwrap();
    txn.keep(new, None, "history").unwrap();
    commit_txn(txn)
}

#[test]
fn no_read_gives_a_commit_before_its_confirmation() {
    let vfs = MemVfs::new();
    let store = open(&vfs, held());
    let (oid, a, b) = (new_oid(&store), new_oid(&store), new_oid(&store));
    store.outbox_subscribe("mail", "sender").unwrap();
    let empty = seen(&store, &[oid, a, b]);
    let first = write_everything(&store, oid, Tid::ZERO, a, "first");
    assert_eq!(seen(&store, &[oid, a, b]), empty);
    assert_eq!(store.last_committed(), first);

    store.confirm(first);
    let confirmed = seen(&store, &[oid, a, b]);
    assert_eq!(confirmed.last, first);
    assert_eq!(confirmed.current[0], Some((b"first".to_vec(), first)));
    assert_eq!(confirmed.text.as_deref(), Some("first"));
    assert_eq!((confirmed.marks, confirmed.messages), (1, 1));

    let second = write_everything(&store, oid, first, b, "second");
    assert_eq!(seen(&store, &[oid, a, b]), confirmed);
    // A fold changes nothing for the readers.
    store.fold().unwrap();
    assert_eq!(seen(&store, &[oid, a, b]), confirmed);
    // The commit path sees the commit that waits.
    let conflict = store.tpc_begin(b"", b"", b"").and_then(|mut txn| {
        txn.store(oid, first, b"over the first")?;
        txn.vote()
    });
    assert!(
        matches!(conflict, Err(ZoeError::Conflict { .. })),
        "{conflict:?}"
    );

    store.confirm(second);
    let after = seen(&store, &[oid, a, b]);
    assert_eq!(after.current[0], Some((b"second".to_vec(), second)));
    assert_eq!(after.before[0], Some((second, None)));
    assert_eq!(after.histories[0], [second, first]);
    assert_eq!(after.iterated, [first, second]);
    assert_eq!(after.generation, second);
    assert_eq!((after.marks, after.messages), (2, 2));
}

#[test]
fn the_fold_takes_a_commit_only_after_its_confirmation() {
    let vfs = MemVfs::new();
    // The fold starts at once with each commit that it can take.
    let eager = WriteLog {
        fold_bytes: 1,
        ..WriteLog::default()
    };
    let store = open(&vfs, eager.clone());
    let oids: Vec<Oid> = (0..3).map(|_| new_oid(&store)).collect();
    // The first commit is large. In a store that waits for no standby, it
    // can go into the tables at once.
    let first = commit(&store, oids[0], Tid::ZERO, &vec![7; 1 << 20]);
    let second = commit(&store, oids[1], Tid::ZERO, b"second");
    store.fold().unwrap();
    assert!(store.backlog_bytes() > 1 << 20);

    store.confirm(first);
    wait_until(|| store.backlog_bytes() < 1 << 20);
    assert!(store.backlog_bytes() > 0);

    // The close leaves the commit that waits in the log. The next open of a
    // leader holds it back too, and another open gives it.
    drop(store);
    let store = open(&vfs, eager);
    assert_eq!(store.last_transaction(), first);
    assert_eq!(store.last_committed(), second);
    assert!(matches!(
        store.load(oids[1]),
        Err(ZoeError::NotFound { .. })
    ));
    drop(store);
    let store = Store::open_vfs(vfs).unwrap();
    assert_eq!(store.last_transaction(), second);
    assert_eq!(store.load(oids[1]).unwrap().0, b"second");
}

#[test]
fn a_store_goes_alone_only_with_the_row_solo() {
    let store = open(&MemVfs::new(), held());
    let oid = new_oid(&store);
    let first = commit(&store, oid, Tid::ZERO, b"first");
    store.confirm(first);
    let second = commit(&store, oid, first, b"second");
    assert!(matches!(store.go_alone(), Err(ZoeError::Protocol(_))));
    assert_eq!(store.last_transaction(), first);

    store.set_solo(Some(first)).unwrap();
    assert_eq!(store.last_transaction(), first);
    store.go_alone().unwrap();
    assert_eq!(store.last_transaction(), second);
    let third = commit(&store, oid, second, b"third");
    assert_eq!(store.last_transaction(), third);

    // The commits of the time alone stay visible, and the next one waits.
    assert_eq!(store.await_standby().unwrap(), third);
    let fourth = commit(&store, oid, third, b"fourth");
    assert_eq!(store.last_transaction(), third);
    // A second call moves nothing.
    assert_eq!(store.await_standby().unwrap(), third);
    store.set_solo(None).unwrap();
    store.confirm(fourth);
    assert_eq!(store.last_transaction(), fourth);
}

#[test]
fn a_store_with_the_row_solo_opens_alone() {
    let vfs = MemVfs::new();
    let store = open(&vfs, held());
    let oid = new_oid(&store);
    let first = commit(&store, oid, Tid::ZERO, b"first");
    store.set_solo(Some(Tid::ZERO)).unwrap();
    let vfs = vfs.crash_now(|_| 0);
    drop(store);
    let store = open(&vfs, held());
    assert!(!store.awaits_standby());
    assert_eq!(store.last_transaction(), first);
}

#[test]
fn a_store_that_becomes_a_standby_waits_for_nobody() {
    let vfs = MemVfs::new();
    let store = open(&vfs, held());
    assert!(store.awaits_standby());
    let identity = store.identity();
    store.set_standby(Standby::Complete, identity, &[]).unwrap();
    assert!(!store.awaits_standby());
    assert!(store.await_standby().is_err());
    // The start of a term makes it a leader, which can wait again.
    store.promote(1).unwrap();
    assert_eq!(store.await_standby().unwrap(), Tid::ZERO);
    assert!(store.awaits_standby());
}

#[test]
fn a_full_log_does_not_stop_the_way_to_solo() {
    let small = WriteLog {
        segment_bytes: 4096,
        fold_bytes: 4096,
        backlog_bytes: 16 << 10,
        ..WriteLog::default()
    };
    let vfs = MemVfs::new();
    let store = open(&vfs, small);
    let oids: Vec<Oid> = (0..64).map(|_| new_oid(&store)).collect();
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            for &oid in &oids {
                commit(&store, oid, Tid::ZERO, &[7; 1024]);
            }
            done.store(true, Ordering::SeqCst);
        });
        // The commits fill the log. Then the next one waits for its room.
        wait_until(|| store.backlog_bytes() > 12 << 10);
        thread::sleep(Duration::from_millis(50));
        assert!(!done.load(Ordering::SeqCst));
        assert!(store.backlog_bytes() <= 16 << 10);
        // A confirmation makes room.
        let last = store.last_committed();
        store.confirm(last);
        wait_until(|| store.last_committed() > last);
        // The row is written while a commit waits for room.
        store.set_solo(Some(last)).unwrap();
        store.go_alone().unwrap();
        wait_until(|| done.load(Ordering::SeqCst));
    });
    assert_eq!(store.iterator(None, None).unwrap().count(), 64);
}

#[test]
fn a_pack_waits_for_the_confirmations_and_stops_on_request() {
    let store = open(&MemVfs::new(), held());
    let root = commit_root(&store);
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let pack = scope.spawn(|| store.pack_until(root, || stop.load(Ordering::SeqCst)));
        thread::sleep(Duration::from_millis(50));
        assert!(!pack.is_finished());
        stop.store(true, Ordering::SeqCst);
        assert!(matches!(pack.join().unwrap(), Err(ZoeError::Closed)));

        let pack = scope.spawn(|| store.pack_until(root, || false));
        store.confirm(root);
        pack.join().unwrap().unwrap();
    });
}

/// Open an empty standby whose log has the settings `write_log`.
fn following(write_log: WriteLog) -> Arc<Store> {
    let options = Options {
        write_log,
        ..standby_options()
    };
    Arc::new(Store::open_full(MemVfs::new(), SystemClock, options).unwrap())
}

/// Connect `standby` to `leader`, and hide the commits that the leader did
/// not publish. The list gets the last tid of the readers at each time that
/// they must end.
fn link(leader: &Store, standby: &Arc<Store>) -> (Link, Arc<Mutex<Vec<Tid>>>) {
    let mut link = Link::open(leader, standby);
    standby.await_leader().unwrap();
    let ended = Arc::new(Mutex::new(Vec::new()));
    let (store, ends) = (Arc::clone(standby), Arc::clone(&ended));
    let ends_readers = move || ends.lock().unwrap().push(store.last_transaction());
    link.apply.ends_readers(ends_readers);
    (link, ended)
}

#[test]
fn a_standby_shows_a_commit_once_its_leader_published_it() {
    let leader = Store::open_full(MemVfs::new(), SystemClock, options(held())).unwrap();
    let standby = following(held());
    let (mut link, ended) = link(&leader, &standby);
    let (oid, a, b) = (new_oid(&leader), new_oid(&leader), new_oid(&leader));
    let oids = [oid, a, b];
    leader.outbox_subscribe("mail", "sender").unwrap();
    link.drain(&leader, &standby);
    ended.lock().unwrap().clear();
    let empty = seen(&leader, &oids);
    assert_eq!(seen(&standby, &oids), empty);

    let first = write_everything(&leader, oid, Tid::ZERO, a, "first");
    link.drain(&leader, &standby);
    assert_eq!(standby.last_committed(), first);
    assert_eq!(seen(&standby, &oids), empty);
    standby.confirm(first);
    let published = seen(&leader, &oids);
    assert_eq!(seen(&standby, &oids), published);

    let second = write_everything(&leader, oid, first, b, "second");
    link.drain(&leader, &standby);
    standby.fold().unwrap();
    assert_eq!(standby.last_committed(), second);
    assert_eq!(seen(&standby, &oids), published);
    standby.confirm(second);
    assert_eq!(seen(&standby, &oids), seen(&leader, &oids));
    assert_eq!(*ended.lock().unwrap(), []);
}

#[test]
fn a_catch_up_ends_the_readers_before_it_shows_its_commits() {
    let leader = Store::open_full(MemVfs::new(), SystemClock, options(held())).unwrap();
    let standby = following(held());
    let oid = new_oid(&leader);
    let first = commit(&leader, oid, Tid::ZERO, b"first");
    link(&leader, &standby).0.drain(&leader, &standby);
    standby.confirm(first);

    // A stream that brings no commit ends no reader.
    let (mut again, ended) = link(&leader, &standby);
    again.drain(&leader, &standby);
    assert_eq!(*ended.lock().unwrap(), []);
    drop(again);

    let second = commit(&leader, oid, first, b"second");
    let (mut again, ended) = link(&leader, &standby);
    again.drain(&leader, &standby);
    assert_eq!(*ended.lock().unwrap(), [first]);
    assert_eq!(standby.last_transaction(), second);
    // The next commit waits for its publication again.
    let third = commit(&leader, oid, second, b"third");
    again.drain(&leader, &standby);
    assert_eq!(standby.last_transaction(), second);
    assert_eq!(standby.last_committed(), third);

    // A catch-up in parts leaves a store that is not whole for a while.
    drop(again);
    standby.confirm(third);
    commit(&leader, oid, third, b"fourth");
    let (mut again, ended) = link(&leader, &standby);
    again.apply.hold_at_most(1, 1);
    again.drain(&leader, &standby);
    assert_eq!(ended.lock().unwrap().first(), Some(&third));
}

#[test]
fn a_full_log_of_a_standby_ends_the_readers_only_without_a_publication() {
    let small = WriteLog {
        segment_bytes: 4096,
        fold_bytes: 4096,
        backlog_bytes: 16 << 10,
        ..WriteLog::default()
    };
    for published in [true, false] {
        let leader = Store::open_full(MemVfs::new(), SystemClock, options(held())).unwrap();
        let standby = following(small.clone());
        let (mut link, ended) = link(&leader, &standby);
        link.drain(&leader, &standby);
        ended.lock().unwrap().clear();
        for _ in 0..64 {
            let last = commit(&leader, new_oid(&leader), Tid::ZERO, &[7; 1024]);
            link.drain(&leader, &standby);
            assert_eq!(standby.last_committed(), last);
            if published {
                standby.confirm(last);
            }
        }
        assert_eq!(ended.lock().unwrap().is_empty(), published);
    }
}

#[test]
fn a_promoted_standby_shows_each_commit_that_it_holds() {
    let leader = Store::open_full(MemVfs::new(), SystemClock, options(held())).unwrap();
    let standby = following(held());
    let (mut link, _) = link(&leader, &standby);
    link.drain(&leader, &standby);
    let first = commit(&leader, new_oid(&leader), Tid::ZERO, b"first");
    link.drain(&leader, &standby);
    assert_eq!(standby.last_transaction(), Tid::ZERO);
    standby.promote_alone(1).unwrap();
    // The peer can lack each commit after the last tid of this server.
    assert_eq!(standby.solo(), Some(first));
    assert_eq!(standby.last_transaction(), first);
}

/// The highest `n` whose mark `<what> <n>` is before the crash.
fn highest(image: &CrashImage, what: &str, commits: usize) -> Option<usize> {
    (0..commits)
        .rev()
        .find(|n| image.is_after(&format!("{what} {n}")))
}

#[test]
fn each_crash_image_with_a_commit_that_the_standby_lacks_has_the_row_solo() {
    let vfs = MemVfs::new();
    drop(open(&vfs, held()));
    let vfs = vfs.durable_copy();
    let store = open(&vfs, held());
    let mut commits: Vec<(Oid, Tid)> = Vec::new();
    let mut next = |store: &Store| {
        let oid = new_oid(store);
        commits.push((oid, commit(store, oid, Tid::ZERO, &[7; 600])));
        commits.len() - 1
    };
    let confirm = |store: &Store, n: usize, tid: Tid| {
        // The standby has a sync of the commit before it confirms.
        vfs.mark(&format!("the standby holds {n}"));
        store.confirm(tid);
        vfs.mark(&format!("a client saw {n}"));
    };

    // In sync.
    let mut last = Tid::ZERO;
    for _ in 0..2 {
        let n = next(&store);
        last = store.last_committed();
        confirm(&store, n, last);
    }
    store.fold().unwrap();
    // The standby stops: the commits wait, then the store goes alone. The
    // fold takes none of them before that.
    next(&store);
    let waited = next(&store);
    store.fold().unwrap();
    store.set_solo(Some(last)).unwrap();
    vfs.mark("the row is written");
    store.go_alone().unwrap();
    vfs.mark(&format!("a client saw {waited}"));
    let alone = next(&store);
    vfs.mark(&format!("a client saw {alone}"));
    store.fold().unwrap();
    // The standby is back. The commits wait again, and the row goes only
    // after the standby holds each commit that a client saw.
    let visible = store.await_standby().unwrap();
    let after = next(&store);
    store.fold().unwrap();
    vfs.mark(&format!("the standby holds {alone}"));
    store.confirm(visible);
    store.set_solo(None).unwrap();
    vfs.mark("the row is gone");
    let tid = store.last_committed();
    confirm(&store, after, tid);
    let images = vfs.crash_images();
    drop(store);

    for name in ["the row is written", "the row is gone"] {
        assert!(images.iter().any(|image| image.is_after(name)), "{name}");
    }
    let count = commits.len();
    let mut alone = 0;
    for image in &images {
        let saw = highest(image, "a client saw", count);
        let holds = highest(image, "the standby holds", count);
        let store = Store::open_full(image.vfs(), SystemClock, leading(held()))
            .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
        // No commit that a client saw is lost.
        for &(oid, tid) in &commits[..saw.map_or(0, |n| n + 1)] {
            let read = store.load_serial(oid, tid);
            assert!(read.is_ok(), "{image:?}: {read:?}");
        }
        let solo = store.solo();
        if saw > holds {
            assert!(solo.is_some(), "{image:?}: a client saw {saw:?}");
            alone += 1;
        }
        match solo {
            // The row holds a tid that the standby confirmed.
            Some(solo) => {
                let held = holds.map_or(Tid::ZERO, |n| commits[n].1);
                assert!(solo <= held, "{image:?}");
            }
            // The tables hold no commit that the standby lacks. The mark
            // comes before the confirmation.
            None => {
                let held = holds.map_or(Tid::ZERO, |n| commits[n].1);
                assert!(store.last_transaction() <= held, "{image:?}");
            }
        }
    }
    assert!(alone > 0, "no image is from the time alone");
}
