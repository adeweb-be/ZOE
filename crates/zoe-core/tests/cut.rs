//! Acceptance test of the return of an old leader in the core (ADR 0075,
//! sections 5 and 6): the cut of its log, and the promotion.
//!
//! - A cut after E leaves the store that ended at E: the same rows in every
//!   table, the same blob files, the same object count, and the row
//!   `standby`. E can be in the middle of an entry of the log, and the
//!   commits after it in several segments.
//! - What the tables hold beside the commits follows: a derivation and a
//!   vector of a cut commit go, the position of a consumer after E goes
//!   back to E, and a sequence never goes back.
//! - A crash image of the cut opens. It is the old leader with each of its
//!   commits, or a standby that holds no commit after E and no blob file of
//!   one. No image opens as a leader without a commit that it had. The same
//!   cut on each image ends as the cut without a crash.
//! - The cut refuses, and changes nothing, a store that acknowledged alone,
//!   one whose tables end after E, one that does not hold E, and terms that
//!   are not those of a later leader.
//! - A store that follows without a cut becomes a standby in one write.
//! - `Store::standing` tells what the decision needs, and changes nothing.
//! - A writer open of a store that is not whole drops the commits that only
//!   its log holds, and a read-only open does not give them.
//! - A crash image of a promotion is a standby or a leader, never a store
//!   without its commits.

mod common;
mod support;

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use common::blobs::{commit_blob, read_blob};
use common::commits::commit_one;
use common::files::{blob_files, mem_files};
use common::pickles::{PICKLE, blob_record, seeded_noise};
use common::stores::{held, held_options, open};
use common::texts::{CATALOG, INDEX, MODEL, live_vectors, set};
use support::{CountingClock, MeteredVfs, wal};
use zoe_core::crypt::WrappingKey;
use zoe_core::testing::format::KeySpace;
use zoe_core::testing::{self, commit, commit_txn, fresh_dir, new_oid, wait_until};
use zoe_core::vfs::{CrashImage, MemVfs, Vfs};
use zoe_core::{
    Flavour, Identity, Oid, Options, Passage, Standby, Standing, Store, SystemClock, Term, Tid,
    VectorEncoding, WriteLog, ZoeError,
};

/// The options of the server that opens a standby. No fold starts by itself.
fn standby_options() -> Options {
    Options {
        open_standby: true,
        ..held_options()
    }
}

fn open_standby(vfs: &MemVfs) -> zoe_core::Result<Store> {
    Store::open_full(vfs.clone(), SystemClock, standby_options())
}

/// Return the state of `vfs` after a kill of its process: each operation
/// that returned is on disk.
fn killed(vfs: &MemVfs) -> MemVfs {
    vfs.crash_now(|pending| pending)
}

/// The terms of a leader that was promoted after `before`.
fn promoted(before: Tid) -> Vec<Term> {
    vec![Term { term: 1, before }]
}

/// Each frame of the tables of `store`, by its table and its key, without
/// the sequences.
fn rows(store: &Store) -> BTreeMap<(String, Vec<u8>), Vec<u8>> {
    testing::stored_frames(store)
        .unwrap()
        .into_iter()
        .filter(|row| row.space != KeySpace::Sequences)
        .map(|row| ((format!("{:?}", row.space), row.key), row.frame))
        .collect()
}

/// Commit one of each kind of write: a new object, a new version of the
/// blob `blob`, a row of each flavour, a message, a mark and a text. The
/// object is larger than half of a segment of 4,096 bytes. Return the tid
/// of the last commit, the one of the text.
fn write_all(store: &Store, blob: Oid, n: u8) -> Tid {
    let oid = new_oid(store);
    let first = commit(store, oid, Tid::ZERO, &seeded_noise(2500, n.into()));
    let serial = store.load(blob).map_or(Tid::ZERO, |(_, serial)| serial);
    let mut file = store.new_blob_file().unwrap();
    std::io::Write::write_all(&mut file, &[n; 100]).unwrap();
    let mut txn = store.tpc_begin(b"user", b"all", b"").unwrap();
    txn.store_blob(blob, serial, &blob_record(), file).unwrap();
    txn.kv_set(Flavour::Durable, "registry", b"key", &[n], None)
        .unwrap();
    let hour = Some(Duration::from_secs(3600));
    txn.kv_set(Flavour::Ephemeral, "session", &[n], b"value", hour)
        .unwrap();
    txn.outbox_put("jobs", &[n]).unwrap();
    txn.keep(oid, Some(first), "owner").unwrap();
    commit_txn(txn);
    set(store, 1, &format!("the text number {n}"))
}

/// Derive a value from the last record of `oid`, and a vector from the text
/// that `tid` wrote.
fn derive(store: &Store, oid: Oid, tid: Tid) {
    let (_, serial) = store.load(oid).unwrap();
    store
        .derivation_put(oid, serial, "zoe.test", "name", b"derived", None)
        .unwrap();
    let passage = Passage {
        start: 0,
        end: 3,
        vector: &[0.5, 1.0],
    };
    store
        .vector_put(
            CATALOG,
            INDEX,
            1,
            tid,
            MODEL,
            &[passage],
            VectorEncoding::Float32,
        )
        .unwrap();
}

/// An old leader that a kill stopped.
struct Old {
    /// Its files.
    vfs: MemVfs,
    /// Its files when it ended at `kept`.
    before: MemVfs,
    /// The last tid that the new leader holds.
    kept: Tid,
    /// Its last tid.
    last: Tid,
    /// The oid of its blob.
    blob: Oid,
}

/// Make an old leader with the log `write_log`: two rounds of each kind of
/// write, then two rounds that the new leader does not hold.
fn old_leader(write_log: &WriteLog) -> Old {
    let vfs = MemVfs::new();
    let store = open(&vfs, write_log.clone());
    let blob = new_oid(&store);
    store.outbox_subscribe("jobs", "mailer").unwrap();
    store.feed_subscribe("follower", None).unwrap();
    store.sequence("numbers").next().unwrap();
    write_all(&store, blob, 1);
    // A part of the commits that stay is in the tables.
    store.fold().unwrap();
    let kept = write_all(&store, blob, 2);
    derive(&store, blob, kept);
    store.outbox_acknowledge("jobs", "mailer", kept).unwrap();
    store.feed_acknowledge("follower", kept).unwrap();
    let before = killed(&vfs);

    write_all(&store, blob, 3);
    let last = write_all(&store, blob, 4);
    derive(&store, blob, last);
    store.outbox_acknowledge("jobs", "mailer", last).unwrap();
    store.feed_acknowledge("follower", last).unwrap();
    store.sequence("numbers").restore_end(1_000_000).unwrap();
    let vfs = killed(&vfs);
    Old {
        vfs,
        before,
        kept,
        last,
        blob,
    }
}

impl Old {
    fn cut(&self, vfs: &MemVfs) -> zoe_core::Result<()> {
        Store::cut_in(
            vfs.clone(),
            &held_options(),
            self.kept,
            &promoted(self.kept),
        )
    }

    /// The rows and the blob files of the store when it ended at `kept`.
    fn expected(&self) -> Expected {
        Expected::of(&self.before)
    }
}

/// What a store holds.
struct Expected {
    rows: BTreeMap<(String, Vec<u8>), Vec<u8>>,
    objects: Option<u64>,
    blobs: Vec<String>,
}

impl Expected {
    fn of(vfs: &MemVfs) -> Self {
        let vfs = vfs.durable_copy();
        let store = open_standby(&vfs).unwrap();
        Self {
            rows: rows(&store),
            objects: store.object_count(),
            blobs: blob_files(&vfs),
        }
    }

    /// Check that `store`, in `vfs`, holds this and nothing else.
    fn check(&self, store: &Store, vfs: &MemVfs, at: &str) {
        assert_eq!(store.object_count(), self.objects, "{at}");
        assert_eq!(blob_files(vfs), self.blobs, "{at}");
        let rows = rows(store);
        for (key, frame) in &self.rows {
            assert_eq!(rows.get(key), Some(frame), "{at}: {key:?}");
        }
        for key in rows.keys() {
            assert!(self.rows.contains_key(key), "{at}: {key:?} stays");
        }
    }
}

/// Check that `store` is a standby of the leader with the terms `terms`, and
/// that it ends at `kept`. Return its state.
fn check_standby(store: &Store, kept: Tid, terms: &[Term], at: &str) -> Standby {
    assert_eq!(store.last_transaction(), kept, "{at}");
    assert_eq!(store.terms(), terms, "{at}");
    assert_eq!(store.solo(), None, "{at}");
    store.standby().unwrap_or_else(|| panic!("{at}: a leader"))
}

/// Open each crash image of `vfs` after its mark `from`, and give it to
/// `check` with its files. `check` returns the state of the store, for the
/// choice of the images that get each check: its last argument is true for
/// one image of 16, and for each image whose last one had another state.
fn each_image(
    vfs: &MemVfs,
    from: Option<&str>,
    check: impl Fn(&CrashImage, &Store, &MemVfs, bool),
) -> [usize; 3] {
    // The leaders, the standbys that are not whole and the whole ones.
    let mut counts = [0; 3];
    let mut state = None;
    let images = vfs.crash_images();
    let images = images
        .iter()
        .filter(|image| from.is_none_or(|mark| image.is_after(mark)));
    for (n, image) in images.enumerate() {
        let files = image.vfs();
        let store = open_standby(&files).unwrap_or_else(|e| panic!("{image:?}: {e}"));
        let now = match store.standby() {
            None => 0,
            Some(Standby::Copying) => 1,
            Some(Standby::Complete) => 2,
        };
        check(image, &store, &files, n % 16 == 0 || state != Some(now));
        counts[now] += 1;
        state = Some(now);
    }
    counts
}

#[test]
fn a_cut_leaves_the_store_that_ended_at_the_cut() {
    let old = old_leader(&held());
    let store = open(&old.vfs.durable_copy(), held());
    assert_eq!(store.last_transaction(), old.last);
    drop(store);

    let vfs = old.vfs.durable_copy();
    old.cut(&vfs).unwrap();
    let refused = Store::open_full(vfs.clone(), SystemClock, held_options());
    assert!(matches!(refused.err(), Some(ZoeError::Standby)));
    let store = open_standby(&vfs).unwrap();
    let state = check_standby(&store, old.kept, &promoted(old.kept), "the cut");
    assert_eq!(state, Standby::Complete);
    old.expected().check(&store, &vfs, "the cut");

    // The rows that no commit wrote.
    assert_eq!(store.outbox_position("jobs", "mailer").unwrap(), old.kept);
    assert_eq!(store.feed_position("follower").unwrap(), old.kept);
    assert!(store.sequence("numbers").next().unwrap() >= 1_000_000);
    let (_, serial) = store.load(old.blob).unwrap();
    let derived = store.derivation_get(old.blob, serial, "zoe.test", "name");
    assert_eq!(derived.unwrap().as_deref(), Some(&b"derived"[..]));
    assert_eq!(
        live_vectors(&store, CATALOG, INDEX, MODEL, Tid::MAX),
        [(1, old.kept, 1)]
    );
    assert_eq!(store.verify_derivations().unwrap().findings, []);
    assert_eq!(store.verify_vectors().unwrap().findings, []);

    // The store can lead again. A new version of the blob is its own.
    store.promote(2).unwrap();
    let tid = commit_blob(&store, old.blob, serial, b"after the cut");
    assert_eq!(read_blob(&store, old.blob, tid), b"after the cut");
    assert_eq!(read_blob(&store, old.blob, serial), [2; 100]);
}

#[test]
fn a_cut_removes_the_commits_of_several_segments() {
    // A segment holds a few commits only.
    let write_log = WriteLog {
        segment_bytes: 4096,
        ..held()
    };
    let old = old_leader(&write_log);
    let vfs = old.vfs.durable_copy();
    let segments = |vfs: &MemVfs| {
        mem_files(vfs)
            .keys()
            .filter(|n| n.starts_with("wal/"))
            .count()
    };
    let count = segments(&vfs);
    old.cut(&vfs).unwrap();
    assert!(segments(&vfs) + 2 <= count, "{count} segments");
    let store = open_standby(&vfs).unwrap();
    check_standby(&store, old.kept, &promoted(old.kept), "the cut");
    old.expected().check(&store, &vfs, "the cut");
}

#[test]
fn a_crash_image_of_a_cut_is_the_old_leader_or_a_standby_without_the_cut_commits() {
    let write_log = WriteLog {
        segment_bytes: 4096,
        ..held()
    };
    let old = old_leader(&write_log);
    let whole = Expected::of(&old.vfs);
    let expected = old.expected();
    let terms = promoted(old.kept);

    let vfs = old.vfs.durable_copy();
    old.cut(&vfs).unwrap();
    vfs.mark("cut");
    let counts = each_image(&vfs, None, |image, store, files, thorough| {
        let at = format!("{image:?}");
        let expected = if store.standby().is_none() {
            assert!(!image.is_after("cut"), "{at}: a leader after the cut");
            assert_eq!(store.last_transaction(), old.last, "{at}");
            assert_eq!(store.terms(), [], "{at}");
            &whole
        } else {
            let state = check_standby(store, old.kept, &terms, &at);
            assert!(
                state == Standby::Complete || !image.is_after("cut"),
                "{at}: not whole after the cut"
            );
            &expected
        };
        assert_eq!(blob_files(files), expected.blobs, "{at}");
        if thorough {
            expected.check(store, files, &at);
            // The server can ask its leader again, and cut again.
            let files = image.vfs();
            old.cut(&files).unwrap_or_else(|e| panic!("{at}: {e}"));
            let store = open_standby(&files).unwrap();
            check_standby(&store, old.kept, &terms, &at);
            old.expected().check(&store, &files, &at);
        }
    });
    assert!(counts.iter().all(|&count| count > 0), "{counts:?}");
}

#[test]
fn a_cut_works_beside_the_temporary_files_of_a_crash_and_of_a_client() {
    let old = old_leader(&held());
    let vfs = old.vfs.durable_copy();
    let client = "blobs/tmp/tmpk3x9q2b_";
    for name in ["blobs/tmp/0.tmp", "blobs/tmp/2.tmp", client] {
        let mut file = vfs.create_file(name).unwrap();
        std::io::Write::write_all(&mut file, b"temporary").unwrap();
        file.sync().unwrap();
    }
    let vfs = killed(&vfs);
    old.cut(&vfs).unwrap();
    // The images hold the opens of a store that is not whole too: such an
    // open writes the intent files again.
    let counts = each_image(&vfs, None, |image, _, files, _| {
        let names = mem_files(files);
        let mut left = names.keys().filter(|name| name.starts_with("blobs/tmp/"));
        assert_eq!(left.next().map(String::as_str), Some(client), "{image:?}");
        assert_eq!(left.next(), None, "{image:?}");
    });
    assert!(counts.iter().all(|&count| count > 0), "{counts:?}");
    let store = open_standby(&vfs).unwrap();
    check_standby(&store, old.kept, &promoted(old.kept), "the cut");
}

#[test]
fn a_cut_in_the_middle_of_an_entry_keeps_the_commits_before_it() {
    let metered = MeteredVfs::over(MemVfs::new());
    let clock = CountingClock::default();
    let store = Store::open_full(metered.clone(), clock.clone(), held_options()).unwrap();
    let mut voted = Vec::new();
    for n in 0..3u8 {
        let oid = new_oid(&store);
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, &[n; 100]).unwrap();
        txn.vote().unwrap();
        voted.push((oid, txn));
    }
    let oids: Vec<Oid> = voted.iter().map(|(oid, _)| *oid).collect();
    let tids: Vec<Tid> = thread::scope(|scope| {
        // `Store::sync` holds the commit sequencer at the gate of the
        // database sync. So the first finish leads a batch of its own, and
        // the two others wait for the next batch: one entry, two commits.
        let held = metered.meter.hold();
        let sync = scope.spawn(|| store.sync().unwrap());
        wait_until(|| metered.meter.database_gate.waiting() == 1);
        let waiters = clock.waiters.load(Ordering::SeqCst);
        let mut finishes = Vec::new();
        for (n, (_, txn)) in voted.into_iter().enumerate() {
            finishes.push(scope.spawn(move || txn.finish().unwrap()));
            wait_until(|| clock.waiters.load(Ordering::SeqCst) > waiters + n);
        }
        thread::sleep(Duration::from_millis(100));
        drop(held);
        sync.join().unwrap();
        finishes.into_iter().map(|f| f.join().unwrap()).collect()
    });
    let mut order: Vec<(Tid, Oid)> = tids.iter().copied().zip(oids).collect();
    order.sort_unstable();
    // The commit after which an entry goes on.
    let middle = (0..2).find(|&n| {
        wal::find(&metered.vfs, order[n + 1].0).is_some_and(|(_, entry)| {
            let before = n.checked_sub(1).map_or(Tid::ZERO, |n| order[n].0);
            entry.previous == before
        })
    });
    let middle = middle.expect("no entry holds two commits");
    let vfs = killed(&metered.vfs);
    drop(store);

    let kept = order[middle].0;
    Store::cut_in(vfs.clone(), &held_options(), kept, &promoted(kept)).unwrap();
    let store = open_standby(&vfs).unwrap();
    assert_eq!(store.last_transaction(), kept);
    for (n, &(tid, oid)) in order.iter().enumerate() {
        match store.load(oid) {
            Ok((_, serial)) => assert!(n <= middle && serial == tid, "{n}: {serial:?}"),
            Err(ZoeError::NotFound { .. }) => assert!(n > middle, "{n} is lost"),
            Err(e) => panic!("{n}: {e}"),
        }
    }
    assert_eq!(store.object_count(), Some(middle as u64 + 1));
}

/// Check that a cut of a copy of `vfs` after `after` for the leader with
/// `terms` fails with `Protocol`, whose text holds `reason`, and that the
/// store stays as it is.
fn refuses(vfs: &MemVfs, after: Tid, terms: &[Term], reason: &str) {
    let expected = Expected::of(vfs);
    let standing = Store::standing_in(vfs.durable_copy(), &held_options()).unwrap();
    let vfs = vfs.durable_copy();
    let log = |vfs: &MemVfs| {
        let mut files = mem_files(vfs);
        files.retain(|name, _| name != "zoe.redb");
        files
    };
    let before = log(&vfs);
    match Store::cut_in(vfs.clone(), &held_options(), after, terms) {
        Err(ZoeError::Protocol(text)) => assert!(text.contains(reason), "{reason}: {text}"),
        other => panic!("{reason}: {other:?}"),
    }
    assert!(log(&vfs) == before, "{reason}: a file changed");
    let now = Store::standing_in(vfs.clone(), &held_options()).unwrap();
    assert_eq!(now, standing, "{reason}");
    let store = open_standby(&vfs).unwrap();
    expected.check(&store, &vfs, reason);
}

#[test]
fn a_refused_cut_changes_nothing() {
    let old = old_leader(&held());
    let terms = promoted(old.kept);

    // The new leader names a transaction that the store does not hold.
    let other = Tid(old.kept.0 + 1);
    refuses(&old.vfs, other, &promoted(other), "does not hold the last");
    let other = Tid(old.last.0 + 1);
    refuses(&old.vfs, other, &promoted(other), "does not hold the last");
    // The new leader itself does not hold it.
    let early = promoted(Tid(old.kept.0 - 1));
    refuses(&old.vfs, old.kept, &early, "the leader does not hold");
    // No term of the leader is after those of the store.
    refuses(&old.vfs, old.kept, &[], "led in the last term");
    let falling = [terms[0], terms[0]];
    refuses(&old.vfs, old.kept, &falling, "do not rise");

    // The tables end after the cut.
    let vfs = old.vfs.durable_copy();
    let store = open(&vfs, held());
    store.fold().unwrap();
    let files = killed(&vfs);
    drop(store);
    refuses(&files, old.kept, &terms, "the tables");

    // Clients saw commits that no standby confirmed.
    let vfs = old.vfs.durable_copy();
    let store = open(&vfs, held());
    store.set_solo(Some(old.kept)).unwrap();
    let files = killed(&vfs);
    drop(store);
    refuses(&files, old.kept, &terms, "acknowledged commits alone");

    // The store led in a term that the other server does not know.
    let vfs = old.vfs.durable_copy();
    let store = open(&vfs, held());
    store.promote(1).unwrap();
    let files = killed(&vfs);
    drop(store);
    refuses(&files, old.kept, &terms, "each term of the store");
    let same = promoted(old.last);
    refuses(&files, old.kept, &same, "led in the last term");
}

#[test]
fn a_fork_and_a_missing_store_are_not_cut() {
    let old = old_leader(&held());
    let missing = MemVfs::new();
    let error = old.cut(&missing).unwrap_err();
    assert!(
        matches!(&error, ZoeError::Io(e) if e.kind() == std::io::ErrorKind::NotFound),
        "{error}"
    );
    assert_eq!(missing.names(), Vec::<String>::new());

    let dir = fresh_dir("cut-fork");
    let (base, fork) = (dir.join("base"), dir.join("fork"));
    let store = Store::open(&base).unwrap();
    commit_one(&store, b"object");
    drop(store);
    let tid = Store::create_fork(&base, &fork, None, None).unwrap();
    let result = Store::cut(&fork, &Options::default(), tid, &promoted(tid));
    assert!(matches!(result, Err(ZoeError::Unsupported(_))));
}

#[test]
fn a_store_that_holds_nothing_after_the_last_tid_only_becomes_a_standby() {
    let old = old_leader(&held());
    // A leader that was alone, and whose standby caught up since then.
    let vfs = old.vfs.durable_copy();
    let store = open(&vfs, held());
    store.set_solo(Some(old.kept)).unwrap();
    let files = killed(&vfs);
    drop(store);
    let whole = Expected::of(&files);

    let later = Tid(old.last.0 + 1000);
    let terms = [
        Term {
            term: 1,
            before: old.last,
        },
        Term {
            term: 4,
            before: later,
        },
    ];
    let vfs = files.durable_copy();
    Store::cut_in(vfs.clone(), &held_options(), old.last, &terms).unwrap();
    vfs.mark("done");
    let counts = each_image(&vfs, None, |image, store, files, thorough| {
        let at = format!("{image:?}");
        if store.standby().is_none() {
            assert!(!image.is_after("done"), "{at}");
            assert_eq!(store.last_transaction(), old.last, "{at}");
            assert_eq!(store.solo(), Some(old.kept), "{at}");
        } else {
            check_standby(store, old.last, &terms, &at);
        }
        if thorough {
            whole.check(store, files, &at);
        }
    });
    assert!(counts[0] > 0 && counts[2] > 0, "{counts:?}");
    assert_eq!(counts[1], 0, "one write makes the store a standby");

    // A standby whose leader has one more term.
    let more = [
        terms[0],
        terms[1],
        Term {
            term: 5,
            ..terms[1]
        },
    ];
    Store::cut_in(vfs.clone(), &held_options(), old.last, &more).unwrap();
    let store = open_standby(&vfs).unwrap();
    let state = check_standby(&store, old.last, &more, "one more term");
    assert_eq!(state, Standby::Complete);
}

#[test]
fn the_standing_of_a_store_tells_what_the_decision_needs() {
    let old = old_leader(&held());
    let vfs = old.vfs.durable_copy();
    let store = open(&vfs, held());
    let identity: Identity = store.identity();
    let folded = Store::standing_in(old.vfs.durable_copy(), &held_options())
        .unwrap()
        .folded;
    assert!(Tid::ZERO < folded && folded < old.kept);
    drop(store);

    let standing = Store::standing_in(old.vfs.durable_copy(), &held_options()).unwrap();
    let expected = Standing {
        identity,
        terms: Vec::new(),
        standby: None,
        solo: None,
        last: old.last,
        folded,
        watermark: Tid::ZERO,
    };
    assert_eq!(standing, expected);

    // A closed store holds each commit in its tables.
    let standing = Store::standing_in(vfs.clone(), &held_options()).unwrap();
    assert_eq!(standing.folded, old.last);

    // The rows of a pair, and the watermark of a pack.
    let store = open(&vfs, held());
    store.promote(3).unwrap();
    store.set_solo(Some(old.kept)).unwrap();
    store.restore_pack_watermark(old.kept).unwrap();
    drop(store);
    let standing = Store::standing_in(vfs.clone(), &held_options()).unwrap();
    assert_eq!(
        standing.terms,
        [Term {
            term: 3,
            before: old.last
        }]
    );
    assert_eq!(
        (standing.solo, standing.watermark),
        (Some(old.kept), old.kept)
    );

    Store::cut_in(
        vfs.clone(),
        &held_options(),
        old.last,
        &[
            Term {
                term: 3,
                before: old.last,
            },
            Term {
                term: 4,
                before: old.last,
            },
        ],
    )
    .unwrap();
    let standing = Store::standing_in(vfs, &held_options()).unwrap();
    assert_eq!(standing.standby, Some(Standby::Complete));
    assert_eq!(standing.solo, None);
}

#[test]
fn an_open_of_a_store_that_is_not_whole_drops_what_only_its_log_holds() {
    let old = old_leader(&held());
    // The log holds the commits after the tables when the row comes.
    let vfs = old.vfs.durable_copy();
    let store = open(&vfs, held());
    let folded = Store::standing_in(old.vfs.durable_copy(), &held_options())
        .unwrap()
        .folded;
    let identity = store.identity();
    store
        .set_standby(Standby::Copying, identity, &promoted(old.kept))
        .unwrap();
    let files = killed(&vfs);
    drop(store);

    let standing = Store::standing_in(files.durable_copy(), &held_options()).unwrap();
    assert_eq!((standing.last, standing.folded), (folded, folded));
    let opened = files.durable_copy();
    let store = open_standby(&opened).unwrap();
    assert_eq!(store.last_transaction(), folded);
    assert_eq!(store.backlog_bytes(), 0);
    let blobs = blob_files(&opened);
    assert_eq!(blobs.len(), 1, "{blobs:?}");
    drop(store);
    let store = open_standby(&opened).unwrap();
    assert_eq!(store.last_transaction(), folded);

    // A whole standby keeps its log.
    let vfs = old.vfs.durable_copy();
    let store = open(&vfs, held());
    store
        .set_standby(Standby::Complete, identity, &promoted(old.kept))
        .unwrap();
    let files = killed(&vfs);
    drop(store);
    let store = open_standby(&files).unwrap();
    assert_eq!(store.last_transaction(), old.last);
}

#[test]
fn a_cut_on_disk_takes_the_blob_directory_and_the_key_of_the_store() {
    let dir = fresh_dir("cut-on-disk");
    let (home, blobs) = (dir.join("store"), dir.join("blobs"));
    let options = Options {
        blob_dir: Some(blobs.clone()),
        encryption_key: Some(WrappingKey::from_bytes([7; 32])),
        ..held_options()
    };
    let store = Store::open_with(&home, options.clone()).unwrap();
    let oid = new_oid(&store);
    let kept = commit_blob(&store, oid, Tid::ZERO, b"kept");
    let last = commit_blob(&store, oid, kept, b"cut");
    // A forgotten store keeps its log, as a killed process does. The copy
    // has its own lock.
    let copy = dir.join("copy");
    copy_tree(&home, &copy);
    std::mem::forget(store);
    let blob_copy = dir.join("blob-copy");
    copy_tree(&blobs, &blob_copy);
    let options = Options {
        blob_dir: Some(blob_copy.clone()),
        ..options
    };

    let without_key = Options {
        encryption_key: None,
        ..options.clone()
    };
    let result = Store::cut(&copy, &without_key, kept, &promoted(kept));
    assert!(matches!(result, Err(ZoeError::KeyRequired)));
    // Another directory is not the one of the blobs of these commits.
    let elsewhere = Options {
        blob_dir: Some(dir.join("elsewhere")),
        ..options.clone()
    };
    let result = Store::cut(&copy, &elsewhere, kept, &promoted(kept));
    assert!(matches!(result, Err(ZoeError::MissingBlobDir { .. })));
    assert_eq!(Store::standing(&copy, &options).unwrap().last, last);

    Store::cut(&copy, &options, kept, &promoted(kept)).unwrap();
    let options = Options {
        open_standby: true,
        ..options
    };
    let store = Store::open_with(&copy, options).unwrap();
    assert_eq!(store.last_transaction(), kept);
    assert_eq!(read_blob(&store, oid, kept), b"kept");
    assert_eq!(common::files::count_blob_files(&blob_copy), 1);
}

/// Copy the files of `from` to the new directory `to`.
fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let target = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_tree(&path, &target);
        } else {
            std::fs::copy(&path, &target).unwrap();
        }
    }
}

#[test]
fn a_read_only_open_of_a_store_that_is_not_whole_gives_its_tables() {
    let dir = fresh_dir("cut-read-only");
    let (home, copy) = (dir.join("store"), dir.join("copy"));
    let store = Store::open_with(&home, held_options()).unwrap();
    let (kept, tid) = commit_one(&store, b"in the tables");
    store.fold().unwrap();
    let (gone, _) = commit_one(&store, b"in the log");
    store
        .set_standby(Standby::Copying, store.identity(), &promoted(tid))
        .unwrap();
    copy_tree(&home, &copy);
    std::mem::forget(store);

    // The first open repairs the database, and the second one finds it
    // closed cleanly.
    for _ in 0..2 {
        let store = Store::open_read_only_repairing(&copy, Options::default()).unwrap();
        assert_eq!(store.last_transaction(), tid);
        assert!(store.load(kept).is_ok());
        assert!(matches!(store.load(gone), Err(ZoeError::NotFound { .. })));
    }
    let strict = Store::open_read_only(&copy);
    assert!(matches!(strict.err(), Some(ZoeError::NotClosedCleanly)));
}

#[test]
fn a_crash_image_of_a_promotion_is_a_standby_or_a_leader() {
    let old = old_leader(&held());
    let terms = promoted(old.kept);
    let files = old.vfs.durable_copy();
    old.cut(&files).unwrap();
    // The standby holds a commit of its leader in its log.
    let store = open_standby(&files).unwrap();
    let oid = new_oid(&store);
    let last = commit(&store, oid, Tid::ZERO, PICKLE);
    let standby = killed(&files);
    drop(store);
    let expected = Expected::of(&standby);

    let vfs = standby.durable_copy();
    let store = open_standby(&vfs).unwrap();
    vfs.mark("open");
    let started = store.promote(2).unwrap();
    assert_eq!(
        started,
        Term {
            term: 2,
            before: last
        }
    );
    vfs.mark("promoted");
    let counts = each_image(&vfs, Some("open"), |image, store, files, thorough| {
        let at = format!("{image:?}");
        if store.standby().is_none() {
            assert_eq!(store.last_transaction(), last, "{at}");
            assert_eq!(store.terms(), [terms[0], started], "{at}");
        } else {
            assert!(!image.is_after("promoted"), "{at}: the promotion is lost");
            let state = check_standby(store, last, &terms, &at);
            assert_eq!(state, Standby::Complete, "{at}");
        }
        if thorough {
            expected.check(store, files, &at);
        }
    });
    drop(store);
    assert!(counts[0] > 0 && counts[2] > 0, "{counts:?}");
}
