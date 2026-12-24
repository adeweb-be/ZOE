//! Acceptance test of the store of a standby (ADR 0075, sections 2, 3
//! and 7): the apply of the stream of its leader (N2).
//!
//! - After commits of every kind, the store of the standby holds what the
//!   store of its leader holds: after a copy, after a catch-up, after each
//!   commit of the live part, and after commits that the leader reads from
//!   its tables. So do two stores with other keys.
//! - A pack of the leader and a pack of the standby at the same tid leave
//!   the same rows. When the standby was away during the pack, they can
//!   leave other rows at or before that tid, until the next pack.
//! - Each state that a crash of the standby leaves, in a copy, in a
//!   catch-up, in the live part and in a pack, opens as a standby that goes
//!   on, and never as a store that serves. It then follows the leader to
//!   the same content.
//!   A crash between two parts of one namespace is one of them.
//! - A store that says that it is whole holds what the leader held at its
//!   last tid, with every write of each transaction. A store that does not
//!   say so refuses the promotion.
//! - The standby loses no transaction that its apply gave as durable.
//! - A new copy replaces the store of a standby that is before the last
//!   pack of its leader. A crash leaves the old standby or an empty one.
//! - A store that is no standby, another identity, and terms that the
//!   leader does not hold are refused.
//! - The tables of a standby that is not whole hold each transaction that
//!   it confirmed.
//! - The sweep of a standby removes the messages that the consumers of its
//!   leader passed, and the expired keys. It keeps each message that a
//!   consumer of the leader can need, also when the subscription comes after
//!   the message, and removes no message during a catch-up.

mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use common::blobs::commit_blob;
use common::commits::undo;
use common::pairs::{Link, open_standby, standby_options};
use common::pickles::record;
use common::stores::{ROOT, held_options, open};
use common::texts::{CATALOG, INDEX, MODEL, TITLE, Write, commit, snapshot};
use zoe_core::crypt::WrappingKey;
use zoe_core::testing::{
    self, Contents, Difference, HeldClock, ManualClock, assert_none, assert_same, commit_txn,
    contents,
};
use zoe_core::vfs::{CrashImage, MemVfs, Vfs};
use zoe_core::{
    Flavour, Identity, Oid, Options, Passage, Rows, RowsOf, SWEEP_LIMIT, Standby, Store, Streamed,
    SystemClock, Term, Tid, Txn, VectorEncoding, ZoeError,
};

const PAGE: Oid = Oid(1);
const OTHER: Oid = Oid(2);
const BLOB: Oid = Oid(3);
const EMPTY_BLOB: Oid = Oid(4);
const LARGE: Oid = Oid(5);
/// An object that the workload links, then unlinks.
const GARBAGE: Oid = Oid(6);

/// The most crash images that one test opens. The images are spread over
/// the whole run.
const IMAGES: usize = 120;

/// The last revision of `oid`, or `Tid::ZERO`.
fn serial(store: &Store, oid: Oid) -> Tid {
    store.load(oid).map_or(Tid::ZERO, |(_, serial)| serial)
}

/// Commit what `write` stages in one transaction.
fn commit_with(store: &Store, write: impl FnOnce(&mut Txn<&Store>)) -> Tid {
    let mut txn = store
        .tpc_begin(b"user", b"a commit", b"\x80\x03}q\x00.")
        .unwrap();
    write(&mut txn);
    commit_txn(txn)
}

/// A step of the workload: its name, and its writes. A step commits at most
/// one transaction. Each step can run more than once.
type Step = (&'static str, fn(&Store));

/// The steps write each kind of row of a store.
const STEPS: [Step; 22] = [
    ("the records", |store| {
        let linked = [PAGE, OTHER, BLOB, EMPTY_BLOB, LARGE, GARBAGE, CATALOG];
        commit(
            store,
            &[
                Write::Record(ROOT, &linked),
                Write::Record(PAGE, &[]),
                Write::Record(CATALOG, &[]),
                Write::Record(GARBAGE, &[]),
            ],
        );
    }),
    ("a blob", |store| {
        commit_blob(store, BLOB, serial(store, BLOB), b"the bytes of a blob");
    }),
    ("an empty blob", |store| {
        commit_blob(store, EMPTY_BLOB, serial(store, EMPTY_BLOB), b"");
    }),
    ("the namespaces", |store| {
        let hour = Some(Duration::from_secs(3600));
        commit_with(store, |txn| {
            for name in ["registry", "settings"] {
                txn.kv_set(Flavour::Durable, name, b"a", b"1", None)
                    .unwrap();
                txn.kv_set(Flavour::Durable, name, b"b", b"2", None)
                    .unwrap();
            }
            txn.kv_set(Flavour::Ephemeral, "sessions", b"s", b"v", hour)
                .unwrap();
            txn.kv_set(Flavour::Ephemeral, "sessions", b"t", b"w", hour)
                .unwrap();
        });
    }),
    ("the removal of keys", |store| {
        commit_with(store, |txn| {
            txn.kv_delete(Flavour::Durable, "registry", b"a").unwrap();
            txn.kv_delete(Flavour::Ephemeral, "sessions", b"s").unwrap();
        });
    }),
    ("the text deltas", |store| {
        commit(
            store,
            &[
                Write::Text(CATALOG, INDEX, 1, "one text"),
                Write::Text(CATALOG, INDEX, 2, "another text"),
                Write::Text(CATALOG, TITLE, 1, "a title"),
            ],
        );
    }),
    ("an unindex and a clear", |store| {
        commit(
            store,
            &[
                Write::Unindex(CATALOG, INDEX, 2),
                Write::Clear(CATALOG, TITLE),
            ],
        );
    }),
    ("the messages", |store| {
        commit_with(store, |txn| {
            txn.outbox_put("mail", b"a message").unwrap();
            txn.outbox_put("mail", b"a second message").unwrap();
            txn.outbox_put("audit", b"another topic").unwrap();
        });
    }),
    ("the marks", |store| {
        let (page, blob) = (serial(store, PAGE), serial(store, BLOB));
        commit_with(store, |txn| {
            txn.keep(PAGE, Some(page), "history").unwrap();
            txn.keep(PAGE, Some(page), "backup").unwrap();
            txn.keep(BLOB, Some(blob), "history").unwrap();
        });
    }),
    ("a revision over a marked one", |store| {
        commit(store, &[Write::Record(PAGE, &[OTHER])]);
    }),
    ("a blob over a marked one", |store| {
        commit_blob(store, BLOB, serial(store, BLOB), b"other bytes of the blob");
    }),
    ("the release of a mark", |store| {
        let marks = store.marks(None, usize::MAX).unwrap();
        commit_with(store, |txn| {
            for mark in marks.iter().filter(|mark| mark.owner == "backup") {
                txn.release(mark.oid, mark.tid, "backup").unwrap();
            }
        });
    }),
    ("a sequence", |store| {
        store.sequence("intids").next().unwrap();
    }),
    ("a consumer", |store| {
        store.outbox_subscribe("mail", "sender").unwrap();
        store.feed_subscribe("reader", None).unwrap();
    }),
    ("a position", |store| {
        let last = store.last_transaction();
        store.feed_acknowledge("reader", last).unwrap();
    }),
    ("a direct batch", |store| {
        let large = record(&"text ".repeat(16 << 10), &[]);
        let serial = serial(store, LARGE);
        commit_with(store, |txn| {
            txn.store(LARGE, serial, &large).unwrap();
            txn.kv_set(Flavour::Durable, "registry", b"large", b"3", None)
                .unwrap();
            txn.outbox_put("mail", b"a message of a direct batch")
                .unwrap();
            txn.keep(LARGE, None, "history").unwrap();
        });
    }),
    ("a new object", |store| {
        let oid = store.new_oid().unwrap();
        commit(store, &[Write::Record(oid, &[])]);
    }),
    ("its deletion", |store| {
        let last = store.last_transaction();
        let txn = store.iterator(Some(last), Some(last)).unwrap().next();
        let oid = txn.unwrap().unwrap().records[0].oid;
        commit_with(store, |txn| txn.delete(oid, last).unwrap());
    }),
    ("a revision to undo", |store| {
        commit(store, &[Write::Record(CATALOG, &[OTHER])]);
    }),
    ("an undo", |store| {
        undo(store, store.last_transaction()).unwrap();
    }),
    ("the vectors", |store| {
        // A new text in each turn: a text that does not change gives no
        // delta, and the vectors need one.
        let text = format!("a passage after {}", store.last_transaction().0);
        let tid = commit(store, &[Write::Text(CATALOG, INDEX, 9, &text)]);
        let passage = Passage {
            start: 0,
            end: 9,
            vector: &[1.0, 2.0, 3.0],
        };
        let encoding = VectorEncoding::Float32;
        store
            .vector_put(CATALOG, INDEX, 9, tid, MODEL, &[passage], encoding)
            .unwrap();
    }),
    ("a derivation", |store| {
        let linked = [PAGE, OTHER, BLOB, EMPTY_BLOB, LARGE, CATALOG];
        let tid = commit(
            store,
            &[Write::Record(ROOT, &linked), Write::Record(OTHER, &[])],
        );
        store
            .derivation_put(OTHER, tid, "thumbnail", "small", b"the bytes", None)
            .unwrap();
    }),
];

/// Run each step of the workload on `store`.
fn write_everything(store: &Store) {
    for (_, step) in STEPS {
        step(store);
    }
}

/// Return a new leader, and its files. Its time stands still, so no pause
/// comes before a large record.
fn leader() -> (Store, MemVfs) {
    let vfs = MemVfs::new();
    let store = Store::open_full(vfs.clone(), HeldClock::default(), held_options()).unwrap();
    (store, vfs)
}

/// Return the files of a new, closed store.
fn created() -> MemVfs {
    let vfs = MemVfs::new();
    drop(open_standby(vfs.clone()));
    vfs.durable_copy()
}

/// Return the files of a standby that holds what `leader` holds, closed.
fn copied(leader: &Store) -> MemVfs {
    let vfs = created();
    let standby = open_standby(vfs.clone());
    Link::open(leader, &standby).drain(leader, &standby);
    assert_same(leader, &standby, true, "a copy");
    drop(standby);
    vfs.durable_copy()
}

#[test]
fn a_copy_and_the_live_part_give_the_content_of_the_leader() {
    let (leader, _) = leader();
    let standby = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &standby);
    assert_eq!(standby.standby(), Some(Standby::Copying));
    link.drain(&leader, &standby);
    assert_eq!(standby.standby(), Some(Standby::Complete));
    assert!(link.apply.is_live());
    // Each step alone, from the log, or from the tables for the direct
    // batch. The second turn writes over the rows of the first one.
    for turn in 0..2 {
        for (name, step) in STEPS {
            step(&leader);
            link.drain(&leader, &standby);
            assert_same(&leader, &standby, true, &format!("{name}, turn {turn}"));
        }
    }
    // A new copy, from the tables and the state.
    let copy = open_standby(MemVfs::new());
    Link::open(&leader, &copy).drain(&leader, &copy);
    assert_same(&leader, &copy, true, "a new copy");
    assert_same(&standby, &copy, true, "the standby and a new copy");
}

#[test]
fn a_standby_that_was_away_or_slow_catches_up() {
    let (leader, _) = leader();
    write_everything(&leader);
    let vfs = copied(&leader);
    // Away: the state replaces the rows of the standby.
    write_everything(&leader);
    commit_with(&leader, |txn| {
        txn.kv_delete(Flavour::Durable, "settings", b"a").unwrap();
        txn.kv_delete(Flavour::Durable, "settings", b"b").unwrap();
    });
    leader.outbox_unsubscribe("mail", "sender").unwrap();
    let standby = open_standby(vfs);
    let mut link = Link::open(&leader, &standby);
    link.drain(&leader, &standby);
    assert_same(&leader, &standby, true, "away");
    // Slower than the fold: the commits come from the tables again.
    write_everything(&leader);
    leader.fold().unwrap();
    write_everything(&leader);
    link.drain(&leader, &standby);
    assert_same(&leader, &standby, true, "slow");
    // The parts of a long catch-up.
    drop(link);
    write_everything(&leader);
    let mut link = Link::open(&leader, &standby);
    link.apply.hold_at_most(1 << 10, 1 << 10);
    link.drain(&leader, &standby);
    assert_same(&leader, &standby, true, "a long catch-up");
    // A promoted standby takes commits, and gives a stream of its own.
    drop(link);
    standby.promote(1).unwrap();
    write_everything(&standby);
    let next = open_standby(MemVfs::new());
    Link::open(&standby, &next).drain(&standby, &next);
    assert_same(&standby, &next, true, "after a promotion");
}

#[test]
fn a_pack_leaves_the_same_rows_on_both_stores() {
    let (leader, _) = leader();
    write_everything(&leader);
    let vfs = copied(&leader);
    let standby = open_standby(vfs.clone());
    let mut link = Link::open(&leader, &standby);
    write_everything(&leader);
    link.drain(&leader, &standby);
    let report = leader.pack(leader.last_transaction()).unwrap();
    assert!(report.records > 0, "{report:?}");
    link.drain(&leader, &standby);
    assert_eq!(
        standby.pack_watermark().unwrap(),
        leader.pack_watermark().unwrap()
    );
    assert_same(&leader, &standby, true, "a pack in the live part");
    // A pack at an older tid, with commits after it.
    let at = leader.last_transaction();
    write_everything(&leader);
    leader.pack(at).unwrap();
    link.drain(&leader, &standby);
    assert_same(&leader, &standby, true, "a pack before the last tid");
    // A pack while the standby is away. The state tells its watermark.
    drop(link);
    drop(standby);
    let vfs = copied(&leader);
    leader.pack(leader.last_transaction()).unwrap();
    write_everything(&leader);
    let standby = open_standby(vfs);
    let mut link = Link::open(&leader, &standby);
    link.drain(&leader, &standby);
    // The standby packs after the later commits, so its pack sees more than
    // the one of the leader: a commit that writes a collected object again,
    // and a consumer that passed more rows. The next pack removes the rest.
    let watermark = leader.pack_watermark().unwrap();
    assert_eq!(standby.pack_watermark().unwrap(), watermark);
    let found = testing::differences(&contents(&leader).unwrap(), &contents(&standby).unwrap());
    assert_none(
        found,
        |difference| !left_by_a_pack(difference, watermark),
        "a pack while the standby was away",
    );
    // A copy of a packed store has nothing to pack.
    let copy = open_standby(MemVfs::new());
    let mut copying = Link::open(&leader, &copy);
    while let Some(packs) = copying.step(&leader, &copy) {
        assert!(packs.is_empty(), "{packs:?}");
    }
    assert_same(&leader, &copy, true, "a copy of a packed store");
    leader.pack(leader.last_transaction()).unwrap();
    link.drain(&leader, &standby);
    assert_same(&leader, &standby, true, "the pack after it");
}

/// Tell if `difference`, between a leader and its standby, is a row that one
/// of their packs at `watermark` left and the other one removed: a revision
/// at or before `watermark` that only the standby holds, or a transaction
/// row there.
fn left_by_a_pack(difference: &Difference, watermark: Tid) -> bool {
    let key = &difference.key;
    // The key of a record ends with its tid, and the two others start with
    // it.
    let (tid, allowed) = match difference.of {
        "records" => (&key[8..], difference.first.is_none()),
        "index keys" => (&key[..8], difference.first.is_none()),
        "txns" => (&key[..], true),
        _ => return false,
    };
    allowed && Tid(u64::from_be_bytes(tid.try_into().unwrap())) <= watermark
}

/// A pack without garbage collection keeps the garbage on both stores.
#[test]
fn the_standby_collects_garbage_only_when_the_leader_did() {
    let options = Options {
        pack_gc: false,
        ..held_options()
    };
    let leader = Store::open_full(MemVfs::new(), SystemClock, options).unwrap();
    let standby = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &standby);
    write_everything(&leader);
    link.drain(&leader, &standby);
    leader.pack(leader.last_transaction()).unwrap();
    link.drain(&leader, &standby);
    assert!(standby.load(GARBAGE).is_ok());
    assert_same(&leader, &standby, true, "a pack without garbage collection");
}

#[test]
fn two_stores_with_other_keys_hold_the_same_content() {
    let with_key = |n: u8, options: Options| {
        let options = Options {
            encryption_key: Some(WrappingKey::from_bytes([n; 32])),
            ..options
        };
        Store::open_full(MemVfs::new(), SystemClock, options).unwrap()
    };
    let leader = with_key(1, held_options());
    // An encrypted store takes no vector.
    let steps = || STEPS.iter().filter(|(name, _)| *name != "the vectors");
    steps().for_each(|(_, step)| step(&leader));
    let standby = with_key(2, standby_options());
    let mut link = Link::open(&leader, &standby);
    link.drain(&leader, &standby);
    assert_same(&leader, &standby, true, "a copy between two keys");
    for (name, step) in steps() {
        step(&leader);
        link.drain(&leader, &standby);
        assert_same(&leader, &standby, true, name);
    }
}

/// The content of the leader after each of its transactions, by tid.
type History = BTreeMap<Tid, Contents>;

/// Run each step of the workload on `leader`, and note its content after
/// each of them in `history`. `after` runs after each step. The leader does
/// not fold: a copy of its files gives the content.
fn write_with_history(
    leader: &Store,
    vfs: &MemVfs,
    history: &mut History,
    mut after: impl FnMut(),
) {
    note(leader, vfs, history);
    for (_, step) in STEPS {
        step(leader);
        note(leader, vfs, history);
        after();
    }
}

/// Note the content of `leader`, whose files are in `vfs`, in `history`.
fn note(leader: &Store, vfs: &MemVfs, history: &mut History) {
    let copy = open(&vfs.durable_copy(), held_options().write_log);
    history.insert(leader.last_transaction(), contents(&copy).unwrap());
}

/// Tell if a transaction wrote the row of `difference`, so that a whole
/// store holds it as its leader does at the same last tid. The sequences,
/// the consumers and the derived rows have writes of their own.
fn of_a_transaction(difference: &Difference) -> bool {
    !difference.is_derived()
        && !matches!(
            difference.of,
            "sequences" | "outbox_consumers" | "pack watermark" | "terms"
        )
}

/// Return at most `IMAGES` of the states that a crash of the standby in
/// `vfs` can leave, spread over its whole run. The last one is the state at
/// the end.
fn images(vfs: &MemVfs) -> Vec<CrashImage> {
    let images = vfs.crash_images();
    let step = images.len().div_ceil(IMAGES).max(1);
    let last = images.len() - 1;
    images
        .into_iter()
        .enumerate()
        .filter(|(n, _)| n % step == 0 || *n == last)
        .map(|(_, image)| image)
        .collect()
}

/// Check that `image`, a state of a standby of `leader`, opens as a standby
/// that goes on, and that it then holds what `leader` holds. A whole store
/// must hold what `history` has for its last tid.
fn check_image(leader: &Store, history: Option<&History>, image: &CrashImage) -> Option<Standby> {
    let context = format!("{image:?}");
    let serves = Store::open_full(image.vfs(), SystemClock, held_options());
    let standby = Store::open_full(image.vfs(), SystemClock, standby_options())
        .unwrap_or_else(|error| panic!("{context}: {error}"));
    let state = standby.standby();
    match serves {
        Err(ZoeError::Standby) => assert!(state.is_some(), "{context}"),
        Err(error) => panic!("{context}: {error}"),
        // The crash came before the first write of the copy.
        Ok(store) => {
            assert_eq!(state, None, "{context}");
            assert_eq!(store.last_transaction(), Tid::ZERO, "{context}");
        }
    }
    let last = standby.last_transaction();
    match state {
        Some(Standby::Copying) => {
            let refused = standby.promote(9);
            assert!(matches!(refused, Err(ZoeError::Protocol(_))), "{context}");
        }
        Some(Standby::Complete) => {
            if let Some(history) = history {
                let held = history.get(&last);
                let held = held.unwrap_or_else(|| panic!("{context}: no content at {last:?}"));
                let found = testing::differences(held, &contents(&standby).unwrap());
                assert_none(found, of_a_transaction, &context);
            }
        }
        None => {}
    }
    for (tid, _) in history.into_iter().flatten() {
        if image.is_after(&format!("durable {}", tid.0)) {
            assert!(last >= *tid, "{context}: {tid:?} is lost");
        }
    }
    Link::open(leader, &standby).drain(leader, &standby);
    assert_eq!(standby.standby(), Some(Standby::Complete), "{context}");
    // A crash can lose the derived rows of the last transactions.
    assert_same(leader, &standby, false, &context);
    state
}

#[test]
fn every_crash_image_of_a_copy_opens_as_a_standby_that_goes_on() {
    let (leader, files) = leader();
    let mut history = History::new();
    write_with_history(&leader, &files, &mut history, || {});
    let vfs = created();
    let standby = open_standby(vfs.clone());
    let mut link = Link::open(&leader, &standby);
    // Each transaction goes into the store in a write of its own.
    link.apply.hold_at_most(1, 1);
    link.drain(&leader, &standby);
    let states: Vec<_> = images(&vfs)
        .iter()
        .map(|image| check_image(&leader, Some(&history), image))
        .collect();
    assert_eq!(states[0], None);
    assert!(states.contains(&Some(Standby::Copying)));
    assert_eq!(states.last(), Some(&Some(Standby::Complete)));
}

#[test]
fn every_crash_image_of_a_catch_up_goes_on() {
    let (leader, files) = leader();
    write_everything(&leader);
    let base = copied(&leader);
    let mut history = History::new();
    write_with_history(&leader, &files, &mut history, || {});
    // A catch-up that waits in memory keeps the store whole. A longer one
    // goes into the store in parts.
    for held in [usize::MAX, 1] {
        let vfs = base.durable_copy();
        let standby = open_standby(vfs.clone());
        let mut link = Link::open(&leader, &standby);
        link.apply.hold_at_most(held, 1);
        link.drain(&leader, &standby);
        let states: Vec<_> = images(&vfs)
            .iter()
            .map(|image| check_image(&leader, Some(&history), image))
            .collect();
        assert_eq!(states[0], Some(Standby::Complete));
        assert_eq!(states.last(), Some(&Some(Standby::Complete)));
        assert_eq!(states.contains(&Some(Standby::Copying)), held == 1);
    }
}

/// An open of a store that is not whole can drop its log. So the tables
/// alone hold each transaction that the standby confirmed.
#[test]
fn the_tables_of_a_store_that_is_not_whole_hold_each_confirmed_transaction() {
    let (leader, _) = leader();
    write_everything(&leader);
    let vfs = copied(&leader);
    let standby = open_standby(vfs.clone());
    let mut link = Link::open(&leader, &standby);
    link.drain(&leader, &standby);
    commit(&leader, &[Write::Record(PAGE, &[])]);
    link.drain(&leader, &standby);
    let confirmed = standby.last_transaction();
    assert!(standby.backlog_bytes() > 0, "the log holds nothing");
    vfs.mark("confirmed");
    write_everything(&leader);
    let mut link = Link::open(&leader, &standby);
    link.apply.hold_at_most(1, 1);
    while standby.standby() != Some(Standby::Copying) {
        link.step(&leader, &standby).unwrap();
    }
    let images: Vec<_> = vfs
        .crash_images()
        .into_iter()
        .filter(|image| image.is_after("confirmed"))
        .collect();
    let mut copying = 0;
    for image in images.iter().step_by(images.len().div_ceil(IMAGES)) {
        let files = image.vfs();
        if open_standby(files.durable_copy()).standby() != Some(Standby::Copying) {
            continue;
        }
        copying += 1;
        for name in files.names() {
            if name.starts_with("wal/") {
                files.remove(&name).unwrap();
            }
        }
        let tables = open_standby(files);
        assert!(tables.last_transaction() >= confirmed, "{image:?}");
    }
    assert!(copying > 0, "no crash came during the catch-up");
}

/// The rows of a namespace come in more than one part. The first part
/// replaces the rows of the standby, and the next ones add to it.
#[test]
fn every_crash_image_between_two_parts_of_a_namespace_goes_on() {
    let (leader, files) = leader();
    let set = |keys: std::ops::Range<u8>, value: &[u8]| {
        commit_with(&leader, |txn| {
            let hour = Some(Duration::from_secs(3600));
            for key in keys {
                txn.kv_set(Flavour::Durable, "settings", &[key], value, None)
                    .unwrap();
                txn.kv_set(Flavour::Ephemeral, "sessions", &[key], value, hour)
                    .unwrap();
            }
        });
    };
    let mut history = History::new();
    set(0..20, b"old");
    note(&leader, &files, &mut history);
    let base = copied(&leader);
    // The standby misses these writes.
    commit_with(&leader, |txn| {
        for key in 0..10 {
            txn.kv_delete(Flavour::Durable, "settings", &[key]).unwrap();
            txn.kv_delete(Flavour::Ephemeral, "sessions", &[key])
                .unwrap();
        }
    });
    set(10..30, b"new");
    note(&leader, &files, &mut history);

    let vfs = base.durable_copy();
    let standby = open_standby(vfs.clone());
    let mut link = Link::open(&leader, &standby);
    // Each part goes into the store in a write of its own.
    link.one_by_one = true;
    link.apply.hold_at_most(1, 1);
    link.drain(&leader, &standby);
    assert_same(&leader, &standby, true, "the parts of a namespace");
    let images = images(&vfs);
    let mut between = 0;
    for image in &images {
        let store = open_standby(image.vfs());
        // The state gives this namespace first, with small reads.
        let new = |key: &u8| {
            let value = store.kv_get(Flavour::Ephemeral, "sessions", &[*key]);
            value.unwrap().is_some_and(|value| value == b"new")
        };
        between += usize::from((1..20).contains(&(10..30).filter(new).count()));
        drop(store);
        check_image(&leader, Some(&history), image);
    }
    assert!(between > 0, "no crash came between two parts");
}

#[test]
fn every_crash_image_of_the_live_part_keeps_each_durable_transaction_whole() {
    let (leader, files) = leader();
    write_everything(&leader);
    let vfs = copied(&leader);
    let standby = open_standby(vfs.clone());
    let mut link = Link::open(&leader, &standby);
    link.drain(&leader, &standby);
    let mut history = History::new();
    write_with_history(&leader, &files, &mut history, || {
        link.drain(&leader, &standby);
        vfs.mark(&format!("durable {}", standby.last_transaction().0));
    });
    for image in &images(&vfs) {
        // The live part never makes a whole store another one.
        let state = check_image(&leader, Some(&history), image);
        assert_eq!(state, Some(Standby::Complete), "{image:?}");
    }
}

#[test]
fn every_crash_image_of_a_pack_of_the_standby_packs_again() {
    let (leader, _) = leader();
    write_everything(&leader);
    write_everything(&leader);
    let vfs = copied(&leader);
    let standby = open_standby(vfs.clone());
    let mut link = Link::open(&leader, &standby);
    link.drain(&leader, &standby);
    leader.pack(leader.last_transaction()).unwrap();
    link.drain(&leader, &standby);
    assert_same(&leader, &standby, true, "the pack");
    for image in &images(&vfs) {
        check_image(&leader, None, image);
    }
}

#[test]
fn every_crash_image_of_a_new_copy_opens_as_the_old_standby_or_an_empty_one() {
    let (leader, _) = leader();
    write_everything(&leader);
    let vfs = copied(&leader);
    write_everything(&leader);
    leader.pack(leader.last_transaction()).unwrap();
    let old = open_standby(vfs.durable_copy()).last_transaction();
    assert!(!leader.stream_goes_on(old).unwrap());

    let renew = |vfs: MemVfs| Store::renew_standby_in(vfs, SystemClock, standby_options());
    let standby = renew(vfs.clone()).unwrap();
    assert_eq!(standby.last_transaction(), Tid::ZERO);
    assert_eq!(standby.identity(), leader.identity());
    assert_eq!(standby.standby(), Some(Standby::Copying));
    drop(standby);
    let names = vfs.names();
    let is_blob = |name: &&String| name.ends_with(".blob");
    assert_eq!(names.iter().filter(is_blob).count(), 0, "{names:?}");

    let mut replaced = Vec::new();
    for image in &images(&vfs) {
        let context = format!("{image:?}");
        let files = image.vfs();
        let mut standby = open_standby(files.clone());
        let state = standby.standby();
        replaced.push(standby.last_transaction() == Tid::ZERO);
        if standby.last_transaction() == Tid::ZERO {
            assert_eq!(state, Some(Standby::Copying), "{context}");
        } else {
            assert_eq!(state, Some(Standby::Complete), "{context}");
            assert_eq!(standby.last_transaction(), old, "{context}");
            drop(standby);
            standby = renew(files).unwrap();
        }
        Link::open(&leader, &standby).drain(&leader, &standby);
        assert_same(&leader, &standby, true, &context);
    }
    assert!(replaced.contains(&true) && replaced.contains(&false));
}

/// The blob files of the replaced store go also when the server stops during
/// their removal, and a loss of power after the copy brings none back.
#[test]
fn no_crash_in_a_new_copy_leaves_a_blob_file_of_the_old_store() {
    let blobs = |vfs: &MemVfs| -> Vec<String> {
        let names = vfs.names().into_iter();
        names.filter(|name| name.ends_with(".blob")).collect()
    };
    let (leader, _) = leader();
    write_everything(&leader);
    let vfs = copied(&leader);
    write_everything(&leader);
    leader.pack(leader.last_transaction()).unwrap();
    let expected = blobs(&copied(&leader));
    assert!(!expected.is_empty());
    assert!(blobs(&vfs).iter().any(|name| !expected.contains(name)));

    let renew = |vfs: MemVfs| Store::renew_standby_in(vfs, SystemClock, standby_options());
    drop(renew(vfs.clone()).unwrap());
    let mut left = 0;
    for image in &images(&vfs) {
        let files = image.vfs();
        let mut standby = open_standby(files.clone());
        if standby.standby() == Some(Standby::Complete) {
            drop(standby);
            standby = renew(files.clone()).unwrap();
        } else {
            left += usize::from(!blobs(&image.vfs()).is_empty());
        }
        Link::open(&leader, &standby).drain(&leader, &standby);
        drop(standby);
        assert_eq!(blobs(&files), expected, "{image:?}");
        let lost = files.durable_copy();
        assert_eq!(blobs(&lost), expected, "{image:?}, then a loss of power");
    }
    assert!(left > 0, "no crash during the removal");
}

/// The replacement deletes a store, so it takes a standby only.
#[test]
fn only_a_standby_starts_a_new_copy() {
    let (leader, vfs) = leader();
    write_everything(&leader);
    let before = contents(&leader).unwrap();
    drop(leader);
    let refused = Store::renew_standby_in(vfs.clone(), SystemClock, standby_options());
    assert!(matches!(refused, Err(ZoeError::Protocol(_))));
    let leader = open(&vfs, held_options().write_log);
    let found = testing::differences(&before, &contents(&leader).unwrap());
    assert_none(found, |_| true, "a refused replacement");
}

#[test]
fn a_store_follows_only_its_own_leader() {
    let (leader, _) = leader();
    write_everything(&leader);
    let refused = |store: &Store, identity: Identity, terms: &[Term]| {
        let result = store.follow(identity, terms, Tid::ZERO);
        assert!(matches!(result, Err(ZoeError::Protocol(_))));
    };
    // A store that holds transactions and is no standby.
    let other = open(&MemVfs::new(), held_options().write_log);
    write_everything(&other);
    refused(&other, other.identity(), &[]);
    assert_eq!(other.standby(), None);

    let standby = open_standby(copied(&leader));
    refused(&standby, other.identity(), &[]);
    let term = |term, before| Term { term, before };
    let last = standby.last_transaction();
    let terms = [term(1, last)];
    drop(
        standby
            .follow(leader.identity(), &terms, Tid::ZERO)
            .unwrap(),
    );
    assert_eq!(standby.terms(), terms);
    // A leader of an older term, and one with another history.
    refused(&standby, leader.identity(), &[]);
    refused(&standby, leader.identity(), &[term(2, last)]);
    assert_eq!(standby.terms(), terms);
    let next = [terms[0], term(2, last)];
    drop(standby.follow(leader.identity(), &next, Tid::ZERO).unwrap());
    assert_eq!(standby.terms(), next);
    assert_eq!(standby.standby(), Some(Standby::Complete));
}

#[test]
fn an_apply_refuses_a_stream_that_breaks_its_rules() {
    let (leader, _) = leader();
    write_everything(&leader);
    // A stream that does not give the start of a catch-up.
    let standby = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &standby);
    link.drain(&leader, &standby);
    let mut plain = leader.stream(Tid::ZERO, Arc::new(|| {})).unwrap();
    let parts = leader.stream_next(&mut plain, usize::MAX).unwrap().unwrap();
    let error = standby.apply(&mut link.apply, parts).unwrap_err();
    assert!(matches!(error, ZoeError::Protocol(_)), "{error}");
    // A part of a blob without the parts before it.
    let tid = snapshot(&leader);
    let error = standby.apply_blob(&mut link.apply, BLOB, tid, 5, b"bytes");
    assert!(matches!(error, Err(ZoeError::Protocol(_))));
    // The store goes on with another stream.
    write_everything(&leader);
    Link::open(&leader, &standby).drain(&leader, &standby);
    assert_same(&leader, &standby, true, "after a refused stream");
}

/// Commit `payload` as a message of `topic`.
fn send(store: &Store, topic: &str, payload: &[u8]) -> Tid {
    commit_with(store, |txn| txn.outbox_put(topic, payload).unwrap())
}

/// Return the messages that `store` holds, folded into its tables: a sweep
/// removes only those.
fn messages(store: &Store) -> u64 {
    store.fold().unwrap();
    store.verify_outbox().unwrap().topics.values().sum()
}

/// Run one sweep step on `store`, and return the messages that it removed.
fn sweep(store: &Store) -> usize {
    store.fold().unwrap();
    let swept = store.sweep(SWEEP_LIMIT).unwrap();
    assert!(swept.dropped.is_empty(), "{:?}", swept.dropped);
    swept.messages
}

#[test]
fn a_read_message_goes_on_both_stores() {
    let (leader, _) = leader();
    let standby = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &standby);
    leader.outbox_subscribe("mail", "sender").unwrap();
    let read = send(&leader, "mail", b"one");
    send(&leader, "mail", b"two");
    link.drain(&leader, &standby);
    assert_eq!((sweep(&standby), messages(&standby)), (0, 2));
    // This topic has no consumer. The standby removes the message after the
    // leader did.
    send(&leader, "audit", b"three");
    link.drain(&leader, &standby);
    assert_eq!((sweep(&standby), messages(&standby)), (0, 3));
    assert_eq!(sweep(&leader), 1);
    link.drain(&leader, &standby);
    assert_eq!((sweep(&standby), messages(&standby)), (1, 2));

    leader.outbox_acknowledge("mail", "sender", read).unwrap();
    assert_eq!(sweep(&leader), 1);
    link.drain(&leader, &standby);
    assert_eq!(sweep(&standby), 1);
    assert_same(&leader, &standby, true, "a sweep on both stores");
    let left = standby.outbox_read("mail", "sender", None, 10).unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].payload, b"two");

    // The bound of the sweep stays after a catch-up without consumers.
    let read = left[0].tid;
    leader.outbox_acknowledge("mail", "sender", read).unwrap();
    link.drain(&leader, &standby);
    STEPS[0].1(&leader);
    leader.fold().unwrap();
    link.drain(&leader, &standby);
    assert_eq!(sweep(&standby), 1);
    // A promoted standby sweeps as a leader does.
    standby.promote(1).unwrap();
    standby.outbox_unsubscribe("mail", "sender").unwrap();
    send(&standby, "mail", b"four");
    assert_eq!((sweep(&standby), messages(&standby)), (1, 0));
}

/// A subscription takes its position at the last published tid. That tid can
/// be before a commit whose message the standby already holds.
#[test]
fn a_message_stays_until_the_consumer_that_needs_it_comes() {
    let (leader, _) = leader();
    let published = Arc::new(Mutex::new(Tid::ZERO));
    let gives = Arc::clone(&published);
    leader.set_published(Arc::new(move || *gives.lock().unwrap()));
    let publish = |tid| *published.lock().unwrap() = tid;
    let standby = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &standby);
    leader.outbox_subscribe("audit", "reader").unwrap();
    let before = send(&leader, "audit", b"before");
    publish(before);
    link.drain(&leader, &standby);

    // The leader did not publish this commit yet. A change of the other
    // consumer gives the consumers to the standby again.
    let needed = send(&leader, "mail", b"needed");
    leader
        .outbox_acknowledge("audit", "reader", before)
        .unwrap();
    link.drain(&leader, &standby);
    assert_eq!(standby.last_transaction(), needed);
    // Only the message of the other topic goes.
    assert_eq!((sweep(&standby), messages(&standby)), (1, 1));
    // The state of a new stream has the same bound. It gives both messages
    // again.
    drop(link);
    let mut link = Link::open(&leader, &standby);
    link.drain(&leader, &standby);
    assert_eq!((sweep(&standby), messages(&standby)), (1, 1));

    let position = leader.outbox_subscribe("mail", "sender").unwrap().position;
    assert!(position < needed);
    publish(needed);
    link.drain(&leader, &standby);
    assert_eq!((sweep(&standby), messages(&standby)), (0, 1));
    let read = standby.outbox_read("mail", "sender", None, 10).unwrap();
    assert_eq!(read[0].payload, b"needed");
}

/// A leader that waits for its standby publishes a commit after the
/// confirmation. A subscription before that takes a tid before the commit,
/// and the standby already holds the commit.
#[test]
fn a_message_that_waits_for_its_confirmation_stays_for_a_later_consumer() {
    let options = Options {
        await_standby: true,
        ..held_options()
    };
    let leader = Store::open_full(MemVfs::new(), SystemClock, options).unwrap();
    let standby = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &standby);
    leader.outbox_subscribe("audit", "reader").unwrap();
    let before = send(&leader, "audit", b"before");
    link.drain(&leader, &standby);
    leader.confirm(before);

    let needed = send(&leader, "mail", b"needed");
    leader
        .outbox_acknowledge("audit", "reader", before)
        .unwrap();
    link.drain(&leader, &standby);
    // A new copy gets the consumers with the state, and the commit after it.
    let copy = open_standby(MemVfs::new());
    let mut copies = Link::open(&leader, &copy);
    copies.drain(&leader, &copy);
    for store in [&standby, &copy] {
        assert_eq!(store.last_transaction(), needed);
        // Only the message of the other topic goes.
        assert_eq!((sweep(store), messages(store)), (1, 1));
    }

    let position = leader.outbox_subscribe("mail", "sender").unwrap().position;
    assert_eq!(position, before);
    leader.confirm(needed);
    for (store, link) in [(&standby, &mut link), (&copy, &mut copies)] {
        link.drain(&leader, store);
        assert_eq!((sweep(store), messages(store)), (0, 1));
        let read = store.outbox_read("mail", "sender", None, 10).unwrap();
        assert_eq!(read[0].payload, b"needed");
    }
}

/// A subscription reads the last published tid, then writes its row. A commit
/// that comes between the two gives the consumers to the standby only after
/// that row.
#[test]
fn a_message_stays_when_a_subscription_runs_during_its_commit() {
    const SUBSCRIBER: &str = "subscriber";
    let (leader, _) = leader();
    let standby = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &standby);
    leader.outbox_subscribe("audit", "reader").unwrap();
    let before = send(&leader, "audit", b"before");
    link.drain(&leader, &standby);

    let published = Arc::new(Mutex::new(before));
    let gives = Arc::clone(&published);
    let (reads, inside) = mpsc::channel();
    leader.set_published(Arc::new(move || {
        let tid = *gives.lock().unwrap();
        if thread::current().name() == Some(SUBSCRIBER) {
            reads.send(()).unwrap();
            // The other thread commits, and reads the stream.
            thread::sleep(Duration::from_millis(500));
        }
        tid
    }));
    thread::scope(|scope| {
        let subscriber = thread::Builder::new().name(SUBSCRIBER.to_owned());
        let subscribe = || leader.outbox_subscribe("mail", "sender").unwrap().position;
        let subscriber = subscriber.spawn_scoped(scope, subscribe).unwrap();
        inside.recv().unwrap();
        let needed = send(&leader, "mail", b"needed");
        *published.lock().unwrap() = needed;
        leader
            .outbox_acknowledge("audit", "reader", needed)
            .unwrap();
        link.drain(&leader, &standby);
        // Only the message of the other topic goes.
        assert_eq!((sweep(&standby), messages(&standby)), (1, 1));
        assert_eq!(subscriber.join().unwrap(), before);
    });
    link.drain(&leader, &standby);
    let read = standby.outbox_read("mail", "sender", None, 10).unwrap();
    assert_eq!(read[0].payload, b"needed");
}

#[test]
fn a_catch_up_removes_no_message() {
    let (leader, _) = leader();
    send(&leader, "mail", b"no consumer reads it");
    let vfs = copied(&leader);
    // Nothing tells the consumers of the leader after an open.
    let standby = open_standby(vfs);
    assert_eq!((sweep(&standby), messages(&standby)), (0, 1));
    write_everything(&leader);
    leader.fold().unwrap();
    // A catch-up in parts, then one that waits in memory.
    for held in [1, usize::MAX] {
        send(&leader, "mail", b"another one");
        let mut link = Link::open(&leader, &standby);
        link.one_by_one = true;
        link.apply.hold_at_most(held, 1);
        while !link.apply.is_live() {
            let before = messages(&standby);
            assert_eq!((sweep(&standby), messages(&standby)), (0, before));
            link.step(&leader, &standby).unwrap();
        }
        link.drain(&leader, &standby);
        assert!(sweep(&standby) > 0);
    }
    // The start of a catch-up in the live part stops the removal too. The
    // new state gives the messages again.
    let mut link = Link::open(&leader, &standby);
    link.drain(&leader, &standby);
    let start = Rows {
        of: RowsOf::Watermark,
        name: None,
        replace: false,
        tid: standby.last_transaction(),
        items: Vec::new(),
    };
    standby
        .apply(&mut link.apply, vec![Streamed::Rows(start)])
        .unwrap();
    let before = messages(&standby);
    assert!(before > 0);
    assert_eq!((sweep(&standby), messages(&standby)), (0, before));
}

#[test]
fn an_expired_key_goes_on_a_standby_by_its_own_clock() {
    let (leader, _) = leader();
    let clock = ManualClock::new();
    let standby = Store::open_full(MemVfs::new(), clock.clone(), standby_options()).unwrap();
    let mut link = Link::open(&leader, &standby);
    commit_with(&leader, |txn| {
        let hour = Some(Duration::from_secs(3600));
        txn.kv_set(Flavour::Ephemeral, "sessions", b"a", b"1", hour)
            .unwrap();
    });
    link.drain(&leader, &standby);
    let keys = |store: &Store| store.verify_kv().unwrap().ephemeral_keys;
    standby.fold().unwrap();
    assert_eq!(standby.sweep(SWEEP_LIMIT).unwrap().removed, 0);
    clock.advance(Duration::from_secs(1 << 40));
    assert_eq!(standby.sweep(SWEEP_LIMIT).unwrap().removed, 1);
    assert_eq!((keys(&leader), keys(&standby)), (1, 0));
}
