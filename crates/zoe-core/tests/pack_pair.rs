//! Acceptance test of a pack around a change of the leader (ADR 0075,
//! sections 5 to 7).
//!
//! - A stop ends a pack in its mark. The store is then as before the pack,
//!   and the next pack does the work.
//! - A store knows its own pack that did not end, and a standby knows the
//!   pack of its leader that it did not end.
//! - A standby packs after each commit that the pack of its leader saw, also
//!   after one that waited for its confirmation. So the pack of the standby
//!   removes no object that such a commit links.

mod common;

use std::cell::Cell;

use common::files::{DATABASE, blob_files, file_bytes, tmp_files};
use common::pairs::{Link, open_standby};
use common::pickles::{record, refs_record};
use common::stores::{ROOT, held_options};
use zoe_core::testing::{assert_same, commit, commit_all};
use zoe_core::vfs::MemVfs;
use zoe_core::{Oid, OpenPack, Options, Store, SystemClock, Tid, ZoeError};

/// The nodes of the tree that the root refers to, and the leaves of each.
const NODES: u64 = 12;
const LEAVES: u64 = 250;

/// The objects of the small stores.
const KEPT: Oid = Oid(1);
const GARBAGE: Oid = Oid(2);
const AGAIN: Oid = Oid(3);

fn open(vfs: &MemVfs, options: Options) -> Store {
    Store::open_full(vfs.clone(), SystemClock, options).unwrap()
}

/// Commit a tree of about 3,000 objects, then a root that does not refer to
/// its last node. Return the last tid.
fn commit_tree(store: &Store) -> Tid {
    let nodes: Vec<Oid> = (1..=NODES).map(Oid).collect();
    let mut writes = vec![(ROOT, Tid::ZERO, refs_record(&nodes))];
    for node in 0..NODES {
        let first = 1 + NODES + node * LEAVES;
        let leaves: Vec<Oid> = (first..first + LEAVES).map(Oid).collect();
        writes.push((nodes[node as usize], Tid::ZERO, refs_record(&leaves)));
        writes.extend(
            leaves
                .iter()
                .map(|&leaf| (leaf, Tid::ZERO, refs_record(&[]))),
        );
    }
    let first = commit_all(store, &writes);
    let (_, kept) = nodes.split_last().unwrap();
    commit(store, ROOT, first, &refs_record(kept))
}

/// What the files of the store in `vfs` hold: the bytes of each row, and the
/// names of the blob files.
fn files(vfs: &MemVfs) -> (Vec<u8>, Vec<String>, Vec<String>) {
    (file_bytes(vfs, DATABASE), blob_files(vfs), tmp_files(vfs))
}

#[test]
fn a_stop_in_the_mark_leaves_the_store_as_before_and_the_next_pack_works() {
    let built = MemVfs::new();
    let last = commit_tree(&open(&built, held_options()));
    let packed = open(&built.durable_copy(), held_options());
    packed.pack(last).unwrap();

    let mut unchanged = 0;
    for stop in 1.. {
        let vfs = built.durable_copy();
        let store = open(&vfs, held_options());
        store.fold().unwrap();
        let before = files(&vfs);
        let looks = Cell::new(0);
        let ended = store.pack_as(last, true, || {
            looks.set(looks.get() + 1);
            looks.get() == stop
        });
        if ended.is_ok() {
            break;
        }
        assert!(matches!(ended, Err(ZoeError::Closed)), "{ended:?}");
        assert_eq!(looks.get(), stop, "the pack ends at its stop");
        let raised = store.pack_watermark().unwrap() == last;
        assert_eq!(files(&vfs) == before, !raised, "the stop {stop}");
        let open_pack = raised.then_some(OpenPack::Stopped(last));
        assert_eq!(store.open_pack(), open_pack, "the stop {stop}");
        unchanged += usize::from(!raised);
        // The next pack does the work.
        store.pack_as(last, true, || false).unwrap();
        assert_eq!(store.open_pack(), None);
        assert_same(&packed, &store, true, "the pack after a stop");
    }
    // The mark reads about 5,700 keys and records. The scan before the first
    // removal reads about 2,800 keys.
    assert!(unchanged >= 6, "{unchanged} looks before the first removal");
}

#[test]
fn a_look_in_the_mark_is_no_step() {
    let store = open(&MemVfs::new(), held_options());
    let last = commit_tree(&store);
    let (looks, steps) = (Cell::new(0), Cell::new(0));
    let step = || steps.set(steps.get() + 1);
    let stopped = store.pack_with_steps(
        last,
        || {
            looks.set(looks.get() + 1);
            true
        },
        step,
    );
    assert!(matches!(stopped, Err(ZoeError::Closed)), "{stopped:?}");
    assert_eq!((looks.get(), steps.get()), (1, 0));
    let report = store.pack_with_steps(last, || false, step).unwrap();
    // The first root and the last node with its leaves, 100 in a step.
    assert_eq!(report.records, 2 + LEAVES);
    assert_eq!(steps.get(), 3);
}

/// Commit the objects of a small store, then a root that refers to `KEPT`
/// only. Return the two tids.
fn commit_small(store: &Store) -> [Tid; 2] {
    let leaf = refs_record(&[]);
    let first = commit_all(
        store,
        &[
            (ROOT, Tid::ZERO, refs_record(&[KEPT, GARBAGE, AGAIN])),
            (KEPT, Tid::ZERO, leaf.clone()),
            (GARBAGE, Tid::ZERO, leaf.clone()),
            (AGAIN, Tid::ZERO, leaf),
        ],
    );
    [first, commit(store, ROOT, first, &refs_record(&[KEPT]))]
}

/// Give each part that waits to `standby`. Run each pack as soon as the apply
/// asks for it, and return them.
fn feed(link: &mut Link, leader: &Store, standby: &Store) -> Vec<(Tid, bool)> {
    let mut asked = Vec::new();
    while let Some(packs) = link.step(leader, standby) {
        for (tid, garbage) in packs {
            assert_eq!(standby.missed_pack(), Some(tid));
            standby.pack_as(tid, garbage, || false).unwrap();
            asked.push((tid, garbage));
        }
    }
    asked
}

#[test]
fn a_pack_that_stopped_is_open_until_a_pack_ends() {
    let leader = open(
        &MemVfs::new(),
        Options {
            pack_step: 1,
            ..held_options()
        },
    );
    let [_, last] = commit_small(&leader);
    let vfs = MemVfs::new();
    let standby = open_standby(vfs.clone());
    let mut link = Link::open(&leader, &standby);
    assert_eq!(feed(&mut link, &leader, &standby), []);
    assert_eq!((leader.open_pack(), standby.missed_pack()), (None, None));

    let stopped = leader.pack_until(last, || {
        assert_eq!(leader.open_pack(), Some(OpenPack::Runs));
        true
    });
    assert!(matches!(stopped, Err(ZoeError::Closed)), "{stopped:?}");
    assert_eq!(leader.pack_watermark().unwrap(), last);
    assert_eq!(leader.open_pack(), Some(OpenPack::Stopped(last)));
    // A stream that starts now gives the watermark, and asks for no pack.
    drop(link);
    let mut link = Link::open(&leader, &standby);
    assert_eq!(feed(&mut link, &leader, &standby), []);
    assert_eq!(standby.missed_pack(), Some(last));

    leader.pack(last).unwrap();
    assert_eq!(leader.open_pack(), None);
    assert_eq!(feed(&mut link, &leader, &standby), [(last, true)]);
    assert_eq!(standby.missed_pack(), None);
    assert_same(&leader, &standby, true, "the pack of the two stores");

    // A standby does not know if its last pack ended before a crash.
    drop(link);
    drop(standby);
    let standby = open_standby(vfs);
    let mut link = Link::open(&leader, &standby);
    assert_eq!(feed(&mut link, &leader, &standby), [(last, true)]);
    assert_eq!(standby.missed_pack(), None);
}

/// A copy holds the garbage that a stopped pack of the leader left. The pack
/// that ends at the same tid removes it on both stores.
#[test]
fn a_copy_of_a_store_with_an_open_pack_packs_after_the_end_of_that_pack() {
    let options = || Options {
        pack_step: 1,
        ..held_options()
    };
    let vfs = MemVfs::new();
    let leader = open(&vfs, options());
    let [_, last] = commit_small(&leader);
    let stopped = leader.pack_until(last, || true);
    assert!(matches!(stopped, Err(ZoeError::Closed)), "{stopped:?}");
    let crashed = vfs.durable_copy();

    let copy = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &copy);
    assert_eq!(feed(&mut link, &leader, &copy), []);
    assert_same(&leader, &copy, true, "the copy");
    assert_eq!(copy.missed_pack(), None);
    leader.pack(last).unwrap();
    assert_eq!(feed(&mut link, &leader, &copy), [(last, true)]);
    assert_same(&leader, &copy, true, "the pack after the copy");

    // After an open, the leader does not know that its pack stopped. The
    // copy packs, and the next pack of the leader leaves the same rows.
    let leader = open(&crashed, options());
    let copy = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &copy);
    assert_eq!(feed(&mut link, &leader, &copy), [(last, true)]);
    leader.pack(last).unwrap();
    feed(&mut link, &leader, &copy);
    assert_same(&leader, &copy, true, "the pack after the open");
}

/// Check that the pack of a standby keeps the object that a commit during the
/// pack of its leader linked again. The commit waits for its confirmation.
/// With `away`, the standby comes back after the pack.
fn check_a_waiting_commit(away: bool) {
    let leader = open(
        &MemVfs::new(),
        Options {
            await_standby: true,
            ..held_options()
        },
    );
    let standby = open_standby(MemVfs::new());
    let mut link = Link::open(&leader, &standby);
    let [first, last] = commit_small(&leader);
    leader.confirm(last);
    feed(&mut link, &leader, &standby);
    assert_eq!(standby.last_committed(), last);

    let mut waits = false;
    let report = leader.pack_in_batches(last, 1, || {
        if !std::mem::replace(&mut waits, true) {
            // This commit alone fills one step of the stream.
            commit(&leader, KEPT, first, &record(&"a".repeat(1 << 14), &[]));
            commit(&leader, ROOT, last, &refs_record(&[KEPT, AGAIN]));
        }
    });
    // The first root and the garbage.
    assert_eq!(report.unwrap().records, 2);
    assert_eq!(leader.last_transaction(), last, "the two commits wait");

    if away {
        drop(link);
        link = Link::open(&leader, &standby);
    }
    link.one_by_one = true;
    assert_eq!(feed(&mut link, &leader, &standby), [(last, true)]);
    leader.confirm(leader.last_committed());
    for store in [&leader, &standby] {
        assert_eq!(store.load(AGAIN).unwrap().1, first);
        let gone = store.load(GARBAGE);
        assert!(matches!(gone, Err(ZoeError::NotFound { .. })), "{gone:?}");
    }
    assert_same(&leader, &standby, true, "a commit that waited");
}

#[test]
fn a_standby_packs_after_the_commits_that_waited_during_the_pack() {
    check_a_waiting_commit(false);
}

#[test]
fn a_catch_up_packs_after_the_commits_that_wait() {
    check_a_waiting_commit(true);
}
