//! Acceptance test of the row `solo` of a store that acknowledges without a
//! standby from its open on (ADR 0075, sections 5 and 6): a promoted store,
//! and a store of a pair that a writer opens outside the pair.

mod common;

use common::stores::{held, held_options, options};
use zoe_core::testing::{CountingVfs, commit, new_oid};
use zoe_core::vfs::{CrashImage, MemVfs};
use zoe_core::{Options, Standby, Store, SystemClock, Term, Tid, ZoeError};

fn open(vfs: &MemVfs, options: Options) -> Store {
    Store::open_full(vfs.clone(), SystemClock, options).unwrap()
}

/// The options of the store of a leader.
fn leading() -> Options {
    Options {
        await_standby: true,
        ..held_options()
    }
}

/// The options of an open that also opens a standby.
fn any_role() -> Options {
    Options {
        open_standby: true,
        ..leading()
    }
}

/// Return the crash images of `vfs` after its mark `name`.
fn images_after(vfs: &MemVfs, name: &str) -> Vec<CrashImage> {
    let mut images = vfs.crash_images();
    images.retain(|image| image.is_after(name));
    images
}

#[test]
fn a_promotion_writes_the_term_and_the_row_solo_in_one_write() {
    let vfs = MemVfs::new();
    let store = open(&vfs, any_role());
    let oid = new_oid(&store);
    let last = commit(&store, oid, Tid::ZERO, b"a");
    let identity = store.identity();
    let first = Term {
        term: 1,
        before: Tid::ZERO,
    };
    store
        .set_standby(Standby::Complete, identity, &[first])
        .unwrap();
    vfs.mark("a standby");
    let second = Term {
        term: 2,
        before: last,
    };
    assert_eq!(store.promote_alone(2).unwrap(), second);
    vfs.mark("a leader");
    assert!(!store.awaits_standby());
    // The clients see each commit at once.
    let next = commit(&store, oid, last, b"b");
    assert_eq!(store.last_transaction(), next);
    drop(store);

    let (mut standbys, mut leaders) = (0, 0);
    for image in images_after(&vfs, "a standby") {
        let store = open(&image.vfs(), any_role());
        if store.standby().is_some() {
            standbys += 1;
            assert!(!image.is_after("a leader"), "{image:?}");
            assert_eq!((store.terms(), store.solo()), (vec![first], None));
        } else {
            leaders += 1;
            assert_eq!(store.terms(), [first, second], "{image:?}");
            assert_eq!(store.solo(), Some(last), "{image:?}");
        }
    }
    assert!(standbys > 0 && leaders > 0, "{standbys} {leaders}");
}

#[test]
fn a_promoted_store_keeps_the_tid_of_its_row_solo() {
    let vfs = MemVfs::new();
    let store = open(&vfs, leading());
    store.promote(1).unwrap();
    let oid = new_oid(&store);
    let first = commit(&store, oid, Tid::ZERO, b"a");
    store.confirm(first);
    let second = commit(&store, oid, first, b"b");
    // The standby did not confirm the second commit.
    store.promote_alone(2).unwrap();
    assert_eq!(store.solo(), Some(first));
    assert_eq!(store.last_transaction(), second);
    store.promote_alone(3).unwrap();
    assert_eq!(store.solo(), Some(first));
}

#[test]
fn a_standby_that_is_not_whole_does_not_lead() {
    let store = open(&MemVfs::new(), any_role());
    let identity = store.identity();
    store.set_standby(Standby::Copying, identity, &[]).unwrap();
    assert!(matches!(store.promote_alone(1), Err(ZoeError::Protocol(_))));
    assert_eq!(store.standby(), Some(Standby::Copying));
    assert_eq!(store.solo(), None);
}

#[test]
fn a_store_of_a_pair_that_opens_outside_it_says_so_before_its_first_commit() {
    let vfs = MemVfs::new();
    let store = open(&vfs, leading());
    store.promote(1).unwrap();
    let oid = new_oid(&store);
    let shared = commit(&store, oid, Tid::ZERO, b"a");
    store.confirm(shared);
    drop(store);

    // An open that commits nothing writes nothing.
    let store = open(&vfs, options(held()));
    assert_eq!(store.solo(), None);
    drop(store);
    let store = open(&vfs, options(held()));
    vfs.mark("outside");
    let alone = commit(&store, oid, shared, b"b");
    assert_eq!(store.solo(), Some(shared));
    commit(&store, oid, alone, b"c");
    assert_eq!(store.solo(), Some(shared));
    drop(store);

    let mut later = 0;
    for image in images_after(&vfs, "outside") {
        let store = open(&image.vfs(), options(held()));
        if store.last_transaction() > shared {
            later += 1;
            assert_eq!(store.solo(), Some(shared), "{image:?}");
        }
    }
    assert!(later > 0);
}

#[test]
fn a_leader_with_a_peer_writes_no_row_solo_by_itself() {
    let vfs = MemVfs::new();
    let store = open(&vfs, leading());
    store.promote(1).unwrap();
    drop(store);
    let store = open(&vfs, leading());
    let tid = commit(&store, new_oid(&store), Tid::ZERO, b"a");
    store.confirm(tid);
    assert_eq!(store.solo(), None);
}

#[test]
fn only_a_store_of_a_pair_pays_for_the_row_solo() {
    // The syncs of the first commit after an open outside a pair.
    let syncs = |paired: bool| {
        let vfs = CountingVfs::default();
        let open = |options| Store::open_full(vfs.clone(), SystemClock, options).unwrap();
        let store = open(leading());
        if paired {
            store.promote(1).unwrap();
        }
        drop(store);
        let store = open(held_options());
        let oid = new_oid(&store);
        let before = vfs.syncs_without_growths();
        commit(&store, oid, Tid::ZERO, b"a");
        assert_eq!(store.solo(), paired.then_some(Tid::ZERO));
        vfs.syncs_without_growths() - before
    };
    assert!(syncs(false) < syncs(true));
}
