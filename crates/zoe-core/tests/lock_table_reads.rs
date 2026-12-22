//! The read of the lock table (`Store::lock_table`, `Store::locks_of`):
//! each lock with its kind and its holder, the lock that the split merge
//! keeps on an oid that leaves the staging, the intent locks that a
//! transaction adopts, and the end of a transaction that takes its locks
//! from the read.

mod common;

use common::pickles::PICKLE;
use common::stores::store as open;
use common::trees::{self, bucket, node};
use zoe_core::testing::{commit_txn, new_oid, root};
use zoe_core::{HeldLock, IntentLocks, LockHolder, LockKind, Oid, Store, Tid, Txn};

/// Commit `count` new objects and return their oids with the tid of the
/// commit.
fn create(store: &Store, count: usize) -> (Vec<Oid>, Tid) {
    let oids: Vec<Oid> = (0..count).map(|_| new_oid(store)).collect();
    let mut txn = store.tpc_begin(b"", b"create", b"").unwrap();
    for &oid in &oids {
        txn.store(oid, Tid::ZERO, PICKLE).unwrap();
    }
    (oids, commit_txn(txn))
}

/// Return a lock of the read.
fn held(oid: Oid, kind: LockKind, holder: LockHolder) -> HeldLock {
    HeldLock { oid, kind, holder }
}

#[test]
fn an_exclusive_and_a_shared_lock_show_with_their_kind() {
    let store = open();
    let (oids, tid) = create(&store, 3);
    let (written, read, shared) = (oids[0], oids[1], oids[2]);
    let mut first = store.tpc_begin(b"", b"first", b"").unwrap();
    first.store(written, tid, PICKLE).unwrap();
    first.check_current_serial(read, tid).unwrap();
    first.check_current_serial(shared, tid).unwrap();
    // Before its vote, a transaction holds no lock.
    assert_eq!(store.locks_of(first.lock_holder()), []);
    first.vote().unwrap();
    let mut second = store.tpc_begin(b"", b"second", b"").unwrap();
    second.check_current_serial(shared, tid).unwrap();
    second.vote().unwrap();
    let (one, two) = (first.lock_holder(), second.lock_holder());
    assert_ne!(one, two);
    assert_eq!(
        store.locks_of(one),
        [
            held(written, LockKind::Exclusive, one),
            held(read, LockKind::Shared, one),
            held(shared, LockKind::Shared, one),
        ]
    );
    assert_eq!(store.locks_of(two), [held(shared, LockKind::Shared, two)]);
    // The whole table: in oid order, then in the order of the holders.
    let mut expected = vec![
        held(written, LockKind::Exclusive, one),
        held(read, LockKind::Shared, one),
        held(shared, LockKind::Shared, one),
        held(shared, LockKind::Shared, two),
    ];
    expected.sort_by_key(|lock| (lock.oid, lock.holder));
    assert_eq!(store.lock_table(), expected);
    first.abort();
    second.abort();
    assert_eq!(store.lock_table(), []);
}

#[test]
fn a_lock_goes_from_the_read_when_its_transaction_ends() {
    let store = open();
    let (oids, tid) = create(&store, 3);
    let begin = |oid: Oid| {
        let mut txn = store.tpc_begin(b"", b"end", b"").unwrap();
        txn.store(oid, tid, PICKLE).unwrap();
        txn.vote().unwrap();
        txn
    };
    let finished = begin(oids[0]);
    let aborted = begin(oids[1]);
    let dropped = begin(oids[2]);
    let holders = [
        finished.lock_holder(),
        aborted.lock_holder(),
        dropped.lock_holder(),
    ];
    assert_eq!(store.lock_table().len(), 3);
    finished.finish().unwrap();
    assert_eq!(store.locks_of(holders[0]), []);
    assert_eq!(store.lock_table().len(), 2);
    aborted.abort();
    assert_eq!(store.locks_of(holders[1]), []);
    assert_eq!(
        store.lock_table(),
        [held(oids[2], LockKind::Exclusive, holders[2])]
    );
    drop(dropped);
    assert_eq!(store.lock_table(), []);
    assert!(store.lock_table_is_empty());
}

#[test]
fn a_failed_vote_leaves_no_lock_in_the_read() {
    let store = open();
    let (oids, tid) = create(&store, 2);
    // A commit after the read of the transaction makes its serial stale.
    let mut other = store.tpc_begin(b"", b"other", b"").unwrap();
    other.store(oids[1], tid, PICKLE).unwrap();
    commit_txn(other);
    let mut txn = store.tpc_begin(b"", b"stale", b"").unwrap();
    txn.store(oids[0], tid, PICKLE).unwrap();
    txn.store(oids[1], tid, PICKLE).unwrap();
    assert!(txn.vote().is_err());
    assert_eq!(store.locks_of(txn.lock_holder()), []);
    assert_eq!(store.lock_table(), []);
}

#[test]
fn adopted_intent_locks_show_with_the_transaction_that_adopts_them() {
    let store = open();
    let (oids, tid) = create(&store, 2);
    let mut intents = IntentLocks::new(&store);
    intents.lock(&[oids[0]]).unwrap();
    let owner = intents.lock_holder();
    assert_eq!(
        store.lock_table(),
        [held(oids[0], LockKind::Exclusive, owner)]
    );
    let mut txn: Txn<&Store> = store.tpc_begin(b"", b"adopt", b"").unwrap();
    txn.adopt_intents(&mut intents).unwrap();
    let holder = txn.lock_holder();
    assert_eq!(store.locks_of(owner), []);
    assert_eq!(
        store.locks_of(holder),
        [held(oids[0], LockKind::Exclusive, holder)]
    );
    txn.store(oids[0], tid, PICKLE).unwrap();
    txn.check_current_serial(oids[1], tid).unwrap();
    txn.vote().unwrap();
    assert_eq!(
        store.lock_table(),
        [
            held(oids[0], LockKind::Exclusive, holder),
            held(oids[1], LockKind::Shared, holder),
        ]
    );
    txn.finish().unwrap();
    assert_eq!(store.lock_table(), []);
}

/// Return the record of a merge policy that turns the split merge on.
fn policy() -> Vec<u8> {
    trees::policy(Some("on"), &[])
}

/// Begin a transaction that stores `writes`, for a client that takes the
/// records that it did not store (ADR 0049).
fn writing<'s>(store: &'s Store, writes: &[(Oid, Tid, Vec<u8>)]) -> Txn<&'s Store> {
    let mut txn = store.tpc_begin(b"", b"split", b"").unwrap();
    txn.set_server_writes(true);
    for (oid, serial, data) in writes {
        txn.store(*oid, *serial, data).unwrap();
    }
    txn
}

/// Return the writes of a split of the bucket `anchor` of a tree of two
/// buckets, `first` and `anchor`, under `root`: `anchor` keeps `left`,
/// and the new bucket `new` gets `right`. The transaction read them at
/// `tid`.
fn split_writes(
    (root, first, anchor): (Oid, Oid, Oid),
    tid: Tid,
    new: Oid,
    left: &[i128],
    right: &[i128],
) -> Vec<(Oid, Tid, Vec<u8>)> {
    vec![
        (root, tid, node(first, &[(40, anchor), (right[0], new)])),
        (anchor, tid, bucket(left, Some(new))),
        (new, Tid::ZERO, bucket(right, None)),
    ]
}

#[test]
fn a_lock_that_the_split_merge_keeps_on_an_oid_that_leaves_the_staging_is_in_the_read() {
    let store = open();
    let policy_oid = new_oid(&store);
    commit_txn(writing(&store, &[(policy_oid, Tid::ZERO, policy())]));
    commit_txn(writing(&store, &[(Oid(0), Tid::ZERO, root(policy_oid))]));
    // A tree of two buckets, [10, 20, 30] and [40, 50, 60].
    let (root, first, second) = (new_oid(&store), new_oid(&store), new_oid(&store));
    let tid = commit_txn(writing(
        &store,
        &[
            (root, Tid::ZERO, node(first, &[(40, second)])),
            (first, Tid::ZERO, bucket(&[10, 20, 30], Some(second))),
            (second, Tid::ZERO, bucket(&[40, 50, 60], None)),
        ],
    ));
    let tree = (root, first, second);
    // The other side splits the second bucket into [40, 50] and Y.
    let y = new_oid(&store);
    commit_txn(writing(
        &store,
        &split_writes(tree, tid, y, &[40, 50], &[60, 70]),
    ));
    // The transaction splits it into [40, 45] and X. Rule 3 merges: the
    // node and X are resolved without a record and leave the staging, and
    // the vote locks Y and writes it.
    let x = new_oid(&store);
    let mut txn = writing(&store, &split_writes(tree, tid, x, &[40, 45], &[50, 60]));
    txn.vote().unwrap();
    let staged: Vec<Oid> = txn.staged_oids().collect();
    assert!(!staged.contains(&root), "{staged:?}");
    assert!(!staged.contains(&x), "{staged:?}");
    assert!(staged.contains(&y), "{staged:?}");
    let holder = txn.lock_holder();
    let mut expected: Vec<HeldLock> = [root, second, x, y]
        .into_iter()
        .map(|oid| held(oid, LockKind::Exclusive, holder))
        .collect();
    expected.sort_by_key(|lock| lock.oid);
    assert_eq!(store.locks_of(holder), expected);
    assert_eq!(store.lock_table(), expected);
    txn.finish().unwrap();
    assert_eq!(store.lock_table(), []);
}
