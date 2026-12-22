//! Acceptance test of the copy of a namespace of the base into a fork, and
//! of the bound of the backlog (ADR 0056, section 4; ADR 0063, section 5).
//!
//! - The first write of a fork to a namespace of its base goes into the
//!   tables, with the copy, in one backend write. So a namespace larger
//!   than the bound of the backlog does not pass the bound.
//! - A write that copies nothing goes to the log.
//! - A crash at each step leaves the whole copy with the write, or
//!   neither.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use zoe_core::testing::{commit, new_oid};
use zoe_core::vfs::MemVfs;
use zoe_core::{Flavour, Observer, Oid, Options, Store, SystemClock, Tid, WriteLog, ZoeError};

/// The namespace that the base holds, in each flavour.
const NAME: &str = "queue";

const HOUR: Duration = Duration::from_secs(3600);

const FLAVOURS: [Flavour; 2] = [Flavour::Durable, Flavour::Ephemeral];

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// Commit `value` for `key` in the namespace `name` of each flavour of
/// `flavours`, in one transaction, with a record for each oid of `oids`.
fn put(store: &Store, flavours: &[Flavour], name: &str, key: &[u8], value: &[u8], oids: &[Oid]) {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for &flavour in flavours {
        let ttl = (flavour == Flavour::Ephemeral).then_some(HOUR);
        txn.kv_set(flavour, name, key, value, ttl).unwrap();
    }
    for &oid in oids {
        txn.store(oid, Tid::ZERO, b"record").unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// Return a store whose namespace `NAME` has `rows` rows of `size` bytes in
/// each flavour, and these rows.
fn base(rows: u8, size: usize) -> (Store, Pairs) {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let pairs: Pairs = (0..rows).map(|n| (vec![b'a', n], vec![n; size])).collect();
    for (key, value) in &pairs {
        put(&store, &FLAVOURS, NAME, key, value, &[]);
    }
    (store, pairs)
}

fn scan(store: &Store, flavour: Flavour, name: &str) -> Pairs {
    store.kv_scan(flavour, name, None, None, 1000).unwrap()
}

/// Return `pairs` with `key` at `value`. `key` comes after each other key.
fn with(pairs: &Pairs, key: &[u8], value: &[u8]) -> Pairs {
    let mut pairs = pairs.clone();
    pairs.push((key.to_vec(), value.to_vec()));
    pairs
}

fn options(backlog_bytes: u64) -> Options {
    Options {
        write_log: WriteLog {
            fold_bytes: backlog_bytes,
            fold_age: HOUR,
            backlog_bytes,
            ..WriteLog::default()
        },
        ..Options::default()
    }
}

/// An observer that keeps the largest slice of the fold, in bytes of log
/// entries.
#[derive(Default)]
struct LargestSlice(AtomicU64);

impl Observer for LargestSlice {
    fn slice_folded(&self, _: usize, bytes: u64, _: Duration) {
        self.0.fetch_max(bytes, Ordering::SeqCst);
    }
}

#[test]
fn the_copy_of_a_namespace_larger_than_the_backlog_skips_the_log() {
    const BOUND: u64 = 64 << 10;
    let (base, rows) = base(40, 4 << 10);
    for flavour in FLAVOURS {
        let store = base
            .fork_in(MemVfs::new(), SystemClock, options(BOUND))
            .unwrap();
        let largest = Arc::new(LargestSlice::default());
        assert!(store.set_observer(largest.clone()));
        // The write with the copy finds a commit in the log.
        let oid = new_oid(&store);
        let tid = commit(&store, oid, Tid::ZERO, b"in the log");
        assert!(store.backlog_bytes() > 0);

        put(&store, &[flavour], NAME, b"b", b"1", &[]);
        assert_eq!(store.backlog_bytes(), 0, "the copy went to the log");
        let expected = with(&rows, b"b", b"1");
        assert_eq!(scan(&store, flavour, NAME), expected);
        assert_eq!(store.load(oid).unwrap(), (b"in the log".to_vec(), tid));

        // The fork holds the namespace now, so a write copies nothing.
        put(&store, &[flavour], NAME, b"c", b"2", &[]);
        let logged = store.backlog_bytes();
        assert!(logged > 0, "a write without a copy skipped the log");
        assert_eq!(
            scan(&store, flavour, NAME),
            with(&expected, b"c", b"2"),
            "{flavour:?}"
        );
        // The base has no row of this namespace.
        put(&store, &[flavour], "other", b"key", b"3", &[]);
        assert!(store.backlog_bytes() > logged);

        // The observer gets each commit that the log held.
        store.fold().unwrap();
        let largest = largest.0.load(Ordering::SeqCst);
        assert!(largest > 0 && largest <= BOUND, "{largest} bytes");
        assert_eq!(scan(&base, flavour, NAME), rows);
    }
}

#[test]
fn every_crash_image_holds_the_whole_copy_with_the_write_or_neither() {
    let (base, rows) = base(3, 10);
    // No fold starts by itself.
    let options = options(1 << 40);
    // The overlay, made and closed, so the images start after its
    // creation.
    let vfs = MemVfs::new();
    drop(
        base.fork_in(vfs.clone(), SystemClock, options.clone())
            .unwrap(),
    );
    let vfs = vfs.durable_copy();
    let store = base
        .fork_in(vfs.clone(), SystemClock, options.clone())
        .unwrap();
    // A commit in the log, the first write of each namespace, then a write
    // that copies nothing.
    let oids: Vec<Oid> = (0..3).map(|_| new_oid(&store)).collect();
    commit(&store, oids[0], Tid::ZERO, b"record");
    vfs.mark("acknowledged 0");
    put(&store, &FLAVOURS, NAME, b"b", b"1", &oids[1..2]);
    vfs.mark("acknowledged 1");
    put(&store, &FLAVOURS, NAME, b"c", b"2", &oids[2..3]);
    vfs.mark("acknowledged 2");
    let images = vfs.crash_images();
    drop(store);

    let copied = with(&rows, b"b", b"1");
    let written = with(&copied, b"c", b"2");
    // The rows after each number of commits.
    let states = [&rows, &rows, &copied, &written];
    assert!(images.iter().any(|image| image.is_after("acknowledged 2")));
    for image in &images {
        let store = base
            .fork_in(image.vfs(), SystemClock, options.clone())
            .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
        let held: Vec<bool> = oids
            .iter()
            .map(|&oid| match store.load(oid) {
                Ok(_) => true,
                Err(ZoeError::NotFound { .. }) => false,
                Err(e) => panic!("{image:?}: {e}"),
            })
            .collect();
        let commits = held.iter().take_while(|&&held| held).count();
        assert!(held[commits..].iter().all(|&held| !held), "{image:?}");
        for n in commits..oids.len() {
            assert!(
                !image.is_after(&format!("acknowledged {n}")),
                "{image:?}: the acknowledged commit {n} is lost"
            );
        }
        for flavour in FLAVOURS {
            let found = scan(&store, flavour, NAME);
            assert_eq!(&found, states[commits], "{image:?}: {flavour:?}");
        }
    }
}
