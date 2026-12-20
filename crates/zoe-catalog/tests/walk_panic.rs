//! A panic of a thread of the walk of a tree.
//!
//! The reads of the store panic once, at the root of `paths` of a catalog.
//! Only a thread of the walk reads that record, and while it holds it, the
//! other threads of the walk have no record to read and wait for it.
//!
//! - The build ends with an error, and the next build of the catalog runs.
//! - Through the mirrors, the catalog is refused within a bound, the build
//!   of the next catalog runs, and `stop` ends.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use zoe_catalog::build::{BuildError, build};
use zoe_catalog::read::Commit;
use zoe_catalog::testing::{self, CatalogModel, IndexKind};
use zoe_catalog::value::Val;
use zoe_catalog::{Config, Mirrors, Opener, Reads};
use zoe_core::Store;
use zoe_core::vfs::MemVfs;

// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use watch::watchdog;

const WAIT: Duration = Duration::from_secs(20);

/// The threads of each walk. The walk needs more than one thread to have
/// threads that wait.
const THREADS: usize = 4;

/// The reads of a store, with one panic at the first read of `oid`.
struct Panicky {
    store: Arc<Store>,
    oid: u64,
    armed: Arc<AtomicBool>,
}

impl Reads for Panicky {
    fn last_tid(&self) -> u64 {
        Reads::last_tid(&*self.store)
    }

    fn load_before(&self, oid: u64, tid: u64) -> Result<Option<Vec<u8>>, String> {
        if oid == self.oid && self.armed.swap(false, Ordering::SeqCst) {
            panic!("the test panics the read of {oid:#x}");
        }
        Reads::load_before(&*self.store, oid, tid)
    }

    fn commits(
        &self,
        from: u64,
        to: u64,
        each: &mut dyn FnMut(Commit) -> bool,
    ) -> Result<(), String> {
        Reads::commits(&*self.store, from, to, each)
    }

    fn registrations(&self) -> Result<Vec<Vec<u8>>, String> {
        Reads::registrations(&*self.store)
    }

    fn registration_generation(&self) -> Result<u64, String> {
        Reads::registration_generation(&*self.store)
    }

    fn store(&self) -> Option<&Store> {
        Some(&self.store)
    }
}

fn store() -> Arc<Store> {
    Arc::new(Store::open_vfs(MemVfs::new()).expect("a store"))
}

/// A catalog of 50 rows whose objects take oids from `first_oid`.
fn model(first_oid: u64) -> CatalogModel {
    let mut m = CatalogModel::new(first_oid, &[("portal_type", IndexKind::Field)], &["getId"]);
    for i in 0..50 {
        let kind = if i % 2 == 0 { "Document" } else { "Folder" };
        m.catalog(
            i + 1,
            &format!("/site/item-{i}"),
            &[("portal_type", Val::Str(kind.into()))],
        );
    }
    m
}

/// The root of `paths` of `m`. The model gives the catalog, `data`,
/// `uids` and `paths` its first oids, in that order.
fn paths_root(m: &CatalogModel) -> u64 {
    m.oid() + 3
}

#[test]
fn a_panic_of_a_thread_of_the_walk_fails_the_build_and_the_next_build_runs() {
    let _watch = watchdog();
    let store = store();
    let mut m = model(10);
    let tid = testing::commit(&store, &m.records(), &[m.key()], &[]).expect("a commit");
    let armed = Arc::new(AtomicBool::new(true));
    let reads = Panicky {
        store: Arc::clone(&store),
        oid: paths_root(&m),
        armed: Arc::clone(&armed),
    };
    match build(&reads, m.oid(), tid, THREADS, &|_| true) {
        Err(BuildError::Refused(reason)) => {
            assert!(reason.contains("panicked"), "{reason}");
        }
        Err(other) => panic!("a build that is not refused: {other:?}"),
        Ok(_) => panic!("a build that does not fail"),
    }
    assert!(!armed.load(Ordering::SeqCst), "the read did not panic");
    let built = build(&reads, m.oid(), tid, THREADS, &|_| true).expect("the next build");
    assert_eq!(built.base.rows.len(), 50);
}

#[test]
fn a_panic_of_a_thread_of_the_walk_refuses_the_catalog_and_the_next_build_runs() {
    let _watch = watchdog();
    let store = store();
    let mut a = model(10);
    let mut b = model(100_000);
    let mut records = a.records();
    records.extend(b.records());
    testing::commit(&store, &records, &[a.key()], &[]).expect("a commit");
    let armed = Arc::new(AtomicBool::new(true));
    let open: Opener = {
        let weak = Arc::downgrade(&store);
        let (oid, armed) = (paths_root(&a), Arc::clone(&armed));
        Arc::new(move || {
            weak.upgrade().map(|store| {
                Arc::new(Panicky {
                    store,
                    oid,
                    armed: Arc::clone(&armed),
                }) as Arc<dyn Reads>
            })
        })
    };
    let config = Config {
        threads: THREADS,
        ..Config::default()
    };
    let mirrors = Mirrors::start(open, store.last_transaction().0, config);
    assert!(
        mirrors.wait_for(a.oid(), WAIT, |s| s.is_some_and(|s| s.state == "refused")),
        "the build of the catalog ends: {:?}",
        mirrors.status(a.oid())
    );
    assert!(!armed.load(Ordering::SeqCst), "the read did not panic");
    let reason = mirrors.status(a.oid()).unwrap().reason.unwrap();
    assert!(reason.contains("panicked"), "{reason}");
    // The build gave back the one-build lock: the next build runs.
    let tid = testing::commit(&store, &[], &[b.key()], &[]).expect("a commit");
    mirrors.committed(tid);
    assert!(
        mirrors.wait_for(b.oid(), WAIT, |s| {
            s.is_some_and(|s| s.state == "ready" && s.applied >= Some(tid))
        }),
        "the next build: {:?}",
        mirrors.status(b.oid())
    );
    mirrors.stop();
}
