//! A store in memory, its mirrors, a commit and the wait for it.

use std::sync::Arc;
use std::time::Duration;

use zoe_catalog::testing;
use zoe_catalog::{Config, Mirrors, Opener, Reads};
use zoe_core::Store;
use zoe_core::vfs::MemVfs;

/// The bound of each wait for a mirror.
pub const WAIT: Duration = Duration::from_secs(20);

/// A new store in memory.
pub fn store() -> Arc<Store> {
    Arc::new(Store::open_vfs(MemVfs::new()).expect("a store"))
}

/// The opener of `store` for its mirrors. It does not keep the store open.
pub fn opener(store: &Arc<Store>) -> Opener {
    let weak = Arc::downgrade(store);
    Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>))
}

/// Starts the mirrors of `store`.
pub fn mirrors(store: &Arc<Store>, config: Config) -> Mirrors {
    Mirrors::start(opener(store), store.last_transaction().0, config)
}

/// Commits `records` and the registration keys `keys`, and hands the commit
/// to the mirrors.
pub fn commit(
    store: &Store,
    mirrors: Option<&Mirrors>,
    records: &[(u64, Vec<u8>)],
    keys: &[[u8; 8]],
) -> u64 {
    commit_keys(store, mirrors, records, keys, &[])
}

/// Commits as [`commit`] does, and removes the registration keys
/// `unregister`.
pub fn commit_keys(
    store: &Store,
    mirrors: Option<&Mirrors>,
    records: &[(u64, Vec<u8>)],
    register: &[[u8; 8]],
    unregister: &[[u8; 8]],
) -> u64 {
    let tid = testing::commit(store, records, register, unregister).expect("a commit");
    if let Some(mirrors) = mirrors {
        mirrors.committed(tid);
    }
    tid
}

/// Waits until the mirror of `catalog` is ready and applied `tid`.
pub fn ready_at(mirrors: &Mirrors, catalog: u64, tid: u64) -> bool {
    mirrors.wait_for(catalog, WAIT, |s| {
        s.is_some_and(|s| s.state == "ready" && s.applied >= Some(tid))
    })
}
