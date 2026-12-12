//! The tail of the feed, for the resource `zoe://tail/NAME` of the MCP
//! listener: the newest lines of the feed of a storage, up to the last tid
//! that the hub published, in the form of `message`.
//!
//! A read walks back from the published tid in windows of tids, each twice
//! as long as the one before, until it holds `TAIL_LINES` lines or reaches
//! the first tid. A window reads its transactions with `Store::iterator`,
//! as a slice of a stream does, so the tail gives the lines that a stream
//! from tid 0 gives last. It keeps at most `TAIL_LINES` lines. The read
//! runs on the blocking pool of the MCP session, never on the read pool,
//! and takes no mutex of the hub: it reads the watch of the hub.

use std::collections::VecDeque;
use std::sync::Weak;

use tokio::sync::watch;
use zoe_core::{Store, Tid};
use zoe_mcp::{TAIL_LINES, Tail};

use super::message;
use crate::protocol::metrics::Exported;

/// The first window of a read: about one minute of tids.
const FIRST_WINDOW: u64 = 1 << 32;

/// The tails of the storages of a server.
pub(crate) struct Tails {
    /// The metrics of each storage: its name, its hub and a weak reference
    /// to its store. The tails hold no store.
    storages: Vec<Exported>,
}

impl Tails {
    /// The tails of `storages`.
    pub(crate) fn new(storages: Vec<Exported>) -> Self {
        Self { storages }
    }

    /// Return the storage `name`.
    fn storage(&self, name: &str) -> Option<&Exported> {
        self.storages.iter().find(|storage| storage.name == name)
    }
}

impl Tail for Tails {
    fn read(&self, storage: &str) -> Result<String, String> {
        let exported = self
            .storage(storage)
            .ok_or_else(|| format!("unknown storage: {storage}"))?;
        let published = *exported.hub.watch().borrow();
        let lines = newest(&exported.store, published, TAIL_LINES)?;
        let mut text = String::new();
        for line in lines {
            text.push_str(&String::from_utf8_lossy(&line));
        }
        Ok(text)
    }

    fn watch(&self, storage: &str) -> Option<watch::Receiver<Tid>> {
        Some(self.storage(storage)?.hub.watch())
    }
}

/// Return the lines of the newest `limit` transactions of `store` at or
/// before `until`, oldest first.
fn newest(store: &Weak<Store>, until: Tid, limit: usize) -> Result<VecDeque<Vec<u8>>, String> {
    let store = store
        .upgrade()
        .ok_or_else(|| "the store closed".to_owned())?;
    let failed = |error: zoe_core::ZoeError| format!("a read of the store failed: {error}");
    let mut lines = VecDeque::with_capacity(limit);
    if limit == 0 || until == Tid::ZERO {
        return Ok(lines);
    }
    let mut stop = until;
    let mut window = FIRST_WINDOW;
    loop {
        let start = stop.0.saturating_sub(window - 1);
        // The newest lines of the window, oldest first.
        let room = limit - lines.len();
        let mut part = VecDeque::with_capacity(room);
        for transaction in store
            .iterator(Some(Tid(start)), Some(stop))
            .map_err(failed)?
        {
            let transaction = transaction.map_err(failed)?;
            if part.len() == room {
                part.pop_front();
            }
            part.push_back(message::line(&transaction));
        }
        while let Some(line) = part.pop_back() {
            lines.push_front(line);
        }
        if lines.len() == limit || start == 0 {
            return Ok(lines);
        }
        stop = Tid(start - 1);
        window = window.saturating_mul(2);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use zoe_core::Oid;

    use super::*;
    use crate::protocol::testing::fresh_dir;

    /// Commit `count` transactions on a store. Return their tids.
    fn commits(store: &Store, count: usize) -> Vec<Tid> {
        let record = b"\x80\x03cm\nC\n.\x80\x03}.";
        let mut serial = Tid::ZERO;
        let mut tids = Vec::new();
        for _ in 0..count {
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.store(Oid(0), serial, record).unwrap();
            txn.vote().unwrap();
            serial = txn.finish().unwrap();
            tids.push(serial);
        }
        tids
    }

    /// Return the tid of each line.
    fn tids(lines: &VecDeque<Vec<u8>>) -> Vec<Tid> {
        lines
            .iter()
            .map(|line| {
                let message: serde_json::Value = serde_json::from_slice(line).unwrap();
                Tid::parse(message["tid"].as_str().unwrap()).unwrap()
            })
            .collect()
    }

    #[test]
    fn the_tail_gives_the_newest_lines_up_to_the_tid_oldest_first() {
        let dir = fresh_dir("tail-newest");
        let store = Arc::new(Store::open(&dir).unwrap());
        let weak = Arc::downgrade(&store);
        assert!(newest(&weak, Tid::ZERO, 5).unwrap().is_empty());
        let all = commits(&store, 7);
        let last = *all.last().unwrap();
        assert_eq!(tids(&newest(&weak, last, 5).unwrap()), all[2..]);
        assert_eq!(tids(&newest(&weak, last, 100).unwrap()), all);
        // A commit after `until` is not in the tail.
        assert_eq!(tids(&newest(&weak, all[3], 2).unwrap()), all[2..4]);
        drop(store);
        assert!(newest(&weak, last, 5).is_err());
    }

    #[test]
    fn the_tail_walks_back_over_windows_of_tids() {
        let dir = fresh_dir("tail-windows");
        let store = Arc::new(Store::open(&dir).unwrap());
        let mut all = commits(&store, 3);
        // A restore tid long after the others: about 2^40 tids later.
        let far = Tid(all[2].0 + (1 << 40));
        let mut txn = store.tpc_begin_restore(far, b"", b"", b"").unwrap();
        txn.store(Oid(0), all[2], b"\x80\x03cm\nC\n.\x80\x03}.")
            .unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        all.push(far);
        let weak = Arc::downgrade(&store);
        assert_eq!(tids(&newest(&weak, far, 3).unwrap()), all[1..]);
        assert_eq!(tids(&newest(&weak, far, 10).unwrap()), all);
    }
}
