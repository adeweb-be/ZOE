//! A leader and its standby in one process. The stream of the leader goes
//! into the apply of the standby, as the two servers do it.

use std::io::Read;
use std::sync::Arc;

use zoe_core::vfs::MemVfs;
use zoe_core::{Applied, Apply, Item, Oid, Options, Store, Stream, Streamed, SystemClock, Tid};

use super::stores::held_options;

/// The bytes of one step of the stream, so that a small store gives more
/// than one step.
const STEP: usize = 1 << 12;

/// The bytes of one part of a blob.
const PART: usize = 7;

/// The options of the store of a standby. No fold starts by itself.
pub fn standby_options() -> Options {
    Options {
        open_standby: true,
        ..held_options()
    }
}

/// Open the store of a standby in `vfs`.
pub fn open_standby(vfs: MemVfs) -> Store {
    Store::open_full(vfs, SystemClock, standby_options()).unwrap()
}

/// One connection of a standby to its leader.
pub struct Link {
    stream: Stream,
    pub apply: Apply,
    packs: Vec<(Tid, bool)>,
}

impl Link {
    /// Connect `standby` to `leader`, which holds the last transaction of
    /// the standby.
    pub fn open(leader: &Store, standby: &Store) -> Self {
        let after = standby.last_transaction();
        assert!(
            after == Tid::ZERO || leader.stream_goes_on(after).unwrap(),
            "the standby needs a new copy"
        );
        let watermark = leader.pack_watermark().unwrap();
        let apply = standby
            .follow(leader.identity(), &leader.terms(), watermark)
            .unwrap();
        let mut stream = leader.stream(after, Arc::new(|| {})).unwrap();
        stream.announce();
        Self {
            stream,
            apply,
            packs: Vec::new(),
        }
    }

    /// Give the next parts of the stream of `leader` to `standby`. Return
    /// what the apply did, or `None` when nothing waits.
    pub fn step(&mut self, leader: &Store, standby: &Store) -> Option<Applied> {
        let live = self.stream.is_live();
        let parts = leader.stream_next(&mut self.stream, STEP).unwrap();
        let parts = parts.expect("no pack runs during a copy");
        if live && self.stream.is_live() && parts.is_empty() {
            return None;
        }
        for part in &parts {
            self.blobs(leader, standby, part);
        }
        let applied = standby.apply(&mut self.apply, parts).unwrap();
        self.packs.extend(&applied.packs);
        Some(applied)
    }

    /// Give each part that waits to `standby`, then run the packs of the
    /// leader on it.
    pub fn drain(&mut self, leader: &Store, standby: &Store) {
        let mut durable = true;
        while let Some(applied) = self.step(leader, standby) {
            durable = applied.durable;
        }
        assert!(durable, "the standby confirms what it got");
        for (tid, garbage) in self.packs.drain(..) {
            standby.pack_as(tid, garbage, || false).unwrap();
        }
    }

    /// Give the blobs that `part` names to `standby`.
    fn blobs(&mut self, leader: &Store, standby: &Store, part: &Streamed) {
        let (of, items) = match part {
            Streamed::Commit(commit) => (commit.tid, &commit.items),
            Streamed::Rows(rows) => (rows.tid, &rows.items),
            _ => return,
        };
        let blobs = items.iter().filter_map(|item| match item {
            Item::Record {
                oid, blob: Some(_), ..
            } => Some((*oid, of)),
            Item::Kept {
                oid,
                tid,
                blob: Some(_),
                ..
            } => Some((*oid, *tid)),
            _ => None,
        });
        for (oid, tid) in blobs {
            self.blob(leader, standby, oid, tid);
        }
    }

    fn blob(&mut self, leader: &Store, standby: &Store, oid: Oid, tid: Tid) {
        let mut bytes = Vec::new();
        let mut reader = leader.open_blob(oid, tid).unwrap();
        reader.read_to_end(&mut bytes).unwrap();
        for (n, part) in bytes.chunks(PART).enumerate() {
            let offset = (n * PART) as u64;
            standby
                .apply_blob(&mut self.apply, oid, tid, offset, part)
                .unwrap();
        }
    }
}
