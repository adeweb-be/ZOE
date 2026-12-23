//! A leader and its standby in one process. The stream of the leader goes
//! into the apply of the standby, as the two servers do it.

use std::io::Read;
use std::sync::Arc;

use zoe_core::vfs::MemVfs;
use zoe_core::{Apply, Item, Oid, Options, Packs, Store, Stream, Streamed, SystemClock, Tid};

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
    /// True when each part goes to the apply alone.
    pub one_by_one: bool,
    packs: Packs,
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
            one_by_one: false,
            packs: Packs::new(),
        }
    }

    /// Give the next parts of the stream of `leader` to `standby`. Return
    /// the packs that the apply asks for, or `None` when nothing waits.
    pub fn step(&mut self, leader: &Store, standby: &Store) -> Option<Packs> {
        let live = self.stream.is_live();
        let parts = leader.stream_next(&mut self.stream, STEP).unwrap();
        let parts = parts.expect("no pack runs during a copy");
        if live && self.stream.is_live() && parts.is_empty() {
            return None;
        }
        let size = if self.one_by_one { 1 } else { parts.len() };
        let mut packs = Packs::new();
        let mut parts = parts.into_iter().peekable();
        while parts.peek().is_some() {
            let next: Vec<_> = parts.by_ref().take(size).collect();
            for part in &next {
                self.blobs(leader, standby, part);
            }
            packs.extend(standby.apply(&mut self.apply, next).unwrap());
        }
        self.packs.extend(&packs);
        Some(packs)
    }

    /// Give each part that waits to `standby`, then run the packs of the
    /// leader on it.
    pub fn drain(&mut self, leader: &Store, standby: &Store) {
        while self.step(leader, standby).is_some() {}
        assert!(self.apply.is_live(), "the standby confirms what it got");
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
