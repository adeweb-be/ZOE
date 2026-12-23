//! What the clients of the read port see of a standby (ADR 0075, section 7):
//! the commits that its leader published, and no other.
//!
//! A standby holds a commit before its leader publishes it. The `beat` of the
//! leader gives the last published tid. Until then, the store hides the
//! commit (`Store::await_leader`), and the hub of the storage holds its
//! invalidation back. After a `beat`, the store shows the commits up to its
//! tid first, then the hub publishes them. So a client gets the invalidations
//! of a standby as it gets those of a leader.
//!
//! **A write that cannot wait** for a `beat` shows its commits at once: a
//! catch-up, or a batch without room in the log (`Apply::ends_readers`). The
//! connections of the clients close before that. The port opens again when
//! the store is whole and the leader published each commit that it shows.
//!
//! **A promotion** keeps the connections. The store shows each commit that it
//! holds, and the hub publishes the ones that waited.
//!
//! The code reaches the port of the clients only through a `Gate`.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use zoe_core::{Apply, Oid, Standby as Row, Tid, ZoeError};
use zoe_vectors::follower::Put;

use crate::protocol::NamedStorage;

/// The read port, for one storage.
pub(crate) trait Gate: Send + Sync + 'static {
    /// Take clients for `storage`. The call does not block, and a second
    /// call for the same storage changes nothing.
    fn opens(&self, storage: &Arc<NamedStorage>);

    /// Take no client for the storage until `opens`, and close the
    /// connection of each one. The call blocks until each is closed.
    fn closes(&self);
}

/// A commit that a standby applied: its tid and the oids that it wrote.
pub(super) type Applied = (Tid, Vec<Oid>);

struct State {
    /// The last tid that the leader published, as its last `beat` gave it.
    beat: Tid,
    /// The last commit that the hub got. It can wait there for a `beat`.
    handed: Tid,
    /// The vectors of the texts that wait for a `beat`.
    vectors: Vec<Put>,
    /// The readers ended, because the store shows more than the hub
    /// published. No client is here until the hub has it too.
    ended: bool,
    /// The store closes, so no client comes any more.
    over: bool,
}

/// The clients of the read port, for one storage.
pub(crate) struct Reads {
    gate: Box<dyn Gate>,
    state: Mutex<State>,
}

impl Reads {
    /// Return the readers of a storage whose hub published `last`. No client
    /// comes before `opens` or `leads`.
    pub(crate) fn new(gate: Box<dyn Gate>, last: Tid) -> Arc<Self> {
        Arc::new(Self {
            gate,
            state: Mutex::new(State {
                beat: Tid::ZERO,
                handed: last,
                vectors: Vec::new(),
                ended: false,
                over: false,
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take clients for `storage`, whose hub published each commit that they
    /// can see.
    pub(crate) fn opens(&self, storage: &Arc<NamedStorage>) {
        // The lock keeps the order with `closes`.
        let state = self.lock();
        if !state.over {
            self.gate.opens(storage);
        }
    }

    /// Close the connection of each client for good: the store closes.
    pub(super) fn closes(&self) {
        self.lock().over = true;
        self.gate.closes();
    }

    /// End the readers until the hub has each commit that the store shows.
    fn ends(&self) {
        self.lock().ended = true;
        // The close waits for the clients, and none of them takes the lock.
        self.gate.closes();
    }

    /// Hide the later commits of the standby `storage` from its clients.
    /// `apply` writes its new stream.
    pub(super) fn follows(
        self: &Arc<Self>,
        storage: &NamedStorage,
        apply: &mut Apply,
    ) -> Result<(), ZoeError> {
        let store = storage.store();
        store.await_leader()?;
        storage.hub().hold(Tid::ZERO);
        // A stream that ended in the middle of a step leaves commits that
        // the hub did not get.
        if self.lock().handed != store.last_committed() {
            self.ends();
        }
        let reads = Arc::clone(self);
        apply.ends_readers(move || reads.ends());
        Ok(())
    }

    /// Show each commit of `storage` up to `beat`: its leader published it.
    pub(super) fn heard(&self, storage: &NamedStorage, beat: Tid) {
        let mut state = self.lock();
        state.beat = state.beat.max(beat);
        Self::shows(&mut state, storage);
    }

    /// Give `commits` to the hub, and `vectors` to the indexes, once the
    /// leader published them. The store of `storage` is whole, and holds
    /// each of them.
    pub(super) fn applied(&self, storage: &NamedStorage, commits: Vec<Applied>, vectors: Vec<Put>) {
        let (store, hub) = (storage.store(), storage.hub());
        let mut state = self.lock();
        state.vectors.extend(vectors);
        // The store comes before the hub: a client reads what the hub tells
        // it.
        store.confirm(state.beat);
        if std::mem::take(&mut state.ended) {
            state.handed = store.last_transaction();
            hub.start_at(state.handed);
        }
        for (tid, oids) in commits {
            if tid > state.handed {
                hub.publish_applied(state.handed, tid, oids);
                state.handed = tid;
            }
        }
        Self::shows(&mut state, storage);
    }

    fn shows(state: &mut State, storage: &NamedStorage) {
        storage.store().confirm(state.beat);
        storage.hub().allow(state.beat);
        // An index reads a vector only when the store shows its text.
        let shown = storage.hub().published();
        let ready = state.vectors.extract_if(.., |put| put.tid <= shown.0);
        storage.hands(ready.collect());
    }

    /// Take clients for the standby `storage` when its store is whole, and
    /// its leader published each commit that it shows.
    pub(super) fn opens_when_published(&self, storage: &Arc<NamedStorage>) {
        let ready = {
            let state = self.lock();
            let store = storage.store();
            let shown = store.last_transaction().max(storage.hub().published());
            !state.ended && shown <= state.beat && store.standby() == Some(Row::Complete)
        };
        if ready {
            self.opens(storage);
        }
    }

    /// Publish each commit of `storage`: a person promoted the server, so its
    /// store shows them all. The connections of the clients stay.
    pub(crate) fn leads(&self, storage: &NamedStorage) {
        let (store, hub) = (storage.store(), storage.hub());
        let mut state = self.lock();
        let last = store.last_transaction();
        if std::mem::take(&mut state.ended) || state.handed != last {
            hub.start_at(last);
            state.handed = last;
        }
        hub.allow(Tid::MAX);
        storage.hands(std::mem::take(&mut state.vectors));
    }
}

/// A gate without a port, for the tests.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    /// What a gate did: true when it is open, and the number of its closes.
    #[derive(Default)]
    pub(crate) struct Seen {
        pub(crate) open: bool,
        pub(crate) closes: usize,
    }

    #[derive(Clone, Default)]
    pub(crate) struct NoPort(pub(crate) Arc<Mutex<Seen>>);

    impl Gate for NoPort {
        fn opens(&self, _: &Arc<NamedStorage>) {
            self.0.lock().unwrap().open = true;
        }

        fn closes(&self) {
            let mut seen = self.0.lock().unwrap();
            seen.open = false;
            seen.closes += 1;
        }
    }
}
