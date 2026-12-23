//! What the replication port of a server answers in each role (ADR 0075,
//! sections 5 and 6).
//!
//! The port is open from the start of the server on. A server that leads
//! gives its streams (`leader`). Each other server answers `hello` with a
//! refusal that holds the state of its store: its terms, its last tid and
//! its rows `standby` and `solo`. The code of the refusal is the role:
//!
//! - `standby`: the server follows its peer.
//! - `waiting`: the server asks its peer, or waits for a promotion.
//! - `stopping`: the server gives the lead away, or stops to lead.
//! - `leads`: the server leads, and the reader only asked for its state.
//!
//! **What the port tells the role.** A `hello` with the identity of the
//! store and a higher term says that another server leads: a server that
//! leads then stops to lead. A `hello` of a standby is the answer of a peer
//! that this server cannot reach. So a server that waits holds that `hello`
//! for `HOLD`, and answers in its new role.
//!
//! The reads of the stores run on the threads of the port, not on a thread
//! of the runtime.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use tokio::sync::{Notify, watch};
use zoe_core::{Standby, Standing, Store, Tid};

use super::leader::{Leader, STREAMS};
use super::message::{Follows, Hello, Refusal, VERSION, Welcome};
use super::start::Held;
use super::terms::last_term;
use crate::protocol::{Pool, Stopping};
use crate::runtime::Runtime;

/// The code of the refusal of a server that leads. Only a reader that asks
/// gets it.
pub(super) const LEADS: &str = "leads";
/// The code of the refusal of a server that follows its peer.
pub(super) const STANDBY: &str = "standby";
/// The code of the refusal of a server that waits.
pub(super) const WAITING: &str = "waiting";
/// The code of the refusal of a server that stops to lead.
pub(super) const STOPPING: &str = "stopping";

/// The longest time that a server without a role holds the `hello` of a
/// standby.
const HOLD: Duration = Duration::from_secs(5);

/// The longest time that a `hello` waits for a store that opens. It is
/// below the time that a peer waits for the answer (`reader::TRY`).
const BUSY: Duration = Duration::from_secs(2);
const _: () = assert!(BUSY.as_secs() < super::reader::TRY.as_secs());

/// The time between two looks at a store that opens.
const PAUSE: Duration = Duration::from_millis(50);

/// What a server does now.
#[derive(Clone)]
pub(crate) enum Doing {
    /// It asks its peer, or waits for a promotion.
    Waits,
    /// It follows its peer.
    Follows,
    /// It leads, and gives its streams.
    Leads(Arc<Leader>),
    /// It stops to lead.
    Stops,
}

/// What the port knows of a store.
enum Seen {
    /// The store is closed, or changes. `Port::closed` gives its state.
    Unknown,
    /// The closed store, or `None` when no store exists.
    Closed(Option<Standing>),
    Open(Weak<Store>),
}

/// A storage of the port.
struct Storage {
    name: String,
    seen: Seen,
    /// What the `hello` of a standby said of the store of the peer.
    heard: Option<Held>,
}

/// The replication port of a server.
pub(crate) struct Port {
    storages: Mutex<Vec<Storage>>,
    doing: watch::Sender<Doing>,
    /// The highest term that a `hello` gave for a store of this server.
    higher: Mutex<u64>,
    /// Gets a permit after a `hello` that can change the role.
    news: Notify,
    /// One thread for each stream.
    pub(super) pool: Pool,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Return the state of the open store `store`, as `Store::standing` gives
/// the one of a closed store. Its log holds nothing that its tables lack,
/// which is true for a standby, the one store that the caller compares.
pub(super) fn standing(store: &Store) -> Standing {
    let last = store.last_transaction();
    Standing {
        identity: store.identity(),
        terms: store.terms(),
        standby: store.standby(),
        solo: store.solo(),
        last,
        folded: last,
        watermark: store.pack_watermark().unwrap_or(Tid::ZERO),
    }
}

/// Return the `welcome` that refuses a reader, with the state of the store
/// when there is one.
pub(super) fn refusing(refusal: Refusal, store: Option<&Standing>) -> Box<Welcome> {
    Box::new(Welcome {
        version: VERSION,
        identity: store.map(|store| store.identity),
        terms: store.map_or_else(Vec::new, |store| store.terms.clone()),
        last: store.map_or(Tid::ZERO, |store| store.last),
        watermark: store.map_or(Tid::ZERO, |store| store.watermark),
        encrypted: false,
        standby: store.and_then(|store| store.standby),
        solo: store.and_then(|store| store.solo),
        follows: Follows::Refused(refusal),
    })
}

/// Return the refusal of a storage that the server does not have.
pub(super) fn unknown(storage: &str) -> Refusal {
    let text = format!("the server serves no storage {storage:?}");
    Refusal::new("unknown_storage", text)
}

impl Port {
    /// Return the blocking threads of the port of a server with `storages`
    /// storages.
    pub(crate) fn threads(storages: usize) -> usize {
        storages * STREAMS as usize
    }

    /// Return the port of a server with the storages `names`. It waits.
    pub(crate) fn new(names: impl IntoIterator<Item = String>) -> Arc<Self> {
        let storages = names.into_iter().map(|name| Storage {
            name,
            seen: Seen::Unknown,
            heard: None,
        });
        let storages: Vec<_> = storages.collect();
        let threads = NonZeroUsize::new(Self::threads(storages.len()));
        Arc::new(Self {
            pool: Pool::new(threads.unwrap_or(NonZeroUsize::MIN)),
            storages: Mutex::new(storages),
            doing: watch::Sender::new(Doing::Waits),
            higher: Mutex::new(0),
            news: Notify::new(),
        })
    }

    /// Take the role `doing` from now on. What the port heard before is of
    /// another role.
    pub(crate) fn does(&self, doing: Doing) {
        *lock(&self.higher) = 0;
        for storage in lock(&self.storages).iter_mut() {
            storage.heard = None;
        }
        self.doing.send_replace(doing);
    }

    /// Record the state of the closed store of the storage number `n`.
    pub(super) fn closed(&self, n: usize, standing: Option<Standing>) {
        lock(&self.storages)[n].seen = Seen::Closed(standing);
    }

    /// Record the open store of the storage number `n`.
    pub(super) fn opened(&self, n: usize, store: &Arc<Store>) {
        lock(&self.storages)[n].seen = Seen::Open(Arc::downgrade(store));
    }

    /// Return what a `hello` of a standby said of each store of the peer,
    /// while this server waits.
    pub(super) fn heard(&self) -> Vec<Option<Held>> {
        let storages = lock(&self.storages);
        storages.iter().map(|storage| storage.heard).collect()
    }

    /// Return the higher term that a `hello` gave, if any.
    pub(super) fn replaced(&self) -> Option<u64> {
        Some(*lock(&self.higher)).filter(|&term| term > 0)
    }

    /// Wait for a `hello` that can change the role.
    pub(super) async fn news(&self) {
        self.news.notified().await;
    }

    fn leader(&self) -> Option<Arc<Leader>> {
        match &*self.doing.borrow() {
            Doing::Leads(leader) => Some(Arc::clone(leader)),
            _ => None,
        }
    }

    /// Return the leader that serves the reader of `hello`, or the `welcome`
    /// that refuses the reader. The call can wait for the role of the
    /// server.
    pub(super) async fn answer(
        self: &Arc<Self>,
        hello: &Hello,
        runtime: &dyn Runtime,
        stopping: &mut Stopping,
    ) -> Result<Arc<Leader>, Box<Welcome>> {
        let until = runtime.now() + BUSY;
        let standing = loop {
            let (port, asked) = (Arc::clone(self), hello.clone());
            let look = self.pool.run(runtime, move || port.look(&asked)).await;
            match look.unwrap_or_else(|| Err(Refusal::new("busy", "the server stops"))) {
                Ok(standing) => break standing,
                // A peer that gets no answer can take the lead. So wait for
                // the store when it only opens.
                Err(refusal) if refusal.code == "busy" && runtime.now() < until => {}
                Err(refusal) => return Err(refusing(refusal, None)),
            }
            tokio::select! {
                biased;
                () = stopping.wait() => {
                    let refusal = Refusal::new(STOPPING, "the server stops");
                    return Err(refusing(refusal, None));
                }
                () = runtime.sleep(PAUSE) => {}
            }
        };
        if hello.standby && !hello.asks {
            let mut doing = self.doing.subscribe();
            let decided = doing.wait_for(|doing| !matches!(doing, Doing::Waits));
            tokio::select! {
                biased;
                () = stopping.wait() => {}
                _ = decided => {}
                () = runtime.sleep(HOLD) => {}
            }
        }
        if !hello.asks
            && let Some(leader) = self.leader()
        {
            return Ok(leader);
        }
        let (code, text) = match &*self.doing.borrow() {
            Doing::Waits => (WAITING, "the server waits: it does not lead"),
            Doing::Follows => (STANDBY, "the server is a standby: it does not lead"),
            Doing::Leads(_) => (LEADS, "the server leads"),
            Doing::Stops => (STOPPING, "the server stops to lead"),
        };
        Err(refusing(Refusal::new(code, text), standing.as_ref()))
    }

    /// Return the state of the store number `n`, or `None` when no store
    /// exists. A store that opens or closes has none yet: that is an error,
    /// because the answer would say that the store is empty. The call can
    /// wait for a sync of the store.
    pub(super) fn own(&self, n: usize) -> Result<Option<Standing>, String> {
        let store = match &lock(&self.storages)[n].seen {
            Seen::Unknown => None,
            Seen::Closed(standing) => return Ok(standing.clone()),
            Seen::Open(store) => store.upgrade(),
        };
        let store = store.ok_or("the server opens the store")?;
        Ok(Some(standing(&store)))
    }

    /// Return the state of the store that `hello` names, and take what the
    /// `hello` says of the peer.
    fn look(&self, hello: &Hello) -> Result<Option<Standing>, Refusal> {
        let find = |storage: &Storage| storage.name == hello.storage;
        let n = lock(&self.storages).iter().position(find);
        let n = n.ok_or_else(|| unknown(&hello.storage))?;
        let own = self.own(n).map_err(|text| Refusal::new("busy", text))?;
        self.hears(n, hello, own.as_ref());
        Ok(own)
    }

    /// Take what `hello` says of the store number `n` of the peer. `own` is
    /// the store of this server.
    fn hears(&self, n: usize, hello: &Hello, own: Option<&Standing>) {
        let ours = own.is_some_and(|own| hello.identity == Some(own.identity));
        let term = own.map_or(0, |own| last_term(&own.terms));
        if ours && hello.term > term {
            let mut higher = lock(&self.higher);
            *higher = hello.term.max(*higher);
        } else if hello.standby
            && !hello.asks
            && (ours || hello.identity.is_none())
            && matches!(&*self.doing.borrow(), Doing::Waits)
        {
            let holds = hello.last != Tid::ZERO;
            lock(&self.storages)[n].heard = Some(Held {
                term: hello.term,
                holds,
                standby: holds.then_some(Standby::Complete),
            });
        } else {
            return;
        }
        self.news.notify_one();
    }
}
