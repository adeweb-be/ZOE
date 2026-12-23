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
//! - `stopping`: the server changes its role: it takes the lead, gives it
//!   away, or stops to lead. The state says nothing of its next role.
//! - `leads`: the server leads, and the reader only asked for its state.
//!
//! The port reads the role before the state. So the state is never older
//! than the role.
//!
//! **What the port tells the role.** A `hello` with the identity of the
//! store and a higher term says that another server leads: a server that
//! leads then stops to lead. A `hello` of a standby is the answer of a peer
//! that this server cannot reach. So a server that waits holds that `hello`
//! for `HOLD`, and answers in its new role. A question of the peer drops
//! that answer: a peer asks before it takes the lead.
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
/// The code of the refusal of a server that changes its role.
pub(super) const STOPPING: &str = "stopping";
/// The code of the refusal of a server that opens or closes the store now.
pub(super) const OPENS: &str = "busy";

/// The longest time that a server without a role holds the `hello` of a
/// standby.
const HOLD: Duration = Duration::from_secs(5);

/// The time after a question of the peer in which its `hello` as a standby
/// is no answer. The peer can send the `hello` before the question, on a
/// connection that is slower.
const QUIET: Duration = Duration::from_secs(3);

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
    /// It takes the lead, unless its peer does so too. It says this before
    /// it asks the peer. So of two servers that take the lead at the same
    /// time, at least one sees the other.
    Takes,
    /// It leads, and gives its streams.
    Leads(Arc<Leader>),
    /// It stops to lead.
    Stops,
}

impl Doing {
    /// Return the code and the text of the refusal of a reader.
    pub(super) fn refuses(&self) -> (&'static str, &'static str) {
        match self {
            Self::Waits => (WAITING, "the server waits: it does not lead"),
            Self::Follows => (STANDBY, "the server is a standby: it does not lead"),
            Self::Takes => (STOPPING, "the server takes the lead now"),
            Self::Leads(_) => (LEADS, "the server leads"),
            Self::Stops => (STOPPING, "the server stops to lead"),
        }
    }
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
}

/// What the peer said at this port.
struct Heard {
    /// What the `hello` of a standby said of each store of the peer.
    stores: Vec<Option<Held>>,
    /// The time of the last question.
    asked: Option<Duration>,
}

/// The replication port of a server.
pub(crate) struct Port {
    storages: Mutex<Vec<Storage>>,
    heard: Mutex<Heard>,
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
/// the one of a closed store. Its `folded` is the last tid: only a store
/// that led uses the tid of its tables, and that store is closed.
pub(super) fn standing(store: &Store) -> Standing {
    let last = store.last_committed();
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
        });
        let storages: Vec<_> = storages.collect();
        let threads = NonZeroUsize::new(Self::threads(storages.len()));
        Arc::new(Self {
            pool: Pool::new(threads.unwrap_or(NonZeroUsize::MIN)),
            heard: Mutex::new(Heard {
                stores: vec![None; storages.len()],
                asked: None,
            }),
            storages: Mutex::new(storages),
            doing: watch::Sender::new(Doing::Waits),
            higher: Mutex::new(0),
            news: Notify::new(),
        })
    }

    /// Take the role `doing` from now on. What the port heard before is of
    /// another role. Only a server that takes the lead keeps it: it decides
    /// with it.
    pub(crate) fn does(&self, doing: Doing) {
        *lock(&self.higher) = 0;
        if !matches!(doing, Doing::Takes) {
            lock(&self.heard).stores.fill(None);
        }
        self.doing.send_replace(doing);
    }

    /// Return what the server does now.
    pub(super) fn doing(&self) -> Doing {
        self.doing.borrow().clone()
    }

    /// Forget the state of each store. The port then answers `busy` until
    /// the next state.
    pub(super) fn forgets(&self) {
        for storage in lock(&self.storages).iter_mut() {
            storage.seen = Seen::Unknown;
        }
    }

    /// Record the state of the closed store of the storage number `n`.
    pub(super) fn closed(&self, n: usize, standing: Option<Standing>) {
        lock(&self.storages)[n].seen = Seen::Closed(standing);
    }

    /// Record the open store of the storage number `n`.
    pub(crate) fn opened(&self, n: usize, store: &Arc<Store>) {
        lock(&self.storages)[n].seen = Seen::Open(Arc::downgrade(store));
    }

    /// Return what a `hello` of a standby said of each store of the peer,
    /// while this server waits. The peer asked nothing since then.
    pub(super) fn heard(&self) -> Vec<Option<Held>> {
        lock(&self.heard).stores.clone()
    }

    /// Take a question of the peer at the time `now`. The peer can take the
    /// lead after it, so what it said as a standby counts no more.
    fn asked(&self, now: Duration) {
        let mut heard = lock(&self.heard);
        heard.stores.fill(None);
        heard.asked = Some(now);
    }

    /// Return the higher term that a `hello` gave, if any.
    pub(super) fn replaced(&self) -> Option<u64> {
        Some(*lock(&self.higher)).filter(|&term| term > 0)
    }

    /// Wait for a `hello` that can change the role.
    pub(super) async fn news(&self) {
        self.news.notified().await;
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
        // The peer can ask, take the lead and never come back. So this comes
        // before the answer.
        if hello.asks {
            self.asked(runtime.now());
        }
        let until = runtime.now() + BUSY;
        let (mut doing, standing) = loop {
            // The role comes before the state (see the module).
            let doing = self.doing();
            let (port, said, now) = (Arc::clone(self), hello.clone(), runtime.now());
            let look = self.pool.run(runtime, move || port.look(&said, now)).await;
            match look.unwrap_or_else(|| Err(Refusal::new(OPENS, "the server stops"))) {
                Ok(standing) => break (doing, standing),
                // Without the state, the peer cannot decide. So wait for the
                // store when it only opens.
                Err(refusal) if refusal.code == OPENS && runtime.now() < until => {}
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
            let mut role = self.doing.subscribe();
            let decided = role.wait_for(|doing| !matches!(doing, Doing::Waits | Doing::Takes));
            tokio::select! {
                biased;
                () = stopping.wait() => {}
                _ = decided => {}
                () = runtime.sleep(HOLD) => {}
            }
            doing = self.doing();
        }
        let (code, text) = doing.refuses();
        match doing {
            Doing::Leads(leader) if !hello.asks => Ok(leader),
            _ => Err(refusing(Refusal::new(code, text), standing.as_ref())),
        }
    }

    /// Return the pack of the leader that the open store number `n` did not
    /// end (`Store::missed_pack`).
    pub(super) fn missed_pack(&self, n: usize) -> Option<Tid> {
        let store = match &lock(&self.storages)[n].seen {
            Seen::Open(store) => store.upgrade(),
            Seen::Unknown | Seen::Closed(_) => None,
        };
        store?.missed_pack()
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
    /// `hello` says of the peer. The port got the `hello` at the time `now`.
    fn look(&self, hello: &Hello, now: Duration) -> Result<Option<Standing>, Refusal> {
        let find = |storage: &Storage| storage.name == hello.storage;
        let n = lock(&self.storages).iter().position(find);
        let n = n.ok_or_else(|| unknown(&hello.storage))?;
        let own = self.own(n).map_err(|text| Refusal::new(OPENS, text))?;
        self.hears(n, hello, own.as_ref(), now);
        Ok(own)
    }

    /// Take what `hello` says of the store number `n` of the peer. `own` is
    /// the store of this server.
    fn hears(&self, n: usize, hello: &Hello, own: Option<&Standing>, now: Duration) {
        let ours = own.is_some_and(|own| hello.identity == Some(own.identity));
        let term = own.map_or(0, |own| last_term(&own.terms));
        // A backup has no term of its own, and its certificate gives it no
        // right to stop a leader (`refused` in `leader.rs`).
        let peer = hello.standby || hello.asks;
        if peer && ours && hello.term > term {
            let mut higher = lock(&self.higher);
            *higher = hello.term.max(*higher);
        } else if hello.standby
            && !hello.asks
            && (ours || hello.identity.is_none())
            && matches!(&*self.doing.borrow(), Doing::Waits | Doing::Takes)
        {
            let mut heard = lock(&self.heard);
            if (heard.asked).is_some_and(|asked| now.saturating_sub(asked) < QUIET) {
                return;
            }
            let holds = hello.last != Tid::ZERO;
            heard.stores[n] = Some(Held {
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

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use zoe_core::Identity;

    use super::*;
    use crate::protocol::testing::Clock;

    /// The `hello` of a standby without a store. With `asks`, the question
    /// of a server without a store.
    fn hello(asks: bool) -> Hello {
        Hello {
            version: VERSION,
            format: String::new(),
            storage: "1".to_owned(),
            identity: None,
            term: 0,
            last: Tid::ZERO,
            standby: !asks,
            asks,
        }
    }

    /// Return the port of a server that waits, with one closed store.
    fn port() -> Arc<Port> {
        let port = Port::new(["1".to_owned()]);
        port.closed(
            0,
            Some(Standing {
                identity: Identity::from_bytes([1; 16]),
                terms: Vec::new(),
                standby: None,
                solo: None,
                last: Tid(1),
                folded: Tid(1),
                watermark: Tid::ZERO,
            }),
        );
        port
    }

    fn heard(port: &Port) -> bool {
        port.heard()[0].is_some()
    }

    /// Return the code that a reader with `hello` gets.
    async fn code(port: &Arc<Port>, hello: &Hello, clock: &Clock) -> String {
        let (_stop, mut stopping) = Stopping::new();
        let answer = port.answer(hello, clock, &mut stopping).await;
        let welcome = answer.err().expect("the server does not lead");
        let Follows::Refused(refusal) = welcome.follows else {
            panic!("the server gives no refusal");
        };
        refusal.code
    }

    #[test]
    fn only_the_peer_tells_a_higher_term() {
        let port = port();
        let identity = Some(Identity::from_bytes([1; 16]));
        let peer = |asks| Hello {
            identity,
            term: 9,
            ..hello(asks)
        };
        let backup = Hello {
            standby: false,
            ..peer(false)
        };
        port.look(&backup, Duration::ZERO).unwrap();
        assert_eq!(port.replaced(), None);
        for asks in [false, true] {
            port.look(&peer(asks), Duration::ZERO).unwrap();
            assert_eq!(port.replaced(), Some(9));
            port.does(Doing::Waits);
        }
    }

    #[tokio::test]
    async fn a_question_of_the_peer_drops_what_it_said_as_a_standby() {
        let (port, clock) = (port(), Clock::new());
        port.look(&hello(false), clock.now()).unwrap();
        assert!(heard(&port));
        port.does(Doing::Takes);
        assert!(heard(&port), "the server decides with it");

        assert_eq!(code(&port, &hello(true), &clock).await, STOPPING);
        assert!(!heard(&port), "the peer can take the lead now");
        // The peer sent this one before its question.
        port.look(&hello(false), clock.now()).unwrap();
        assert!(!heard(&port));
        clock.advance(QUIET);
        port.look(&hello(false), clock.now()).unwrap();
        assert!(heard(&port), "the peer still follows");

        port.does(Doing::Waits);
        assert!(!heard(&port), "a new decision needs a new answer");
    }

    #[tokio::test]
    async fn a_standby_gets_its_answer_after_the_server_took_its_role() {
        let (port, clock) = (port(), Clock::new());
        let follows = hello(false);
        let mut answer = pin!(code(&port, &follows, &clock));
        let hears = async {
            while !heard(&port) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            code = &mut answer => panic!("the server answers {code} before it has a role"),
            () = hears => {}
        }
        port.does(Doing::Takes);
        let early = tokio::time::timeout(Duration::from_millis(50), &mut answer).await;
        assert!(early.is_err(), "the server answers before it has a role");
        port.does(Doing::Follows);
        assert_eq!(answer.await, STANDBY);
    }
}
