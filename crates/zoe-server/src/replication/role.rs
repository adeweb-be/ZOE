//! The role of a server with a peer (ADR 0075, sections 5 and 6): it asks
//! its peer, then waits, follows or leads, and changes from one to the
//! other. One task runs it, from the start of the server to its stop.
//!
//! | The role | What it does | What ends it |
//! | --- | --- | --- |
//! | ask | reads its closed stores, asks the peer for the state of its own | the step of `start::start` |
//! | wait | keeps its stores closed, asks again each `ASK` | an answer, a `hello` of a standby, a promotion |
//! | follow | one task for each storage (`standby`) | a promotion |
//! | lead | serves the clients, and gives its streams | a term above its own, a switchover |
//!
//! After `lead`, the server closes its stores and asks again, as after a
//! start. The two tables (`start`, `terms`) alone decide what it does then.
//! `ask_and_decide` is the one place where a server without a promotion takes
//! the lead.
//!
//! **Two servers never take the lead at the same time.** The answer of a
//! peer can be old when it comes: a person can promote the peer meanwhile.
//! So each server first says at its own port that it takes the lead
//! (`Doing::Takes`), then asks its peer, and leads only after that. This
//! holds for a start and for a promotion. Of two servers that do so at the
//! same time, the one that asks last sees the other, and goes back. Both can
//! go back. Then a server that starts asks again after `ASK`, and a person
//! runs the command again.
//!
//! **A promotion** (`zoe admin promote`) is the one way from `follow` and
//! `wait` to `lead` that no table gives. It keeps the open stores of the
//! standby, with their catalog mirrors and their indexes. Each store takes
//! the new term and the row `solo` in one write (`Store::promote_alone`), so
//! the server serves at once. It waits for confirmations again when a
//! standby is in sync.
//!
//! **A switchover** is a promotion with the consent of the leader. The
//! standby asks for the lead on the stream of each storage. The leader ends
//! the work of its clients, writes the row `standby` into each store with a
//! sync, and only then answers `yours`. So at no time do two stores lead.
//! The standby promotes itself only with the answer for each storage, and
//! only when its store ends at the tid of the answer. After a lost answer,
//! both servers are standbys, and the next promotion ends that.
//!
//! **A pack refuses a switchover.** The new leader must not have a lower pack
//! watermark than the old one: the old one would take a new copy
//! (`terms::next_step`). Each side looks at its own store. The leader keeps
//! the lead while one of its packs did not end (`leading::open_pack`), and
//! the standby does not ask while it did not end the pack of its leader
//! (`Store::missed_pack`). A promotion after the loss of the leader waits for
//! no pack: a new copy costs less than a site that is down.
//!
//! **With an election** (`elected`), the Lease gives the word of the person.
//! A server then leads only after a write of the Lease, and a person promotes
//! nothing.
//!
//! **A leader without a standby** asks its peer each `ASK`. A higher term,
//! in an answer or in a `hello` of the peer, says that it was replaced. It
//! then closes its clients. It does not wait for their transactions, because
//! another server took the lead.
//!
//! The code reaches its stores and its clients only through a `Host`, its
//! peer through a `Dial`, and its tasks, its threads and the time through
//! `Runtime`. So the simulator can run two servers.

mod elected;

use std::fmt::Write as _;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::{Notify, oneshot, watch};
use zoe_core::{Identity, Standby as Row, Standing, Store, Tid};

use super::leader::Leader;
use super::leading::{Kept, Leading, Solo, Word, open_pack};
use super::message::{Follows, Hello, Welcome};
use super::port::{Doing, LEADS, OPENS, Port, STANDBY, STOPPING, WAITING, standing};
use super::reader::{self, Reader};
use super::standby::{Dial, Opened, Opens, Seat, Shown, Stage, Standby, Stores, close, hello, led};
use super::start::{Held, Start, Storage, promotion_term, start};
use super::terms::last_term;
use crate::election::{Election, Elects, Named};
use crate::protocol::{NamedStorage, Pool, Stopping};
use crate::runtime::Runtime;

/// The time between two questions to the peer.
const ASK: Duration = Duration::from_secs(2);

/// The time that a server looks for its peer before its first decision is to
/// wait. A standby that lost this server connects again within it, and that
/// decides.
const PATIENCE: Duration = Duration::from_secs(3);

/// The time between two looks of a leader at its standby and at its port.
const LOOK: Duration = Duration::from_millis(100);

/// The time that a leader gives its connections to close after the time of a
/// drain.
const CLOSE: Duration = Duration::from_secs(5);

/// The longest time that a leader waits until the standby took its answer.
const TAKEN: Duration = Duration::from_secs(5);

/// The server around the role: its stores and its clients.
pub(crate) trait Host: Stores {
    /// Serve the clients of `storages`, whose stores lead. The ports of the
    /// clients open once `opened` gives true. The call blocks.
    fn serve(
        &self,
        storages: &[Arc<NamedStorage>],
        opened: watch::Receiver<bool>,
    ) -> Result<Box<dyn Serving>, String>;
}

/// The clients of a server that leads.
pub(crate) trait Serving: Send {
    /// Close the ports of the clients and each connection. The calls that
    /// the server received end before that, within the time of a stop. The
    /// call blocks.
    fn stop(self: Box<Self>);

    /// Close the ports of the clients and each connection, as `stop` does,
    /// for a server that still leads. `Host::serve` can open them again.
    fn close(self: Box<Self>);
}

/// What a server does after its first decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decided {
    Leads,
    Follows,
    Waits,
}

/// A promotion that a person asks for.
struct Order {
    /// The person says that the leader is stopped.
    leader_is_stopped: bool,
    reply: oneshot::Sender<Result<Promoted, Refused>>,
}

/// A server that a person promoted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Promoted {
    pub(crate) term: u64,
    /// The last tid of each storage before the term.
    pub(crate) storages: Vec<(String, Tid)>,
}

/// Why a server does not take the lead: a stable code, and a text for a
/// person.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Refused {
    pub(crate) code: &'static str,
    pub(crate) text: String,
}

fn refused<T>(code: &'static str, text: impl Into<String>) -> Result<T, Refused> {
    let text = text.into();
    Err(Refused { code, text })
}

/// The clients of a server that leads. A leader that closed them has none.
type Clients = Option<Box<dyn Serving>>;

/// What tells if a standby can take the lead now.
#[derive(Default)]
struct Ready {
    /// The stream of each storage of a server that follows, else nothing.
    seats: Mutex<Vec<Arc<Seat>>>,
    /// What the Lease says, for a server with an election.
    lease: OnceLock<Arc<Named>>,
}

impl Ready {
    /// Take the streams of a server that follows. A server that stops to
    /// follow gives none.
    fn follows(&self, seats: &[Arc<Seat>]) {
        *self.seats.lock().unwrap_or_else(PoisonError::into_inner) = seats.to_vec();
    }
}

/// The way to promote a server.
#[derive(Clone)]
pub(crate) struct Promotions {
    orders: UnboundedSender<Order>,
    ready: Arc<Ready>,
}

impl Promotions {
    /// Tell if the server is a standby that can take the lead now. With an
    /// election, the Lease names it as in sync. Without one, its streams are
    /// live.
    pub(crate) fn can_take_over(&self) -> bool {
        let seats = self.ready.seats.lock();
        let seats = seats.unwrap_or_else(PoisonError::into_inner);
        let live = |seat: &Arc<Seat>| seat.stage() == Stage::Live;
        !seats.is_empty()
            && match self.ready.lease.get() {
                Some(named) => named.get(),
                None => seats.iter().all(live),
            }
    }

    /// Make the server lead, with the consent of its leader when that one
    /// answers. `leader_is_stopped` tells that a person looked at a leader
    /// that does not answer. The call returns once the server serves its
    /// clients. With an election, the Lease alone decides.
    pub(crate) async fn promote(&self, leader_is_stopped: bool) -> Result<Promoted, Refused> {
        if self.ready.lease.get().is_some() {
            let text = "the Lease decides who leads (--election), and not a person. To move the \
                        lead, delete the pod of the leader when the Lease names its standby as \
                        in sync";
            return refused("election", text);
        }
        let (reply, replied) = oneshot::channel();
        let order = Order {
            leader_is_stopped,
            reply,
        };
        let stops = || refused("stopping", "the server stops");
        if self.orders.send(order).is_err() {
            return stops();
        }
        replied.await.unwrap_or_else(|_| stops())
    }
}

/// What the peer said of one store.
#[derive(Clone, Debug)]
struct Answer {
    /// The code of the refusal: the role of the peer.
    role: String,
    identity: Option<Identity>,
    held: Held,
    last: Tid,
}

impl Answer {
    /// Tell if the peer changes its role or a store now. Its state then says
    /// nothing of what it does next.
    fn changes(&self) -> bool {
        self.role == STOPPING || self.role == OPENS
    }
}

/// The settings of a role.
pub(crate) struct Settings {
    /// The names of the storages, in their order.
    pub(crate) names: Vec<String>,
    /// The address of the peer, for the log.
    pub(crate) peer: String,
    /// The time that a leader waits for its standby before it goes alone.
    pub(crate) timeout: Duration,
    /// The time that the voted transactions have to end in a switchover.
    pub(crate) drain: Duration,
}

/// The role of a server with a peer.
pub(crate) struct Role {
    settings: Settings,
    dial: Dial,
    host: Arc<dyn Host>,
    port: Arc<Port>,
    runtime: Arc<dyn Runtime>,
    /// The thread of the opens, the closes and the writes of the role.
    pool: Pool,
    /// The threads of the standbys.
    follows: Pool,
    orders: UnboundedReceiver<Order>,
    stopping: Stopping,
    /// The first decision, or why the server cannot start.
    decided: watch::Sender<Option<Result<Decided, String>>>,
    /// The last text of `says` in the log.
    said: Option<String>,
    ready: Arc<Ready>,
    /// The election, until the role runs.
    elects: Option<Elects>,
}

/// What the role does next.
enum Next {
    /// Read the stores, and ask the peer.
    Ask,
    /// Lead with these stores. A promotion waits for the reply.
    Lead(Vec<Opened>, Option<(Order, Promoted)>),
    /// The server stops, with these open stores.
    End(Vec<Arc<NamedStorage>>),
}

/// Why a server stops to lead.
enum Leaves {
    /// The server stops.
    End,
    /// Another server leads, in this term.
    Replaced(u64),
    /// The standby took the lead, or a store takes no write.
    Given,
}

fn held(store: Option<&Standing>) -> Held {
    store.map_or_else(Held::default, Held::from)
}

/// The term of a promotion of the stores `own`, when the peer is silent.
fn next_term(own: &[Option<Standing>]) -> u64 {
    let storages = own.iter().map(|own| Storage {
        own: held(own.as_ref()),
        peer: None,
    });
    promotion_term(&storages.collect::<Vec<_>>())
}

/// Return the `hello` that asks the peer for the state of its storage
/// `name`. `own` is the store of this server.
fn question(name: &str, own: Option<&Standing>) -> Hello {
    let empty = Standing {
        identity: Identity::from_bytes([0; 16]),
        terms: Vec::new(),
        standby: None,
        solo: None,
        last: Tid::ZERO,
        folded: Tid::ZERO,
        watermark: Tid::ZERO,
    };
    Hello {
        standby: false,
        asks: true,
        ..hello(name.to_owned(), own.unwrap_or(&empty))
    }
}

impl Role {
    /// The blocking threads of a role for `storages` storages: its own one,
    /// the one of the steps of a leader, and those of the standbys.
    pub(crate) fn threads(storages: usize) -> usize {
        1 + Leading::THREADS + storages * Standby::THREADS
    }

    /// Return the role of the server `host`, and the way to promote it. `run`
    /// starts the role, and `stopping` ends it.
    pub(crate) fn new(
        settings: Settings,
        dial: Dial,
        host: Arc<dyn Host>,
        port: Arc<Port>,
        runtime: Arc<dyn Runtime>,
        stopping: Stopping,
    ) -> (Self, Promotions) {
        let threads = NonZeroUsize::new(settings.names.len() * Standby::THREADS);
        let (promotions, orders) = mpsc::unbounded_channel();
        let ready = Arc::new(Ready::default());
        let role = Self {
            settings,
            dial,
            host,
            port,
            runtime,
            pool: Pool::new(NonZeroUsize::MIN),
            follows: Pool::new(threads.unwrap_or(NonZeroUsize::MIN)),
            orders,
            stopping,
            decided: watch::Sender::new(None),
            said: None,
            ready: Arc::clone(&ready),
            elects: None,
        };
        let promotions = Promotions {
            orders: promotions,
            ready,
        };
        (role, promotions)
    }

    /// Let the Lease of `elects` decide who leads, and no person. The call
    /// comes before `run`.
    pub(crate) fn elects(&mut self, elects: Elects) {
        self.ready.lease.get_or_init(Arc::default);
        self.elects = Some(elects);
    }

    /// Return the first decision, once the role took it.
    pub(crate) fn decided(&self) -> watch::Receiver<Option<Result<Decided, String>>> {
        self.decided.subscribe()
    }

    /// Run the role until the server stops, or until its first step fails.
    /// Return the open stores. The clients and the streams ended then.
    pub(crate) async fn run(mut self) -> Vec<Arc<NamedStorage>> {
        let mut election = self.elects.take().map(|elects| {
            let named = Arc::clone(self.ready.lease.get_or_init(Arc::default));
            let runtime = Arc::clone(&self.runtime);
            Election::new(elects, self.settings.timeout, runtime, named)
        });
        let mut next = Next::Ask;
        loop {
            let election = election.as_mut();
            next = match next {
                Next::Ask => self.ask_and_decide(election).await,
                Next::Lead(opened, promoted) => self.lead(opened, promoted, election).await,
                Next::End(storages) => return storages,
            };
        }
    }

    /// Run `work` on the host on the thread of the role.
    async fn on_host<T: Send + 'static>(
        &self,
        work: impl FnOnce(&dyn Host) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let host = Arc::clone(&self.host);
        let done = self.pool.run(&*self.runtime, move || work(&*host)).await;
        done.unwrap_or_else(|| Err("the work on the stores panicked".to_owned()))
    }

    /// Record the first decision. The later ones change nothing.
    fn decides(&self, decided: Result<Decided, String>) {
        self.decided.send_if_modified(|first| {
            let changes = first.is_none();
            if changes {
                *first = Some(decided);
            }
            changes
        });
    }

    /// Take a step that failed for `reason`. The first one ends the server,
    /// and a later one starts again after a pause. The stores are closed.
    async fn failed(&mut self, reason: String) -> Next {
        if self.decided.borrow().is_none() {
            self.decides(Err(reason));
            return Next::End(Vec::new());
        }
        // A person can promote the peer during the pause. A store that no
        // read opens has no state, and the peer says what to do then.
        let _ = self.read().await;
        self.shows(&Shown::Stopped(reason.clone()));
        self.says(&format!("the server serves no client: {reason}"));
        let mut stopping = self.stopping.clone();
        tokio::select! {
            biased;
            () = stopping.wait() => Next::End(Vec::new()),
            () = self.runtime.sleep(ASK) => Next::Ask,
        }
    }

    fn shows(&self, shown: &Shown) {
        for n in 0..self.settings.names.len() {
            self.host.shows(n, shown.clone());
        }
    }

    /// Log `text`, unless it is the last one in the log.
    fn says(&mut self, text: &str) {
        if self.said.as_deref() != Some(text) {
            tracing::warn!(peer = self.settings.peer.as_str(), "{text}");
            self.said = Some(text.to_owned());
        }
    }

    /// Return the state of each closed store.
    async fn standings(&self) -> Result<Vec<Option<Standing>>, String> {
        let count = self.settings.names.len();
        self.on_host(move |host| (0..count).map(|n| host.standing(n)).collect())
            .await
    }

    /// Read the closed stores, and tell their state to the port. The server
    /// waits from now on. The step before can have written a term, so the
    /// port gives no state until the end of the read.
    async fn read(&self) -> Result<Vec<Option<Standing>>, String> {
        self.port.forgets();
        self.port.does(Doing::Waits);
        let own = self.standings().await?;
        for (n, standing) in own.iter().enumerate() {
            self.port.closed(n, standing.clone());
        }
        Ok(own)
    }

    /// Ask the peer for the state of each of its stores, as the server with
    /// the stores `own`. An error says why there is no answer.
    async fn ask(&self, own: &[Option<Standing>]) -> Vec<Result<Answer, String>> {
        let mut answers = Vec::with_capacity(own.len());
        for (name, own) in self.settings.names.iter().zip(own) {
            let stream = match (self.dial)().await {
                Ok(stream) => stream,
                Err(reason) => {
                    // The other storages have the same peer.
                    let rest = self.settings.names.len() - answers.len();
                    answers.extend(std::iter::repeat_n(Err(reason), rest));
                    return answers;
                }
            };
            let runtime = Arc::clone(&self.runtime);
            let started = Reader::start(stream, question(name, own.as_ref()), runtime);
            answers.push(tokio::select! {
                biased;
                started = started => started.and_then(|(_, _, welcome)| answer(welcome)),
                () = self.runtime.sleep(reader::TRY) => {
                    Err("the server does not answer in time".to_owned())
                }
            });
        }
        answers
    }

    /// Ask the peer, and return the step of `start::start` for the closed
    /// stores `own`. The text says why the peer gave no answer.
    async fn ask_step(&self, own: &[Option<Standing>]) -> (Start, Option<String>) {
        let answers = self.ask(own).await;
        // The peer is there. So also a server that never had a peer waits.
        if answers.iter().flatten().any(Answer::changes) {
            return (Start::Wait("the peer changes its role"), None);
        }
        let silent = answers
            .iter()
            .find_map(|answer| answer.as_ref().err().cloned());
        let peers = answers.into_iter().zip(self.port.heard());
        let peers: Vec<_> = peers
            .map(|(answer, heard)| answer.map(|answer| answer.held).ok().or(heard))
            .collect();
        (self.step(own, &peers), silent)
    }

    /// Return the step of the server with the closed stores `own`. When it
    /// is to lead, the port says so before the last question to the peer.
    async fn decide(&self, own: &[Option<Standing>]) -> (Start, Option<String>) {
        // The peer changes nothing for a server that follows.
        let step = self.step(own, &vec![None; own.len()]);
        if matches!(step, Start::Follow | Start::Copy) {
            return (step, None);
        }
        let (step, silent) = self.ask_step(own).await;
        if !matches!(step, Start::Lead { .. }) {
            return (step, silent);
        }
        self.port.does(Doing::Takes);
        let (step, silent) = self.ask_step(own).await;
        if !matches!(step, Start::Lead { .. }) {
            self.port.does(Doing::Waits);
        }
        (step, silent)
    }

    /// Read the closed stores, ask the peer, and do the step of
    /// `start::start`.
    async fn ask_and_decide(&mut self, election: Option<&mut Election>) -> Next {
        if self.stopping.is_set() {
            return Next::End(Vec::new());
        }
        let own = match self.read().await {
            Ok(own) => own,
            Err(reason) => return self.failed(reason).await,
        };
        if let Err(reason) = self.fits(&own) {
            return self.failed(reason).await;
        }
        if let Some(election) = election {
            return self.ask_the_lease(own, election).await;
        }
        let mut stopping = self.stopping.clone();
        let started = self.runtime.now();
        loop {
            let (step, silent) = tokio::select! {
                biased;
                () = stopping.wait() => return Next::End(Vec::new()),
                decided = self.decide(&own) => decided,
            };
            match step {
                Start::Lead { term } => return self.open_leader(&own, term).await,
                Start::Follow | Start::Return | Start::Copy => return self.follow(own, None).await,
                Start::Wait(reason) => {
                    let reason = match silent {
                        Some(why) => format!("{reason}: {why}"),
                        None => reason.to_owned(),
                    };
                    self.shows(&Shown::Waiting(reason.clone()));
                    self.says(&format!("the server waits, and serves no client: {reason}"));
                    if self.runtime.now().saturating_sub(started) >= PATIENCE {
                        self.decides(Ok(Decided::Waits));
                    }
                }
            }
            let order = tokio::select! {
                biased;
                () = stopping.wait() => return Next::End(Vec::new()),
                Some(order) = self.orders.recv() => order,
                () = self.port.news() => continue,
                () = self.runtime.sleep(ASK) => continue,
            };
            self.port.does(Doing::Takes);
            match self.can_lead(&order, &own, &[]).await {
                Ok(term) => {
                    if let Err(reason) = self.unchanged(&own).await {
                        let _ = order.reply.send(refused("failed", reason));
                        return Next::Ask;
                    }
                    let opened = own.iter().map(|_| None).collect();
                    return self.promote(Some(order), term, opened).await;
                }
                Err(refused) => {
                    self.port.does(Doing::Waits);
                    let _ = order.reply.send(Err(refused));
                }
            }
        }
    }

    /// Fail when a store is a standby and another one never was in a pair.
    /// They cannot have the same leader, so a person chose a wrong store.
    fn fits(&self, own: &[Option<Standing>]) -> Result<(), String> {
        let find = |of: fn(&Standing) -> bool| {
            let n = own.iter().position(|own| own.as_ref().is_some_and(of))?;
            Some(self.settings.names[n].as_str())
        };
        let standby = find(|own| own.standby.is_some());
        let single = find(|own| led(own) && own.terms.is_empty());
        let (Some(standby), Some(single)) = (standby, single) else {
            return Ok(());
        };
        Err(format!(
            "--peer: the store of the storage {standby} is a standby, and the store of the storage \
             {single} holds transactions and never had a peer: a server follows its peer with \
             every store, or with none"
        ))
    }

    /// Return the step of `start::start` for the stores `own` and the ones
    /// of the peer.
    fn step(&self, own: &[Option<Standing>], peers: &[Option<Held>]) -> Start {
        let both = own.iter().zip(peers);
        let storages = both.map(|(own, &peer)| Storage {
            own: held(own.as_ref()),
            peer,
        });
        start(&storages.collect::<Vec<_>>())
    }

    /// Fail when a store is not as `own` tells it: a person can move a store
    /// away while the server waits, and an open would then make an empty one.
    async fn unchanged(&self, own: &[Option<Standing>]) -> Result<(), String> {
        if self.standings().await? == own {
            return Ok(());
        }
        Err("a store changed while the server waited".to_owned())
    }

    /// Open the stores of a server that leads in `term`. `own` is what the
    /// role knows of them.
    async fn open_leader(&mut self, own: &[Option<Standing>], term: u64) -> Next {
        if let Err(reason) = self.unchanged(own).await {
            self.says(&reason);
            return Next::Ask;
        }
        let opened = own.iter().map(|_| None).collect();
        match self.open_all(opened, Opens::Leads { term }).await {
            Ok(opened) => Next::Lead(opened, None),
            Err(reason) => self.failed(reason).await,
        }
    }

    /// Open each store that `opened` does not hold open, as `how` says. When
    /// one does not open, close them all.
    async fn open_all(
        &self,
        opened: Vec<Option<Opened>>,
        how: Opens,
    ) -> Result<Vec<Opened>, String> {
        let runtime = Arc::clone(&self.runtime);
        let work = move |host: &dyn Host| {
            let mut all: Vec<Opened> = Vec::with_capacity(opened.len());
            let mut opened = opened.into_iter().enumerate();
            while let Some((n, open)) = opened.next() {
                match open.map_or_else(|| host.open(n, how), Ok) {
                    Ok(open) => all.push(open),
                    Err(reason) => {
                        let rest = opened.filter_map(|(_, open)| open);
                        for open in all.into_iter().chain(rest) {
                            open.close(&*runtime);
                        }
                        return Err(reason);
                    }
                }
            }
            Ok(all)
        };
        let all = self.on_host(work).await?;
        for (n, open) in all.iter().enumerate() {
            self.port.opened(n, open.storage().store());
        }
        Ok(all)
    }

    /// Follow the peer with each store, until a promotion or the stop. `own`
    /// are the closed stores. With an election, the Lease promotes.
    async fn follow(
        &mut self,
        own: Vec<Option<Standing>>,
        mut election: Option<&mut Election>,
    ) -> Next {
        let mut opened: Vec<Option<Opened>> = Vec::with_capacity(own.len());
        for (n, own) in own.iter().enumerate() {
            // The task of the storage opens a store that led, after an answer
            // of the peer.
            if own.as_ref().is_some_and(led) {
                let reason = "the server led before, and asks its peer how to follow";
                self.host.shows(n, Shown::Waiting(reason.to_owned()));
                opened.push(None);
                continue;
            }
            match self.on_host(move |host| host.open(n, Opens::Kept)).await {
                Ok(open) => {
                    self.port.opened(n, open.storage().store());
                    self.host.shows(n, Shown::Standby);
                    opened.push(Some(open));
                }
                Err(reason) => {
                    let opened = opened.into_iter().flatten().map(Opened::leads);
                    self.close_all(opened.collect(), None).await;
                    return self.failed(reason).await;
                }
            }
        }
        self.said = None;
        tracing::info!(
            peer = self.settings.peer.as_str(),
            "the server follows its peer, and serves no client"
        );
        self.port.does(Doing::Follows);
        self.decides(Ok(Decided::Follows));
        let (end, ending) = Stopping::new();
        let mut seats = Vec::with_capacity(opened.len());
        let mut tasks = Vec::with_capacity(opened.len());
        for (n, opened) in opened.into_iter().enumerate() {
            let seat = Seat::new();
            let standby = Standby {
                name: self.settings.names[n].clone(),
                n,
                peer: self.settings.peer.clone(),
                dial: Arc::clone(&self.dial),
                stores: Arc::clone(&self.host) as Arc<dyn Stores>,
                port: Arc::clone(&self.port),
                seat: Arc::clone(&seat),
                runtime: Arc::clone(&self.runtime),
                pool: self.follows.clone(),
                ending: ending.clone(),
            };
            let (ended, task) = oneshot::channel();
            self.runtime.spawn(Box::pin(async move {
                let _ = ended.send(standby.run(opened).await);
            }));
            seats.push(seat);
            tasks.push(task);
        }
        self.ready.follows(&seats);
        let (promoted, facts) = match election.as_deref_mut() {
            None => {
                let promoted = self.promoted(&seats).await;
                (promoted.map(|(order, term)| (Some(order), term)), None)
            }
            Some(election) => match self.elected(&seats, election).await {
                Some((term, facts)) => (Some((None, term)), Some(facts)),
                None => (None, None),
            },
        };
        self.ready.follows(&[]);
        let leads = async {
            end.send_replace(true);
            let mut opened = Vec::with_capacity(tasks.len());
            for task in tasks {
                opened.push(task.await.ok().flatten());
            }
            match promoted {
                Some((order, term)) => self.promote(order, term, opened).await,
                None => Next::End(opened.into_iter().flatten().map(Opened::leads).collect()),
            }
        };
        match election.zip(facts) {
            Some((election, facts)) => elected::leads(election, facts, leads).await,
            None => leads.await,
        }
    }

    /// Wait for a promotion that a server with the standbys `seats` can do.
    /// Return it with its term, or `None` when the server stops.
    async fn promoted(&mut self, seats: &[Arc<Seat>]) -> Option<(Order, u64)> {
        let mut stopping = self.stopping.clone();
        loop {
            let order = tokio::select! {
                biased;
                () = stopping.wait() => return None,
                Some(order) = self.orders.recv() => order,
            };
            self.port.does(Doing::Takes);
            let term = tokio::select! {
                biased;
                () = stopping.wait() => return None,
                term = self.follower_can_lead(&order, seats) => term,
            };
            match term {
                Ok(term) => return Some((order, term)),
                Err(refused) => {
                    self.port.does(Doing::Follows);
                    let _ = order.reply.send(Err(refused));
                }
            }
        }
    }

    /// Refuse a switchover while the store of a storage did not end the pack
    /// of its leader. The server would lead with a lower pack watermark, and
    /// its old leader would take a new copy. The standby cannot know if the
    /// pack of the leader ended, so the text names both cases.
    async fn packed(&self) -> Result<(), Refused> {
        let port = Arc::clone(&self.port);
        let count = self.settings.names.len();
        // The end of a share of a store can close it, so a thread looks.
        let missed =
            self.on_host(move |_| Ok((0..count).find_map(|n| Some((n, port.missed_pack(n)?)))));
        match missed.await {
            Ok(None) => Ok(()),
            Ok(Some((n, tid))) => refused(
                "not_packed",
                format!(
                    "the standby did not end the pack of its leader at {} for the storage {}: run \
                     the command again after it. When the pack of the leader stopped before its \
                     end, pack the storage again first",
                    tid.repr(),
                    self.settings.names[n]
                ),
            ),
            Err(text) => refused("busy", text),
        }
    }

    /// Return the term in which a server that follows can lead for `order`.
    /// A switchover, with the word of the leader, waits for no pack: it is
    /// refused. A promotion after the loss of the leader looks at no pack.
    async fn follower_can_lead(&self, order: &Order, seats: &[Arc<Seat>]) -> Result<u64, Refused> {
        let live = seats.iter().all(|seat| seat.stage() == Stage::Live);
        // A stream of a host that is gone can stay live for a moment. So with
        // the word of a person, only a new connection counts.
        if !live || order.leader_is_stopped {
            return self.can_lead(order, &self.own().await?, seats).await;
        }
        self.packed().await?;
        for seat in seats {
            seat.asks_lead();
        }
        let mut last = Vec::with_capacity(seats.len());
        for (seat, name) in seats.iter().zip(&self.settings.names) {
            match seat.word().await {
                Ok(Word::Yours(tid)) => last.push(tid),
                Ok(Word::Stays(reason)) => {
                    return refused(
                        "leader_stays",
                        format!("the leader keeps the lead: {reason}"),
                    );
                }
                Err(reason) => {
                    return refused(
                        "no_answer",
                        format!(
                            "the leader did not answer for the storage {name}: {reason}. It can \
                             have given the lead away: run the command again"
                        ),
                    );
                }
            }
        }
        let own = self.own().await?;
        for ((own, last), name) in own.iter().zip(last).zip(&self.settings.names) {
            if own.as_ref().is_none_or(|own| own.last != last) {
                return refused(
                    "behind",
                    format!(
                        "the store of the storage {name} does not end at the last transaction of \
                         its leader, {}",
                        last.repr()
                    ),
                );
            }
        }
        Ok(next_term(&own))
    }

    /// Return the state of each store, open or closed.
    async fn own(&self) -> Result<Vec<Option<Standing>>, Refused> {
        let port = Arc::clone(&self.port);
        let count = self.settings.names.len();
        let own = self.on_host(move |_| (0..count).map(|n| port.own(n)).collect());
        own.await.or_else(|text| refused("busy", text))
    }

    /// Return the term in which a server can lead for `order` with the
    /// stores `own`, when its leader does not give the lead away. `seats` are
    /// those of a server that follows. The port says already that the server
    /// takes the lead.
    async fn can_lead(
        &self,
        order: &Order,
        own: &[Option<Standing>],
        seats: &[Arc<Seat>],
    ) -> Result<u64, Refused> {
        let names = &self.settings.names;
        for (own, name) in own.iter().zip(names) {
            if own.as_ref().and_then(|own| own.standby) == Some(Row::Copying) {
                return refused(
                    "not_whole",
                    format!(
                        "the store of the storage {name} does not hold each write of its leader: \
                         its copy or its catch-up did not end"
                    ),
                );
            }
        }
        let answers = self.ask(own).await;
        if let Some(Err(why)) = answers.first()
            && answers.iter().all(Result::is_err)
        {
            if !order.leader_is_stopped {
                return refused("no_answer", self.no_answer(why, own, seats));
            }
            tracing::warn!(
                peer = self.settings.peer.as_str(),
                "a person says that the leader is stopped, and the peer does not answer: {why}"
            );
            return Ok(next_term(own));
        }
        let mut storages = Vec::with_capacity(own.len());
        for (n, answer) in answers.into_iter().enumerate() {
            let own = own[n].as_ref();
            let answer = answer.or_else(|why| {
                let peer = &self.settings.peer;
                let name = &names[n];
                let text = format!("the peer {peer} does not answer for the storage {name}: {why}");
                refused("no_answer", text)
            })?;
            self.other_can_lead(&names[n], own, &answer, seats.get(n))?;
            storages.push(Storage {
                own: held(own),
                peer: Some(answer.held),
            });
        }
        Ok(promotion_term(&storages))
    }

    /// Refuse a promotion of the storage `name` with the store `own` when the
    /// peer leads it, or when the peer is the better one to lead.
    fn other_can_lead(
        &self,
        name: &str,
        own: Option<&Standing>,
        answer: &Answer,
        seat: Option<&Arc<Seat>>,
    ) -> Result<(), Refused> {
        let peer = &self.settings.peer;
        if answer.role == OPENS {
            let text = format!(
                "the peer {peer} answers, and gives no state of its store of the storage {name}: \
                 it opens or closes the store, or it cannot open it. Run the command again. When \
                 the answer stays the same, stop that server, then run the command with \
                 --leader-is-stopped"
            );
            return refused("leader_answers", text);
        }
        if answer.changes() {
            let text =
                format!("the peer {peer} answers, and changes its role now: run the command again");
            return refused("leader_answers", text);
        }
        if answer.role == LEADS {
            let why = match seat.map(|seat| seat.stage()) {
                Some(Stage::Live) => {
                    let text = format!(
                        "the leader {peer} answers: run the command without --leader-is-stopped, \
                         and it gives the lead away without a loss"
                    );
                    return refused("leader_answers", text);
                }
                Some(Stage::Apart(reason)) => reason,
                Some(Stage::Reads) => "the copy or the catch-up did not end".to_owned(),
                None => "the server did not follow it yet".to_owned(),
            };
            let text = format!(
                "the leader {peer} answers, and the storage {name} is not in sync with it: {why}"
            );
            return refused("not_in_sync", text);
        }
        let last = own.map_or(Tid::ZERO, |own| own.last);
        let same = own.is_some_and(|own| answer.identity == Some(own.identity));
        if last != Tid::ZERO && answer.last != Tid::ZERO && !same {
            let text = format!("the peer {peer} has another store in the storage {name}");
            return refused("identity", text);
        }
        if answer.last > last || answer.held.term > held(own).term {
            return refused(
                "behind",
                format!(
                    "the server {peer} does not lead, and its store of the storage {name} is \
                     later: it ends at {} in the term {}, and the store of this server at {} in \
                     the term {}. Promote that server. When it cannot lead, stop it, then run \
                     the command with --leader-is-stopped: its later commits do not come over",
                    answer.last.repr(),
                    answer.held.term,
                    last.repr(),
                    held(own).term
                ),
            );
        }
        Ok(())
    }

    /// Return the text for a person whose leader does not answer.
    fn no_answer(&self, why: &str, own: &[Option<Standing>], seats: &[Arc<Seat>]) -> String {
        let mut text = format!(
            "the peer {} does not answer: {why}. It can have gone on alone, and only that server \
             then has the commits after the last contact.",
            self.settings.peer
        );
        let now = self.runtime.now();
        for (n, name) in self.settings.names.iter().enumerate() {
            let last = own[n].as_ref().map_or(Tid::ZERO, |own| own.last).repr();
            let contact = match seats.get(n).and_then(|seat| seat.contact()) {
                Some(at) => format!("{} seconds ago", now.saturating_sub(at).as_secs()),
                None => "none since the start of this server".to_owned(),
            };
            // A write to a string does not fail.
            let _ = write!(
                text,
                " Storage {name}: last contact {contact}, last tid {last}."
            );
        }
        text.push_str(
            " Look at that server. When it is stopped, run the command with --leader-is-stopped: \
             its later commits do not come over",
        );
        text
    }

    /// Start the term `term` in each store, then lead. `opened` holds the
    /// open ones. The port still says that the server takes the lead. A
    /// crash in the middle leaves the term in some of the stores. The next
    /// promotion then starts a higher one in all. The Lease gives the same
    /// term again. `order` is the one of the person, if any.
    async fn promote(
        &mut self,
        order: Option<Order>,
        term: u64,
        opened: Vec<Option<Opened>>,
    ) -> Next {
        let names = self.settings.names.clone();
        let runtime = Arc::clone(&self.runtime);
        let done = match self.open_all(opened, Opens::Kept).await {
            Ok(opened) => {
                let work = move |_: &dyn Host| {
                    let mut storages = Vec::with_capacity(opened.len());
                    for (open, name) in opened.iter().zip(names) {
                        let store = open.storage().store();
                        let last = store.terms().last().copied();
                        let started = match last.filter(|last| last.term == term) {
                            Some(started) => Ok(started),
                            None => store.promote_alone(term),
                        };
                        match started {
                            Ok(started) => {
                                looks_again(&name, store);
                                storages.push((name, started.before));
                            }
                            Err(error) => {
                                for open in opened {
                                    open.close(&*runtime);
                                }
                                return Err(format!("storage {name}: {error}"));
                            }
                        }
                    }
                    Ok((opened, Promoted { term, storages }))
                };
                self.on_host(work).await
            }
            Err(reason) => Err(reason),
        };
        match done {
            Ok((opened, promoted)) => {
                let who = if order.is_some() {
                    "a person"
                } else {
                    "the Lease"
                };
                tracing::warn!(
                    term,
                    "{who} promoted the server: it leads, and acknowledges alone until a standby \
                     is in sync"
                );
                Next::Lead(opened, order.map(|order| (order, promoted)))
            }
            Err(reason) => {
                if let Some(order) = order {
                    let _ = order.reply.send(refused("failed", reason.clone()));
                }
                self.failed(reason).await
            }
        }
    }

    /// Serve the clients with the stores of `opened` until another server
    /// leads or the server stops. With an election, the rules of the Lease
    /// take the steps between the standby and the row `solo`.
    async fn lead(
        &mut self,
        opened: Vec<Opened>,
        promoted: Option<(Order, Promoted)>,
        election: Option<&mut Election>,
    ) -> Next {
        let changed = Arc::new(Notify::new());
        let storages: Vec<_> = opened.into_iter().map(Opened::leads).collect();
        for storage in &storages {
            storage.leads(Arc::clone(&self.runtime), Arc::clone(&changed));
        }
        let timeout = self.settings.timeout;
        let leading = Leading::new(&storages, timeout, Arc::clone(&self.runtime), changed);
        let (end, ending) = Stopping::new();
        let leader = Arc::new(Leader::new(&storages, ending.clone()));
        let (served, gate) = (storages.clone(), leading.opened());
        // A store with the row `solo` is alone from its open on. The Lease
        // can name a standby, so nothing goes out before its rules say so.
        let waits = if election.is_some() && leading.alone() {
            leading.waits_again().await
        } else {
            Ok(())
        };
        let serving = match waits {
            Ok(()) => self.on_host(move |host| host.serve(&served, gate)).await,
            Err(reason) => Err(reason),
        };
        let serving = match serving {
            Ok(serving) => serving,
            Err(reason) => {
                if let Some((order, _)) = promoted {
                    let text = format!("the server has the new term, and cannot serve: {reason}");
                    let _ = order.reply.send(refused("failed", text));
                }
                if let Some(election) = election {
                    election.rests();
                }
                self.close_all(storages, None).await;
                return self.failed(reason).await;
            }
        };
        let mut serving = Some(serving);
        self.said = None;
        if election.is_none() {
            self.runtime
                .spawn(Box::pin(Arc::clone(&leading).drive(ending)));
        }
        self.port.does(Doing::Leads(Arc::clone(&leader)));
        self.decides(Ok(Decided::Leads));
        if let Some((order, promoted)) = promoted {
            // The row `solo` opens the ports at once.
            let mut opened = leading.opened();
            tokio::select! {
                biased;
                _ = opened.wait_for(|opened| *opened) => {}
                () = self.runtime.sleep(TAKEN) => {}
            }
            let _ = order.reply.send(Ok(promoted));
        }
        let leaves = match election {
            None => self.leads(&storages, &leading, &leader).await,
            Some(election) => {
                self.leads_by_lease(&storages, &leading, &mut serving, election)
                    .await
            }
        };
        match leaves {
            Leaves::End => {
                // The standby confirms the last commits of the clients, so
                // the streams end after the clients.
                let stop = move |_: &dyn Host| {
                    if let Some(serving) = serving {
                        serving.stop();
                    }
                    Ok(())
                };
                let _ = self.on_host(stop).await;
                self.port.does(Doing::Stops);
                end.send_replace(true);
                return Next::End(storages);
            }
            Leaves::Given => {
                // The standby closes its connections once it has each answer.
                let taken = self.runtime.now() + TAKEN;
                while !leading.left() && self.runtime.now() < taken {
                    self.runtime.sleep(LOOK).await;
                }
            }
            Leaves::Replaced(term) => {
                tracing::error!(
                    peer = self.settings.peer.as_str(),
                    term,
                    "another server leads in a higher term: this server closes its clients, and \
                     asks its peer how to follow"
                );
                self.port.does(Doing::Stops);
                // The server must not go alone now: a commit that waits has
                // no reply, and gets none.
                leading.gives(true);
                let _ = self.quiet(&storages, Duration::ZERO).await;
            }
        }
        let reason = "the server stopped to lead, and asks its peer what to do";
        self.shows(&Shown::Waiting(reason.to_owned()));
        self.close_all(storages, Some((serving, end))).await;
        Next::Ask
    }

    /// Close the stores of `storages`. With `serving`, stop to serve the
    /// clients and then to give the streams first.
    async fn close_all(
        &self,
        storages: Vec<Arc<NamedStorage>>,
        serving: Option<(Clients, watch::Sender<bool>)>,
    ) {
        let runtime = Arc::clone(&self.runtime);
        let work = move |_: &dyn Host| {
            if let Some((serving, streams)) = serving {
                if let Some(serving) = serving {
                    serving.stop();
                }
                streams.send_replace(true);
            }
            for storage in storages {
                close(storage, &*runtime);
            }
            Ok(())
        };
        // A close that panics ends only its thread.
        let _ = self.on_host(work).await;
    }

    /// Watch the peer and the standby of a server that leads. Return why it
    /// leads no more.
    async fn leads(
        &mut self,
        storages: &[Arc<NamedStorage>],
        leading: &Leading,
        leader: &Arc<Leader>,
    ) -> Leaves {
        let mut stopping = self.stopping.clone();
        let mut asked = self.runtime.now();
        loop {
            let order = tokio::select! {
                biased;
                () = stopping.wait() => return Leaves::End,
                Some(order) = self.orders.recv() => Some(order),
                () = self.runtime.sleep(LOOK) => None,
            };
            if let Some(order) = order {
                let _ = order
                    .reply
                    .send(refused("leads", "the server leads already"));
            }
            if let Some(term) = self.port.replaced() {
                return Leaves::Replaced(term);
            }
            if leading.wants_lead() && self.hand_over(storages, leading, leader).await {
                return Leaves::Given;
            }
            if !leading.connected() && self.runtime.now().saturating_sub(asked) >= ASK {
                let higher = tokio::select! {
                    biased;
                    () = stopping.wait() => return Leaves::End,
                    higher = self.higher_term(storages) => higher,
                };
                if let Some(term) = higher {
                    return Leaves::Replaced(term);
                }
                asked = self.runtime.now();
            }
        }
    }

    /// Ask the peer of a server that leads. Return its term when it is above
    /// the one of the same store of this server.
    async fn higher_term(&mut self, storages: &[Arc<NamedStorage>]) -> Option<u64> {
        let stores: Vec<_> = storages.iter().map(|s| Arc::clone(s.store())).collect();
        let own = self.on_host(move |_| {
            let own = stores.iter().map(|store| Some(standing(store)));
            Ok(own.collect::<Vec<_>>())
        });
        let own = own.await.ok()?;
        let answers = self.ask(&own).await;
        for (own, answer) in own.iter().flatten().zip(answers) {
            let Ok(answer) = answer else {
                continue;
            };
            if answer.identity != Some(own.identity) {
                continue;
            }
            let term = last_term(&own.terms);
            if answer.held.term > term {
                return Some(answer.held.term);
            }
            if answer.role == LEADS && answer.held.term == term {
                self.says(
                    "the peer leads too, in the same term: stop one of the two servers, and look \
                     which commits it alone holds",
                );
            }
        }
        None
    }

    /// Give the lead to the standby that asks for it. Return false when this
    /// server keeps the lead.
    async fn hand_over(
        &self,
        storages: &[Arc<NamedStorage>],
        leading: &Leading,
        leader: &Arc<Leader>,
    ) -> bool {
        tracing::warn!("the standby asks for the lead: the server ends the work of its clients");
        let drained = (storages.iter()).find(|storage| !storage.maintenance().serves());
        let packs = storages.iter().find_map(|storage| {
            let why = open_pack(storage.store())?;
            Some(format!("storage {}: {why}", storage.name()))
        });
        let given = if let Some(storage) = drained {
            let name = storage.name();
            let text = format!("the storage {name} is in maintenance mode: resume it first");
            Err(Kept::Leads(text))
        } else if let Some(text) = packs {
            Err(Kept::Leads(text))
        } else if leading.solo() != Solo::No || !leading.in_sync() {
            Err(Kept::Leads("the standby is not in sync".to_owned()))
        } else {
            self.port.does(Doing::Stops);
            leading.gives(true);
            let given = match self.quiet(storages, self.settings.drain).await {
                Ok(()) => leading.give_away().await,
                Err(reason) => Err(Kept::Leads(reason)),
            };
            if matches!(given, Err(Kept::Leads(_))) {
                for storage in storages {
                    storage.maintenance().keep();
                }
                leading.gives(false);
                self.port.does(Doing::Leads(Arc::clone(leader)));
            }
            given
        };
        match given {
            Ok(last) => {
                tracing::warn!("the server is a standby now, and gives the lead away");
                leading.answer(|n| Word::Yours(last[n]));
                true
            }
            Err(Kept::Leads(reason)) => {
                tracing::error!("the server keeps the lead: {reason}");
                leading.answer(|_| Word::Stays(reason.clone()));
                false
            }
            Err(Kept::Halted(reason)) => {
                tracing::error!(
                    "the server cannot give the lead away, and leads no more: {reason}"
                );
                leading.answer(|_| Word::Stays(reason.clone()));
                true
            }
        }
    }

    /// End the work of the clients of `storages`: take no new transaction,
    /// let the voted ones end for `timeout`, and close the connections. The
    /// stop of the server ends the call.
    async fn quiet(&self, storages: &[Arc<NamedStorage>], timeout: Duration) -> Result<(), String> {
        let now = self.runtime.now();
        // All enter at once, so one deadline holds for all of them.
        let enter = |storage: &Arc<NamedStorage>| storage.maintenance().give(now, timeout);
        let drains: Vec<_> = storages.iter().map(enter).collect();
        // `stopping` below tells the stop.
        let (_never, mut never) = watch::channel(false);
        let settle = async {
            for (storage, drain) in storages.iter().zip(&drains) {
                let store = Arc::downgrade(storage.store());
                let (pool, runtime) = (&self.follows, &*self.runtime);
                let maintenance = storage.maintenance();
                let settled = maintenance.settle(drain, &store, pool, runtime, &mut never);
                if let Err(why) = settled.await {
                    return Err(format!("storage {}: {why:?}", storage.name()));
                }
            }
            Ok(())
        };
        let mut stopping = self.stopping.clone();
        tokio::select! {
            biased;
            settled = settle => settled,
            () = stopping.wait() => Err("the server stops".to_owned()),
            () = self.runtime.sleep(timeout + CLOSE) => {
                Err("the transactions of the clients did not end in time".to_owned())
            }
        }
    }
}

/// Make the follower of the vectors look at each text of the store of the
/// storage `name` again. The leader before can have written vectors that this
/// store lacks. A failure does not stop the promotion: only a vector of an
/// old text stays missing.
fn looks_again(name: &str, store: &Store) {
    if let Err(error) = zoe_vectors::follower::look_again(store) {
        tracing::error!(
            storage = name,
            "the vectors that the store lacks stay missing: {error}"
        );
    }
}

/// Read the answer of the peer from its `welcome`.
fn answer(welcome: Welcome) -> Result<Answer, String> {
    let Follows::Refused(refusal) = welcome.follows else {
        return Err("the server gives a stream to a server that only asks".to_owned());
    };
    if ![LEADS, STANDBY, WAITING, STOPPING, OPENS].contains(&refusal.code.as_str()) {
        return Err(refusal.text);
    }
    Ok(Answer {
        role: refusal.code,
        identity: welcome.identity,
        held: Held {
            term: last_term(&welcome.terms),
            holds: welcome.last != Tid::ZERO,
            standby: welcome.standby,
        },
        last: welcome.last,
    })
}

#[cfg(test)]
mod tests {
    mod elected;

    use std::path::Path;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    use tokio::task::JoinHandle;
    use zoe_client::runtime::Stream;
    use zoe_core::testing::{commit, new_oid};
    use zoe_core::vfs::MemVfs;
    use zoe_core::{Options, SystemClock, Term};

    use super::super::leader::{Security, serve};
    use super::*;
    use crate::protocol::Queues;
    use crate::protocol::newcomer::Newcomers;
    use crate::protocol::testing::Clock;
    use crate::runtime::BoxFuture;

    /// The step of the clock while a silent peer changes nothing.
    const STEP: Duration = Duration::from_millis(100);

    /// The step of the clock of the other waits. It is about the real time,
    /// so that no slow thread makes a peer silent.
    const REAL: Duration = Duration::from_millis(10);

    /// A server with one store in memory, and with no client.
    struct Memory {
        vfs: MemVfs,
        /// The number of opens that failed. With it, no open works.
        fails: Option<Arc<AtomicUsize>>,
    }

    impl From<MemVfs> for Memory {
        fn from(vfs: MemVfs) -> Self {
            Self { vfs, fails: None }
        }
    }

    impl Memory {
        fn options() -> Options {
            Options {
                await_standby: true,
                open_standby: true,
                ..Options::default()
            }
        }
    }

    impl Stores for Memory {
        fn standing(&self, _: usize) -> Result<Option<Standing>, String> {
            let standing = Store::standing_in(self.vfs.clone(), &Self::options());
            standing.map(Some).map_err(|error| error.to_string())
        }

        fn cut(&self, _: usize, _: Tid, _: &[Term]) -> Result<(), String> {
            Err("no cut".to_owned())
        }

        fn open(&self, _: usize, _: Opens) -> Result<Opened, String> {
            if let Some(fails) = &self.fails {
                fails.fetch_add(1, SeqCst);
                return Err("the store does not open".to_owned());
            }
            let store = Store::open_full(self.vfs.clone(), SystemClock, Self::options());
            let store = Arc::new(store.map_err(|error| error.to_string())?);
            let storage = NamedStorage::new("1", Path::new("store"), store, Queues::DEFAULT);
            Ok(Opened::new(storage, None))
        }

        fn shows(&self, _: usize, _: Shown) {}
    }

    impl Host for Memory {
        fn serve(
            &self,
            _: &[Arc<NamedStorage>],
            _: watch::Receiver<bool>,
        ) -> Result<Box<dyn Serving>, String> {
            Ok(Box::new(NoClients))
        }
    }

    struct NoClients;

    impl Serving for NoClients {
        fn stop(self: Box<Self>) {}

        fn close(self: Box<Self>) {}
    }

    /// The code that a reader of `port` gets now.
    fn code(port: &Port) -> &'static str {
        port.doing().refuses().0
    }

    /// Return a copy of the store in `vfs` after `change`.
    fn changed(vfs: &MemVfs, change: impl FnOnce(&Store)) -> MemVfs {
        let copy = vfs.durable_copy();
        let store = Store::open_full(copy.clone(), SystemClock, Options::default()).unwrap();
        change(&store);
        drop(store);
        copy
    }

    /// Return a store with one transaction that never had a peer.
    fn single() -> MemVfs {
        changed(&MemVfs::new(), |store| {
            commit(store, new_oid(store), Tid::ZERO, b"data");
        })
    }

    /// Return the stores of the leader of the term 1 and of its standby.
    fn pair() -> (MemVfs, MemVfs) {
        let leader = changed(&single(), |store| {
            store.promote(1).unwrap();
        });
        let standby = changed(&leader, |store| {
            let (identity, terms) = (store.identity(), store.terms());
            store.set_standby(Row::Complete, identity, &terms).unwrap();
        });
        (leader, standby)
    }

    fn port() -> Arc<Port> {
        Port::new(["1".to_owned()])
    }

    /// Return the port of a peer that the test plays. It has the store in
    /// `vfs`.
    fn played(vfs: MemVfs, doing: Doing) -> Arc<Port> {
        let port = port();
        port.closed(0, Memory::from(vfs).standing(0).unwrap());
        port.does(doing);
        port
    }

    /// A server whose role runs.
    struct Server {
        clock: Clock,
        port: Arc<Port>,
        promotions: Promotions,
        decided: watch::Receiver<Option<Result<Decided, String>>>,
        /// What the port of the server said at each connection to the peer.
        said: Arc<Mutex<Vec<&'static str>>>,
        stop: watch::Sender<bool>,
        task: JoinHandle<Vec<Arc<NamedStorage>>>,
    }

    impl Server {
        /// Start the server with the store of `host`. `before` runs before
        /// each connection to `peer`, with what the port of the server says.
        fn start(
            clock: &Clock,
            host: impl Into<Memory>,
            port: Arc<Port>,
            peer: Arc<Port>,
            before: impl Fn(&str) + Send + Sync + 'static,
        ) -> Self {
            let said = Arc::new(Mutex::new(Vec::new()));
            let dial = {
                let (clock, port, said) = (clock.clone(), Arc::clone(&port), Arc::clone(&said));
                move || {
                    let says = code(&port);
                    said.lock().unwrap().push(says);
                    before(says);
                    let (near, far) = tokio::io::duplex(1 << 16);
                    let (_, stopping) = Stopping::new();
                    let newcomers = Arc::new(Newcomers::default());
                    tokio::spawn(serve(
                        far,
                        "the server".to_owned(),
                        Security::Plain,
                        Arc::clone(&peer),
                        newcomers.accept(clock.now(), stopping.clone()),
                        stopping,
                        Arc::new(clock.clone()),
                    ));
                    let near: Box<dyn Stream> = Box::new(near);
                    let connected: BoxFuture<_> = Box::pin(async { Ok(near) });
                    connected
                }
            };
            let settings = Settings {
                names: vec!["1".to_owned()],
                peer: "the peer".to_owned(),
                timeout: Duration::from_secs(5),
                drain: Duration::from_secs(5),
            };
            let (stop, stopping) = Stopping::new();
            let (role, promotions) = Role::new(
                settings,
                Arc::new(dial),
                Arc::new(host.into()),
                Arc::clone(&port),
                Arc::new(clock.clone()),
                stopping,
            );
            Self {
                clock: clock.clone(),
                port,
                promotions,
                decided: role.decided(),
                said,
                stop,
                task: tokio::spawn(role.run()),
            }
        }

        /// Return the first decision of the server.
        async fn decided(&mut self) -> Decided {
            let decided = self.decided.wait_for(Option::is_some);
            let decided = self.clock.pass(STEP, decided).await.unwrap();
            decided.clone().unwrap().unwrap()
        }

        /// Wait until the port of the server says `wanted`.
        async fn until(&self, wanted: &str) {
            let says = async {
                while code(&self.port) != wanted {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            self.clock.pass(REAL, says).await;
        }

        /// Promote the server. The person says that the leader is stopped.
        async fn promote(&self) -> Result<Promoted, Refused> {
            self.clock.pass(REAL, self.promotions.promote(true)).await
        }

        async fn stop(self) {
            self.stop.send(true).unwrap();
            self.clock.pass(STEP, self.task).await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_server_waits_while_its_peer_takes_the_lead() {
        // The state of the peer alone would make the server lead.
        let (leader, standby) = pair();
        let peer = played(standby, Doing::Takes);
        let clock = Clock::new();
        let mut server = Server::start(&clock, leader, port(), Arc::clone(&peer), |_| {});
        assert_eq!(server.decided().await, Decided::Waits);
        assert_eq!(code(&server.port), WAITING);
        // The promotion of the peer failed.
        peer.does(Doing::Follows);
        server.until(LEADS).await;
        server.stop().await;
    }

    #[tokio::test]
    async fn a_server_asks_again_after_it_said_that_it_takes_the_lead() {
        let (leader, standby) = pair();
        let peer = played(standby, Doing::Follows);
        let clock = Clock::new();
        let once = AtomicBool::new(false);
        let before = {
            let peer = Arc::clone(&peer);
            move |says: &str| {
                // The first answer makes the server lead. A person promotes
                // the peer after it.
                if says == STOPPING && !once.swap(true, SeqCst) {
                    peer.does(Doing::Takes);
                }
            }
        };
        let mut server = Server::start(&clock, leader, port(), Arc::clone(&peer), before);
        assert_eq!(server.decided().await, Decided::Waits);
        assert!(server.said.lock().unwrap().contains(&STOPPING));
        assert_eq!(code(&server.port), WAITING);
        peer.does(Doing::Follows);
        server.until(LEADS).await;
        server.stop().await;
    }

    #[tokio::test]
    async fn two_servers_that_ask_each_other_come_to_a_decision() {
        // The second server has the store of before the first term.
        let old = single();
        let leader = changed(&old, |store| {
            store.promote(1).unwrap();
        });
        let (clock, ports) = (Clock::new(), [port(), port()]);
        let [one, two] = &ports;
        let mut first = Server::start(&clock, leader, Arc::clone(one), Arc::clone(two), |_| {});
        let mut second = Server::start(&clock, old, Arc::clone(two), Arc::clone(one), |_| {});
        first.until(LEADS).await;
        second.until(STANDBY).await;
        assert_ne!(first.decided().await, Decided::Follows);
        assert_ne!(second.decided().await, Decided::Leads);
        second.stop().await;
        first.stop().await;
    }

    #[tokio::test]
    async fn a_promotion_says_so_before_it_asks_the_peer() {
        let (_, standby) = pair();
        let peer = played(standby.durable_copy(), Doing::Takes);
        let clock = Clock::new();
        let mut server = Server::start(&clock, standby, port(), Arc::clone(&peer), |_| {});
        assert_eq!(server.decided().await, Decided::Follows);
        server.said.lock().unwrap().clear();
        assert_eq!(server.promote().await.unwrap_err().code, "leader_answers");
        assert!(server.said.lock().unwrap().contains(&STOPPING));
        assert_eq!(code(&server.port), STANDBY, "the server follows again");
        // The peer went back too.
        peer.does(Doing::Follows);
        assert_eq!(server.promote().await.unwrap().term, 2);
        assert_eq!(code(&server.port), LEADS);
        server.stop().await;
    }

    #[tokio::test]
    async fn of_two_promotions_at_the_same_time_at_most_one_wins() {
        let (_, standby) = pair();
        let (clock, ports) = (Clock::new(), [port(), port()]);
        let [one, two] = &ports;
        let copy = standby.durable_copy();
        let mut first = Server::start(&clock, standby, Arc::clone(one), Arc::clone(two), |_| {});
        let mut second = Server::start(&clock, copy, Arc::clone(two), Arc::clone(one), |_| {});
        assert_eq!(first.decided().await, Decided::Follows);
        assert_eq!(second.decided().await, Decided::Follows);
        for _ in 0..10 {
            let both = async {
                tokio::join!(
                    first.promotions.promote(true),
                    second.promotions.promote(true)
                )
            };
            let (one, two) = clock.pass(REAL, both).await;
            assert!(one.is_err() || two.is_err(), "both servers lead");
            if one.is_ok() || two.is_ok() {
                break;
            }
        }
        let leads = [&first, &second].map(|server| code(&server.port) == LEADS);
        assert_ne!(leads, [true, true]);
        if leads == [false, false] {
            // One person alone gets the lead.
            assert_eq!(first.promote().await.unwrap().term, 2);
        }
        second.stop().await;
        first.stop().await;
    }

    #[tokio::test]
    async fn a_server_whose_store_does_not_open_stops_no_promotion() {
        let (leader, standby) = pair();
        let (clock, ports) = (Clock::new(), [port(), port()]);
        let [one, two] = &ports;
        let fails = Arc::new(AtomicUsize::new(0));
        let broken = Memory {
            vfs: leader,
            fails: Some(Arc::clone(&fails)),
        };
        // The peer gives no state before it starts, so the server waits.
        let mut first = Server::start(&clock, broken, Arc::clone(one), Arc::clone(two), |_| {});
        assert_eq!(first.decided().await, Decided::Waits);
        let mut second = Server::start(&clock, standby, Arc::clone(two), Arc::clone(one), |_| {});
        assert_eq!(second.decided().await, Decided::Follows);
        let failed = async {
            while fails.load(SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        clock.pass(REAL, failed).await;
        let mut tries = 1;
        let promoted = loop {
            match second.promote().await {
                Ok(promoted) => break promoted,
                // The server asks and tries to lead for a moment.
                Err(refused) => assert_eq!(refused.code, "leader_answers"),
            }
            assert!(tries < 5, "the server stops each promotion of its peer");
            tries += 1;
            clock.pass(REAL, clock.sleep(ASK / 4)).await;
        };
        assert_eq!(promoted.term, 2);
        second.stop().await;
        first.stop().await;
    }
}
