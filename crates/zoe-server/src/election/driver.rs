//! The loop around the rules, for the role of a server
//! (`replication::role`): it reads the time, sends each request for the
//! Lease, and gives the orders one by one.
//!
//! The role owns one [`Election`] and calls it in each state:
//!
//! - [`Election::next`] waits for the next order. The role does it, then
//!   calls again.
//! - [`Election::takes`] takes the Lease, after the order [`Order::Take`].
//! - [`Election::during`] keeps the Lease while the role does long work, such
//!   as the open of its stores.
//!
//! A call can end early, as in a `select!`. The request that runs then stays
//! here, and the next call goes on with it.
//!
//! The Lease comes from a [`LeaseStore`], and the time from `Runtime`. So the
//! simulator can run it.

use std::fmt;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use zoe_core::SystemClock;

use super::kubernetes::{Api, Place};
use super::rules::{Facts, LEASE_DURATION, Order, Rules, TICK};
use super::{Answer, LeaseStore, Request};
use crate::runtime::{BoxFuture, Runtime};

/// The longest time that a server tries to take the Lease. Its peer gets no
/// answer about its role meanwhile.
const TAKE: Duration = Duration::from_secs(5);

/// The pause of a server that does not get the lead, before it tries again.
/// Two servers can stop each other when both ask at the same time. So one of
/// them waits longer.
const FIRST_AGAIN: Duration = Duration::from_secs(1);
const SECOND_AGAIN: Duration = Duration::from_millis(2_500);

/// What a server needs to take part in the election.
#[derive(Clone)]
pub(crate) struct Elects {
    /// The names of this server and of its peer in the Lease.
    pub(crate) name: String,
    pub(crate) peer: String,
    pub(crate) store: Arc<dyn LeaseStore>,
}

impl fmt::Debug for Elects {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { name, peer, .. } = self;
        write!(f, "Elects({name}, {peer})")
    }
}

impl Elects {
    /// Return the election of the pod of this process, whose peer has its
    /// replication port on `peer`, as `HOST:PORT`. It sends no request.
    pub(crate) fn on_kubernetes(peer: &str) -> Result<Self, String> {
        let variable = |name: &str| std::env::var(name).ok();
        let place = Place::of_pod(variable, Path::new("/"))?;
        let (name, peer) = (place.pod.clone(), place.other(peer)?);
        let runtime = Arc::new(zoe_client::runtime::Tokio);
        let store = Arc::new(Api::new(place, runtime, Arc::new(SystemClock)));
        Ok(Self { name, peer, store })
    }
}

/// Tells if the Lease names this server as the standby in sync.
#[derive(Default)]
pub(crate) struct Named(AtomicBool);

impl Named {
    /// True when the last read of the Lease is recent and names this server.
    pub(crate) fn get(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// The election of one server.
pub(crate) struct Election {
    rules: Rules,
    elects: Elects,
    runtime: Arc<dyn Runtime>,
    named: Arc<Named>,
    /// The highest term that the peer told.
    peer_term: u64,
    /// The request of the last decision. It starts once the server did the
    /// order of that decision.
    due: Option<Request>,
    sending: Option<BoxFuture<Answer>>,
    /// The last order, until the next wait. So an order that the server did
    /// not do comes again, but not at once.
    given: Option<Order>,
    /// The time of the last good answer.
    answered: Duration,
    /// Why the last request failed.
    failed: Option<String>,
}

impl Election {
    /// Return the election of a server. A leader waits `timeout` for its
    /// standby. `named` gets what the Lease says of this server.
    pub(crate) fn new(
        elects: Elects,
        timeout: Duration,
        runtime: Arc<dyn Runtime>,
        named: Arc<Named>,
    ) -> Self {
        Self {
            rules: Rules::new(elects.name.clone(), timeout),
            elects,
            answered: runtime.now(),
            runtime,
            named,
            peer_term: 0,
            due: None,
            sending: None,
            given: None,
            failed: None,
        }
    }

    /// The name of the peer in the Lease.
    pub(crate) fn peer(&self) -> &str {
        &self.elects.peer
    }

    /// Return the pause before this server tries again to take the Lease.
    pub(crate) fn again(&self) -> Duration {
        if self.elects.name < self.elects.peer {
            FIRST_AGAIN
        } else {
            SECOND_AGAIN
        }
    }

    /// Return the highest term that the Lease and the peer told.
    pub(crate) fn term(&self) -> u64 {
        let lease = self.rules.lease().map_or(0, |lease| lease.record.term);
        lease.max(self.peer_term)
    }

    /// Take the term `term` of the peer. This server never leads below it.
    pub(crate) fn hears(&mut self, term: u64) {
        self.peer_term = self.peer_term.max(term);
    }

    /// Return why this server has no role, for a person.
    pub(crate) fn why(&self) -> String {
        if let Some(failed) = &self.failed {
            return format!("the Lease gives no answer: {failed}");
        }
        match self.rules.lease() {
            Some(lease) => format!(
                "the Lease names {} as the leader in the term {}",
                lease.record.leader, lease.record.term
            ),
            None if self.rules.known() => "there is no Lease yet".to_owned(),
            None => "the server reads the Lease".to_owned(),
        }
    }

    /// Take no Lease for some seconds: this server cannot lead now.
    pub(crate) fn rests(&mut self) {
        self.rules.rests(self.runtime.now());
    }

    /// Wait for the next order. `facts` gives what the server knows now. The
    /// server does the order before the next call.
    pub(crate) async fn next(&mut self, facts: &(impl Fn() -> Facts + Sync)) -> Order {
        loop {
            self.starts();
            let mut facts = facts();
            self.hears(facts.peer_term);
            facts.peer_term = self.peer_term;
            let decision = self.rules.decide(self.runtime.now(), &facts);
            self.due = decision.request;
            if let Some(order) = decision.order
                && self.given.as_ref() != Some(&order)
            {
                self.given = Some(order.clone());
                return order;
            }
            self.starts();
            self.waits().await;
            self.given = None;
        }
    }

    /// Take the Lease, for a server that said that it takes the lead and
    /// asked its peer after that. Return the term, or `None` when another
    /// server has the Lease or no good answer comes in [`TAKE`].
    pub(crate) async fn takes(&mut self, facts: &(impl Fn() -> Facts + Sync)) -> Option<u64> {
        let mut late = self.runtime.sleep(TAKE);
        loop {
            tokio::select! {
                biased;
                () = &mut late => return None,
                order = self.next(facts) => match order {
                    Order::Lead { term } => return Some(term),
                    Order::Follow { .. } => return None,
                    _ => {}
                }
            }
        }
    }

    /// Run `work`, and keep the Lease meanwhile. The server does no order
    /// before the end of the work.
    pub(crate) async fn during<T>(
        &mut self,
        facts: &(impl Fn() -> Facts + Sync),
        work: impl Future<Output = T>,
    ) -> T {
        let mut work = pin!(work);
        loop {
            tokio::select! {
                biased;
                done = &mut work => return done,
                _ = self.next(facts) => {}
            }
        }
    }

    /// Start the request of the last decision.
    fn starts(&mut self) {
        if let Some(request) = self.due.take() {
            self.sending = Some(self.elects.store.send(request));
        }
    }

    /// Wait for the answer to the request that runs, or for [`TICK`].
    async fn waits(&mut self) {
        let tick = self.runtime.sleep(TICK);
        let Some(sending) = &mut self.sending else {
            tick.await;
            return;
        };
        let answer = tokio::select! {
            biased;
            answer = sending => answer,
            () = tick => return,
        };
        self.sending = None;
        self.takes_answer(answer);
    }

    fn takes_answer(&mut self, answer: Answer) {
        let now = self.runtime.now();
        match &answer {
            Ok(lease) => {
                self.answered = now;
                let record = lease.as_ref().map(|lease| &lease.record);
                let in_sync = record.and_then(|record| record.in_sync.as_ref());
                let named = in_sync == Some(&self.elects.name);
                // A person can delete the Lease. The term of the peer stays.
                let term = record.filter(|record| record.leader == self.elects.peer);
                let term = term.map_or(0, |record| record.term);
                self.hears(term);
                self.named.0.store(named, Ordering::Relaxed);
                if self.failed.take().is_some() {
                    tracing::info!("the Lease answers again");
                }
            }
            Err(failure) => {
                // One request can fail. The Lease can have changed since a
                // read that is older than its duration.
                if now.saturating_sub(self.answered) >= LEASE_DURATION {
                    self.named.0.store(false, Ordering::Relaxed);
                }
                let failure = failure.to_string();
                if self.failed.is_none() {
                    tracing::warn!("a request for the Lease failed, and comes again: {failure}");
                }
                self.failed = Some(failure);
            }
        }
        self.rules.answered(now, answer);
    }
}
