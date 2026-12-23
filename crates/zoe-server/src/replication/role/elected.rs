//! The role of a server whose pair has an election (ADR 0075, section 6):
//! what differs from a server that a person promotes.
//!
//! `election` holds the rules of the Lease. This file gives them the facts
//! and does their orders:
//!
//! - **Ask** (`ask_the_lease`): the table of `start` still finds the server
//!   that follows, and the server that its peer replaced. For each other
//!   server, the Lease decides, also when the peer does not answer.
//! - **Follow** (`elected`): the server takes an expired Lease that names it
//!   as in sync, when it lost its leader too.
//! - **Lead** (`leads_by_lease`): the orders take the place of
//!   `Leading::drive`. So a store gets the row `solo` only after the Lease
//!   says that no standby is in sync, and the Lease names the standby only
//!   after the row is gone.
//!
//! **The way to the lead** has one order. The port says `Doing::Takes`, then
//! the server asks its peer, then it writes the Lease, and only then it opens
//! its stores to lead. A server that does not get the Lease goes back at once,
//! because its peer gets no state from a server that takes the lead.
//!
//! **An empty store beside a peer.** The peer can hold what this server
//! lacks. So a server with an empty store leads only when its peer said that
//! it holds nothing there either.
//!
//! **A leader that lost the Lease and its standby** closes the ports of its
//! clients. Its stores stay open, and its replication port too, so its
//! standby can come back. It asks its peer each `ASK`, because the peer can
//! lead by now, and nothing else tells it. It also asks when a connection of
//! its standby is there: a proxy can keep the connection of a server that is
//! gone.

use std::sync::Arc;
use std::time::Duration;

use zoe_core::{Standby as Row, Standing};

use super::super::leading::{Leading, Solo, Word};
use super::super::port::{Doing, LEADS};
use super::super::standby::{Seat, Shown};
use super::super::start::{Held, Start};
use super::super::terms::last_term;
use super::{ASK, Answer, Clients, Decided, Leaves, Next, PATIENCE, Role, Serving, held};
use crate::election::{
    self, Election, Facts, LEASE_DURATION, Order, READ_EVERY, REQUEST_TIMEOUT, StandbyRow,
};
use crate::protocol::NamedStorage;

/// The time between two looks of a server that follows at its own stores.
const LOOK: Duration = Duration::from_secs(1);

/// The longest wait for the answer of the peer before a server takes the
/// Lease. The Lease decides, and the answer only spares a write that fails.
/// The host of a lost leader gives no answer.
const ANSWER: Duration = Duration::from_secs(1);

/// A client waits for at most 10 seconds after the loss of a leader
/// (ADR 0075). The Lease ends, a read shows it, the peer gives no answer, and
/// the write of the Lease takes its longest time.
const _: () = assert!(
    LEASE_DURATION.as_secs() + READ_EVERY.as_secs() + ANSWER.as_secs() + REQUEST_TIMEOUT.as_secs()
        < 10
);

/// The reason of a leader that closed its clients.
const NEITHER: &str = "the server leads, and has neither its standby nor the Lease: its standby \
                       can lead now";

/// What the peer said of its stores.
#[derive(Clone, Copy, Debug)]
struct Says {
    /// Its highest term.
    term: u64,
    /// A store of this server is empty, and the peer did not say that it
    /// holds nothing there.
    blank: bool,
    /// The peer leads in a term that is not below the one of this server, or
    /// it changes its role now.
    busy: bool,
    /// The peer replaced this server.
    replaced: bool,
}

impl Says {
    /// Return what counts for the stores `own` before the peer said a thing.
    fn nothing(own: &[Option<Standing>]) -> Self {
        Self {
            term: 0,
            blank: has_empty(own),
            busy: false,
            replaced: false,
        }
    }
}

/// Tell if a store of `own` never had a commit or a leader.
fn has_empty(own: &[Option<Standing>]) -> bool {
    (own.iter()).any(|own| held(own.as_ref()) == Held::default())
}

/// Return the facts of a server that does not lead, with the stores `own`.
fn facts(own: &[Option<Standing>], says: Says, hears_leader: bool, takes: bool) -> Facts {
    let rows = || own.iter().flatten().filter_map(|own| own.standby);
    let terms = own.iter().map(|own| held(own.as_ref()).term);
    let (row, term) = if rows().any(|row| row == Row::Copying) {
        (StandbyRow::Partial, terms.min())
    } else if rows().next().is_some() {
        (StandbyRow::Whole, terms.min())
    } else {
        (StandbyRow::Absent, terms.max())
    };
    Facts {
        term: term.unwrap_or(0),
        peer_term: says.term,
        role: election::Role::NotLeading {
            row,
            hears_leader,
            blank: says.blank,
            takes,
        },
    }
}

/// Return the facts of a server that has the Lease, and that does not lead
/// yet. Its peer said nothing against it.
fn holds(own: &[Option<Standing>], says: Says) -> Facts {
    let says = Says {
        blank: false,
        ..says
    };
    facts(own, says, false, true)
}

/// Run `work`, which makes the server lead, and keep the Lease meanwhile. A
/// server that does not lead after it lets the Lease go, so that its standby
/// can take it.
pub(super) async fn leads(
    election: &mut Election,
    facts: Facts,
    work: impl Future<Output = Next>,
) -> Next {
    let next = election.during(&|| facts.clone(), work).await;
    if !matches!(next, Next::Lead(..)) {
        election.rests();
    }
    next
}

impl Role {
    /// Ask the peer for the state of its stores, as the server with the
    /// stores `own`.
    async fn peer_says(&self, own: &[Option<Standing>]) -> Says {
        let answers = self.ask(own).await;
        self.means(own, answers)
    }

    /// Return what the `answers` of the peer say to the server with the
    /// stores `own`.
    fn means(&self, own: &[Option<Standing>], answers: Vec<Result<Answer, String>>) -> Says {
        let changes = answers.iter().flatten().any(Answer::changes);
        let leads = own.iter().zip(&answers).any(|(own, answer)| {
            let leads = |answer: &Answer| answer.role == LEADS;
            let term = held(own.as_ref()).term;
            (answer.as_ref()).is_ok_and(|answer| leads(answer) && answer.held.term >= term)
        });
        let peers = answers.into_iter().zip(self.port.heard());
        let peers: Vec<_> = peers
            .map(|(answer, heard)| match answer {
                // The state of a peer that changes its role says nothing.
                Ok(answer) => (!answer.changes()).then_some(answer.held),
                Err(_) => heard,
            })
            .collect();
        let hides = |(own, peer): (&Option<Standing>, &Option<Held>)| {
            held(own.as_ref()) == Held::default() && *peer != Some(Held::default())
        };
        Says {
            term: peers
                .iter()
                .flatten()
                .map(|peer| peer.term)
                .max()
                .unwrap_or(0),
            blank: own.iter().zip(&peers).any(hides),
            busy: changes || leads,
            replaced: self.step(own, &peers) == Start::Return,
        }
    }

    /// Ask the peer again, now that the port says that this server takes the
    /// lead. Then take the Lease. Return the term, or `None` when this server
    /// does not get the lead.
    async fn takes_the_lease(
        &self,
        own: &[Option<Standing>],
        election: &mut Election,
        hears: &(impl Fn() -> bool + Sync),
    ) -> Option<u64> {
        let nothing = Says::nothing(own);
        let waits = || facts(own, nothing, hears(), false);
        let asks = async {
            // Only the peer tells if an empty store has a leader with data.
            if has_empty(own) {
                return self.peer_says(own).await;
            }
            let answers = tokio::select! {
                biased;
                answers = self.ask(own) => answers,
                () = self.runtime.sleep(ANSWER) => {
                    vec![Err("the peer does not answer in time".to_owned()); own.len()]
                }
            };
            self.means(own, answers)
        };
        let says = election.during(&waits, asks).await;
        election.hears(says.term);
        if says.busy || says.replaced || says.blank {
            return None;
        }
        election.takes(&|| facts(own, says, hears(), true)).await
    }

    /// Do the step of a server with the closed stores `own`, whose lead the
    /// Lease decides.
    pub(super) async fn ask_the_lease(
        &mut self,
        own: Vec<Option<Standing>>,
        election: &mut Election,
    ) -> Next {
        let step = self.step(&own, &vec![None; own.len()]);
        if matches!(step, Start::Follow | Start::Copy) {
            return self.follow(own, Some(election)).await;
        }
        let mut stopping = self.stopping.clone();
        let started = self.runtime.now();
        let mut says = Says::nothing(&own);
        loop {
            let last = says;
            let waits = || facts(&own, last, false, false);
            says = tokio::select! {
                biased;
                () = stopping.wait() => return Next::End(Vec::new()),
                says = election.during(&waits, self.peer_says(&own)) => says,
            };
            election.hears(says.term);
            if says.replaced {
                return self.follow(own, Some(election)).await;
            }
            let waits = || facts(&own, says, false, false);
            let order = tokio::select! {
                biased;
                () = stopping.wait() => return Next::End(Vec::new()),
                order = election.next(&waits) => Some(order),
                () = self.port.news() => None,
                () = self.runtime.sleep(ASK) => None,
            };
            match order {
                Some(Order::Follow { .. }) => return self.follow(own, Some(election)).await,
                Some(Order::Take) => {
                    self.port.does(Doing::Takes);
                    let term = tokio::select! {
                        biased;
                        () = stopping.wait() => return Next::End(Vec::new()),
                        term = self.takes_the_lease(&own, election, &|| false) => term,
                    };
                    if let Some(term) = term {
                        let holds = holds(&own, says);
                        return leads(election, holds, self.open_leader(&own, term)).await;
                    }
                    self.port.does(Doing::Waits);
                    let pause = self.runtime.sleep(election.again());
                    tokio::select! {
                        biased;
                        () = stopping.wait() => return Next::End(Vec::new()),
                        () = election.during(&waits, pause) => {}
                    }
                }
                _ => {}
            }
            let reason = if says.blank {
                "a store of the server is empty, and its peer did not say that it holds nothing \
                 there"
                    .to_owned()
            } else {
                election.why()
            };
            self.shows(&Shown::Waiting(reason.clone()));
            self.says(&format!("the server waits, and serves no client: {reason}"));
            if self.runtime.now().saturating_sub(started) >= PATIENCE {
                self.decides(Ok(Decided::Waits));
            }
        }
    }

    /// Wait until the Lease gives the lead to a server that follows with
    /// `seats`. Return the term, and the facts that hold until the server
    /// leads. Return `None` when the server stops.
    pub(super) async fn elected(
        &mut self,
        seats: &[Arc<Seat>],
        election: &mut Election,
    ) -> Option<(u64, Facts)> {
        let mut stopping = self.stopping.clone();
        let runtime = Arc::clone(&self.runtime);
        let hears = || {
            let recent = |at| runtime.now().saturating_sub(at) < LEASE_DURATION;
            seats.iter().filter_map(|seat| seat.contact()).any(recent)
        };
        let mut own = vec![None; self.settings.names.len()];
        let mut says = Says::nothing(&own);
        loop {
            let last = says;
            let waits = || facts(&own, last, hears(), false);
            let looks = async {
                // A store that opens again has no state now.
                let own = self.own().await.ok()?;
                let says = if has_empty(&own) {
                    self.peer_says(&own).await
                } else {
                    Says::nothing(&own)
                };
                Some((own, says))
            };
            let looked = tokio::select! {
                biased;
                () = stopping.wait() => return None,
                looked = election.during(&waits, looks) => looked,
            };
            let Some(looked) = looked else {
                own.fill(None);
                says = Says::nothing(&own);
                let waits = || facts(&own, says, hears(), false);
                tokio::select! {
                    biased;
                    () = stopping.wait() => return None,
                    () = election.during(&waits, self.runtime.sleep(LOOK)) => {}
                }
                continue;
            };
            (own, says) = looked;
            let waits = || facts(&own, says, hears(), false);
            let can_take = async { while election.next(&waits).await != Order::Take {} };
            tokio::select! {
                biased;
                () = stopping.wait() => return None,
                () = can_take => {}
                () = self.runtime.sleep(LOOK) => continue,
            }
            self.port.does(Doing::Takes);
            let term = tokio::select! {
                biased;
                () = stopping.wait() => return None,
                term = self.takes_the_lease(&own, election, &hears) => term,
            };
            if let Some(term) = term {
                return Some((term, holds(&own, says)));
            }
            self.port.does(Doing::Follows);
            let waits = || facts(&own, says, hears(), false);
            let pause = self.runtime.sleep(election.again());
            tokio::select! {
                biased;
                () = stopping.wait() => return None,
                () = election.during(&waits, pause) => {}
            }
        }
    }

    /// Do the orders of the election for a server that leads `storages`.
    /// `serving` are its clients. Return why it leads no more.
    pub(super) async fn leads_by_lease(
        &mut self,
        storages: &[Arc<NamedStorage>],
        leading: &Leading,
        serving: &mut Clients,
        election: &mut Election,
    ) -> Leaves {
        let mut stopping = self.stopping.clone();
        let port = Arc::clone(&self.port);
        let peer = election.peer().to_owned();
        let terms = storages.iter().map(|s| last_term(&s.store().terms()));
        let term = terms.max().unwrap_or(0);
        let opened = leading.opened();
        let mut asked = self.runtime.now();
        let facts = |serves: bool| {
            let solo = leading.solo();
            // A server that is alone waits for nothing.
            let (confirms, waited) = match solo {
                Solo::Alone => (leading.near(), Duration::ZERO),
                Solo::No | Solo::Row => (leading.in_sync(), leading.waited()),
            };
            Facts {
                term,
                peer_term: port.replaced().unwrap_or(0),
                role: election::Role::Leading {
                    standby: confirms.then(|| peer.clone()),
                    near: leading.whole(),
                    waited,
                    silent: leading.silent(),
                    solo: match solo {
                        Solo::No => election::Solo::No,
                        Solo::Row => election::Solo::Row,
                        Solo::Alone => election::Solo::Alone,
                    },
                    open: serves && *opened.borrow(),
                },
            }
        };
        loop {
            let serves = serving.is_some();
            let now = || facts(serves);
            let order = tokio::select! {
                biased;
                () = stopping.wait() => return Leaves::End,
                order = election.next(&now) => Some(order),
                () = self.runtime.sleep(LOOK) => None,
            };
            let done = match order {
                Some(Order::StepDown) => return Leaves::Replaced(election.term()),
                Some(Order::WriteSolo) => leading.write_solo().await,
                Some(Order::GoAlone) => {
                    let done = leading.go_alone().await;
                    if done.is_ok() {
                        tracing::error!(
                            "the server acknowledges the commits alone, and the Lease names no \
                             standby. A loss of this server loses the commits from now on"
                        );
                    }
                    done
                }
                Some(Order::WaitForStandby) => leading.wait_for_standby().await,
                Some(Order::RemoveSolo) => {
                    let done = leading.remove_solo().await;
                    if done.is_ok() {
                        tracing::info!(
                            "the standby is in sync: each commit waits for its confirmation"
                        );
                    }
                    done
                }
                Some(Order::Close) => {
                    if let Some(serving) = serving.take() {
                        tracing::error!("{NEITHER}. It closes its clients, and publishes nothing");
                        let closes = self.closes(storages, serving);
                        election.during(&|| facts(false), closes).await;
                    }
                    Ok(())
                }
                Some(Order::Open) => self.opens(storages, leading, serving).await,
                // The orders of a server that does not lead, and the end of
                // the pause.
                Some(Order::Take | Order::Lead { .. } | Order::Follow { .. }) | None => Ok(()),
            };
            if let Err(error) = done {
                self.says(&format!(
                    "the leader cannot do what the Lease says, and tries again: {error}"
                ));
            }
            if leading.wants_lead() {
                let reason = "the Lease decides who leads (--election)";
                leading.answer(|_| Word::Stays(reason.to_owned()));
            }
            // Without the Lease, only the peer can tell that it leads.
            let now = self.runtime.now();
            if serving.is_none() && now.saturating_sub(asked) >= ASK {
                let closed = || facts(false);
                let higher = tokio::select! {
                    biased;
                    () = stopping.wait() => return Leaves::End,
                    higher = election.during(&closed, self.higher_term(storages)) => higher,
                };
                election.hears(higher.unwrap_or(0));
                asked = self.runtime.now();
            }
        }
    }

    /// Close the ports and the connections of the clients. The stores still
    /// lead.
    async fn closes(&self, storages: &[Arc<NamedStorage>], serving: Box<dyn Serving>) {
        self.shows(&Shown::Closed(NEITHER.to_owned()));
        // A commit that waits gets no reply. It stays in the store.
        let _ = self.quiet(storages, Duration::ZERO).await;
        let close = move |_: &dyn super::Host| {
            serving.close();
            Ok(())
        };
        let _ = self.on_host(close).await;
        // A storage that an operator put into maintenance mode stays in it.
        for storage in storages {
            storage.maintenance().keep();
        }
    }

    /// Open the ports of the clients.
    async fn opens(
        &self,
        storages: &[Arc<NamedStorage>],
        leading: &Leading,
        serving: &mut Clients,
    ) -> Result<(), String> {
        if serving.is_none() {
            let (served, gate) = (storages.to_vec(), leading.opened());
            let serve = move |host: &dyn super::Host| host.serve(&served, gate);
            *serving = Some(self.on_host(serve).await?);
            tracing::info!("the server opens the ports of its clients again");
        }
        leading.open();
        Ok(())
    }
}
