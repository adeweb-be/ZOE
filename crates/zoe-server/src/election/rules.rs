//! The rules of the Lease (ADR 0075, sections 4 and 6), without any I/O.
//!
//! The server runs a loop. It calls [`Rules::decide`] after each change of
//! a fact, after each answer, and each [`TICK`]. It does the order of the
//! decision first, then sends the request, and gives the answer to
//! [`Rules::answered`]. The next call of `decide` has facts that show the
//! order: an order that the server did not do yet comes again. One request
//! runs at a time.
//!
//! The time is the monotonic clock of this server. A Lease is expired when
//! its record did not change for its duration on this clock. So the wall
//! clock of no server matters.
//!
//! **Two steps to the lead.** A server that can write the Lease first gets
//! the order [`Order::Take`]: it says at its port that it takes the lead,
//! and asks its peer after that. It then has `takes` in its facts, and only
//! then comes the write.
//!
//! **Solo and back.** To go alone, the leader first writes the Lease without
//! a standby. When that write landed, its stores get the row `solo`, and only
//! then it publishes alone. On the way back, it first waits for the
//! confirmations. When the standby is in sync, the row goes, and only then
//! the Lease names the standby. So a store has the row only while the Lease
//! says that no standby is in sync. A leader that another one replaced then
//! has no row, and its store can follow again.
//!
//! What keeps the data:
//!
//! - Only the server that the Lease names as in sync takes the Lease. So a
//!   leader publishes alone only while the Lease names no standby.
//! - Each write names the version that it replaces. So a leader that was
//!   paused fails to write after a promotion.
//! - A write without an answer can land later. After such a write that names
//!   a standby, the leader does not go alone before another write of it
//!   succeeds: then the first one can land no more.

use std::time::Duration;

use super::{Answer, Failure, Lease, Record, Request};

/// The duration of the Lease. With the times below, a standby takes the
/// Lease of a leader that died in about 6 seconds, so that a failover stays
/// under 10 seconds.
pub(crate) const LEASE_DURATION: Duration = Duration::from_secs(5);

/// The time between two renewals of the leader.
const RENEW_EVERY: Duration = Duration::from_secs(2);

/// The time between two reads of a server that does not lead.
pub(crate) const READ_EVERY: Duration = Duration::from_secs(1);

/// The time before the next request after a failure.
const RETRY: Duration = Duration::from_secs(1);

/// The time in which a server that cannot lead takes no Lease. A standby
/// takes the Lease before its end.
const REST: Duration = Duration::from_secs(10);
const _: () = assert!(REST.as_secs() > LEASE_DURATION.as_secs() + READ_EVERY.as_secs());

/// The longest time between two calls of [`Rules::decide`].
pub(crate) const TICK: Duration = Duration::from_millis(250);

/// What the server knows.
#[derive(Clone, Debug)]
pub(crate) struct Facts {
    /// The last term in the rows `terms` of its stores. When they differ, a
    /// crash cut the start of a term: the highest one for a server that
    /// led, the lowest one when a store has the row `standby`. 0 when no
    /// store has a term: this server never led.
    pub(crate) term: u64,
    /// The highest term that its peer told. 0 when the peer told none.
    pub(crate) peer_term: u64,
    pub(crate) role: Role,
}

/// What the server does now.
#[derive(Clone, Debug)]
pub(crate) enum Role {
    /// It starts, or it follows a leader, or it waits. Its ZEO port is
    /// closed.
    NotLeading {
        /// The row `standby` of its stores.
        row: StandbyRow,
        /// It heard its leader in the last seconds.
        hears_leader: bool,
        /// One of its stores is empty, and its peer did not say that it
        /// holds nothing there. Its peer can hold what this server lacks, so
        /// this server cannot lead.
        blank: bool,
        /// Its port says that it takes the lead, and it asked its peer after
        /// that.
        takes: bool,
    },
    /// It leads, in the term of [`Facts::term`].
    Leading {
        /// The standby in sync: it holds each commit that this leader
        /// published. For a leader that is alone, the standby that confirms
        /// about as fast as the leader publishes.
        standby: Option<String>,
        /// A standby is connected and holds a whole state. So it can be in
        /// sync in a moment.
        near: bool,
        /// The time since when something waits for the standby. Zero when
        /// nothing does.
        waited: Duration,
        /// The time since when the standby owes an answer. The leader sends
        /// it a message each second, also when no commit waits. Zero when it
        /// answered the last one.
        silent: Duration,
        solo: Solo,
        /// Its ZEO port is open.
        open: bool,
    },
}

/// The row `standby` of the stores of a server. With several stores, the
/// one that is least ready to lead counts: `Partial`, then `Whole`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StandbyRow {
    /// No row: the server led, or it never had a peer.
    Absent,
    /// The first copy of the leader is not complete.
    Partial,
    /// The stores follow a leader and hold a whole copy.
    Whole,
}

/// How far a leader is on its way to publish alone. It moves one step at a
/// time, in both directions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Solo {
    /// It publishes only confirmed commits, and its stores have no row
    /// `solo`.
    No,
    /// Its stores have the row `solo`. It still publishes only confirmed
    /// commits.
    Row,
    /// Its stores have the row, and it publishes commits that nobody
    /// confirmed.
    Alone,
}

/// What the server does next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Order {
    /// This server can take the Lease now. Say at the port that it takes the
    /// lead, then ask the peer. When the answer allows it, go on with
    /// `takes` in the facts.
    Take,
    /// Lead in this term. Stop the stream. When the term is not in the
    /// stores, the leader starts alone: write the term and the row `solo`
    /// with a sync, in the write that removes the row `standby`, and give
    /// [`Solo::Alone`]. Then start the work that writes, and open the ZEO
    /// port. The Lease names no standby in a new term.
    Lead { term: u64 },
    /// Follow this leader, or go on.
    Follow { leader: String },
    /// Another server leads in a higher term. Close the clients and stop to
    /// lead at once, then become a standby (ADR 0075, section 5).
    StepDown,
    /// The Lease says that no standby is in sync. Write the row `solo`, with
    /// a sync.
    WriteSolo,
    /// The stores have the row, and the Lease still names no standby. Publish
    /// the commits that wait, and go on alone.
    GoAlone,
    /// Wait for the confirmations again, before the next publication.
    WaitForStandby,
    /// The standby holds each commit that a client saw. Remove the row
    /// `solo`. The Lease names the standby after that.
    RemoveSolo,
    /// This leader has neither its standby nor the Lease. Close the clients
    /// and the ZEO port. It is still the leader, and publishes nothing.
    Close,
    /// Open the ZEO port again.
    Open,
}

/// The result of [`Rules::decide`]. The server does the order before it
/// sends the request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Decision {
    pub(crate) order: Option<Order>,
    pub(crate) request: Option<Request>,
}

/// How a leader stands with its standby.
#[derive(Clone, Copy)]
struct Waits {
    /// The standby can be in sync in a moment.
    near: bool,
    /// Something waits for the standby for the whole timeout.
    late: bool,
    /// The leader has neither the standby nor the Lease for the whole
    /// timeout.
    neither: bool,
}

/// The rules of one server, and what they remember of the Lease.
pub(crate) struct Rules {
    /// The name of this server in the Lease.
    name: String,
    /// The value of `--replication-timeout`.
    timeout: Duration,
    /// The last Lease of an answer. `None` when no Lease exists.
    lease: Option<Lease>,
    /// `lease` can be the Lease of now. False before the first answer and
    /// after a conflict.
    known: bool,
    /// The time when `lease` was first seen with its record.
    since: Duration,
    /// This process wrote `lease`.
    wrote: bool,
    /// The time of the last successful write of this process.
    held_at: Duration,
    /// The time of the next read, and the time of the next write.
    read_at: Duration,
    write_at: Duration,
    /// The request that waits for its answer.
    sent: Option<Request>,
    /// The version that a write without an answer named, when the write
    /// names a standby. While the Lease has this version, the write can
    /// still land.
    in_doubt: Option<String>,
    /// The time before which this server takes no Lease.
    rests_until: Duration,
}

impl Rules {
    /// Return the rules of the server `name`. `timeout` is the value of
    /// `--replication-timeout`.
    pub(crate) fn new(name: String, timeout: Duration) -> Self {
        Self {
            name,
            timeout,
            lease: None,
            known: false,
            since: Duration::ZERO,
            wrote: false,
            held_at: Duration::ZERO,
            read_at: Duration::ZERO,
            write_at: Duration::ZERO,
            sent: None,
            in_doubt: None,
            rests_until: Duration::ZERO,
        }
    }

    /// Return what to do at the time `now`, for a server that knows
    /// `facts`.
    pub(crate) fn decide(&mut self, now: Duration, facts: &Facts) -> Decision {
        let (order, request) = match &facts.role {
            Role::NotLeading {
                row,
                hears_leader,
                blank,
                takes,
            } => {
                let (order, request) = self.not_leading(now, facts, *row, *hears_leader, *blank);
                let leads = matches!(order, Some(Order::Lead { .. }))
                    || request.as_ref().is_some_and(|r| *r != Request::Read);
                if leads && !takes {
                    let can = now >= self.write_at.max(self.rests_until);
                    (can.then_some(Order::Take), Some(Request::Read))
                } else {
                    (order, request)
                }
            }
            Role::Leading {
                standby,
                near,
                waited,
                silent,
                solo,
                open,
            } => {
                let late = *waited >= self.timeout;
                // A silent standby can be gone behind a connection that
                // stays. It matters only when it can take the Lease.
                let apart = now >= self.held_at + self.timeout;
                let silent = apart && *silent >= self.timeout;
                let waits = Waits {
                    near: *near,
                    late,
                    neither: apart && (late || silent),
                };
                let standby = standby.as_deref().filter(|_| !late && !silent);
                self.leading(now, facts, standby, waits, *solo, *open)
            }
        };
        let request = request.filter(|request| {
            let at = match request {
                Request::Read => self.read_at,
                Request::Create(_) | Request::Replace(..) => self.write_at,
            };
            self.sent.is_none() && now >= at
        });
        if request.is_some() {
            self.sent.clone_from(&request);
        }
        Decision { order, request }
    }

    /// Take no Lease for [`REST`]: this server cannot lead now, so its
    /// standby gets the time to do it.
    pub(crate) fn rests(&mut self, now: Duration) {
        self.wrote = false;
        self.rests_until = now + REST;
    }

    /// Return the last Lease of an answer, when it can be the Lease of now.
    pub(crate) fn lease(&self) -> Option<&Lease> {
        self.lease.as_ref().filter(|_| self.known)
    }

    /// Tell if an answer said what the Lease is, and no conflict came since.
    pub(crate) fn known(&self) -> bool {
        self.known
    }

    /// Take the answer to the request of the last decision that had one.
    pub(crate) fn answered(&mut self, now: Duration, answer: Answer) {
        let Some(request) = self.sent.take() else {
            return;
        };
        let write = request != Request::Read;
        match answer {
            Ok(lease) => {
                let (record, version) = match (&self.lease, &lease) {
                    (Some(old), Some(new)) => (
                        old.record == new.record && old.renewed == new.renewed,
                        old.version == new.version,
                    ),
                    _ => (false, false),
                };
                if !record {
                    self.since = now;
                }
                self.wrote = write || (self.wrote && version);
                self.lease = lease;
                self.known = true;
                self.read_at = now + READ_EVERY;
                if write {
                    self.held_at = now;
                    self.write_at = now;
                }
            }
            Err(Failure::Conflict) => {
                self.known = false;
                self.read_at = now;
                self.write_at = now + RETRY;
            }
            Err(failure) => {
                if let Request::Replace(lease, record) = request
                    && record.in_sync.is_some()
                    && matches!(failure, Failure::Unknown(_))
                {
                    self.in_doubt = Some(lease.version);
                }
                if write {
                    self.write_at = now + RETRY;
                } else {
                    self.read_at = now + RETRY;
                }
            }
        }
    }

    /// The decision of a server that does not lead.
    fn not_leading(
        &self,
        now: Duration,
        facts: &Facts,
        row: StandbyRow,
        hears_leader: bool,
        blank: bool,
    ) -> (Option<Order>, Option<Request>) {
        // A server never leads below the term of its peer, and never with a
        // store that is empty beside the one of its peer.
        let outranked = blank || facts.peer_term > facts.term;
        if !self.known {
            return (None, Some(Request::Read));
        }
        let Some(lease) = &self.lease else {
            // The first server that writes a missing Lease leads. It keeps
            // its term: a peer that was promoted has a higher one.
            let request = if row == StandbyRow::Absent && !outranked {
                self.write(facts.term.max(1), None)
            } else {
                Request::Read
            };
            return (None, Some(request));
        };
        let Record {
            leader,
            term,
            in_sync,
        } = &lease.record;
        if *leader == self.name {
            let Some(own) = own_term(&lease.record, facts.term, row).filter(|_| !outranked) else {
                return (None, Some(Request::Read));
            };
            // The standby can have taken the Lease since the last read, so
            // this server leads only after a write of its own.
            if !self.wrote || *term != own {
                return (None, Some(self.write(own, in_sync.clone())));
            }
            let renew =
                (now >= self.held_at + RENEW_EVERY).then(|| self.write(own, in_sync.clone()));
            return (Some(Order::Lead { term: own }), renew);
        }
        let expired = now >= self.since + lease.duration;
        if in_sync.as_ref() == Some(&self.name)
            && row == StandbyRow::Whole
            && *term == facts.term
            && !outranked
            && expired
            && !hears_leader
        {
            return (None, Some(self.write(term.saturating_add(1), None)));
        }
        // A server that led in this term does not follow another leader of
        // it, and nobody follows a lower term.
        let follow = *term > facts.term || (*term == facts.term && row != StandbyRow::Absent);
        let order = follow.then(|| Order::Follow {
            leader: leader.clone(),
        });
        (order, Some(Request::Read))
    }

    /// The decision of a leader.
    fn leading(
        &self,
        now: Duration,
        facts: &Facts,
        standby: Option<&str>,
        waits: Waits,
        solo: Solo,
        open: bool,
    ) -> (Option<Order>, Option<Request>) {
        let lease = self.lease.as_ref().filter(|_| self.known);
        let missing = self.known && lease.is_none();
        // The standby that the Lease names, when the Lease names this
        // leader.
        let held = lease
            .filter(|lease| lease.record.leader == self.name && lease.record.term == facts.term)
            .map(|lease| lease.record.in_sync.clone());
        // Nobody can take the place of this leader. A leader that is alone
        // stays so after a conflict, until it knows the Lease again, and when
        // the Lease does not exist: its standby has the row `standby`, so it
        // does not write a missing Lease.
        let alone = match &held {
            Some(in_sync) => in_sync.is_none() && !self.can_name_a_standby(),
            None => lease.is_none() && solo == Solo::Alone,
        };
        let replaced =
            lease.is_some_and(|l| l.record.leader != self.name && l.record.term > facts.term);
        if replaced || facts.peer_term > facts.term {
            return (Some(Order::StepDown), None);
        }

        // The standby to write in the Lease, when a write is due.
        let mut write = None;
        let order = if let Some(standby) = standby {
            let named = held
                .as_ref()
                .is_some_and(|in_sync| in_sync.as_deref() == Some(standby));
            // The Lease names the standby only when no store has the row.
            if !named && solo == Solo::No && (held.is_some() || missing) {
                write = Some(Some(standby.to_owned()));
            }
            match solo {
                Solo::Alone => Some(Order::WaitForStandby),
                // The standby holds the commits of the time alone.
                Solo::Row => Some(Order::RemoveSolo),
                Solo::No => (!open).then_some(Order::Open),
            }
        } else if alone {
            if missing {
                write = Some(None);
            }
            match solo {
                Solo::Alone => (!open).then_some(Order::Open),
                // The standby confirms the last commits in a moment.
                _ if waits.near && !waits.late => None,
                Solo::No => Some(Order::WriteSolo),
                Solo::Row => Some(Order::GoAlone),
            }
        } else if solo == Solo::Alone {
            Some(Order::WaitForStandby)
        } else {
            // The record in the Lease comes before the row.
            if waits.late && held.is_some() {
                write = Some(None);
            }
            (open && waits.neither).then_some(Order::Close)
        };
        if write.is_none() && now >= self.held_at + RENEW_EVERY {
            write.clone_from(&held);
        }
        let request = match write {
            Some(in_sync) => Some(self.write(facts.term, in_sync)),
            None if held.is_some() => None,
            None => Some(Request::Read),
        };
        (order, request)
    }

    /// Return the write of a record of this server, in the place of the
    /// last Lease.
    fn write(&self, term: u64, in_sync: Option<String>) -> Request {
        let record = Record {
            leader: self.name.clone(),
            term,
            in_sync,
        };
        match &self.lease {
            Some(lease) => Request::Replace(lease.clone(), record),
            None => Request::Create(record),
        }
    }

    /// Tell if a write of this leader that names a standby can still land
    /// in the place of the last Lease.
    fn can_name_a_standby(&self) -> bool {
        let sent =
            matches!(&self.sent, Some(Request::Replace(_, record)) if record.in_sync.is_some());
        let version = self.lease.as_ref().map(|lease| &lease.version);
        sent || (self.in_doubt.is_some() && self.in_doubt.as_ref() == version)
    }
}

/// Return the term in which a server leads, when `record` names it. `term`
/// is the term of its stores. `None` when its stores are not those of the
/// leader that wrote the record: a new or an older volume.
fn own_term(record: &Record, term: u64, row: StandbyRow) -> Option<u64> {
    if row == StandbyRow::Absent && record.term <= term {
        // It led before, and starts again.
        return Some(term);
    }
    // It took the Lease, and its stores do not hold the term yet. A new
    // leader names a standby only after its stores hold the term.
    let started = row == StandbyRow::Whole || (row == StandbyRow::Absent && term == 0);
    let next = record.term == term || record.term == term.saturating_add(1);
    (started && next && record.in_sync.is_none()).then_some(record.term)
}
