//! Who leads a pair of servers on Kubernetes (ADR 0075, section 6): one
//! `coordination.k8s.io/v1` Lease holds the leader, the term and the
//! standby that is in sync.
//!
//! - `rules` decides. It does no I/O: it takes what the server knows, and
//!   gives an order to the server and a request for the Lease.
//! - `driver` runs the rules for the role of the server
//!   (`replication::role`): it sends the requests and gives the orders.
//! - [`LeaseStore`] sends a request. A simulator gives its own store.
//! - `kubernetes` is the store of production, over the API of Kubernetes.
//!
//! One Lease serves all the storages of a server, because a server leads
//! all of them or none.

mod driver;
mod kubernetes;
mod rules;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;

use std::fmt;
use std::time::Duration;

use serde_json::Value as Json;

use crate::runtime::BoxFuture;

pub(crate) use driver::{Election, Elects, Named};
#[cfg(feature = "sim")]
pub(crate) use kubernetes::REQUEST_TIMEOUT;
pub(crate) use rules::{Facts, LEASE_DURATION, Order, Role, Solo, StandbyRow};

/// What the leader writes in the Lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Record {
    /// The name of the leader.
    pub(crate) leader: String,
    /// The term of the leader, 1 or more.
    pub(crate) term: u64,
    /// The name of the standby that is in sync. Only this server can take
    /// the place of the leader. `None` when the leader is solo.
    pub(crate) in_sync: Option<String>,
}

/// A Lease as the store gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Lease {
    pub(crate) record: Record,
    /// The time without a change after which the Lease is expired.
    pub(crate) duration: Duration,
    /// The time of the last renewal, on the wall clock of the leader. Only
    /// compare it with the value of another read. Never compare it with a
    /// clock: the clocks of two hosts can differ.
    pub(crate) renewed: String,
    /// The version that the next write must name.
    pub(crate) version: String,
    /// The whole object of the API server. A write sends it back, so it
    /// keeps the fields that ZOE does not know. Another store leaves it
    /// null.
    pub(crate) object: Json,
}

/// A request for the Lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Request {
    Read,
    /// Write the Lease that does not exist. It fails with
    /// [`Failure::Conflict`] when one exists.
    Create(Record),
    /// Write the record in the place of this Lease. It fails with
    /// [`Failure::Conflict`] when the Lease has another version now, or
    /// does not exist.
    Replace(Lease, Record),
}

/// The Lease after a request. `None` when no Lease exists.
pub(crate) type Answer = Result<Option<Lease>, Failure>;

/// Why a request failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// Another write came first. This write did nothing.
    Conflict,
    /// The request did nothing, for this reason.
    NotDone(String),
    /// No good answer came, for this reason. The store can have done the
    /// write, or can still do it.
    Unknown(String),
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict => write!(f, "another write of the Lease came first"),
            Self::NotDone(reason) => write!(f, "{reason}"),
            Self::Unknown(reason) => write!(f, "{reason}; the outcome is not known"),
        }
    }
}

/// The store of the one Lease of a pair.
pub(crate) trait LeaseStore: Send + Sync + 'static {
    /// Send `request` and return its answer. The answer comes in a bounded
    /// time.
    fn send(&self, request: Request) -> BoxFuture<Answer>;
}
