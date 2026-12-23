//! A Lease in memory, for the tests of a server that takes part in the
//! election.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::Value as Json;

use super::{Answer, Elects, Failure, LEASE_DURATION, Lease, LeaseStore, Record, Request};
use crate::runtime::BoxFuture;

/// The Lease that the servers of a test share.
#[derive(Default)]
pub(crate) struct Shared {
    lease: Mutex<Option<Lease>>,
}

impl Shared {
    /// Return the leader, the term and the standby in sync of the Lease.
    pub(crate) fn record(&self) -> Option<Record> {
        let lease = self.lease.lock().unwrap();
        lease.as_ref().map(|lease| lease.record.clone())
    }

    /// Do `request`, as the API server does it.
    fn answer(&self, request: Request) -> Answer {
        let mut lease = self.lease.lock().unwrap();
        let record = match request {
            Request::Read => return Ok(lease.clone()),
            Request::Create(record) if lease.is_none() => record,
            Request::Replace(old, record)
                if lease.as_ref().is_some_and(|new| new.version == old.version) =>
            {
                record
            }
            Request::Create(_) | Request::Replace(..) => return Err(Failure::Conflict),
        };
        let last = lease.as_ref().map_or(0, |old| old.version.parse().unwrap());
        // Each write is a renewal at a new time.
        let version = (last + 1_u64).to_string();
        *lease = Some(Lease {
            record,
            duration: LEASE_DURATION,
            renewed: version.clone(),
            version,
            object: Json::Null,
        });
        Ok(lease.clone())
    }
}

/// The way of one server to the Lease.
#[derive(Default)]
pub(crate) struct Way {
    shared: Arc<Shared>,
    /// True while the server does not reach the Lease.
    pub(crate) cut: AtomicBool,
}

impl Way {
    pub(crate) fn new(shared: &Arc<Shared>) -> Arc<Self> {
        Arc::new(Self {
            shared: Arc::clone(shared),
            cut: AtomicBool::new(false),
        })
    }

    /// Return the election of the server `name` with the peer `peer`.
    pub(crate) fn elects(self: &Arc<Self>, name: &str, peer: &str) -> Elects {
        Elects {
            name: name.to_owned(),
            peer: peer.to_owned(),
            store: Arc::clone(self) as Arc<dyn LeaseStore>,
        }
    }
}

impl LeaseStore for Way {
    fn send(&self, request: Request) -> BoxFuture<Answer> {
        let answer = if self.cut.load(Ordering::SeqCst) {
            Err(Failure::NotDone("no route to the Lease".to_owned()))
        } else {
            self.shared.answer(request)
        };
        Box::pin(async move { answer })
    }
}
