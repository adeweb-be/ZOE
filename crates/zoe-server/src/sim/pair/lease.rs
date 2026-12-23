//! The Lease of a pair, as the API server of a run holds it.
//!
//! The API server orders the writes. It refuses a write that names an old
//! version, a write in the place of a Lease that does not exist, and a new
//! Lease when one exists. A version never comes back, also after a person
//! deletes the Lease.
//!
//! Each request has a way of its own to the API server, and its answer one
//! back (`Mail`). So two requests can overtake each other. A request that left
//! its server arrives, also when the server stopped or waits no longer. So a
//! write without an answer can land late, as with the store of production
//! (`election::kubernetes`).
//!
//! The run can take the API server away from one server or from both, make
//! each way slow, lose requests and answers, and delete the Lease.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;

use super::super::world::{Shared, State, Timer, sleep, sleep_of};
use super::{NODES, name};
use crate::election::{
    Answer, Elects, Failure, LEASE_DURATION, Lease, LeaseStore, REQUEST_TIMEOUT, Record, Request,
};
use crate::runtime::BoxFuture;

/// The longest time of one way to the API server that is not slow.
const WAY: Duration = Duration::from_millis(20);

/// What the API server holds, and how the servers reach it.
#[derive(Default)]
pub(super) struct Cluster {
    lease: Option<Lease>,
    /// The number of the last version.
    version: u64,
    /// The end of the time in which each server does not reach the API
    /// server.
    gone: [Duration; NODES],
    /// The longest time of one way while the API server is slow, and the end
    /// of that time.
    slow: Option<(Duration, Duration)>,
    /// The chance that a request or its answer is lost.
    pub(super) loss: f64,
}

impl Cluster {
    /// Take the API server away from the server `node` until `until`.
    pub(super) fn takes_away(&mut self, node: usize, until: Duration) {
        self.gone[node] = self.gone[node].max(until);
    }

    /// Let each way take up to `way` until `until`.
    pub(super) fn slows(&mut self, way: Duration, until: Duration) {
        self.slow = Some((way, until));
    }

    /// Tell if the server `node` does not reach the API server at `now`.
    fn is_gone(&self, node: usize, now: Duration) -> bool {
        self.gone[node] > now
    }

    /// Tell if no server reaches the API server at `now`.
    pub(super) fn is_gone_for_all(&self, now: Duration) -> bool {
        (0..NODES).all(|node| self.is_gone(node, now))
    }

    /// Give each server a good way to the API server.
    pub(super) fn calm(&mut self) {
        self.gone = [Duration::ZERO; NODES];
        self.slow = None;
        self.loss = 0.0;
    }

    /// Delete the Lease, as a person does.
    pub(super) fn delete(&mut self) {
        self.lease = None;
    }

    /// Return the leader of the Lease.
    pub(super) fn leader(&self) -> Option<usize> {
        let record = &self.lease.as_ref()?.record;
        (0..NODES).find(|&node| name(node) == record.leader)
    }

    /// Check that the Lease names `node` as the leader in the term `term`, and
    /// the other server as the standby in sync.
    pub(super) fn names(&self, node: usize, term: u64) -> Result<(), String> {
        let wanted = Record {
            leader: name(node),
            term,
            in_sync: Some(name((node + 1) % NODES)),
        };
        match &self.lease {
            Some(lease) if lease.record == wanted => Ok(()),
            _ => Err(self.text()),
        }
    }

    /// Return what the Lease says, for a failure.
    pub(super) fn text(&self) -> String {
        match &self.lease {
            Some(lease) => format!("the Lease says {:?}", lease.record),
            None => "there is no Lease".to_owned(),
        }
    }

    /// Do `request`, whose server read `renewed` on its wall clock.
    fn does(&mut self, request: Request, renewed: String) -> Answer {
        let (old, record) = match request {
            Request::Read => return Ok(self.lease.clone()),
            Request::Create(record) => (None, record),
            Request::Replace(old, record) => (Some(old.version), record),
        };
        if old != self.lease.as_ref().map(|lease| lease.version.clone()) {
            return Err(Failure::Conflict);
        }
        self.version += 1;
        self.lease = Some(Lease {
            record,
            duration: LEASE_DURATION,
            renewed,
            version: self.version.to_string(),
            object: serde_json::Value::Null,
        });
        Ok(self.lease.clone())
    }
}

/// What is on its way between the server `node` and the API server.
pub(crate) struct Mail {
    node: usize,
    what: What,
    /// Gives the answer to the server. It is closed when the server waits no
    /// longer.
    reply: oneshot::Sender<Answer>,
}

enum What {
    /// A request, with the wall-clock time of its server.
    Asks(Request, String),
    Says(Answer),
}

/// Return the time of one way to the API server or back.
fn way(state: &mut State) -> Duration {
    let slow = state.pair.lease.as_ref().and_then(|cluster| cluster.slow);
    let slow = slow.filter(|(_, until)| *until > state.now);
    let most = slow.map_or(WAY, |(way, _)| way);
    state.rng.between(Duration::ZERO, most)
}

/// Let `mail` arrive. An answer that is lost breaks the connection.
pub(super) fn arrives(state: &mut State, mail: Mail) {
    let Mail { node, what, reply } = mail;
    let now = state.now;
    let Some(cluster) = &mut state.pair.lease else {
        return;
    };
    let (request, renewed) = match what {
        What::Asks(request, renewed) => (request, renewed),
        What::Says(answer) => {
            if !cluster.is_gone(node, now) {
                let _ = reply.send(answer);
            }
            return;
        }
    };
    let write = request != Request::Read;
    let before = cluster.lease.as_ref().map(|lease| lease.record.clone());
    let answer = cluster.does(request, renewed);
    let loss = cluster.loss;
    let lost = state.rng.chance(loss);
    if write && let Ok(Some(lease)) = &answer {
        if before.as_ref() != Some(&lease.record) {
            state.trace(format!(
                "{} writes the Lease: {:?}",
                name(node),
                lease.record
            ));
        }
        if reply.is_closed() {
            state.trace(format!("a write of {} landed late", name(node)));
            state.pair.count("a write of the Lease that lands late");
        } else if lost {
            state.trace(format!("a write of {} gets no answer", name(node)));
            state.pair.count("a write of the Lease without an answer");
        }
    }
    if lost {
        return;
    }
    let way = way(state);
    let what = What::Says(answer);
    state.after(way, Timer::Lease(Box::new(Mail { node, what, reply })));
}

/// The way of the process `generation` of the server `node` to the API
/// server.
struct Api {
    shared: Arc<Shared>,
    node: usize,
    generation: u32,
}

/// Return what the process `generation` of the server `node` needs to take
/// part in the election.
pub(super) fn elects(shared: &Arc<Shared>, node: usize, generation: u32) -> Elects {
    Elects {
        name: name(node),
        peer: name((node + 1) % NODES),
        store: Arc::new(Api {
            shared: Arc::clone(shared),
            node,
            generation,
        }),
    }
}

impl LeaseStore for Api {
    fn send(&self, request: Request) -> BoxFuture<Answer> {
        let (node, generation) = (self.node, self.generation);
        let shared = Arc::clone(&self.shared);
        Box::pin(async move {
            // The time runs on the clock of the server.
            let mut late = sleep_of(&shared, Some(generation), REQUEST_TIMEOUT);
            let sent = {
                let mut state = shared.lock();
                let state = &mut *state;
                let now = state.now;
                let way = way(state);
                let gone = (state.pair.lease.as_ref()).is_none_or(|it| it.is_gone(node, now));
                if gone {
                    // The connection is refused, or nothing answers it.
                    Err(state.rng.chance(0.5).then_some(way))
                } else {
                    let (reply, answer) = oneshot::channel();
                    let renewed = state.pair.reads(node, now).as_micros().to_string();
                    let what = What::Asks(request, renewed);
                    state.after(way, Timer::Lease(Box::new(Mail { node, what, reply })));
                    Ok(answer)
                }
            };
            let answer = match sent {
                Ok(answer) => answer,
                Err(refused) => {
                    match refused {
                        Some(way) => sleep(&shared, way).await,
                        None => late.await,
                    }
                    let reason = "no connection to the API server".to_owned();
                    return Err(Failure::NotDone(reason));
                }
            };
            let answer = tokio::select! {
                biased;
                answer = answer => answer.ok(),
                () = &mut late => None,
            };
            answer.unwrap_or_else(|| {
                let reason = "no answer of the API server".to_owned();
                Err(Failure::Unknown(reason))
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(leader: usize, term: u64) -> Record {
        Record {
            leader: name(leader),
            term,
            in_sync: None,
        }
    }

    fn done(answer: Answer) -> Lease {
        answer.expect("the write is done").expect("a Lease")
    }

    #[test]
    fn the_api_server_refuses_a_write_that_names_an_old_version() {
        let mut cluster = Cluster::default();
        let does = |cluster: &mut Cluster, request| cluster.does(request, String::new());
        assert_eq!(does(&mut cluster, Request::Read), Ok(None));
        let first = done(does(&mut cluster, Request::Create(record(0, 1))));
        assert_eq!(
            does(&mut cluster, Request::Create(record(1, 1))),
            Err(Failure::Conflict)
        );
        let renews = Request::Replace(first.clone(), record(0, 1));
        let second = done(does(&mut cluster, renews));
        assert_eq!(
            does(&mut cluster, Request::Replace(first, record(1, 2))),
            Err(Failure::Conflict)
        );
        assert_eq!(cluster.leader(), Some(0));
        // A late write does not bring a deleted Lease back, and a new Lease
        // has a new version.
        cluster.delete();
        assert_eq!(
            does(&mut cluster, Request::Replace(second.clone(), record(0, 1))),
            Err(Failure::Conflict)
        );
        let third = done(does(&mut cluster, Request::Create(record(0, 1))));
        assert_ne!(third.version, second.version);
    }

    #[test]
    fn the_lease_names_the_leader_and_the_other_server_in_sync() {
        let mut cluster = Cluster::default();
        assert!(cluster.names(0, 1).is_err());
        let mut record = record(0, 1);
        record.in_sync = Some(name(1));
        done(cluster.does(Request::Create(record), String::new()));
        assert_eq!(cluster.names(0, 1), Ok(()));
        assert!(cluster.names(0, 2).is_err());
        assert!(cluster.names(1, 1).is_err());
    }
}
