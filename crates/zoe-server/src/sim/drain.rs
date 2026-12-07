//! The actor of the drain of a run (`Simulation::drain`).
//!
//! The actor waits until the clients saw a number of commits
//! acknowledged, or until the writers end. Then it sends
//! `POST /admin/drain` for the storage to the admin port. At the report,
//! it checks that the lock table of the store is empty and that the last
//! tid of the store is the last tid of the report. It waits, checks the
//! last tid again, and sends `POST /admin/resume`. A call whose connection
//! breaks goes again: both calls give the same reply when they come
//! twice. Each check that fails is a fault of the report.

use std::sync::Arc;
use std::time::Duration;

use serde_json::Value as Json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zoe_core::Tid;

use super::net::{self, SimStream};
use super::rng::Rng;
use super::world::{Shared, sleep};
use crate::protocol::STORAGE_NAME;

/// The wait of the actor between two checks of the commits, and before it
/// connects again.
const PAUSE: Duration = Duration::from_millis(1);

/// The actor of the drain.
pub(crate) struct SimDrain {
    pub(crate) shared: Arc<Shared>,
    /// The id of the actor among the clients of the network.
    pub(crate) id: usize,
    /// The acknowledged commits before the drain.
    pub(crate) after: usize,
    pub(crate) rng: Rng,
}

impl SimDrain {
    /// Drain the storage, check the store, and resume the storage.
    pub(crate) async fn run(mut self) {
        self.drain().await;
        self.shared.lock().drain_done = true;
    }

    async fn drain(&mut self) {
        loop {
            {
                let state = self.shared.lock();
                if state.server.halted {
                    return;
                }
                if state.acked.len() >= self.after || state.clients_done >= state.clients {
                    break;
                }
            }
            sleep(&self.shared, PAUSE).await;
        }
        self.trace("drains the storage");
        let Some((status, reply)) = self.call("drain").await else {
            return;
        };
        let state = &reply["storages"][0];
        let last = state["last_tid"].as_str().and_then(Tid::parse);
        let Some(last) = last.filter(|_| status == 200 && state["state"] == "drained") else {
            self.fault(format!("the drain replies {status}: {reply}"));
            return;
        };
        self.trace(&format!(
            "gets the report of the drain at {}: {} connections closed, {} transactions finished, {} aborted",
            last.repr(),
            state["connections_closed"],
            state["transactions_finished"],
            state["transactions_aborted"]
        ));
        self.shared.lock().drains += 1;
        self.check(last, "at the report");
        let quiet = self
            .rng
            .between(Duration::from_millis(1), Duration::from_millis(200));
        sleep(&self.shared, quiet).await;
        self.check(last, "before the resume");
        self.trace("resumes the storage");
        let Some((status, reply)) = self.call("resume").await else {
            return;
        };
        if status != 200 || reply["storages"][0]["state"] != "serving" {
            self.fault(format!("the resume replies {status}: {reply}"));
        }
    }

    fn trace(&self, text: &str) {
        self.shared.lock().trace(format!("c{} {text}", self.id));
    }

    fn fault(&self, fault: String) {
        let mut state = self.shared.lock();
        state.trace(format!("c{} finds a fault: {fault}", self.id));
        state.drain_faults.push(fault);
    }

    /// Check that the store holds no lock and that its last tid is `last`,
    /// the last tid of the report of the drain.
    fn check(&self, last: Tid, when: &str) {
        let found = {
            let state = self.shared.lock();
            let Some(store) = state.server.store.as_ref() else {
                return;
            };
            (store.lock_table_is_empty(), store.last_transaction())
        };
        if !found.0 {
            self.fault(format!("the lock table holds a lock {when}"));
        }
        if found.1 != last {
            self.fault(format!(
                "the last tid is {} {when}, after the last tid {} of the report",
                found.1.repr(),
                last.repr()
            ));
        }
    }

    /// Send `POST /admin/NAME` for the storage until a whole reply comes.
    /// Return its status and its JSON object, or `None` when the store did
    /// not open again.
    async fn call(&self, name: &str) -> Option<(u16, Json)> {
        loop {
            if self.shared.lock().server.halted {
                return None;
            }
            if let Ok(stream) = net::connect_admin(&self.shared, self.id).await
                && let Some(reply) = request(stream, name).await
            {
                return Some(reply);
            }
            self.trace(&format!("gets no reply to the {name}"));
            sleep(&self.shared, PAUSE).await;
        }
    }
}

/// Send `POST /admin/NAME` for the storage on `stream`. Return the status
/// and the JSON object of the reply, or `None` when the reply does not
/// come whole.
async fn request(mut stream: SimStream, name: &str) -> Option<(u16, Json)> {
    let request =
        format!("POST /admin/{name}?storage={STORAGE_NAME} HTTP/1.1\r\nHost: zoe\r\n\r\n");
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.ok()?;
    let end = bytes.windows(4).position(|w| w == b"\r\n\r\n")?;
    let status = String::from_utf8_lossy(&bytes[..end])
        .split(' ')
        .nth(1)?
        .parse()
        .ok()?;
    let reply = serde_json::from_slice(&bytes[end + 4..]).ok()?;
    Some((status, reply))
}
