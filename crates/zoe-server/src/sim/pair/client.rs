//! The clients of a pair: the writers, the consumer of the outbox and the
//! one that packs. Each of them runs `zoe-client`.
//!
//! A client knows both servers and tries them in turn, so it finds the one
//! that serves clients. A read that lacks a commit that a client saw
//! acknowledged is a fault, on whichever server it runs:
//!
//! - the last tid of a new connection is not before the newest acknowledged
//!   commit;
//! - a load gives no serial before one that a client got or committed.
//!
//! With an election, a leader that lost its lead can give an old state for a
//! moment. So only what a client saw in its term or in one before it counts
//! there (`oracle::Seen::floor`).

use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use rmpv::Value;
use zoe_client::{Client, Error, Options};
use zoe_core::{Flavour, Oid, Tid};
use zoe_wire::extension::{KV, OUTBOX, SEQUENCES};

use super::super::common::{self, ADDR, OIDS, TRIES};
use super::super::rng::Rng;
use super::super::server::SimRuntime;
use super::super::world::{Shared, sleep};
use super::NODES;
use super::oracle::{Leads, Writes};
use crate::protocol::STORAGE_NAME;

/// The oids of the blobs, after the shared oids.
pub(super) const BLOBS: RangeInclusive<u64> = OIDS + 1..=OIDS + 3;

/// The oid of the large record, which goes into a direct batch.
pub(super) const LARGE: u64 = OIDS + 4;

/// The oid of the record that the try number 0 writes for itself. The next
/// tries have the next oids. The root names each of them.
pub(super) const OWN: u64 = 1_000;

/// The most tries of a run.
pub(super) const MOST_TRIES: u64 = 1_000;

/// The oid of the garbage of the try number 0: nothing names it.
const GARBAGE: u64 = 1_000_000;

/// The names of the sequence, of the two namespaces, and of the topic and
/// the consumer of the outbox.
pub(super) const SEQUENCE: &str = "ids";
pub(super) const DURABLE: &str = "settings";
pub(super) const EPHEMERAL: &str = "sessions";
pub(super) const TOPIC: &str = "news";
pub(super) const CONSUMER: &str = "reader";

/// The keys of each namespace.
const KEYS: u64 = 4;

/// The longest pause of a writer before a transaction.
const THINK: Duration = Duration::from_millis(1_500);

/// The pauses between two connects, and between two reads of the consumer.
const PAUSE: (Duration, Duration) = (Duration::from_millis(20), Duration::from_millis(700));

/// The pickle of a `ZODB.blob.Blob`.
const BLOB: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// The end of one try of a transaction. A commit gives its tid.
type Outcome = common::Outcome<Tid>;

/// Return a record of a `PersistentMapping` that holds `value`.
pub(super) fn mapping(value: &[u8]) -> Vec<u8> {
    let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.".to_vec();
    pickle.extend_from_slice(b"\x80\x03}q\x00X\x01\x00\x00\x00vq\x01B");
    let length = u32::try_from(value.len()).expect("a small value");
    pickle.extend_from_slice(&length.to_le_bytes());
    pickle.extend_from_slice(value);
    pickle.extend_from_slice(b"q\x02s.");
    pickle
}

/// Return the root record of a run: a list that names each oid of `oids`.
pub(super) fn root(oids: impl Iterator<Item = u64>) -> Vec<u8> {
    let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03](".to_vec();
    for oid in oids {
        pickle.extend_from_slice(b"C\x08");
        pickle.extend_from_slice(&oid.to_be_bytes());
        pickle.extend_from_slice(b"h\x00\x86Q");
    }
    pickle.extend_from_slice(b"e.");
    pickle
}

/// What each client of a pair has.
pub(super) struct Actor {
    pub(super) shared: Arc<Shared>,
    /// The number of the client.
    pub(super) id: usize,
    pub(super) rng: Rng,
    /// The server that the next connect tries.
    pub(super) node: usize,
}

impl Actor {
    fn trace(&self, text: &str) {
        self.shared.lock().trace(format!("c{} {text}", self.id));
    }

    async fn pause(&mut self) {
        let pause = self.rng.between(PAUSE.0, PAUSE.1);
        sleep(&self.shared, pause).await;
    }

    /// Return the server and the term of the last connection.
    fn leader(&self) -> Leads {
        self.shared.lock().pair.served[&self.id]
    }

    /// Connect to the server that serves clients. Try again until one does.
    async fn connect(&mut self) -> Client {
        let options = Options {
            extensions: [SEQUENCES, KV, OUTBOX].map(str::to_owned).to_vec(),
            ..Options::default()
        };
        loop {
            let (before, times) = {
                let state = self.shared.lock();
                (state.pair.seen.newest.clone(), state.pair.seen.times())
            };
            let runtime = Arc::new(SimRuntime::client(&self.shared, self.id));
            let address = SocketAddr::new(ADDR.ip(), ADDR.port() + self.node as u16);
            match Client::open(runtime, address, STORAGE_NAME, &options).await {
                Ok(client) => {
                    let last = client.last_transaction().0;
                    self.trace(&format!("registers at the tid {last:x}"));
                    let by = self.leader();
                    let (newest, counts) = {
                        let seen = &self.shared.lock().pair.seen;
                        // A person can give up commits during the connect.
                        (seen.floor(&before, by), seen.times() == times)
                    };
                    if counts && last < newest {
                        self.fault(format!(
                            "registers at {last:x}, before the acknowledged commit {newest:x}"
                        ));
                    }
                    return client;
                }
                Err(error) => self.trace(&format!("does not connect: {error}")),
            }
            self.node = (self.node + 1) % NODES;
            self.pause().await;
        }
    }

    fn fault(&self, text: String) {
        let mut state = self.shared.lock();
        let at = state.now.as_millis();
        let fault = format!("at {at} ms, c{} {text}", self.id);
        state.trace(format!("fault: {fault}"));
        state.pair.seen.faults.push(fault);
    }

    fn done(&self) {
        self.trace("is done");
        self.shared.lock().pair.running -= 1;
    }
}

/// Return the outcome of a call that failed before the finish.
fn failed(error: &Error) -> Outcome {
    match error {
        Error::Disconnected => Outcome::Lost { in_finish: false },
        _ => Outcome::Retry,
    }
}

/// A client that commits transactions.
pub(super) struct Writer {
    pub(super) actor: Actor,
    pub(super) transactions: usize,
}

impl Writer {
    /// Run the transactions of the writer, then close its connection.
    pub(super) async fn run(mut self) {
        let mut connection: Option<Client> = None;
        'transactions: for t in 0..self.transactions {
            let think = self.actor.rng.between(Duration::ZERO, THINK);
            sleep(&self.actor.shared, think).await;
            for _ in 0..TRIES {
                let client = match connection.take() {
                    Some(client) => client,
                    None => self.actor.connect().await,
                };
                let number = {
                    let mut state = self.actor.shared.lock();
                    state.pair.tries += 1;
                    state.pair.tries - 1
                };
                if number >= MOST_TRIES {
                    self.actor.fault("has no try left".to_owned());
                    break 'transactions;
                }
                let label = format!("c{} t{t} #{number}", self.actor.id);
                match self.commit(&client, &label, number).await {
                    Outcome::Acked(tid) => {
                        self.acknowledge(&label, tid);
                        connection = Some(client);
                        break;
                    }
                    Outcome::Retry => {
                        connection = Some(client);
                        self.actor.pause().await;
                    }
                    Outcome::Lost { in_finish } => {
                        self.actor.trace("lost its connection");
                        if in_finish {
                            // The commit can be in the store.
                            let mut state = self.actor.shared.lock();
                            state.pair.seen.unknown.insert(label);
                            break;
                        }
                    }
                }
            }
        }
        if let Some(client) = connection {
            client.close().await;
        }
        self.actor.shared.lock().pair.writing -= 1;
        self.actor.done();
    }

    /// Note the commit `label`, which the server acknowledged with `tid`.
    fn acknowledge(&self, label: &str, tid: Tid) {
        let mut state = self.actor.shared.lock();
        state.trace(format!("{label} commits tid {:x}", tid.0));
        let writes = state.pair.seen.written.get(label);
        let oids: Vec<u64> = writes.map_or_else(Vec::new, |writes| {
            let blobs = writes.blobs.iter().map(|(oid, _)| *oid);
            writes
                .records
                .iter()
                .map(|(oid, _)| *oid)
                .chain(blobs)
                .collect()
        });
        let by = state.pair.served[&self.actor.id];
        for oid in oids {
            state.pair.seen.reads(oid, tid.0, by);
        }
        let now = state.now;
        state.pair.acknowledge(label, tid.0, by, now);
    }

    /// Return the current serial of `oid`. No later load of a client may
    /// give an older one.
    async fn serial(&self, client: &Client, oid: u64) -> Result<Tid, Outcome> {
        let shared = &self.actor.shared;
        let by = self.actor.leader();
        let known = shared.lock().pair.seen.known(oid, by);
        let load = client.load(Oid(oid));
        let (serial, _) = common::load_after(shared, self.actor.id, oid, known, load).await?;
        shared.lock().pair.seen.reads(oid, serial.0, by);
        Ok(serial)
    }

    /// Return what the try `label` writes.
    fn choose(&mut self, label: &str) -> Writes {
        let rng = &mut self.actor.rng;
        let mut writes = Writes::default();
        for oid in common::oids(rng) {
            let value = format!("{label} oid {oid}");
            writes.records.push((oid, mapping(value.as_bytes())));
        }
        let filled = |size: u64| {
            label
                .bytes()
                .cycle()
                .take(size as usize)
                .collect::<Vec<u8>>()
        };
        if rng.chance(0.2) {
            let size = 5_000 + rng.below(5_000);
            writes.records.push((LARGE, mapping(&filled(size))));
        }
        if rng.chance(0.25) {
            let oid = BLOBS.start() + rng.below(3);
            writes.blobs.push((oid, filled(1 + rng.below(20_000))));
        }
        let key = |rng: &mut Rng| format!("key {}", rng.below(KEYS)).into_bytes();
        if rng.chance(0.3) {
            let value = rng.chance(0.75).then(|| label.into());
            writes.durable.push((key(rng), value));
        }
        if rng.chance(0.3) {
            writes.ephemeral.push((key(rng), label.into()));
        }
        writes.message = rng.chance(0.4).then(|| label.into());
        writes
    }

    /// Try one transaction, whose description is `label`.
    async fn commit(&mut self, client: &Client, label: &str, number: u64) -> Outcome {
        match self.stage(client, label, number).await {
            Ok(txn) => match txn.finish().await {
                Ok(tid) => Outcome::Acked(tid),
                // An error of the server does not tell if the commit is
                // durable.
                Err(_) => Outcome::Lost { in_finish: true },
            },
            Err(outcome) => outcome,
        }
    }

    /// Store what the try writes, and vote.
    async fn stage(
        &mut self,
        client: &Client,
        label: &str,
        number: u64,
    ) -> Result<zoe_client::Transaction, Outcome> {
        let mut writes = self.choose(label);
        let mut serials = Vec::new();
        for (oid, _) in writes.records.iter().chain(&writes.blobs) {
            serials.push(self.serial(client, *oid).await?);
        }
        if self.actor.rng.chance(0.3) {
            let value = client.sequence_next(SEQUENCE).await;
            let value = value.map_err(|error| failed(&error))?;
            let by = self.actor.leader();
            self.actor.shared.lock().pair.seen.value(value, by);
            writes.value = Some(value);
        }
        let ttl = [0.5, 5.0, 60.0, 1e6][self.actor.rng.below(4) as usize];
        let garbage = self.actor.rng.chance(0.3);
        self.write(client, label, number, &writes, &serials, ttl, garbage)
            .await
            .map_err(|error| failed(&error))
    }

    /// Send the writes of a try, with a record of its own and maybe with
    /// garbage, then the vote.
    #[expect(clippy::too_many_arguments, reason = "each one is a part of the try")]
    async fn write(
        &self,
        client: &Client,
        label: &str,
        number: u64,
        writes: &Writes,
        serials: &[Tid],
        ttl: f64,
        garbage: bool,
    ) -> Result<zoe_client::Transaction, Error> {
        let mut txn = client.begin(b"", label.as_bytes(), b"").await?;
        let (records, blobs) = serials.split_at(writes.records.len());
        for ((oid, data), serial) in writes.records.iter().zip(records) {
            txn.store(Oid(*oid), *serial, data).await?;
        }
        for ((oid, bytes), serial) in writes.blobs.iter().zip(blobs) {
            txn.store_blob(Oid(*oid), *serial, BLOB, bytes).await?;
        }
        let own = mapping(label.as_bytes());
        txn.store(Oid(OWN + number), Tid::ZERO, &own).await?;
        if garbage {
            txn.store(Oid(GARBAGE + number), Tid::ZERO, &own).await?;
        }
        for (key, value) in &writes.durable {
            match value {
                Some(value) => {
                    txn.kv_set(Flavour::Durable, DURABLE, key, value, None)
                        .await?;
                }
                None => txn.kv_delete(Flavour::Durable, DURABLE, key).await?,
            }
        }
        for (key, value) in &writes.ephemeral {
            txn.kv_set(Flavour::Ephemeral, EPHEMERAL, key, value, Some(ttl))
                .await?;
        }
        if let Some(message) = &writes.message {
            txn.outbox_put(TOPIC.as_bytes(), message).await?;
        }
        let seen = writes.clone();
        self.actor
            .shared
            .lock()
            .pair
            .seen
            .written
            .insert(label.to_owned(), seen);
        txn.vote().await?;
        Ok(txn)
    }
}

/// The consumer of the outbox. It reads and acknowledges messages until
/// each writer ended and nothing is left.
pub(super) struct Consumer {
    pub(super) actor: Actor,
    /// The server and the term that gave the last position.
    pub(super) at: Option<Leads>,
}

/// The most reads in a row that fail with an error of the server. A server
/// that stops its clients refuses the calls for some seconds.
const REFUSED: usize = 100;

impl Consumer {
    pub(super) async fn run(mut self) {
        let mut connection: Option<Client> = None;
        let mut refused = 0;
        loop {
            let last = self.actor.shared.lock().pair.writing == 0;
            let client = match connection.take() {
                Some(client) => client,
                None => self.actor.connect().await,
            };
            match self.read(&client).await {
                Ok(0) if last => {
                    client.close().await;
                    break;
                }
                Ok(_) => {
                    refused = 0;
                    connection = Some(client);
                }
                Err(Error::Disconnected) => {}
                Err(error) => {
                    refused += 1;
                    if refused == REFUSED {
                        self.actor.fault(format!("reads no message: {error}"));
                        break;
                    }
                    connection = Some(client);
                }
            }
            self.actor.pause().await;
        }
        self.actor.done();
    }

    /// Read the messages after the position and acknowledge them. Return how
    /// many came. The position can go back only when the leader changes: it
    /// needs no confirmation of the standby.
    async fn read(&mut self, client: &Client) -> Result<usize, Error> {
        let (topic, consumer) = (TOPIC.as_bytes(), CONSUMER.as_bytes());
        let position = client.outbox_subscribe(topic, consumer).await?;
        let by = self.actor.leader();
        let same = self.at.replace(by) == Some(by);
        let acknowledged = {
            let mut state = self.actor.shared.lock();
            let seen = &mut state.pair.seen;
            seen.subscribed.get_or_insert(position.0);
            std::mem::replace(&mut seen.position, position.0)
        };
        if same && position.0 < acknowledged {
            self.actor.fault(format!(
                "is at the message {:x}, and acknowledged {acknowledged:x}",
                position.0
            ));
        }
        let messages = client.outbox_read(topic, consumer, None, 5).await?;
        let Some((last, ..)) = messages.last() else {
            return Ok(0);
        };
        let (last, count) = (*last, messages.len());
        {
            let mut state = self.actor.shared.lock();
            let got = messages.into_iter().map(|(tid, _, bytes)| (tid.0, bytes));
            state.pair.seen.messages.extend(got);
        }
        let position = client.outbox_acknowledge(topic, consumer, last).await?;
        self.actor.shared.lock().pair.seen.position = position.0;
        Ok(count)
    }
}

/// Pack the server that serves clients, as `zeopack` does. Without `back`,
/// the pack is at the last tid.
pub(super) async fn pack(mut actor: Actor, back: Option<Duration>) {
    let client = actor.connect().await;
    let time = {
        let state = actor.shared.lock();
        let now = state.now;
        // A time after the last tid packs at the last tid.
        let ahead = Duration::from_secs(1_000_000);
        match back {
            Some(back) => state.pair.right(now).saturating_sub(back),
            None => state.pair.right(now) + ahead,
        }
    };
    actor.trace("packs");
    let args = vec![Value::F64(time.as_secs_f64()), Value::Boolean(true)];
    let packed = client.call("pack", args).await;
    {
        let mut state = actor.shared.lock();
        // A pack that stopped leaves rows that the pack of the other server
        // removes. Only a pack at the last tid is sure to remove them: a
        // pack before the tid of the last one does nothing.
        let repairs = packed.is_ok() && back.is_none();
        state.pair.cut_pack = packed.is_err() || (state.pair.cut_pack && !repairs);
        state.pair.packers.remove(&actor.id);
        let how = if packed.is_ok() {
            "a pack"
        } else {
            "a cut pack"
        };
        state.pair.count(how);
    }
    match packed {
        Ok(_) => actor.trace("packed"),
        Err(error) => actor.trace(&format!("did not pack: {error}")),
    }
    client.close().await;
    actor.done();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_records_of_a_run_read_as_pickles() {
        let references = |pickle: &[u8]| {
            let found = zoe_pickle::persistent_ids(pickle).unwrap();
            found.len()
        };
        assert_eq!(references(&root([1, 2, 300].into_iter())), 3);
        assert_eq!(references(&mapping(&[7; 300])), 0);
        assert_eq!(references(BLOB), 0);
    }
}
