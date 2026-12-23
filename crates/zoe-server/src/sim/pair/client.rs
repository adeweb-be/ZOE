//! The clients of a pair: the writers, the consumer of the outbox, the one
//! that packs, and the two that unlink objects and link them again. Each of
//! them runs `zoe-client`.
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
use zoe_core::{Flavour, Oid, Tid, undo_id};
use zoe_pickle::PersistentId;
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

/// The oid of the first holder. A holder names one object or none, and the
/// root names each holder. Each linker has `HOLDERS` of them.
pub(super) const HOLDER: u64 = LARGE + 1;
const HOLDERS: u64 = 8;

/// The oid of the first object that an undo links again. A pack removes such
/// an object before the old records and the garbage.
const UNDONE: u64 = 30;

/// The oid of the first object that a new revision of its holder links again.
/// A pack removes such an object last, so the link can come before that.
const LINKED: u64 = 2_000_000;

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

/// Return each holder with its object.
pub(super) fn pairs() -> Vec<(u64, u64)> {
    let of = |again: Again| (0..HOLDERS).map(move |n| again.pair(n));
    of(Again::Undo).chain(of(Again::Link)).collect()
}

/// Return a record that names each oid of `oids`: the root of a run, or a
/// holder.
pub(super) fn names(oids: impl Iterator<Item = u64>) -> Vec<u8> {
    let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03](".to_vec();
    for oid in oids {
        pickle.extend_from_slice(b"C\x08");
        pickle.extend_from_slice(&oid.to_be_bytes());
        pickle.extend_from_slice(b"h\x00\x86Q");
    }
    pickle.extend_from_slice(b"e.");
    pickle
}

/// Return the oids that `record` names.
pub(super) fn named(record: &[u8]) -> Vec<u64> {
    let ids = zoe_pickle::persistent_ids(record).expect("a record of a run is a pickle");
    let oids = ids.iter().filter_map(PersistentId::oid_u64);
    oids.map(|oid| oid.expect("an oid has 8 bytes")).collect()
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

    /// Load the current serial and the record of `oid`. No later load of a
    /// client may give an older serial.
    async fn load(&self, client: &Client, oid: u64) -> Result<(Tid, Option<Vec<u8>>), Outcome> {
        let by = self.leader();
        let known = self.shared.lock().pair.seen.known(oid, by);
        let load = client.load(Oid(oid));
        let loaded = common::load_after(&self.shared, self.id, oid, known, load).await?;
        let mut state = self.shared.lock();
        state.pair.seen.reads(oid, loaded.0.0, by);
        Ok(loaded)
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
        state.pair.acknowledge(Some(label), tid.0, by, now);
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
            serials.push(self.actor.load(client, *oid).await?.0);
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
    actor.shared.lock().pair.packs += 1;
    let packed = client.call("pack", args).await;
    {
        let mut state = actor.shared.lock();
        state.pair.packs -= 1;
        state.pair.packed += 1;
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

/// The longest time for which an object stays unlinked, when nothing comes
/// that the client waits for.
const PATIENCE: (Duration, Duration) = (Duration::from_secs(2), Duration::from_secs(15));

/// The time between two looks of a client that waits.
const LOOK: (Duration, Duration) = (Duration::from_millis(50), Duration::from_millis(150));

/// How a `Linker` links an object again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Again {
    /// It undoes the transaction that unlinked the object, once another
    /// server leads. The undo never writes the object. The store refuses an
    /// undo at or before its last pack, so the object is there after each
    /// undo.
    Undo,
    /// It writes a new revision of the holder, once a pack runs.
    Link,
}

impl Again {
    /// Return the holder number `n` and its object.
    fn pair(self, n: u64) -> (u64, u64) {
        match self {
            Self::Undo => (HOLDER + n, UNDONE + n),
            Self::Link => (HOLDER + HOLDERS + n, LINKED + n),
        }
    }
}

/// An object that a linker unlinked.
#[derive(Clone, Copy, Debug)]
struct Unlinked {
    holder: u64,
    object: u64,
    /// The term in which the client saw it unlinked.
    term: u64,
    /// The packs that ended before the client unlinked it.
    packed: usize,
}

/// A client that unlinks one object after the other, and links each one again
/// some time later. No other client writes its holders.
///
/// **A new link can come too late.** A pack at or after the transaction that
/// unlinked an object can remove it, and no pack finds a link that comes
/// after that. ZODB has the same limit. So the client links an object again
/// only while no pack ended since then, and looks if the object is there
/// after the commit. Then the pack that runs keeps the object, on both
/// servers. When the object is gone, or when the client cannot tell, it takes
/// the link back.
///
/// The transactions have no label: a pack can remove their rows.
pub(super) struct Linker {
    pub(super) actor: Actor,
    again: Again,
    connection: Option<Client>,
}

impl Linker {
    pub(super) fn new(actor: Actor, again: Again) -> Self {
        Self {
            actor,
            again,
            connection: None,
        }
    }

    /// Unlink each object and link it again, until each writer ended.
    pub(super) async fn run(mut self) {
        for n in 0..HOLDERS {
            if self.is_over() {
                break;
            }
            let Some(unlinked) = self.unlink(n).await else {
                continue;
            };
            self.wait(unlinked).await;
            match self.again {
                Again::Undo => self.undo(unlinked).await,
                Again::Link => self.link(unlinked).await,
            }
        }
        if let Some(client) = self.connection.take() {
            client.close().await;
        }
        self.actor.done();
    }

    /// Tell if each writer ended.
    fn is_over(&self) -> bool {
        self.actor.shared.lock().pair.writing == 0
    }

    fn count(&self, what: &str) {
        self.actor.shared.lock().pair.count(what);
    }

    /// Connect, unless the last connection is still there.
    async fn connect(&mut self) {
        if self.connection.is_none() {
            self.connection = Some(self.actor.connect().await);
        }
    }

    fn client(&self) -> &Client {
        self.connection.as_ref().expect("the linker connected")
    }

    /// Get ready for the next try after `outcome`.
    async fn retry(&mut self, outcome: Outcome) {
        if matches!(outcome, Outcome::Lost { .. }) {
            self.actor.trace("lost its connection");
            self.connection = None;
        }
        self.actor.pause().await;
    }

    /// Return the serial of `holder`, and if it names its object.
    async fn holds(&self, holder: u64) -> Result<(Tid, bool), Outcome> {
        let (serial, record) = self.actor.load(self.client(), holder).await?;
        let record = record.ok_or(Outcome::Retry)?;
        Ok((serial, !named(&record).is_empty()))
    }

    /// Tell if the server holds `object`.
    async fn has(&self, object: u64) -> Result<bool, Outcome> {
        let load = self.client().load(Oid(object));
        let Actor { shared, id, .. } = &self.actor;
        // A pack can remove the object, so no serial is known.
        let (_, record) = common::load_after(shared, *id, object, 0, load).await?;
        Ok(record.is_some())
    }

    /// Commit a revision of `holder` over `serial` that names `object`, or
    /// nothing without one.
    async fn write(&self, holder: u64, serial: Tid, object: Option<u64>) -> Outcome {
        let staged = async {
            let mut txn = self.client().begin(b"", b"", b"").await?;
            let record = names(object.into_iter());
            txn.store(Oid(holder), serial, &record).await?;
            txn.vote().await?;
            Ok::<_, Error>(txn)
        };
        match staged.await {
            Ok(txn) => self.finish(txn, holder).await,
            Err(error) => failed(&error),
        }
    }

    /// Commit the undo of the transaction `tid`, which wrote only `holder`.
    /// Return `None` when the server refuses it.
    async fn revert(&self, holder: u64, tid: Tid) -> Option<Outcome> {
        let staged = async {
            let mut txn = self.client().begin(b"", b"", b"").await?;
            txn.undo(&undo_id(tid)).await?;
            txn.vote().await?;
            Ok::<_, Error>(txn)
        };
        match staged.await {
            Ok(txn) => Some(self.finish(txn, holder).await),
            Err(Error::Server { class, message, .. }) if class.contains("UndoError") => {
                self.actor.trace(&format!("does not undo: {message}"));
                None
            }
            Err(error) => Some(failed(&error)),
        }
    }

    /// Finish `txn`, which writes `holder`.
    async fn finish(&self, txn: zoe_client::Transaction, holder: u64) -> Outcome {
        let Ok(tid) = txn.finish().await else {
            return Outcome::Lost { in_finish: true };
        };
        let by = self.actor.leader();
        let mut state = self.actor.shared.lock();
        let text = format!("c{} writes the holder {holder}", self.actor.id);
        state.trace(format!("{text} at the tid {:x}", tid.0));
        state.pair.seen.reads(holder, tid.0, by);
        let now = state.now;
        state.pair.acknowledge(None, tid.0, by, now);
        Outcome::Acked(tid)
    }

    /// Unlink the object number `n`. Return `None` when its holder names
    /// nothing at the start, or when no try passes.
    async fn unlink(&mut self, n: u64) -> Option<Unlinked> {
        let (holder, object) = self.again.pair(n);
        let packed = self.actor.shared.lock().pair.packed;
        let mut tried = false;
        for _ in 0..TRIES {
            self.connect().await;
            let outcome = match self.holds(holder).await {
                Ok((_, false)) if !tried => return None,
                // The last try got no reply, and its commit is there.
                Ok((serial, false)) => Outcome::Acked(serial),
                Ok((serial, true)) => {
                    tried = true;
                    self.write(holder, serial, None).await
                }
                Err(outcome) => outcome,
            };
            if let Outcome::Acked(_) = outcome {
                let term = self.actor.leader().1;
                if self.again == Again::Undo {
                    let pair = &mut self.actor.shared.lock().pair;
                    pair.unlinked.insert(object);
                }
                return Some(Unlinked {
                    holder,
                    object,
                    term,
                    packed,
                });
            }
            self.retry(outcome).await;
        }
        None
    }

    /// Wait for the moment to link the object of `unlinked` again: another
    /// server leads, or a pack runs. Each wait ends some time later too, and
    /// with the last writer.
    async fn wait(&mut self, unlinked: Unlinked) {
        let patience = self.actor.rng.between(PATIENCE.0, PATIENCE.1);
        let until = self.actor.shared.now() + patience;
        loop {
            let pause = self.actor.rng.between(LOOK.0, LOOK.1);
            sleep(&self.actor.shared, pause).await;
            let state = self.actor.shared.lock();
            let pair = &state.pair;
            let (packs, late) = (pair.packs > 0, state.now >= until);
            let comes = match self.again {
                // The leader can be lost in its pack.
                Again::Undo => pair.last_term() > unlinked.term || late && !packs,
                Again::Link => packs || late,
            };
            if comes || pair.writing == 0 {
                return;
            }
        }
    }

    /// Undo the transaction that unlinked the object of `unlinked`.
    async fn undo(&mut self, unlinked: Unlinked) {
        let object = unlinked.object;
        self.actor.shared.lock().pair.unlinked.remove(&object);
        for _ in 0..TRIES {
            self.connect().await;
            match self.try_undo(unlinked).await {
                Ok(()) => break,
                Err(outcome) => self.retry(outcome).await,
            }
        }
    }

    /// Try the undo once, and look if the object is there after it. An error
    /// asks for the next try.
    async fn try_undo(&self, unlinked: Unlinked) -> Result<(), Outcome> {
        let Unlinked { holder, object, .. } = unlinked;
        let (serial, names) = self.holds(holder).await?;
        // The undo of the last try can be there. The transaction can also be
        // gone with its leader.
        if !names {
            // The serial is the tid of the transaction that unlinked it.
            match self.revert(holder, serial).await {
                Some(Outcome::Acked(_)) => self.undone(unlinked),
                Some(outcome) => return Err(outcome),
                None => {
                    self.count("a refused undo");
                    return Ok(());
                }
            }
        }
        if !self.has(object).await? {
            let text = format!("does not load the object {object}, which {holder} names");
            self.actor.fault(text);
        }
        Ok(())
    }

    /// Count an undo that passed.
    fn undone(&self, unlinked: Unlinked) {
        let (_, term) = self.actor.leader();
        let pair = &mut self.actor.shared.lock().pair;
        pair.count("an undo");
        if term > unlinked.term {
            pair.count("an undo on a new leader");
            if pair.gone.remove(&unlinked.object) {
                pair.count("an undo of what the old leader removed");
            }
        }
    }

    /// Link the object of `unlinked` again with a new revision of its holder.
    async fn link(&mut self, unlinked: Unlinked) {
        for _ in 0..TRIES {
            self.connect().await;
            match self.try_link(unlinked).await {
                Ok(true) => break,
                Ok(false) => return self.take_back(unlinked.holder).await,
                Err(outcome) => self.retry(outcome).await,
            }
        }
    }

    /// Try the new link once. Return false when the client must take it back.
    /// An error asks for the next try.
    async fn try_link(&self, unlinked: Unlinked) -> Result<bool, Outcome> {
        let Unlinked { holder, object, .. } = unlinked;
        let (serial, names) = self.holds(holder).await?;
        let there = self.has(object).await?;
        let (runs, ended) = {
            let pair = &self.actor.shared.lock().pair;
            (pair.packs > 0, pair.packed > unlinked.packed)
        };
        // The transaction that unlinked the object can be gone with its leader.
        if names || !there || ended {
            return Ok(true);
        }
        match self.write(holder, serial, Some(object)).await {
            Outcome::Acked(_) => {}
            Outcome::Lost { in_finish: true } => return Ok(false),
            outcome => return Err(outcome),
        }
        let sure = matches!(self.has(object).await, Ok(true));
        if sure && runs {
            self.count("a link during a pack");
        }
        Ok(sure)
    }

    /// Unlink the object of `holder`, until a server acknowledges it. The
    /// commit of a link without a reply can still come. This commit then meets
    /// a conflict, and the next try comes after it.
    async fn take_back(&mut self, holder: u64) {
        loop {
            self.connect().await;
            let outcome = match self.holds(holder).await {
                Ok((serial, _)) => self.write(holder, serial, None).await,
                Err(outcome) => outcome,
            };
            if let Outcome::Acked(_) = outcome {
                break;
            }
            self.retry(outcome).await;
        }
        let pair = &mut self.actor.shared.lock().pair;
        pair.late = true;
        pair.count("a link that a client takes back");
    }
}

#[cfg(test)]
mod tests {
    use super::super::{OLD, OLD_OID};
    use super::*;

    #[test]
    fn the_records_of_a_run_read_as_pickles() {
        let references = |pickle: &[u8]| {
            let found = zoe_pickle::persistent_ids(pickle).unwrap();
            found.len()
        };
        assert_eq!(references(&names([1, 2, 300].into_iter())), 3);
        assert_eq!(references(&mapping(&[7; 300])), 0);
        assert_eq!(references(BLOB), 0);
        assert_eq!(named(&names([1, 2, 300].into_iter())), [1, 2, 300]);
        assert_eq!(named(&names(std::iter::empty())), Vec::<u64>::new());
    }

    /// The oids of the workload, each once: a holder or an object with the oid
    /// of another record breaks the checks.
    #[test]
    fn a_holder_and_its_object_have_oids_of_their_own() {
        let old = OLD_OID..OLD_OID + OLD;
        let mut oids: Vec<u64> = (0..HOLDER).chain(old).collect();
        for (holder, object) in pairs() {
            assert!((HOLDER..OWN).contains(&holder));
            oids.extend([holder, object]);
        }
        oids.extend([OWN, OWN + MOST_TRIES, GARBAGE, GARBAGE + MOST_TRIES]);
        let count = oids.len();
        oids.sort_unstable();
        oids.dedup();
        assert_eq!(oids.len(), count);
        assert!(oids.last() < Some(&(LINKED + HOLDERS)));
    }
}
