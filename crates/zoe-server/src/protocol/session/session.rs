//! `Session`: the state of a connection that all its calls share, and the
//! calls that are not calls of the transaction. These calls run on many
//! threads at once.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use rmpv::Value;
use zoe_core::{Finished, LockCancel, LockHolder, Oid, Store, Tid, TxnMeta, ZoeError, undo_id};
use zoe_wire::extension::{SERVER_WRITES, TRACE_CONTEXT};
use zoe_wire::p64;

use super::args::{
    self, Args, bin_of, flavour_of, optional_bin, optional_tid, storage_name, str_of, truth, u64_of,
};
use super::maintenance::Joined;
use super::{Fault, Outcome, Reply};
use crate::protocol::blob::Download;
use crate::protocol::clock;
use crate::protocol::extension;
use crate::protocol::invalidation::{ClientId, Commit, Others, Publication};
use crate::protocol::iteration::{Iterators, Refused};
use crate::protocol::message::{self, Call};
use crate::protocol::method::{self, Op};
use crate::protocol::negotiation;
use crate::protocol::pipeline::Places;
use crate::protocol::sending::{Parts, Sending};
use crate::protocol::status::{Clients, Listed, Showing, Stats};
use crate::protocol::{NamedStorage, Stopping};

/// The longest client label that a log line takes, in characters.
const MAX_LABEL: usize = 200;

/// The most oids that one `new_oids` call gives, as in ZEO.
const MAX_NEW_OIDS: u64 = 100;

/// The reads of a `loadBefore` that can each meet a publication before
/// the call reads under the mutex of the hub.
const LOAD_TRIES: usize = 3;

/// The address and the length of each record that `Store::load_before`
/// gave to a `loadBefore` of the tests. A test finds there the buffer of
/// the store, and then looks for it at the socket.
#[cfg(test)]
pub(crate) static LOADED: Mutex<Vec<(usize, usize)>> = Mutex::new(Vec::new());

#[cfg(test)]
thread_local! {
    /// The action that a test runs in `sendBlob` after the check of the
    /// blob and before its stream, once.
    pub(crate) static BETWEEN_BLOB_READS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// The most transactions that one read of the undo log takes.
const UNDO_LOG_CHUNK: usize = 256;

/// The interfaces that the store provides, as `(module, name)`, in the
/// order of `providedBy(zoe.Storage(path)).__iro__`. A stock client takes
/// the storage interfaces of this list as its own. The store provides
/// `IExternalGC`, because `deleteObject` writes a deletion, and
/// `IStorageUndoable`.
pub(super) const INTERFACES: [(&str, &str); 9] = [
    ("ZODB.interfaces", "IBlobStorageRestoreable"),
    ("ZODB.interfaces", "IBlobStorage"),
    ("ZODB.interfaces", "IStorageRestoreable"),
    ("ZODB.interfaces", "IStorageCurrentRecordIteration"),
    ("ZODB.interfaces", "IStorageIteration"),
    ("ZODB.interfaces", "IStorageUndoable"),
    ("ZODB.interfaces", "IExternalGC"),
    ("ZODB.interfaces", "IStorage"),
    ("zope.interface", "Interface"),
];

/// What `register` gave to a connection.
struct Registration {
    /// The id of the connection in the invalidations of the storage.
    client: ClientId,
    read_only: bool,
    /// The extensions that the server accepted from the declaration of
    /// the client, or none when the client declared nothing.
    extensions: Option<Vec<&'static str>>,
    /// The place of the connection in the maintenance state of the
    /// storage. A drain closes the connection through it.
    _joined: Joined,
    /// The place of the connection in the table of the clients of the
    /// storage, which the admin calls read.
    listed: Listed,
}

/// The state of one connection that all its calls share. The calls that
/// are not calls of the transaction run on many threads at once.
pub(crate) struct Session {
    pub(super) storage: Arc<NamedStorage>,
    /// The store of `storage`.
    pub(super) store: Arc<Store>,
    /// The frames that wait for the client.
    pub(super) sending: Sending,
    /// The registration of the connection, from `register` on.
    registration: OnceLock<Registration>,
    /// The iterators of the connection. One call at a time uses them.
    pub(super) iterators: Mutex<Iterators>,
    /// The label that the client gave with `set_client_label`, for the log
    /// lines of the calls that start after it.
    pub(super) label: Mutex<Option<String>>,
    /// The stop of the server, or the close of the connection by a drain.
    /// A pack stops between two steps when either comes.
    pub(super) stopping: Stopping,
    /// The end of the connection ends the lock wait of each transaction of
    /// the session, also a wait that starts after the end.
    pub(super) lock_cancel: LockCancel,
    /// True when the client may register read-only only, as the holder of
    /// a certificate of the read-only client CA.
    pub(super) read_only_client: bool,
    /// The address of the peer, for the table of the clients, or `None`.
    peer: Option<String>,
}

impl Session {
    /// Return the session of a connection to `storage`, whose frames go to
    /// `sending`. `stopping` is the stop of the server, or the close of the
    /// connection.
    pub(crate) fn new(storage: Arc<NamedStorage>, sending: Sending, stopping: Stopping) -> Self {
        Self {
            store: Arc::clone(&storage.store),
            storage,
            sending,
            registration: OnceLock::new(),
            iterators: Mutex::new(Iterators::default()),
            label: Mutex::new(None),
            stopping,
            lock_cancel: LockCancel::new(),
            read_only_client: false,
            peer: None,
        }
    }

    /// Show `peer` as the address of the connection in the table of the
    /// clients of the storage.
    pub(crate) fn peer(mut self, peer: &str) -> Self {
        self.peer = Some(peer.to_owned());
        self
    }

    /// Show a new transaction of the connection in the table of the
    /// clients, open from now, whose core transaction holds its locks as
    /// `holder`. A session that did not register shows none. The drop of
    /// the returned value ends the transaction.
    pub(super) fn show_transaction(&self, holder: Option<LockHolder>) -> Option<Showing> {
        self.registration
            .get()
            .map(|registration| registration.listed.begin(holder))
    }

    /// End the lock wait of the vote of the session, and each later one.
    /// The vote then fails with `ConflictError`, and its transaction
    /// releases the locks that it took. The status and the metrics count a
    /// conflict. The end of the connection calls it.
    pub(crate) fn end_lock_wait(&self) {
        self.lock_cancel.cancel();
    }

    /// Let the client register read-only only, when `read_only` is true.
    pub(crate) fn read_only_client(mut self, read_only: bool) -> Self {
        self.read_only_client = read_only;
        self
    }

    /// Return the label that the client gave, if any.
    pub(crate) fn label(&self) -> Option<String> {
        self.label
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Return the span of a call of this session: the client, the label or
    /// else `peer`, and the storage.
    pub(crate) fn span(&self, peer: &str) -> tracing::Span {
        let label = self.label();
        let client = label.as_deref().unwrap_or(peer);
        tracing::info_span!("connection", client, storage = self.storage.name.as_str())
    }

    /// Return the span of `call` in the traces: a span named after its
    /// method, with the storage of the session, in the trace of the
    /// traceparent of the call, if it has one. Enter it inside the span of
    /// the connection.
    pub(crate) fn request(&self, call: &Call) -> tracing::Span {
        crate::telemetry::request(&call.method, &self.storage.name, call.traceparent())
    }

    /// Tell if `register` selected the storage of the session.
    pub(crate) fn is_registered(&self) -> bool {
        self.registration.get().is_some()
    }

    /// Tell if the server accepted `trace_context` from the declaration of
    /// the client. Only then can a call of the connection have a trace
    /// context.
    pub(crate) fn traces(&self) -> bool {
        self.registration
            .get()
            .and_then(|r| r.extensions.as_deref())
            .is_some_and(|accepted| accepted.contains(&TRACE_CONTEXT))
    }

    /// Tell if the server accepted `server_writes` from the declaration of
    /// the client. Only then can the vote of the connection write a record
    /// that its transaction did not store (ADR 0049).
    pub(crate) fn server_writes(&self) -> bool {
        self.registration
            .get()
            .and_then(|r| r.extensions.as_deref())
            .is_some_and(|accepted| accepted.contains(&SERVER_WRITES))
    }

    /// Tell if the client registered read-only.
    pub(super) fn read_only(&self) -> bool {
        self.registration.get().is_some_and(|r| r.read_only)
    }

    /// Return the error of a call to a method of an extension that the
    /// connection did not declare. The connection stays open, but a call
    /// without a reply closes it.
    pub(super) fn undeclared(&self, name: &str) -> Option<Fault> {
        let accepted = self
            .registration
            .get()
            .and_then(|r| r.extensions.as_deref());
        negotiation::refused(name, accepted, method::METHODS).map(Fault::value_error)
    }

    /// The id of the connection in the invalidations of the storage.
    pub(super) fn client(&self) -> Option<ClientId> {
        self.registration.get().map(|r| r.client)
    }

    /// The iterators of the connection.
    fn iterators(&self) -> MutexGuard<'_, Iterators> {
        self.iterators
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The frames that wait for the client.
    pub(crate) fn sending(&self) -> &Sending {
        &self.sending
    }

    /// Run one call that is not a call of the transaction, and count it in
    /// the status and the metrics of the storage. The call puts its reply
    /// with `reply`, or takes a place there.
    ///
    /// The caller puts the reply after this count. A `loadBefore` puts its
    /// reply itself, and counts itself before it (`Session::loaded`). So a
    /// client that has a reply reads metrics that count its call.
    pub(crate) fn call(&self, call: &Call, reply: &mut Reply) -> Outcome {
        let op = method::find(&call.method).map(|method| method.op);
        let outcome = self.dispatch(call, op, reply);
        self.count(op, &outcome);
        outcome
    }

    /// Count a call that ran, as ZEO counts it.
    fn count(&self, op: Option<Op>, outcome: &Outcome) {
        if op == Some(Op::Register) && matches!(outcome, Outcome::Done(_)) {
            Stats::add(&self.storage.stats.connections);
        }
    }

    /// Count one `loadBefore` that ran for `elapsed`, in the status and the
    /// metrics of the storage, as ZEO counts it. The load calls this once,
    /// before its reply goes into the queue.
    fn loaded(&self, elapsed: Duration) {
        Stats::add(&self.storage.stats.loads);
        let metrics = &self.storage.metrics;
        metrics.load_latency.observe_duration(elapsed);
    }

    /// Run one call, whose method has the arm `op` of the dispatch.
    fn dispatch(&self, call: &Call, op: Option<Op>, reply: &mut Reply) -> Outcome {
        let args = Args::of(call);
        if !self.is_registered() {
            return match op {
                Some(Op::Register) => self.register(args).into(),
                _ => Outcome::Close(format!("{} before register", call.method)),
            };
        }
        if let Some(fault) = self.undeclared(&call.method) {
            return Outcome::Failed(fault);
        }
        let Some(op) = op else {
            return Outcome::Close(format!("unknown method {}", call.method));
        };
        let result = match op {
            Op::Register => Err(Fault::value_error("duplicate register() call")),
            Op::LastTransaction => Ok(p64(self.storage.invalidations.published().0)),
            Op::GetInfo => args.exactly::<0>().and_then(|_| self.info()),
            Op::GetSizeInfo => args
                .exactly::<0>()
                .and_then(|_| self.sizes())
                .map(|items| Value::Map(items.into())),
            Op::ServerStatus => args
                .exactly::<0>()
                .map(|_| self.storage.status().to_value()),
            Op::Ping => args.exactly::<0>().map(|_| Value::Nil),
            // ZEO puts the label in its log lines, and so does the server.
            Op::SetClientLabel => args.exactly::<1>().map(|[label]| {
                // An empty label gives the address of the peer back.
                *self.label.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(client_label(label)).filter(|label| !label.trim().is_empty());
                if let Some(registration) = self.registration.get() {
                    registration.listed.label(self.label());
                }
                Value::Nil
            }),
            Op::GetTid => self.get_tid(args),
            Op::NewOids => self.new_oids(args),
            Op::LoadBefore => return self.load_before(call, reply),
            Op::LoadSerial => self.load_serial(args),
            Op::GetInvalidations => self.get_invalidations(args),
            Op::History => self.history(args),
            Op::UndoLog => self.undo_log(args),
            Op::UndoInfo => self.undo_info(args),
            Op::RecordIternext => self.record_iternext(args),
            Op::IteratorStart => self.iterator_start(args),
            Op::IteratorNext => self.iterator_next(args),
            Op::IteratorRecordStart => self.iterator_record_start(args),
            Op::IteratorRecordNext => self.iterator_record_next(args),
            Op::IteratorGc => self.iterator_gc(args),
            Op::Pack => self.pack(args),
            Op::SendBlob => return self.send_blob(args, reply),
            Op::SequenceNext => return self.sequence_next(call, reply),
            Op::KvGet => self.kv_get(args),
            Op::KvScan => self.kv_scan(args),
            Op::KvGeneration => self.kv_generation(args),
            Op::CatalogQuery => {
                return match self.catalog_query(args) {
                    Ok(bytes) => Outcome::Encoded(bytes),
                    Err(fault) => Outcome::Failed(fault),
                };
            }
            Op::TextQuery => self.text_query(args),
            Op::TextInfo => self.text_info(args),
            Op::DerivationGet => self.derivation_get(args),
            Op::DerivationList => self.derivation_list(args),
            Op::DerivationPut => self.derivation_put(args),
            Op::DerivationDelete => self.derivation_delete(args),
            Op::DerivationDrop => self.derivation_drop(args),
            Op::OutboxRead => self.outbox_read(args),
            Op::OutboxSubscribe => self.outbox_subscribe(args),
            Op::OutboxAcknowledge => self.outbox_acknowledge(args),
            Op::OutboxUnsubscribe => self.outbox_unsubscribe(args),
            // The calls of the transaction run in `Transaction::dispatch`.
            _ => return Outcome::Close(format!("unknown method {}", call.method)),
        };
        result.into()
    }

    /// Return the value of a key of a namespace, or nil: `kv_get(flavour,
    /// name, key)`. The read gives the last committed value, and an expired
    /// key reads as nil. It runs outside the transaction of the connection.
    fn kv_get(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [flavour, name, key] = args.exactly::<3>()?;
        let (flavour, name, key) = (
            flavour_of(flavour)?,
            str_of(name, "name of a namespace")?,
            bin_of(key, "key")?,
        );
        let value = self.store.kv_get(flavour, name, key)?;
        Ok(value.map_or(Value::Nil, Value::Binary))
    }

    /// Return the pairs of a namespace in the byte order of the keys:
    /// `kv_scan(flavour, name, start, stop, limit)`. `start` is included and
    /// `stop` excluded, and nil is an open end. The reply holds at most
    /// `limit` pairs, and at most 1,000, as `[[key, value], ...]`.
    fn kv_scan(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [flavour, name, start, stop, limit] = args.exactly::<5>()?;
        let flavour = flavour_of(flavour)?;
        let name = str_of(name, "name of a namespace")?;
        let start = optional_bin(start, "start")?;
        let stop = optional_bin(stop, "stop")?;
        // A negative limit is a value error, as in `zoe.Storage`.
        let limit = match limit {
            Value::Integer(n) => match n.as_u64() {
                Some(n) => usize::try_from(n).unwrap_or(usize::MAX),
                None => return Err(Fault::value_error("the limit of a scan is less than 1")),
            },
            _ => return Err(Fault::type_error("the limit of a scan is not an int")),
        };
        let pairs = self.store.kv_scan(flavour, name, start, stop, limit)?;
        Ok(Value::Array(
            pairs
                .into_iter()
                .map(|(key, value)| Value::Array(vec![Value::Binary(key), Value::Binary(value)]))
                .collect(),
        ))
    }

    /// Return the generation of a durable namespace, the tid of the last
    /// commit that wrote it, as 8 bytes: `kv_generation(name)`. A namespace
    /// that no commit wrote has the zero tid.
    fn kv_generation(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [name] = args.exactly::<1>()?;
        Ok(p64(self
            .store
            .kv_generation(str_of(name, "name of a namespace")?)?
            .0))
    }

    /// Answer a query of the catalog mirror of the store (ADR 0059):
    /// `catalog_query(catalog, tid, plan, overlay)`. `catalog` is the oid
    /// of the `Catalog` object and `tid` the exclusive tid of the snapshot,
    /// each 8 bytes. The call runs outside the transaction of the
    /// connection. A wait for the mirror holds its thread of the read
    /// pool, at most `catalog-wait`. `overlay` is nil or the records of the
    /// transaction of the client. A plan or an overlay that does not have
    /// the form of section 8 fails with `ValueError`, and a text clause on
    /// an encrypted store with `Unsupported`. The connection stays open.
    /// Return the msgpack bytes of the reply.
    fn catalog_query(&self, args: Args<'_>) -> Result<Vec<u8>, Fault> {
        let [catalog, tid, plan, overlay] = args.exactly::<4>()?;
        let (catalog, tid) = (u64_of(catalog)?, u64_of(tid)?);
        self.storage
            .catalog
            .query(&self.storage.invalidations, catalog, tid, plan, overlay)
            .map_err(Fault::of_text)
    }

    /// Answer a text clause on the text index of a catalog (ADR 0060,
    /// section 12): `text_query(catalog, tid, clause, filter)`. `catalog`
    /// and `tid` are 8 bytes; `filter` is nil or the rids as signed 32-bit
    /// big-endian ints. The call runs on the read pool, outside the
    /// transaction. A clause of another form fails with `ValueError`.
    fn text_query(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [catalog, tid, clause, filter] = args.exactly::<4>()?;
        let (catalog, tid) = (u64_of(catalog)?, u64_of(tid)?);
        crate::protocol::catalog::text_query(
            &self.storage.invalidations,
            &self.store,
            catalog,
            tid,
            clause,
            filter,
        )
        .map_err(Fault::of_text)
    }

    /// Give the counts of a text index and the live text of a document:
    /// `text_info(catalog, index, tid, rid)`. `rid` is an int or nil.
    fn text_info(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [catalog, index, tid, rid] = args.exactly::<4>()?;
        let (catalog, tid) = (u64_of(catalog)?, u64_of(tid)?);
        let index = str_of(index, "index id")?;
        let rid = match rid {
            Value::Nil => None,
            other => Some(
                other
                    .as_i64()
                    .ok_or_else(|| Fault::type_error("a rid is not an int"))?,
            ),
        };
        crate::protocol::catalog::text_info(
            &self.storage.invalidations,
            &self.store,
            catalog,
            index,
            tid,
            rid,
        )
        .map_err(Fault::of_text)
    }

    /// Return the next value of the sequence `name` of the store (F29),
    /// for a connection that declared the extension `sequences`. The value
    /// is not part of a transaction: an abort does not give it back. A
    /// read-only connection fails with `ReadOnlyError`, as `zoe.Storage`
    /// does. The calls for one name run one after the other. Every 100
    /// values of a name, the call waits for one write of the backend.
    ///
    /// The leader of a pair gives a value only after the standby confirmed
    /// its block (ADR 0075, section 3). The reply then waits, and the call
    /// holds no thread.
    fn sequence_next(&self, call: &Call, reply: &mut Reply) -> Outcome {
        let next = || {
            let [name] = Args::of(call).exactly::<1>()?;
            let name = str_of(name, "name of a sequence")?;
            if self.read_only() {
                return Err(Fault::read_only());
            }
            Ok((name, self.store.sequence(name).next_with_end()?))
        };
        let (name, (value, end)) = match next() {
            Ok(next) => next,
            Err(fault) => return Outcome::Failed(fault),
        };
        let value = Value::from(value);
        let Some(confirmations) = self.storage.confirmations().filter(|_| !call.oneway) else {
            return Outcome::Done(value);
        };
        let Some(room) = reply.room.take() else {
            return Outcome::Done(value);
        };
        let frame = message::reply(call.id.clone(), value);
        reply.sent = Some(confirmations.reply(name, end, room, frame));
        Outcome::Sent
    }

    /// Register the connection with its storage. A ZOE client declares the
    /// extensions that it wants in a third argument. The server keeps the
    /// names that it serves and leaves out the other names.
    fn register(&self, args: Args<'_>) -> Result<Value, Fault> {
        let (storage, read_only, declaration) = args::register(args)?;
        let storage = storage_name(storage);
        if storage != self.storage.name {
            return Err(Fault::value_error(format!("unknown storage: {storage}")));
        }
        let extensions = declaration
            .map(|value| {
                let names = negotiation::declared(value).map_err(Fault::type_error)?;
                Ok::<_, Fault>(negotiation::accept(&names, negotiation::SERVED))
            })
            .transpose()?;
        // A client that asks to write a read-only storage gets
        // `ReadOnlyError`, as from ZEO. So does a read-only client. The
        // connection stays open, so a client with `read_only_fallback`
        // registers again read-only.
        let read_only = truth(read_only);
        if !read_only && (self.storage.read_only || self.read_only_client) {
            return Err(Fault::read_only());
        }
        // A storage in maintenance mode refuses the connection, so a client
        // tries again later, as while a server is down.
        let joined = self
            .storage
            .maintenance
            .join(&self.stopping)
            .ok_or_else(|| Fault::maintenance(&self.storage.name))?;
        // The client gets the invalidation of each commit after this tid.
        let (client, published) = self.storage.invalidations.subscribe(self.sending.clone());
        // The admin calls list the connection from now on.
        let listed = Clients::add(
            &self.storage.stats,
            self.peer.as_deref(),
            read_only,
            self.label(),
        );
        let registration = Registration {
            client,
            read_only,
            extensions,
            _joined: joined,
            listed,
        };
        if self.registration.set(registration).is_err() {
            self.storage.invalidations.unsubscribe(client);
            return Err(Fault::value_error("duplicate register() call"));
        }
        Ok(p64(published.0))
    }

    /// Load the record of an oid before a tid: `[data, serial, next serial
    /// or nil]`, or nil.
    ///
    /// The reply shows the commits that the hub published, and no other:
    /// the read takes the record before the last published tid plus 1 at
    /// most, and it gives a next serial only when the hub published it. The
    /// call makes the frame of its reply, then puts it in the session queue
    /// under the mutex of the hub, if the hub published no commit during
    /// the read. So the reply comes after the invalidation of each commit
    /// that it shows, and before the invalidation of each later commit. A
    /// stock client keeps a record without a next serial as the current
    /// one, and needs this order. The writer gets the whole frame at once.
    ///
    /// A publication during the read makes the call read again. After
    /// `LOAD_TRIES` reads, it reads under the mutex of the hub.
    ///
    /// The call counts itself before its reply goes into the queue: with
    /// the put, under the mutex of the hub. A put that fails counts
    /// nothing, so the call counts once.
    fn load_before(&self, call: &Call, reply: &mut Reply) -> Outcome {
        let started = Instant::now();
        let parsed = Args::of(call)
            .exactly::<2>()
            .and_then(|[oid, tid]| Ok((Oid(u64_of(oid)?), Tid(u64_of(tid)?))));
        let (oid, tid) = match parsed {
            Ok(parsed) => parsed,
            Err(fault) => {
                // The caller puts the reply of the fault after this count.
                self.loaded(started.elapsed());
                return Outcome::Failed(fault);
            }
        };
        let store = &self.store;
        let read = |published: Tid| -> (Outcome, Option<Parts>) {
            let before = tid.min(Tid(published.0.saturating_add(1)));
            let outcome = match store.load_before(oid, before) {
                Ok(Some(record)) => {
                    #[cfg(test)]
                    LOADED
                        .lock()
                        .unwrap()
                        .push((record.data.as_ptr() as usize, record.data.len()));
                    // The buffer of the record goes into the frame as it
                    // is, with no copy. A call without a reply puts an
                    // empty place.
                    let next = record
                        .next
                        .filter(|next| *next <= published)
                        .map_or(Value::Nil, |next| p64(next.0));
                    let parts = (!call.oneway).then(|| {
                        message::load_reply(&call.id, record.data, &p64(record.serial.0), &next)
                    });
                    return (Outcome::Sent, parts);
                }
                Ok(None) => Outcome::Done(Value::Nil),
                Err(error) => Outcome::Failed(Fault::from(error)),
            };
            let frame = match &outcome {
                _ if call.oneway => None,
                Outcome::Failed(fault) => Some(message::error(
                    call.id.clone(),
                    fault.class,
                    fault.args.clone(),
                )),
                _ => Some(message::reply_of(&call.id, &Value::Nil)),
            };
            (outcome, frame.map(|frame| vec![frame]))
        };
        let invalidations = &self.storage.invalidations;
        let mut room = reply
            .room
            .take()
            .unwrap_or_else(|| self.sending.blocking_room());
        for _ in 0..LOAD_TRIES {
            let seen = invalidations.published();
            // An error goes into the queue too, so it goes out in the room
            // of the call and never waits for the client.
            let (outcome, frame) = read(seen);
            #[cfg(test)]
            let frame = reply.keep(frame);
            // Read the clock outside the mutex of the hub.
            let elapsed = started.elapsed();
            match invalidations.put_since(seen, room, frame, || self.loaded(elapsed)) {
                Ok(sent) => {
                    reply.sent = Some(sent);
                    return outcome;
                }
                Err(back) => room = back,
            }
        }
        #[cfg(test)]
        let mut kept = None;
        let (outcome, sent) = invalidations.read_put(room, |published| {
            let (outcome, frame) = read(published);
            self.loaded(started.elapsed());
            #[cfg(test)]
            {
                kept = frame.as_ref().map(|parts| parts.concat());
            }
            (outcome, frame)
        });
        #[cfg(test)]
        {
            reply.frame = kept;
        }
        reply.sent = Some(sent);
        outcome
    }

    /// Send the blob of `oid` at `serial` to the client: `receiveBlobStart`,
    /// the chunks and `receiveBlobStop`. The reply nil comes after them, so
    /// the client has the file when the reply arrives.
    ///
    /// The call first reads the whole blob and checks its size and its
    /// hash. So a blob that does not match its record goes out as an error
    /// reply, never as a chunk.
    ///
    /// The first frame takes the room of the call. Each later frame waits
    /// while more than `sending::WAITING` bytes of frames of the session
    /// wait, then for room in the session queue, without holding room. So
    /// many downloads of one connection never wait for each other in a
    /// circle. A download that waits for its place keeps its room, but at
    /// most 3 of them wait beside this one. So one room stays for its
    /// frames.
    fn send_blob(&self, args: Args<'_>, reply: &mut Reply) -> Outcome {
        let download = args.exactly::<2>().and_then(|[oid, serial]| {
            let (oid, serial) = (Oid(u64_of(oid)?), Tid(u64_of(serial)?));
            if !self.shows(serial) {
                return Err(ZoeError::NotFound { oid }.into());
            }
            // One read checks the whole blob, and a second read streams it.
            let checked = self.store.check_blob(oid, serial)?;
            #[cfg(test)]
            BETWEEN_BLOB_READS.with_borrow_mut(|hook| hook.take().map(|hook| hook()));
            let reader = self.store.open_checked_blob(&checked)?;
            Ok(Download::new(oid, serial, reader))
        });
        let download = match download {
            Ok(download) => download,
            Err(fault) => return Outcome::Failed(fault),
        };
        let send = |frame| match reply.room.take() {
            Some(room) => room.put(Some(frame)),
            None => self.sending.send(frame),
        };
        match download.send(send) {
            Ok(true) => Outcome::Done(Value::Nil),
            Ok(false) => Outcome::Gone,
            Err(error) => Outcome::Failed(error.into()),
        }
    }

    /// The information that a stock client asks for after `register`. The
    /// name is the directory of the store, as `zoe.Storage.getName` gives
    /// it. The key `extensions` holds the extensions that the server
    /// accepted from the declaration of the client. A client that declared
    /// nothing gets no such key.
    fn info(&self) -> Result<Value, Fault> {
        let interfaces = INTERFACES
            .iter()
            .map(|(module, name)| Value::Array(vec![Value::from(*module), Value::from(*name)]))
            .collect();
        let mut items = Vec::from(self.sizes()?);
        items.extend([
            (
                Value::from("name"),
                Value::from(self.storage.path.display().to_string()),
            ),
            (Value::from("supportsUndo"), Value::Boolean(true)),
            (
                Value::from("supports_record_iternext"),
                Value::Boolean(true),
            ),
            (Value::from("interfaces"), Value::Array(interfaces)),
        ]);
        let accepted = self.registration.get().and_then(|r| r.extensions.as_ref());
        if let Some(accepted) = accepted {
            let names = accepted.iter().map(|name| Value::from(*name)).collect();
            items.push((Value::from("extensions"), Value::Array(names)));
        }
        Ok(Value::Map(items))
    }

    /// The items `length` and `size` of the store. The length is the object
    /// count of the store, as `len(zoe.Storage)` gives it. A store without
    /// a count has the length 0. The size is the size of the files in the
    /// store directory.
    fn sizes(&self) -> Result<[(Value, Value); 2], Fault> {
        let size = self
            .storage
            .size()
            .map_err(|error| Fault::storage(format!("the size of the store: {error}")))?;
        let length = self.store.object_count().unwrap_or(0);
        Ok([
            (Value::from("length"), Value::from(length)),
            (Value::from("size"), Value::from(size)),
        ])
    }

    fn new_oids(&self, args: Args<'_>) -> Result<Value, Fault> {
        let n = match args.values {
            [] => MAX_NEW_OIDS,
            [n] => n
                .as_i64()
                .ok_or_else(|| Fault::type_error("n is not an int"))?
                .clamp(1, 100) as u64,
            _ => return Err(args.takes("at most 1 argument")),
        };
        if self.read_only() {
            return Err(Fault::read_only());
        }
        let oids = (0..n)
            .map(|_| self.store.new_oid().map(|oid| p64(oid.0)))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Value::Array(oids))
    }

    fn load_serial(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [oid, serial] = args.exactly::<2>()?;
        let (oid, serial) = (Oid(u64_of(oid)?), Tid(u64_of(serial)?));
        if !self.shows(serial) {
            return Err(ZoeError::NotFound { oid }.into());
        }
        Ok(Value::Binary(self.store.load_serial(oid, serial)?))
    }

    /// Tell if a client can see what the transaction `tid` wrote. A server of
    /// a pair can hold a transaction that it did not publish (ADR 0075,
    /// sections 3 and 7). A call that names a tid checks it here, because
    /// the store gives the records of such a transaction by their tid.
    pub(super) fn shows(&self, tid: Tid) -> bool {
        tid <= self.store.last_transaction()
    }

    /// Return at most `size` records of an oid, newest first, as the maps
    /// of FileStorage's `history`. A map has no keys of the transaction
    /// extension.
    ///
    /// An oid that is not 8 bytes names no object: the call fails with
    /// `POSKeyError` before it checks the size, as ZEO's server does.
    fn history(&self, args: Args<'_>) -> Result<Value, Fault> {
        let (oid, size) = match args.values {
            [oid] => (oid, None),
            [oid, size] => (oid, Some(size)),
            _ => return Err(args.takes("1 or 2 arguments")),
        };
        let oid = Oid(u64_of(oid).map_err(|_| Fault::no_object(oid.clone()))?);
        let size = match size {
            None => 1,
            // A negative size gives no entry, as in FileStorage.
            Some(Value::Integer(size)) => size.as_u64().unwrap_or(0),
            Some(_) => return Err(Fault::type_error("size is not an int")),
        };
        let size = usize::try_from(size).unwrap_or(usize::MAX);
        let entries = self.store.history(oid, size)?;
        Ok(Value::Array(
            entries
                .into_iter()
                .map(|entry| {
                    Value::Map(vec![
                        (Value::from("time"), Value::F64(clock::tid_time(entry.tid))),
                        (Value::from("user_name"), Value::Binary(entry.user)),
                        (Value::from("description"), Value::Binary(entry.description)),
                        (Value::from("tid"), p64(entry.tid.0)),
                        (Value::from("size"), Value::from(entry.size)),
                    ])
                })
                .collect(),
        ))
    }

    /// Return the transactions that an undo can undo, newest first, from
    /// the index `first` up to `last`, `last` excluded, as the maps of
    /// FileStorage's `undoLog`. A negative `last` gives at most `-last`
    /// transactions. The transactions at or before the last pack are not
    /// in the log.
    fn undo_log(&self, args: Args<'_>) -> Result<Value, Fault> {
        let (first, last) = match args.values {
            [] => (0, -20),
            [first] => (int_of(first)?, -20),
            [first, last] => (int_of(first)?, int_of(last)?),
            _ => return Err(args.takes("0 to 2 arguments")),
        };
        self.undo_entries(first, last, &[])
    }

    /// Return the transactions of `undoLog(first, last)` whose map holds
    /// each key of the map `specification` with its value, as `undoInfo`
    /// of ZODB does.
    fn undo_info(&self, args: Args<'_>) -> Result<Value, Fault> {
        let (first, last, specification) = match args.values {
            [] => (0, -20, None),
            [first] => (int_of(first)?, -20, None),
            [first, last] => (int_of(first)?, int_of(last)?, None),
            [first, last, specification] => (int_of(first)?, int_of(last)?, Some(specification)),
            _ => return Err(args.takes("0 to 3 arguments")),
        };
        let specification = match specification {
            None | Some(Value::Nil) => &[][..],
            Some(Value::Map(items)) => &items[..],
            Some(_) => return Err(Fault::type_error("the specification is not a dict")),
        };
        self.undo_entries(first, last, specification)
    }

    /// Return the maps of the undo log from the index `first` up to `last`,
    /// with only the maps that hold each item of `specification`. The
    /// indexes count only these maps.
    fn undo_entries(
        &self,
        first: i64,
        last: i64,
        specification: &[(Value, Value)],
    ) -> Result<Value, Fault> {
        let last = if last < 0 {
            first.saturating_sub(last)
        } else {
            last
        };
        let first = usize::try_from(first).unwrap_or(0);
        let last = usize::try_from(last).unwrap_or(0);
        let mut found = Vec::new();
        let mut index = 0;
        let mut before = Tid::MAX;
        'log: while index < last {
            let rows = self.store.undo_log(before, UNDO_LOG_CHUNK)?;
            let Some(oldest) = rows.last() else { break };
            before = oldest.tid;
            for row in &rows {
                let mut entry = UndoEntry::new(row);
                // The read of `size` reads each record of the transaction,
                // so it comes before the match only when the
                // specification checks `size`.
                if specification.iter().any(|(key, _)| *key == size_key()) {
                    entry.read_size(&self.store, row)?;
                }
                // A key that the map does not hold matches None, as in
                // ZODB: `desc.get(k, None) != v`.
                let matches = specification.iter().all(|(key, value)| {
                    let found = entry.items.iter().find(|item| item.0 == *key);
                    python_eq(found.map_or(&Value::Nil, |item| &item.1), value)
                });
                if !matches {
                    continue;
                }
                if index >= first {
                    entry.read_size(&self.store, row)?;
                    found.push(Value::Map(entry.items));
                }
                index += 1;
                if index >= last {
                    break 'log;
                }
            }
        }
        Ok(Value::Array(found))
    }

    /// Return the current record of the first oid at or after the oid of
    /// the call, nil for the first oid: `[oid, tid, data, next oid or
    /// nil]`. With no such oid, fail with `ValueError`, as FileStorage
    /// does.
    fn record_iternext(&self, args: Args<'_>) -> Result<Value, Fault> {
        let next = match args.values {
            [] | [Value::Nil] => None,
            [next] => Some(Oid(u64_of(next)?)),
            _ => return Err(args.takes("1 argument")),
        };
        let record = self
            .store
            .record_iternext(next)?
            .ok_or_else(|| Fault::value_error("no object at or after the oid"))?;
        Ok(Value::Array(vec![
            p64(record.oid.0),
            p64(record.tid.0),
            Value::Binary(record.data),
            record.next.map_or(Value::Nil, |oid| p64(oid.0)),
        ]))
    }

    /// Return the publication of a commit of this connection. Dropping it
    /// publishes the commit. Every other client gets its invalidation, with
    /// an empty list for a commit that wrote no oid, as from ZEO. This
    /// client gets `info`, then `reply`.
    ///
    /// The oids come from the transaction index of the store. When they do
    /// not read, the hub closes the other connections, so each client
    /// verifies its cache when it connects again. The hub publishes the
    /// commit also when a read panics, so later commits never wait for
    /// this one.
    pub(super) fn publication(
        &self,
        finished: Finished,
        reply: Option<Vec<u8>>,
    ) -> Publication<'_> {
        let mut publication = self.storage.invalidations.prepare(Commit {
            previous: finished.previous,
            tid: finished.tid,
            origin: self.client(),
            sending: self.sending.clone(),
            own: reply.into_iter().collect(),
            others: Others::Close,
        });
        let tid = finished.tid;
        let others = match self.store.written_oids(tid, tid, usize::MAX) {
            Ok(Some(oids)) => Others::Send(message::invalidation(tid, oids)),
            Ok(None) => Others::Close,
            Err(error) => {
                tracing::warn!(
                    tid = format_args!("{:016x}", tid.0),
                    "the oids of the commit do not read: {error}"
                );
                Others::Close
            }
        };
        // `info` gives the sizes of the store, as ZEO sends them before the
        // reply. Sizes that do not read leave it out.
        let info = self
            .sizes()
            .ok()
            .map(|sizes| message::notify("info", vec![Value::Map(sizes.into())]));
        let commit = publication.commit();
        commit.others = others;
        if let Some(info) = info {
            commit.own.insert(0, info);
        }
        publication
    }

    /// Return the serial of the current record of an oid, as the reads of
    /// the connection see it: the record before the last published tid
    /// plus 1, as `loadBefore` reads. An oid without a record there, and an
    /// oid whose record there is a deletion, fail with `POSKeyError`, as in
    /// FileStorage. A stock server reads the latest record of the storage.
    ///
    /// The reply takes its place after the read, so it comes after the
    /// invalidation of the commit whose tid it gives. The client keeps no
    /// state of the reply, so the reply can come after the invalidation of
    /// a later commit.
    fn get_tid(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [oid] = args.exactly::<1>()?;
        let oid = Oid(u64_of(oid)?);
        let published = self.storage.invalidations.published();
        match self
            .store
            .load_before(oid, Tid(published.0.saturating_add(1)))?
        {
            Some(record) => Ok(p64(record.serial.0)),
            // The oid has only records that the hub did not publish yet.
            None => Err(ZoeError::NotFound { oid }.into()),
        }
    }

    /// Return the last published tid and every oid that a commit after the
    /// tid of the call wrote: `[tid, oids]`, each oid once. The oids come
    /// from the transaction index of the store, so the reply does not
    /// depend on what this process saw.
    ///
    /// Return nil when more than `invalidation-queue-size` transactions
    /// that wrote records come after the tid, or when the index does not
    /// read. The client then verifies its cache. A tid younger than
    /// `invalidation-age` gets every transaction after it, whatever their
    /// number. The index reads in slices, each a snapshot, so a commit
    /// never waits for the read.
    ///
    /// A store with a term also gives nil for a tid that it has no
    /// transaction for (ADR 0075, section 7). After a promotion, a client can
    /// know a commit that only the other server had, and no invalidation
    /// names what it wrote.
    fn get_invalidations(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [tid] = args.exactly::<1>()?;
        let tid = u64_of(tid)?;
        if tid != 0 && !self.store.terms().is_empty() {
            let known = self.store.iterator(Some(Tid(tid)), Some(Tid(tid)))?.next();
            if !matches!(known, Some(Ok(_))) {
                return Ok(Value::Nil);
            }
        }
        // The connection gets the invalidation of each commit after `last`.
        let last = self.storage.invalidations.published();
        let queues = self.storage.queues;
        // The session reads the clock only when the age is on.
        let limit = if !queues.invalidation_age.is_zero()
            && clock::younger_than(Tid(tid), queues.invalidation_age, SystemTime::now())
        {
            usize::MAX
        } else {
            queues.invalidations
        };
        let oids = match tid.checked_add(1) {
            Some(from) => self.store.written_oids(Tid(from), last, limit),
            None => Ok(Some(Vec::new())),
        };
        Ok(match oids {
            Ok(Some(oids)) => Value::Array(vec![
                p64(last.0),
                Value::Array(oids.into_iter().map(|oid| p64(oid.0)).collect()),
            ]),
            Ok(None) => Value::Nil,
            Err(error) => {
                tracing::warn!("getInvalidations: the transaction index does not read: {error}");
                Value::Nil
            }
        })
    }

    /// Start an iterator over the transactions from the tid `start` to the
    /// tid `stop`, both included. Nil is no bound. Return the id of the
    /// iterator.
    fn iterator_start(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [start, stop] = args.exactly::<2>()?;
        let (start, stop) = (optional_tid(start)?, optional_tid(stop)?);
        let transactions = self.store.iterator(start, stop)?;
        let id = self
            .iterators()
            .start(transactions)
            .map_err(|refused| Fault::of_iterator(refused, &Value::Nil))?;
        Ok(Value::from(id))
    }

    /// Return the next transaction of the iterator `id`, as `[tid, status,
    /// user, description, extension]`, or nil at its end. The status is
    /// `"p"` for a transaction at or before the pack watermark, as
    /// FileStorage gives it, and `" "` after it. The extension is the map
    /// of the extension bytes that the store keeps, because a stock client
    /// takes the value of the wire as the extension.
    fn iterator_next(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [id] = args.exactly::<1>()?;
        let next = id
            .as_u64()
            .ok_or(Refused::Unknown)
            .and_then(|iid| self.iterators().next_transaction(iid))
            .map_err(|refused| Fault::of_iterator(refused, id))?;
        let txn = match next {
            None => return Ok(Value::Nil),
            Some(Err(error)) => return Err(Fault::of(&error)),
            Some(Ok(txn)) => txn,
        };
        let extension = extension::unpickle(&txn.extension).map_err(|why| {
            Fault::value_error(format!(
                "the extension of the transaction {:016x}: {why}",
                txn.tid.0
            ))
        })?;
        // A pack writes its watermark with or before its first removal. So
        // the watermark after the read covers each record that the read
        // did not find.
        let packed = txn.tid <= self.store.pack_watermark()?;
        Ok(Value::Array(vec![
            p64(txn.tid.0),
            Value::from(if packed { "p" } else { " " }),
            Value::Binary(txn.user.clone()),
            Value::Binary(txn.description.clone()),
            extension,
        ]))
    }

    /// Start an iterator over the records of `tid`, the last transaction
    /// that the transaction iterator `id` gave. Return the id of the record
    /// iterator.
    fn iterator_record_start(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [id, tid] = args.exactly::<2>()?;
        let tid = Tid(u64_of(tid)?);
        let records = id
            .as_u64()
            .ok_or(Refused::Unknown)
            .and_then(|iid| self.iterators().start_records(&self.store, iid, tid))
            .map_err(|refused| Fault::of_iterator(refused, id))?
            .map_err(|error| Fault::of(&error))?;
        Ok(Value::from(records))
    }

    /// Return the next record of the record iterator `id`, as `[oid, tid,
    /// data, data_txn]`, or nil at its end. The data of a deletion is nil.
    /// The store keeps every pickle whole, so `data_txn` is always nil. The
    /// iterator reads the record now, and leaves out a record that a pack
    /// removed after the iterator started.
    fn iterator_record_next(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [id] = args.exactly::<1>()?;
        let next = id
            .as_u64()
            .ok_or(Refused::Unknown)
            .and_then(|iid| self.iterators().next_record(&self.store, iid))
            .map_err(|refused| Fault::of_iterator(refused, id))?;
        let record = match next {
            None => return Ok(Value::Nil),
            Some(Err(error)) => return Err(Fault::of(&error)),
            Some(Ok(record)) => record,
        };
        Ok(Value::Array(vec![
            p64(record.oid.0),
            p64(record.tid.0),
            record.data.map_or(Value::Nil, Value::Binary),
            Value::Nil,
        ]))
    }

    /// Remove the iterators that the client dropped. The client lists each
    /// record iterator that it dropped, also one at its end, which is gone.
    /// So an id that names no open iterator does nothing, as in ZEO.
    fn iterator_gc(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [ids] = args.exactly::<1>()?;
        let Value::Array(ids) = ids else {
            return Err(Fault::type_error("the iterator ids are not a list"));
        };
        self.iterators().gc(ids.iter().filter_map(Value::as_u64));
        Ok(Value::Nil)
    }

    /// Pack the store at the tid of the time `time`, as FileStorage
    /// computes it, or at the last published tid when that is lower. The
    /// other connections read and commit while the pack runs. The pack
    /// runs on a thread of its own, so the other calls of this connection
    /// run too.
    ///
    /// After the pack, the hub sends `info` with the new size to every
    /// client of the storage. The reply goes out after the `info` of this
    /// client. It also goes out after the pack when `wait` is false. When
    /// the sizes do not read, no client gets `info`, and the reply is nil,
    /// because the pack is done.
    ///
    /// A store without a root object packs too. A stock FileStorage fails
    /// with `KeyError`.
    ///
    /// A read-only connection packs, as in ZEO: `zeopack` connects
    /// read-only. A store that the server opened read-only refuses the pack
    /// with `ReadOnlyError`.
    ///
    /// The pack runs in steps (ADR 0066, section 8): each step is one
    /// backend write of at most `pack-step` rows under the commit
    /// sequencer, then a pause of `pack-pause`. So a commit of another
    /// connection waits for at most one step. `zoe_pack_steps_total`
    /// counts the steps.
    ///
    /// When the server stops, or a drain of the storage closes the
    /// connection, the pack stops between two steps or in its mark, and
    /// fails with `StorageError`. The stop wakes the pause of the step, so
    /// the pack ends soon after it (`Store::pack_with_steps`). The store
    /// keeps what the pack did not remove, and the next pack marks again
    /// and removes it.
    fn pack(&self, args: Args<'_>) -> Result<Value, Fault> {
        let tid = self.pack_tid(args)?;
        // The store makes a commit durable before the hub publishes it, and
        // a client reads only the published commits. A pack after the last
        // published tid can remove a record that such a read needs.
        let invalidations = &self.storage.invalidations;
        let tid = tid.min(invalidations.published());
        let stopping = &self.stopping;
        let steps = &self.storage.metrics.pack_steps;
        let step = || {
            steps.fetch_add(1, Ordering::Relaxed);
        };
        self.store
            .pack_with_steps(tid, || stopping.is_set(), step)
            .map_err(|error| match error {
                ZoeError::Closed => self.pack_stopped(),
                error => Fault::of_pack(&error),
            })?;
        // `info` gives the sizes of the store. Sizes that do not read leave it
        // out, as for a commit.
        if let Ok(sizes) = self.sizes() {
            let info = message::notify("info", vec![Value::Map(sizes.into())]);
            invalidations.send_to_all(info);
        }
        Ok(Value::Nil)
    }

    /// Return the tid of the time in `args`, the arguments of a `pack`.
    /// Fail when the client may not pack, or when an argument is wrong.
    fn pack_tid(&self, args: Args<'_>) -> Result<Tid, Fault> {
        // A pack deletes data. A read-only client may not pack. A
        // connection that registered read-only by its own choice packs, as
        // `zeopack` needs.
        if self.read_only_client {
            return Err(Fault::read_only());
        }
        let time = match args.values {
            [time] | [time, _] => time,
            _ => return Err(args.takes("1 or 2 arguments")),
        };
        let time = match time {
            Value::F64(time) => *time,
            Value::F32(time) => f64::from(*time),
            Value::Integer(time) => time.as_f64().unwrap_or(f64::NAN),
            _ => return Err(Fault::type_error("the pack time is not a number")),
        };
        clock::pack_tid(time)
            .ok_or_else(|| Fault::value_error(format!("the pack time {time} has no tid")))
    }

    /// Tell if the session refuses the pack `call` before it reaches the
    /// store. Such a call fails at once, so it waits for no other pack.
    pub(crate) fn refuses_pack(&self, call: &Call) -> bool {
        self.pack_tid(Args::of(call)).is_err()
    }

    /// Return the place of the packs of the storage.
    pub(crate) fn packs(&self) -> &Places {
        &self.storage.packs
    }

    /// Return the wait of a pack for the standby of the storage, before it
    /// takes its place. `None` when the server leads no pair.
    pub(crate) fn steady(&self) -> Option<impl Future<Output = ()> + Send + 'static> {
        let confirmations = self.storage.confirmations()?;
        Some(confirmations.steady())
    }

    /// Tell if the session refuses the write `call`, a call of the lane
    /// `method::Lane::Write`, before it reads the arguments. Such a call
    /// fails at once, so it waits for no other write. The method that
    /// writes checks the arguments, so a wrong argument fails after the
    /// wait.
    pub(crate) fn refuses_write(&self, call: &Call) -> bool {
        self.read_only() || self.undeclared(&call.method).is_some()
    }

    /// Return the place of the writes of the storage outside a transaction.
    pub(crate) fn writes(&self) -> &Places {
        &self.storage.writes
    }

    /// Return the error of a pack that a stop of the server or a drain of
    /// the storage ended, in its wait or between two steps. It does not
    /// wait, so a task can call it.
    pub(crate) fn pack_stopped(&self) -> Fault {
        if self.storage.maintenance.serves() {
            Fault::of_pack(&ZoeError::Closed)
        } else {
            // A drain closed the connection, and the server goes on.
            Fault::storage("pack stopped: the storage drains")
        }
    }
}

impl Drop for Session {
    /// The end of a connection leaves the status. The connection leaves the
    /// invalidations of the storage, and its iterators go with the session.
    fn drop(&mut self) {
        if let Some(registration) = self.registration.take() {
            Stats::sub(&self.storage.stats.connections);
            self.storage.invalidations.unsubscribe(registration.client);
        }
    }
}

/// Return the key `size` of a map of the undo log.
fn size_key() -> Value {
    Value::from("size")
}

/// The map of the undo log of a transaction row, whose `size` the store
/// reads only when a caller needs it.
struct UndoEntry {
    /// The items of the map, in the order of FileStorage.
    items: Vec<(Value, Value)>,
    /// The place of the item `size` while it waits for its value. `None`
    /// after the read, or when a key of the extension replaced it.
    size: Option<usize>,
}

impl UndoEntry {
    /// Return the map of the undo log of the transaction row `row`: the
    /// keys `id`, `time`, `user_name`, `size` and `description` of
    /// FileStorage, then the keys of the extension, which replace a key of
    /// the same name, as in FileStorage. An extension that gives no
    /// msgpack map adds no key. `size` is nil until `read_size`.
    fn new(row: &TxnMeta) -> Self {
        let mut items = vec![
            (Value::from("id"), Value::Binary(undo_id(row.tid))),
            (Value::from("time"), Value::F64(clock::tid_time(row.tid))),
            (Value::from("user_name"), Value::Binary(row.user.clone())),
            (size_key(), Value::Nil),
            (
                Value::from("description"),
                Value::Binary(row.description.clone()),
            ),
        ];
        let mut size = Some(3);
        if let Ok(Value::Map(extension)) = extension::unpickle(&row.extension) {
            for (key, value) in extension {
                if key == size_key() {
                    size = None;
                }
                match items.iter_mut().find(|item| item.0 == key) {
                    Some(item) => item.1 = value,
                    None => items.push((key, value)),
                }
            }
        }
        Self { items, size }
    }

    /// Give the item `size` its value from `store`
    /// (`zoe_core::Store::undo_size`), when it waits for it.
    fn read_size(&mut self, store: &Store, row: &TxnMeta) -> Result<(), ZoeError> {
        if let Some(at) = self.size.take() {
            let size = store.undo_size(row.tid, &row.user, &row.description, &row.extension)?;
            self.items[at].1 = Value::from(size);
        }
        Ok(())
    }
}

/// Tell if Python finds `a` and `b` equal, where the msgpack values allow
/// it to tell: an int, a float and a bool compare by their numbers, as
/// `1 == 1.0` and `True == 1` are true. Other values compare as msgpack
/// values, so `b"x"` and `"x"` differ, as in Python.
pub(super) fn python_eq(a: &Value, b: &Value) -> bool {
    fn number(value: &Value) -> Option<f64> {
        match value {
            Value::Integer(n) => n
                .as_i64()
                .map(|n| n as f64)
                .or(n.as_u64().map(|n| n as f64)),
            Value::F64(x) => Some(*x),
            Value::F32(x) => Some(f64::from(*x)),
            Value::Boolean(b) => Some(f64::from(u8::from(*b))),
            _ => None,
        }
    }
    match (a, b) {
        (Value::Integer(x), Value::Integer(y)) => x == y,
        _ => match (number(a), number(b)) {
            (Some(x), Some(y)) => x == y,
            _ => a == b,
        },
    }
}

/// Return the int `value` of an argument.
pub(super) fn int_of(value: &Value) -> Result<i64, Fault> {
    value
        .as_i64()
        .ok_or_else(|| Fault::type_error("an index of the undo log is not an int"))
}

/// Return the label of a client for the log lines: its text, with each
/// control character replaced by a space, and at most `MAX_LABEL`
/// characters.
pub(super) fn client_label(value: &Value) -> String {
    let text = storage_name(value);
    text.chars()
        .take(MAX_LABEL)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}
