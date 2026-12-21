//! The status of a named storage: the map of `server_status` and the
//! JSON reply of `ruok`, with the keys of ZEO 6's server.
//!
//! The store has no storage-wide commit lock. So `lock_time` is always
//! nil and `waiting` is always 0. `timeout-thread-is-alive` is true when
//! the server closes a silent connection (`--idle-timeout`) or a voted
//! transaction that stays open (`--transaction-timeout`), as for a ZEO
//! server with a transaction timeout. Otherwise it is `"stub"`, the value
//! of a ZEO server without a transaction timeout.
//! `conflicts_resolved` counts the conflicts that the clients resolved
//! through the vote. ZEO 6's server keeps it at 0.
//!
//! The counters also hold the table of the registered connections of the
//! storage ([`Clients`]), which the admin calls `/admin/clients` and
//! `/admin/locks` read. `/admin/locks` joins the table with a copy of the
//! lock table of the core ([`voted_locks`]).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::SystemTime;

use rmpv::Value;
use zoe_core::{HeldLock, LockHolder, LockKind, Oid, Tid};

use super::clock;

/// The counters of a named storage, as ZEO's `StorageStats` keeps them.
/// All the connections of the storage share them.
#[derive(Debug)]
pub(crate) struct Stats {
    /// The time when the server started, as `time.ctime()` gives it, in
    /// UTC.
    start: String,
    /// The connections that registered and did not close.
    pub(crate) connections: AtomicU64,
    /// The calls of `loadBefore`.
    pub(crate) loads: AtomicU64,
    /// The stores that a transaction received.
    pub(crate) stores: AtomicU64,
    /// The calls of `tpc_finish` of a current transaction.
    pub(crate) commits: AtomicU64,
    /// The transactions that a client aborted or left open at its close.
    pub(crate) aborts: AtomicU64,
    /// The transactions that began and did not end.
    pub(crate) active_txns: AtomicU64,
    /// The votes that failed with a conflict.
    pub(crate) conflicts: AtomicU64,
    /// The conflicts that a vote listed and that the second vote then
    /// passed.
    pub(crate) conflicts_resolved: AtomicU64,
    /// The registered connections and their open transactions.
    pub(crate) clients: Clients,
}

impl Stats {
    /// Return counters at 0 for a server that started at `start`.
    pub(crate) fn new(start: SystemTime) -> Self {
        Self {
            start: clock::ctime(start),
            connections: AtomicU64::new(0),
            loads: AtomicU64::new(0),
            stores: AtomicU64::new(0),
            commits: AtomicU64::new(0),
            aborts: AtomicU64::new(0),
            active_txns: AtomicU64::new(0),
            conflicts: AtomicU64::new(0),
            conflicts_resolved: AtomicU64::new(0),
            clients: Clients::default(),
        }
    }

    /// Add 1 to `counter`.
    pub(crate) fn add(counter: &AtomicU64) {
        Self::add_n(counter, 1);
    }

    /// Add `n` to `counter`.
    pub(crate) fn add_n(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    /// Subtract 1 from `counter`. A counter at 0 stays at 0.
    pub(crate) fn sub(counter: &AtomicU64) {
        let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            Some(n.saturating_sub(1))
        });
    }

    /// Return the status now. `last` is the last tid of the store.
    /// `timeout` is true when the server closes a silent connection.
    pub(crate) fn status(&self, last: Tid, timeout: bool) -> Status {
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        Status {
            connections: get(&self.connections),
            loads: get(&self.loads),
            stores: get(&self.stores),
            commits: get(&self.commits),
            aborts: get(&self.aborts),
            active_txns: get(&self.active_txns),
            conflicts: get(&self.conflicts),
            conflicts_resolved: get(&self.conflicts_resolved),
            start: self.start.clone(),
            timeout,
            last_transaction: last,
        }
    }
}

/// The registered connections of a storage, for the admin calls
/// `/admin/clients` and `/admin/locks`.
///
/// `register` adds a slot ([`Clients::add`]), and the end of the session
/// takes it out. `set_client_label` and `tpc_begin` change the slot under
/// its own mutex. `tpc_begin` keeps with the transaction the holder of the
/// locks of its core transaction (`Txn::lock_holder`). The thread of the transaction then sets the cells of
/// the transaction ([`Shown`]): a vote and a finish set an atomic and a
/// `OnceLock` only, and take no mutex. A read takes the mutex of the table
/// to copy its pointers, then the mutex of each slot to copy the label and
/// one pointer, and reads the cells without a lock. So a read never holds
/// a lock that a vote, a finish, the hub, the maintenance state or the
/// lock manager of the core takes.
#[derive(Debug, Default)]
pub(crate) struct Clients {
    /// The slot of each registered connection, in the order of `register`.
    slots: Mutex<Vec<Arc<Slot>>>,
    /// The number of the last connection that registered.
    last: AtomicU64,
}

/// One registered connection in the table.
#[derive(Debug)]
struct Slot {
    /// The number of the connection in its storage, from 1.
    connection: u64,
    /// The address of the peer, or `None` for a session without one.
    address: Option<String>,
    /// True when the connection registered read-only.
    read_only: bool,
    /// The time of `register`.
    connected: SystemTime,
    /// The label of the client and the last transaction of the connection.
    state: Mutex<SlotState>,
}

/// What a slot keeps under its mutex.
#[derive(Debug, Default)]
struct SlotState {
    /// The label of the last `set_client_label`, or `None`.
    label: Option<String>,
    /// The last transaction that the connection began.
    transaction: Option<Arc<Shown>>,
}

/// The state of a transaction before its first vote.
const OPEN: u8 = 0;
/// The state of a transaction whose first vote runs: the vote waits for
/// its locks or takes them.
const VOTING: u8 = 1;
/// The state of a transaction after a vote that passed: it holds its
/// locks until it ends.
const VOTED: u8 = 2;
/// The state of a transaction that ended.
const ENDED: u8 = 3;

/// What the admin calls show of one transaction.
#[derive(Debug)]
pub(crate) struct Shown {
    /// The time of `tpc_begin`.
    since: SystemTime,
    /// The holder of the locks of the core transaction, or `None` for a
    /// transaction that did not begin in the core.
    holder: Option<LockHolder>,
    /// `OPEN`, `VOTING`, `VOTED` or `ENDED`.
    state: AtomicU8,
    /// The time at which the first vote that passed ended, after its
    /// checks and its merges. The vote sets it before the state `VOTED`.
    voted: OnceLock<SystemTime>,
}

/// The mode of a lock of the core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// The lock of an oid that the transaction writes.
    Exclusive,
    /// The lock of an oid that the transaction read current.
    Shared,
}

impl From<LockKind> for Mode {
    fn from(kind: LockKind) -> Self {
        match kind {
            LockKind::Exclusive => Mode::Exclusive,
            LockKind::Shared => Mode::Shared,
        }
    }
}

impl Mode {
    /// Return the name of the mode in the reply of `/admin/locks`.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Mode::Exclusive => "exclusive",
            Mode::Shared => "shared",
        }
    }
}

/// One connection of the table, as a read copies it.
pub(crate) struct Client {
    /// The number of the connection in its storage.
    pub(crate) connection: u64,
    /// The label of the client, else the address of the peer.
    pub(crate) client: String,
    /// The address of the peer.
    pub(crate) address: Option<String>,
    /// True when the connection registered read-only.
    pub(crate) read_only: bool,
    /// The time of `register`.
    pub(crate) connected: SystemTime,
    /// The last transaction of the connection. It can have ended.
    transaction: Option<Arc<Shown>>,
}

impl Client {
    /// Return the open transaction of the connection, or `None`.
    pub(crate) fn transaction(&self) -> Option<&Shown> {
        self.transaction
            .as_deref()
            .filter(|shown| shown.state.load(Ordering::Acquire) != ENDED)
    }
}

impl Clients {
    /// Add a slot for a connection that registered with the storage of
    /// `stats`. `address` is the address of its peer, and `label` its label
    /// now. The drop of the returned place takes the slot out.
    pub(crate) fn add(
        stats: &Arc<Stats>,
        address: Option<&str>,
        read_only: bool,
        label: Option<String>,
    ) -> Listed {
        let clients = &stats.clients;
        let slot = Arc::new(Slot {
            connection: clients.last.fetch_add(1, Ordering::Relaxed) + 1,
            address: address.map(str::to_owned),
            read_only,
            connected: SystemTime::now(),
            state: Mutex::new(SlotState {
                label,
                transaction: None,
            }),
        });
        lock(&clients.slots).push(Arc::clone(&slot));
        Listed {
            stats: Arc::clone(stats),
            slot,
        }
    }

    /// Return a copy of each connection of the table, in the order of
    /// `register`. `held` runs while the read holds the mutex of the table,
    /// after the copy of its pointers: a test hook can hold the read there.
    pub(crate) fn read(&self, held: impl FnOnce()) -> Vec<Client> {
        let slots = {
            let slots = lock(&self.slots);
            let copied = slots.clone();
            held();
            copied
        };
        slots
            .iter()
            .map(|slot| {
                let (label, transaction) = {
                    let state = lock(&slot.state);
                    (state.label.clone(), state.transaction.clone())
                };
                Client {
                    connection: slot.connection,
                    client: label.or_else(|| slot.address.clone()).unwrap_or_default(),
                    address: slot.address.clone(),
                    read_only: slot.read_only,
                    connected: slot.connected,
                    transaction,
                }
            })
            .collect()
    }
}

#[cfg(test)]
impl Clients {
    /// Run `held` while the mutex of the table and the mutex of each slot
    /// are locked, as no read holds them.
    pub(crate) fn hold_all(&self, held: impl FnOnce()) {
        let slots = lock(&self.slots);
        let states: Vec<_> = slots.iter().map(|slot| lock(&slot.state)).collect();
        held();
        drop(states);
    }
}

/// Lock `mutex`. A poisoned mutex still gives its value: each change
/// under it is one assignment or one change of a list.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The place of a registered connection in the table of its storage. Its
/// drop takes the slot out.
#[derive(Debug)]
pub(crate) struct Listed {
    stats: Arc<Stats>,
    slot: Arc<Slot>,
}

impl Listed {
    /// Show `label` as the label of the client, or the address of the peer
    /// for `None`.
    pub(crate) fn label(&self, label: Option<String>) {
        lock(&self.slot.state).label = label;
    }

    /// Show a new transaction of the connection, open from now, whose
    /// core transaction holds its locks as `holder`. The drop of the
    /// returned value ends it.
    pub(crate) fn begin(&self, holder: Option<LockHolder>) -> Showing {
        let shown = Arc::new(Shown {
            since: SystemTime::now(),
            holder,
            state: AtomicU8::new(OPEN),
            voted: OnceLock::new(),
        });
        lock(&self.slot.state).transaction = Some(Arc::clone(&shown));
        Showing { shown }
    }
}

impl Drop for Listed {
    fn drop(&mut self) {
        lock(&self.stats.clients.slots).retain(|slot| !Arc::ptr_eq(slot, &self.slot));
    }
}

/// The transaction of a connection, as its thread sets it. Its drop marks
/// the end of the transaction.
#[derive(Debug)]
pub(crate) struct Showing {
    shown: Arc<Shown>,
}

impl Showing {
    /// Show that the first vote of the transaction runs.
    pub(crate) fn voting(&self) {
        self.shown.state.store(VOTING, Ordering::Release);
    }

    /// Show that a vote passed: the transaction holds its locks until it
    /// ends. The first call sets the time, and a later vote keeps it. The
    /// lock table of the core holds the locks, so the call writes no list.
    pub(crate) fn voted(&self) {
        let _ = self.shown.voted.set(SystemTime::now());
        self.shown.state.store(VOTED, Ordering::Release);
    }
}

impl Drop for Showing {
    fn drop(&mut self) {
        self.shown.state.store(ENDED, Ordering::Release);
    }
}

impl Shown {
    /// Return the name of the state of the transaction: `open`, `voting` or
    /// `voted`.
    pub(crate) fn state(&self) -> &'static str {
        match self.state.load(Ordering::Acquire) {
            VOTING => "voting",
            VOTED => "voted",
            _ => "open",
        }
    }

    /// Return the time of `tpc_begin`.
    pub(crate) fn since(&self) -> SystemTime {
        self.since
    }

    /// Return the holder of the locks of the transaction and the time at
    /// which its vote passed, while it is voted. Another transaction gives
    /// `None`.
    pub(crate) fn voted(&self) -> Option<(LockHolder, SystemTime)> {
        if self.state.load(Ordering::Acquire) != VOTED {
            return None;
        }
        Some((self.holder?, *self.voted.get()?))
    }
}

/// A lock of a voted transaction, as `/admin/locks` lists it.
pub(crate) struct VotedLock<'c> {
    /// The locked oid.
    pub(crate) oid: Oid,
    /// The mode of the lock.
    pub(crate) mode: Mode,
    /// The connection of the transaction that holds the lock.
    pub(crate) client: &'c Client,
    /// The time at which the vote of that transaction passed.
    pub(crate) since: SystemTime,
}

/// Return the first `cap` locks of `held` whose holder is the voted
/// transaction of a connection of `clients`, in oid order, then in the
/// order of the connections, and the number of all these locks.
///
/// `held` is a copy of the lock table of the core, in oid order. The call
/// keeps the locks of the oids of the first `cap` locks only, and counts
/// the others.
pub(crate) fn voted_locks<'c>(
    held: &[HeldLock],
    clients: &'c [Client],
    cap: usize,
) -> (Vec<VotedLock<'c>>, usize) {
    let voted: HashMap<LockHolder, (&Client, SystemTime)> = clients
        .iter()
        .filter_map(|client| {
            let (holder, since) = client.transaction()?.voted()?;
            Some((holder, (client, since)))
        })
        .collect();
    let mut locks: Vec<VotedLock<'c>> = Vec::new();
    let mut count = 0;
    for lock in held {
        let Some(&(client, since)) = voted.get(&lock.holder) else {
            continue;
        };
        count += 1;
        // A later lock of the last kept oid can come first in the order of
        // the connections, so the call keeps it for the sort.
        if locks.len() < cap || locks.last().is_some_and(|last| last.oid == lock.oid) {
            locks.push(VotedLock {
                oid: lock.oid,
                mode: lock.kind.into(),
                client,
                since,
            });
        }
    }
    locks.sort_by_key(|lock| (lock.oid, lock.client.connection));
    locks.truncate(cap);
    (locks, count)
}

/// The status of a named storage at one time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Status {
    connections: u64,
    loads: u64,
    stores: u64,
    commits: u64,
    aborts: u64,
    active_txns: u64,
    conflicts: u64,
    conflicts_resolved: u64,
    start: String,
    timeout: bool,
    last_transaction: Tid,
}

/// One value of a status.
enum Item {
    Int(u64),
    Nil,
    True,
    Text(String),
}

impl Status {
    /// Return the items of the status, in the order of ZEO 6's server.
    fn items(&self) -> [(&'static str, Item); 13] {
        [
            ("connections", Item::Int(self.connections)),
            ("loads", Item::Int(self.loads)),
            ("stores", Item::Int(self.stores)),
            ("commits", Item::Int(self.commits)),
            ("aborts", Item::Int(self.aborts)),
            ("active_txns", Item::Int(self.active_txns)),
            ("lock_time", Item::Nil),
            ("conflicts", Item::Int(self.conflicts)),
            ("conflicts_resolved", Item::Int(self.conflicts_resolved)),
            ("start", Item::Text(self.start.clone())),
            ("waiting", Item::Int(0)),
            (
                "timeout-thread-is-alive",
                if self.timeout {
                    Item::True
                } else {
                    Item::Text("stub".into())
                },
            ),
            (
                "last-transaction",
                Item::Text(format!("{:016x}", self.last_transaction.0)),
            ),
        ]
    }

    /// Return the status as the map of `server_status`.
    pub(crate) fn to_value(&self) -> Value {
        Value::Map(
            self.items()
                .into_iter()
                .map(|(key, item)| {
                    let value = match item {
                        Item::Int(n) => Value::from(n),
                        Item::Nil => Value::Nil,
                        Item::True => Value::Boolean(true),
                        Item::Text(text) => Value::from(text),
                    };
                    (Value::from(key), value)
                })
                .collect(),
        )
    }

    /// Write the status as a JSON object to `out`, as Python's
    /// `json.dumps` writes it.
    fn write_json(&self, out: &mut String) {
        out.push('{');
        for (n, (key, item)) in self.items().into_iter().enumerate() {
            if n > 0 {
                out.push_str(", ");
            }
            write_json_text(out, key);
            out.push_str(": ");
            match item {
                Item::Int(n) => {
                    let _ = write!(out, "{n}");
                }
                Item::Nil => out.push_str("null"),
                Item::True => out.push_str("true"),
                Item::Text(text) => write_json_text(out, &text),
            }
        }
        out.push('}');
    }
}

/// Return the reply to `ruok`: a JSON object that maps the name of each
/// storage to its status, as ZEO 6's server writes it.
pub(crate) fn ruok(statuses: &[(&str, Status)]) -> String {
    let mut out = String::from("{");
    for (n, (name, status)) in statuses.iter().enumerate() {
        if n > 0 {
            out.push_str(", ");
        }
        write_json_text(&mut out, name);
        out.push_str(": ");
        status.write_json(&mut out);
    }
    out.push('}');
    out
}

/// Write `text` as a JSON string in ASCII, as Python's `json.dumps` does.
fn write_json_text(out: &mut String, text: &str) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            ' '..='~' => out.push(c),
            _ => {
                let mut units = [0u16; 2];
                for unit in c.encode_utf16(&mut units) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The status of the storage that the traces recorded. The traces
    /// replace the start time with a placeholder of the same length.
    fn recorded(connections: u64) -> Status {
        Status {
            connections,
            loads: 0,
            stores: 0,
            commits: 0,
            aborts: 0,
            active_txns: 0,
            conflicts: 0,
            conflicts_resolved: 0,
            start: "<start time placeholder>".into(),
            timeout: false,
            last_transaction: Tid::ZERO,
        }
    }

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn server_status_has_the_bytes_of_zeo() {
        // The reply to `server_status` in docs/spikes/zeo-wire/plain.jsonl,
        // line 18.
        let raw = hex(concat!(
            "940400a62e7265706c798dab636f6e6e656374696f6e7302a56c6f61647300",
            "a673746f72657300a7636f6d6d69747300a661626f72747300ab6163746976",
            "655f74786e7300a96c6f636b5f74696d65c0a9636f6e666c6963747300b263",
            "6f6e666c696374735f7265736f6c76656400a57374617274b83c7374617274",
            "2074696d6520706c616365686f6c6465723ea777616974696e6700b774696d",
            "656f75742d7468726561642d69732d616c697665a473747562b06c6173742d",
            "7472616e73616374696f6eb030303030303030303030303030303030",
        ));
        let reply = super::super::message::reply(Value::from(4), recorded(2).to_value());
        assert_eq!(reply, raw);
    }

    #[test]
    fn ruok_has_the_bytes_of_zeo() {
        // The JSON reply to `ruok` in
        // docs/spikes/zeo-wire/unregistered.jsonl.
        let raw = concat!(
            r#"{"1": {"connections": 1, "loads": 0, "stores": 0, "commits": 0, "#,
            r#""aborts": 0, "active_txns": 0, "lock_time": null, "conflicts": 0, "#,
            r#""conflicts_resolved": 0, "start": "<start time placeholder>", "#,
            r#""waiting": 0, "timeout-thread-is-alive": "stub", "#,
            r#""last-transaction": "0000000000000000"}}"#,
        );
        assert_eq!(ruok(&[("1", recorded(1))]), raw);
    }

    #[test]
    fn a_timeout_gives_true_as_zeo_gives_it() {
        let status = Status {
            timeout: true,
            ..recorded(1)
        };
        let Value::Map(items) = status.to_value() else {
            panic!("a status is a map");
        };
        assert!(items.contains(&(Value::from("timeout-thread-is-alive"), Value::Boolean(true))));
        let json = ruok(&[("1", status)]);
        assert!(
            json.contains(r#""timeout-thread-is-alive": true, "#),
            "{json}"
        );
    }

    #[test]
    fn a_json_text_is_ascii_as_python_writes_it() {
        let mut out = String::new();
        write_json_text(&mut out, "a\"b\\c\nd\u{1}é😀");
        assert_eq!(out, r#""a\"b\\c\nd\u0001\u00e9\ud83d\ude00""#);
    }

    #[test]
    fn counters_count_and_never_go_below_0() {
        let stats = Stats::new(SystemTime::UNIX_EPOCH);
        Stats::add(&stats.commits);
        Stats::add(&stats.connections);
        Stats::sub(&stats.connections);
        Stats::sub(&stats.connections);
        let status = stats.status(Tid(0x0123_4567_89ab_cdef), false);
        assert_eq!(status.commits, 1);
        assert_eq!(status.connections, 0);
        assert_eq!(status.start, "Thu Jan  1 00:00:00 1970");
        assert_eq!(status.last_transaction, Tid(0x0123_4567_89ab_cdef));
        let Value::Map(items) = status.to_value() else {
            panic!("a status is a map");
        };
        assert_eq!(
            items.last().unwrap(),
            &(
                Value::from("last-transaction"),
                Value::from("0123456789abcdef")
            )
        );
    }
}
