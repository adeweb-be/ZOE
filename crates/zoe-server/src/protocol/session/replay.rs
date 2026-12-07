//! The record of a conflict, for a replay of the conflict on a fork.
//!
//! A transaction whose extension holds a read set, under the key
//! `zoe.read_set`, is a sampled transaction. When the vote of a sampled
//! transaction fails with a conflict, or when the transaction ends between
//! the two votes, the server writes one record of the conflict to the file
//! that `ZOE_CONFLICT_LOG` names. A record is one JSON line: the stores of
//! the transaction with their serials and their pickles, the read-current
//! oids, the read set, what the vote did, and the conflict.
//!
//! A record holds pickles, so it never goes to a log line. The file is
//! opened once, in append mode, and is never synced: it is not in the
//! store. Past `BOUND` bytes, the server writes no more records.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::SystemTime;

use rmpv::Value;
use serde_json::json;
use zoe_core::{Oid, Resolved, Store, Tid, Txn};

use super::Fault;
use super::args::u64_of;

/// The key of the transaction extension that holds the read set.
const READ_SET: &str = "zoe.read_set";

/// The most bytes of records that the file gets from one process.
const BOUND: u64 = 1 << 30;

/// The open file of the records of conflicts.
pub(super) struct ConflictLog {
    file: Mutex<File>,
    /// The bytes written.
    written: AtomicU64,
    /// The last id given to a record.
    last_id: Mutex<u64>,
    /// True after a write failed or the bound was passed: the server logs
    /// it once.
    warned: AtomicBool,
}

static LOG: OnceLock<Option<ConflictLog>> = OnceLock::new();

/// Return the file of the records of conflicts, or None when
/// `ZOE_CONFLICT_LOG` names none. The first call opens the file.
pub(super) fn log() -> Option<&'static ConflictLog> {
    LOG.get_or_init(|| {
        let path = std::env::var_os("ZOE_CONFLICT_LOG").filter(|path| !path.is_empty())?;
        match OpenOptions::new().create(true).append(true).open(&path) {
            Ok(file) => Some(ConflictLog {
                file: Mutex::new(file),
                written: AtomicU64::new(0),
                last_id: Mutex::new(0),
                warned: AtomicBool::new(false),
            }),
            Err(error) => {
                tracing::warn!(error = %error, "the file of the records of conflicts does not open");
                None
            }
        }
    })
    .as_ref()
}

impl ConflictLog {
    /// Return a new id: a tid of the time now, after the id before it.
    fn next_id(&self) -> u64 {
        let now = zoe_core::timestamp(SystemTime::now()).0;
        let mut last = self.last_id.lock().unwrap_or_else(PoisonError::into_inner);
        *last = now.max(*last + 1);
        *last
    }

    /// Write `line` with a line feed, in one write, within the bound.
    fn write(&self, line: &str) {
        let size = line.len() as u64 + 1;
        if self.written.fetch_add(size, Ordering::Relaxed) + size > BOUND {
            if !self.warned.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    "the file of the records of conflicts is full; later records are dropped"
                );
            }
            return;
        }
        let mut text = String::with_capacity(line.len() + 1);
        text.push_str(line);
        text.push('\n');
        let mut file = self.file.lock().unwrap_or_else(PoisonError::into_inner);
        if let Err(error) = file.write_all(text.as_bytes())
            && !self.warned.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(error = %error, "a write of a record of a conflict failed");
        }
    }
}

/// Return the read set in `extension`, the map of the extension of
/// `tpc_begin`, or None when it has none.
pub(super) fn read_set_of(extension: &Value) -> Option<Vec<u8>> {
    let Value::Map(items) = extension else {
        return None;
    };
    items.iter().find_map(|(key, value)| match value {
        Value::Binary(bytes) if key.as_str() == Some(READ_SET) => Some(bytes.clone()),
        _ => None,
    })
}

/// The conflict that the client gets: the class of the exception, the oid,
/// the class of the object and the serials `[current, read]`.
pub(super) struct Raised {
    error: &'static str,
    oid: Option<Oid>,
    class: Option<String>,
    serials: Option<(Tid, Tid)>,
}

impl Raised {
    /// Return the conflict of `fault`, or None when it is not a conflict.
    pub(super) fn of(fault: &Fault) -> Option<Self> {
        if !fault.is_conflict() {
            return None;
        }
        let Value::Map(items) = &fault.args else {
            return Some(Self {
                error: fault.class,
                oid: None,
                class: None,
                serials: None,
            });
        };
        let get = |name: &str| {
            items
                .iter()
                .find(|(key, _)| key.as_str() == Some(name))
                .map(|(_, value)| value)
        };
        let oid = get("oid").and_then(|oid| u64_of(oid).ok()).map(Oid);
        let class = get("class_name").and_then(|class| class.as_str().map(str::to_owned));
        let serials = match get("serials") {
            Some(Value::Array(pair)) if pair.len() == 2 => {
                match (u64_of(&pair[0]), u64_of(&pair[1])) {
                    (Ok(current), Ok(read)) => Some((Tid(current), Tid(read))),
                    _ => None,
                }
            }
            _ => None,
        };
        Some(Self {
            error: fault.class,
            oid,
            class,
            serials,
        })
    }
}

/// A conflict that the first vote listed for the client: the oid, the
/// committed serial and the serial that the transaction read.
pub(super) struct Listed {
    oid: Oid,
    committed: Tid,
    read: Tid,
}

impl Listed {
    /// Return the conflict of an item of the reply of the vote, or None
    /// for a bare oid.
    pub(super) fn of(item: &Value) -> Option<Self> {
        let Value::Map(items) = item else {
            return None;
        };
        let get = |name: &str| {
            items
                .iter()
                .find(|(key, _)| key.as_str() == Some(name))
                .map(|(_, value)| value)
        };
        let oid = Oid(u64_of(get("oid")?).ok()?);
        let Some(Value::Array(pair)) = get("serials") else {
            return None;
        };
        Some(Self {
            oid,
            committed: Tid(u64_of(pair.first()?).ok()?),
            read: Tid(u64_of(pair.get(1)?).ok()?),
        })
    }
}

/// What the transaction staged and what the vote did, at the first vote.
struct Snapshot {
    /// Each staged oid, with its serial, its class and its pickle, in oid
    /// order. An empty pickle is a deletion.
    stores: Vec<(Oid, Tid, Option<String>, Vec<u8>)>,
    /// Each result of tier 1 or tier 2 of the vote: the oid, the tier, the
    /// outcome, the committed serial and the serial read.
    merged: Vec<(Oid, u8, String, Tid, Tid)>,
    /// The conflicts that the vote listed for the client.
    listed: Vec<Listed>,
    /// The last tid of the store just after the vote.
    last: Tid,
}

impl Snapshot {
    fn of(txn: &Txn<std::sync::Arc<Store>>, listed: Vec<Listed>, last: Tid) -> Self {
        let stores = txn
            .staged_oids()
            .filter_map(|oid| {
                let (serial, data) = txn.staged(oid).ok()??;
                Some((oid, serial, txn.staged_class_name(oid), data.into_owned()))
            })
            .collect();
        let merged = txn.resolutions()[txn.undo_resolution_count()..]
            .iter()
            .map(|entry| {
                let outcome = match &entry.outcome {
                    Resolved::Merged => "merged".to_owned(),
                    Resolved::Refused(reason) => format!("refused: {reason:?}"),
                    Resolved::Undecided(why) => format!("undecided: {why}"),
                };
                (entry.oid, entry.tier, outcome, entry.committed, entry.read)
            })
            .collect();
        Self {
            stores,
            merged,
            listed,
            last,
        }
    }
}

/// The record of a sampled transaction until it ends.
pub(super) struct Pending {
    log: &'static ConflictLog,
    storage: String,
    read_set: Vec<u8>,
    /// Each oid of `checkCurrentSerialInTransaction`, with its serial.
    read_current: Vec<(Oid, Tid)>,
    /// What a first vote that listed conflicts saw. The record is written
    /// when the transaction ends before a second vote passes.
    listed: Option<Snapshot>,
}

impl Pending {
    pub(super) fn new(log: &'static ConflictLog, storage: &str, read_set: Vec<u8>) -> Self {
        Self {
            log,
            storage: storage.to_owned(),
            read_set,
            read_current: Vec::new(),
            listed: None,
        }
    }

    /// Note a read-current oid of the transaction.
    pub(super) fn read_current(&mut self, oid: Oid, serial: Tid) {
        self.read_current.push((oid, serial));
    }

    /// The first vote failed with `raised`: write the record.
    pub(super) fn failed(&self, txn: &Txn<std::sync::Arc<Store>>, raised: &Raised, last: Tid) {
        let snapshot = Snapshot::of(txn, Vec::new(), last);
        self.write(&snapshot, Some(raised), "server");
    }

    /// The first vote listed conflicts for the client: keep what it saw.
    pub(super) fn listed(
        &mut self,
        txn: &Txn<std::sync::Arc<Store>>,
        listed: Vec<Listed>,
        last: Tid,
    ) {
        self.listed = Some(Snapshot::of(txn, listed, last));
    }

    /// The second vote ended: write the record when it failed with
    /// `raised`.
    pub(super) fn second(&mut self, raised: Option<&Raised>) {
        let snapshot = self.listed.take();
        if let (Some(snapshot), Some(raised)) = (snapshot, raised) {
            self.write(&snapshot, Some(raised), "server");
        }
    }

    fn write(&self, snapshot: &Snapshot, raised: Option<&Raised>, side: &str) {
        let hex = |tid: Tid| format!("{:016x}", tid.0);
        // The fork tid: the newest committed serial that the vote met. At
        // it, each stored oid has the serial that it had at the vote.
        let mut fork = raised
            .and_then(|raised| raised.serials)
            .map_or(Tid(0), |(current, _)| current);
        for listed in &snapshot.listed {
            fork = fork.max(listed.committed);
        }
        for merged in &snapshot.merged {
            fork = fork.max(merged.3);
        }
        // A conflict without serials, as after a lock-wait timeout, gives
        // no committed serial: the fork is then the last tid.
        if fork == Tid(0) {
            fork = snapshot.last;
        }
        let record = json!({
            "id": format!("{:016x}", self.log.next_id()),
            "storage": self.storage,
            "side": side,
            "raised": raised.map(|raised| json!({
                "error": raised.error,
                "oid": raised.oid.map(|oid| format!("{:016x}", oid.0)),
                "class": raised.class,
                "serials": raised.serials.map(|(current, read)| [hex(current), hex(read)]),
            })),
            "fork_tid": hex(fork),
            "last_tid": hex(snapshot.last),
            "listed": snapshot.listed.iter().map(|listed| json!({
                "oid": format!("{:016x}", listed.oid.0),
                "committed": hex(listed.committed),
                "read": hex(listed.read),
            })).collect::<Vec<_>>(),
            "merged": snapshot.merged.iter().map(|(oid, tier, outcome, committed, read)| json!({
                "oid": format!("{:016x}", oid.0),
                "tier": tier,
                "outcome": outcome,
                "committed": hex(*committed),
                "read": hex(*read),
            })).collect::<Vec<_>>(),
            "read_current": self.read_current.iter().map(|(oid, serial)| json!({
                "oid": format!("{:016x}", oid.0),
                "serial": hex(*serial),
            })).collect::<Vec<_>>(),
            "stores": snapshot.stores.iter().map(|(oid, serial, class, data)| json!({
                "oid": format!("{:016x}", oid.0),
                "serial": hex(*serial),
                "class": class,
                "data": base64(data),
            })).collect::<Vec<_>>(),
            "read_set": base64(&self.read_set),
        });
        self.log.write(&record.to_string());
    }
}

impl Drop for Pending {
    /// A transaction that ends between the two votes: the client did not
    /// resolve a conflict that the first vote listed.
    fn drop(&mut self) {
        if let Some(snapshot) = self.listed.take() {
            self.write(&snapshot, None, "client");
        }
    }
}

/// Return the base64 text of `bytes`, with padding.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        for place in 0..4 {
            if place <= chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * place)) as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::base64;

    #[test]
    fn base64_gives_the_text_of_python() {
        // base64.b64encode(b"") and the three tails of a chunk.
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(&[0xff, 0xfe, 0x00, 0x01]), "//4AAQ==");
    }
}
