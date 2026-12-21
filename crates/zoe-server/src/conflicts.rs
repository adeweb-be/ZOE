//! The records of conflicts (ADR 0068, sections 3 and 6).
//!
//! `zoe serve --conflict-log FILE` and the key `conflict-log` of
//! `zoe.Storage` write one record for each conflict of a vote: one JSON
//! line with the staged pickles, the serials, the results of the tiers and
//! the read set of the transaction. `zoe replay` reads a record and votes
//! its transaction again on a fork. This module holds what the skins and
//! the command share: the file, the snapshot of a vote, the line, and the
//! read of a line.
//!
//! A record holds pickles. So it never goes to a log line, a metric or a
//! trace. The process creates the file with the mode 0600, opens it once in
//! append mode and never syncs it.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::SystemTime;

use serde_json::Value as Json;
use zoe_core::merge::{Mode, Resolved};
use zoe_core::{Oid, Store, StructuralMerges, Tid, Txn, ZoeError};

/// The bound of the file of the records when no size is given: 1 GiB.
pub const DEFAULT_SIZE: u64 = 1 << 30;

/// The key of the read set in the transaction extension (ADR 0068,
/// section 2): 16 bytes for each pair of an oid and its serial, in oid
/// order.
pub const READ_SET: &str = "zoe.read_set";

/// The class of the exception of a stale written oid.
pub const CONFLICT_ERROR: &str = "ZODB.POSException.ConflictError";

/// The class of the exception of a stale read-current oid.
pub const READ_CONFLICT_ERROR: &str = "ZODB.POSException.ReadConflictError";

/// The side of a record: where the conflict was raised.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    /// A vote of the store raised it.
    Server,
    /// The resolver of the client refused it, or the transaction ended
    /// before a second vote passed.
    Client,
}

impl Side {
    /// Return the name of the side in a record.
    pub fn as_str(self) -> &'static str {
        match self {
            Side::Server => "server",
            Side::Client => "client",
        }
    }
}

/// A conflict that was raised: the exception and its fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Raised {
    /// The class of the exception, as `module.name`.
    pub error: String,
    /// The oid in conflict.
    pub oid: Oid,
    /// The class of the object, or `None`.
    pub class: Option<String>,
    /// The current serial and the serial that the transaction read, or
    /// `None` after a lock wait.
    pub serials: Option<(Tid, Tid)>,
}

impl Raised {
    /// Return the conflict of `error`, an error of a vote of `txn`, or
    /// `None` when `error` is not a conflict.
    pub fn of<S: Deref<Target = Store>>(error: &ZoeError, txn: &Txn<S>) -> Option<Raised> {
        match *error {
            ZoeError::Conflict { oid } => Some(Raised {
                error: CONFLICT_ERROR.to_owned(),
                oid,
                class: txn.staged_class_name(oid),
                serials: txn.conflict_serials(),
            }),
            ZoeError::ReadConflict { oid } => Some(Raised {
                error: READ_CONFLICT_ERROR.to_owned(),
                oid,
                class: None,
                serials: txn.conflict_serials(),
            }),
            _ => None,
        }
    }
}

/// A conflict that a vote listed for the client to resolve.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Listed {
    /// The oid in conflict.
    pub oid: Oid,
    /// The serial of the committed record.
    pub committed: Tid,
    /// The serial that the transaction read.
    pub read: Tid,
}

/// A result of tier 1 or tier 2 in a vote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Merged {
    /// The oid that the tier merged.
    pub oid: Oid,
    /// The tier: 1 or 2.
    pub tier: u8,
    /// `merged`, `passed`, `refused` or `undecided`.
    pub outcome: String,
    /// The serial of the committed record.
    pub committed: Tid,
    /// The serial that the transaction read.
    pub read: Tid,
}

/// A staged record of a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    /// The oid of the record.
    pub oid: Oid,
    /// The serial that the transaction gave with the record.
    pub serial: Tid,
    /// The class of the pickle, as `module.name`, or `None`.
    pub class: Option<String>,
    /// The pickle. It is empty for a deletion.
    pub data: Vec<u8>,
}

/// What a vote saw, for the record of its conflict.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// The conflicts that the vote listed.
    pub listed: Vec<Listed>,
    /// The results of the tiers in the vote.
    pub merged: Vec<Merged>,
    /// The staged records, in oid order.
    pub stores: Vec<Stored>,
    /// The version of the merge policy, or `None`.
    pub policy: Option<u64>,
    /// The newest committed serial that the vote met, or the last tid.
    pub fork_tid: Tid,
    /// The last tid of the store after the vote.
    pub last_tid: Tid,
}

/// What the snapshot of a vote gives.
#[derive(Debug)]
pub enum Taken {
    /// The snapshot.
    Snapshot(Box<Snapshot>),
    /// The staged pickles pass the staging memory: no snapshot.
    TooLarge {
        /// The oid of the conflict.
        oid: Option<Oid>,
        /// The bytes of the pickles, up to the first one past the bound.
        bytes: u64,
    },
    /// The staging memory is 0: no record.
    Off,
}

/// The record of one conflict, before the file gives it its id.
pub struct Record<'a> {
    /// The name of the storage.
    pub storage: &'a str,
    /// The side of the conflict.
    pub side: Side,
    /// The conflict that was raised, or `None`.
    pub raised: Option<&'a Raised>,
    /// The listed oids that the client did not store again, in the order
    /// of the list.
    pub unresolved: &'a [Oid],
    /// What the vote saw.
    pub snapshot: &'a Snapshot,
    /// The read-current oids, each with the last serial that the client
    /// gave.
    pub read_current: &'a BTreeMap<Oid, Tid>,
    /// The read set of the extension, or `None`.
    pub read_set: Option<&'a [u8]>,
}

/// What a write of a record did.
#[derive(Debug)]
pub enum Written {
    /// The file holds the record under this id.
    Record(Tid),
    /// The record would pass the bound of the file, so it is not written.
    Full {
        /// True for the first such record since the last record that the
        /// file took: the skin logs one WARN line then.
        first: bool,
    },
    /// The write failed.
    Failed {
        /// The error of the write.
        error: io::Error,
        /// True for the first failure since the last record that the file
        /// took.
        first: bool,
    },
}

/// The file of the records of conflicts of a process.
pub struct ConflictLog {
    /// The path of the file.
    path: PathBuf,
    /// The most bytes of the file.
    bound: u64,
    /// The keys of tier 1 of the stores, for the key `modes`.
    modes: StructuralMerges,
    /// The staging memory of a transaction: the bound of a snapshot.
    staging: usize,
    /// The open file and the last id.
    state: Mutex<State>,
}

/// The state of the file under its mutex.
struct State {
    file: File,
    last: Tid,
    full: bool,
    failed: bool,
}

/// Return the options that open a file in append mode and create it with the
/// mode 0600 when it is new: only its owner reads it. A log that holds data
/// of the store opens with them, the conflict log and the resolution log.
///
/// The mode goes with the open call, so the file never exists with another
/// mode. A file that exists keeps its mode.
pub fn private_append() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.append(true).create(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

impl ConflictLog {
    /// Open the file `path` in append mode, with the mode 0600 when it is
    /// new. `bound` bounds the length of the file. `modes` are the keys of
    /// tier 1 of the stores, and `staging` the staging memory of a
    /// transaction.
    ///
    /// The open reads the id of the last line that parses, so the next
    /// record gets an id after it. A last line without its line feed, which
    /// a crash leaves, gets one.
    pub fn open(
        path: &Path,
        bound: u64,
        modes: StructuralMerges,
        staging: usize,
    ) -> io::Result<ConflictLog> {
        let mut file = private_append().read(true).open(path)?;
        let last = last_id(&mut file)?;
        Ok(ConflictLog {
            path: path.to_owned(),
            bound,
            modes,
            staging,
            state: Mutex::new(State {
                file,
                last,
                full: false,
                failed: false,
            }),
        })
    }

    /// Return the path of the file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Return the bound of the file.
    pub fn bound(&self) -> u64 {
        self.bound
    }

    /// Take the snapshot of `txn` on `store` after its vote. `listed` are
    /// the conflicts that the vote listed, and `raised` the conflict that
    /// it raised. A snapshot copies each staged pickle: when their bytes
    /// pass the staging memory, the call takes none.
    pub fn snapshot<S: Deref<Target = Store>>(
        &self,
        store: &Store,
        txn: &Txn<S>,
        listed: Vec<Listed>,
        raised: Option<&Raised>,
    ) -> Taken {
        if self.staging == 0 {
            return Taken::Off;
        }
        let oid = raised
            .map(|raised| raised.oid)
            .or_else(|| listed.first().map(|listed| listed.oid));
        let mut bytes = 0u64;
        let mut stores = Vec::new();
        let oids: Vec<Oid> = txn.staged_oids().collect();
        for staged in oids {
            // A pickle of the spill file that does not read stays out: the
            // vote fails on it too.
            let Ok(Some((serial, data))) = txn.staged(staged) else {
                continue;
            };
            bytes += data.len() as u64;
            if bytes > self.staging as u64 {
                return Taken::TooLarge { oid, bytes };
            }
            let class = if data.is_empty() {
                None
            } else {
                zoe_core::merge::class_name(&data)
            };
            stores.push(Stored {
                oid: staged,
                serial,
                class,
                data: data.into_owned(),
            });
        }
        let vote = &txn.resolutions()[txn.undo_resolution_count()..];
        let merged: Vec<Merged> = vote
            .iter()
            .map(|resolution| Merged {
                oid: resolution.oid,
                tier: resolution.tier,
                outcome: outcome(&resolution.outcome, resolution.split).to_owned(),
                committed: resolution.committed,
                read: resolution.read,
            })
            .collect();
        let policy = match vote.iter().find_map(|resolution| resolution.policy) {
            Some(version) => Some(version),
            None => store.merge_policy_version().ok().flatten(),
        };
        let last_tid = store.last_transaction();
        let met = raised
            .and_then(|raised| raised.serials.map(|(current, _)| current))
            .into_iter()
            .chain(listed.iter().map(|listed| listed.committed))
            .chain(merged.iter().map(|merged| merged.committed))
            .filter(|tid| *tid != Tid::ZERO)
            .max();
        Taken::Snapshot(Box::new(Snapshot {
            listed,
            merged,
            stores,
            policy,
            fork_tid: met.unwrap_or(last_tid),
            last_tid,
        }))
    }

    /// Write `record` as one line, with an id after the id before it.
    pub fn write(&self, record: &Record<'_>) -> Written {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let now = zoe_core::timestamp(SystemTime::now());
        let id = now.max(Tid(state.last.0.saturating_add(1)));
        let mut line = line(record, id, &self.modes).into_bytes();
        line.push(b'\n');
        // The length of the file now: a truncation of the file by the
        // operator lowers it.
        let length = match state.file.metadata() {
            Ok(metadata) => metadata.len(),
            Err(error) => return failed(&mut state, error),
        };
        if length.saturating_add(line.len() as u64) > self.bound {
            let first = !state.full;
            state.full = true;
            return Written::Full { first };
        }
        if let Err(error) = state.file.write_all(&line) {
            return failed(&mut state, error);
        }
        state.last = id;
        state.full = false;
        state.failed = false;
        Written::Record(id)
    }
}

/// Note a failed write in `state`.
fn failed(state: &mut State, error: io::Error) -> Written {
    let first = !state.failed;
    state.failed = true;
    Written::Failed { error, first }
}

/// Return the name of an outcome of a tier, as the resolution log gives it.
fn outcome(resolved: &Resolved, split: Option<u8>) -> &'static str {
    match resolved {
        Resolved::Merged if split == Some(1) => "passed",
        Resolved::Merged => "merged",
        Resolved::Refused(_) => "refused",
        Resolved::Undecided(_) => "undecided",
    }
}

/// Read the id of the last line of `file` that parses, from its end. End a
/// last line that has no line feed with one.
fn last_id(file: &mut File) -> io::Result<Tid> {
    let length = file.metadata()?.len();
    if length == 0 {
        return Ok(Tid::ZERO);
    }
    let mut last = [0u8; 1];
    file.seek(SeekFrom::Start(length - 1))?;
    file.read_exact(&mut last)?;
    if last[0] != b'\n' {
        file.write_all(b"\n")?;
    }
    // Read back from the end in chunks, and look at the start of each line.
    const CHUNK: u64 = 64 * 1024;
    let mut end = length;
    let mut tail: Vec<u8> = Vec::new();
    while end > 0 {
        let start = end.saturating_sub(CHUNK);
        let mut chunk = vec![0u8; (end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut chunk)?;
        chunk.extend_from_slice(&tail);
        // Each line that starts in the chunk, from the last one.
        let mut lines: Vec<&[u8]> = chunk.split(|byte| *byte == b'\n').collect();
        // The first piece can start before the chunk: keep it for the next
        // chunk, unless the chunk starts the file.
        let first = if start == 0 {
            None
        } else {
            Some(lines.remove(0))
        };
        for line in lines.iter().rev() {
            if let Some(id) = id_of(line) {
                return Ok(id);
            }
        }
        tail = first.map(<[u8]>::to_vec).unwrap_or_default();
        // A line longer than the chunks stays whole in `tail` until its
        // start comes.
        end = start;
    }
    Ok(Tid::ZERO)
}

/// Return the id of a whole line of a record, or `None` when the line does
/// not parse.
fn id_of(line: &[u8]) -> Option<Tid> {
    if line.last() != Some(&b'}') {
        return None;
    }
    let text = std::str::from_utf8(line).ok()?;
    let json: Json = serde_json::from_str(text).ok()?;
    Tid::parse(json.get("id")?.as_str()?)
}

/// Return the JSON text of `text`.
fn text(text: &str) -> String {
    Json::from(text).to_string()
}

/// Return an oid or a tid as a record gives it: `0x` and 16 hex digits.
fn id(id: u64) -> String {
    text(&format!("{id:#018x}"))
}

/// Return the line of `record` with the id `id`, without its line feed.
fn line(record: &Record<'_>, record_id: Tid, modes: &StructuralMerges) -> String {
    let snapshot = record.snapshot;
    let mut out = String::with_capacity(
        256 + snapshot
            .stores
            .iter()
            .map(|stored| stored.data.len() * 4 / 3 + 96)
            .sum::<usize>(),
    );
    out.push_str("{\"id\":");
    out.push_str(&id(record_id.0));
    let mut field = |name: &str, value: String| {
        out.push_str(",\"");
        out.push_str(name);
        out.push_str("\":");
        out.push_str(&value);
    };
    field("storage", text(record.storage));
    field("side", text(record.side.as_str()));
    field(
        "raised",
        record.raised.map_or_else(|| "null".to_owned(), raised_json),
    );
    let unresolved: Vec<String> = record.unresolved.iter().map(|oid| id(oid.0)).collect();
    field("unresolved", format!("[{}]", unresolved.join(",")));
    field("fork_tid", id(snapshot.fork_tid.0));
    field("last_tid", id(snapshot.last_tid.0));
    let classes: Vec<String> = modes
        .classes
        .iter()
        .map(|(class, mode)| format!("{}:{}", text(class), text(mode.as_str())))
        .collect();
    field(
        "modes",
        format!(
            "{{\"structural-merges\":{},\"structural-merge-class\":{{{}}},\"posting-dicts\":{}}}",
            text(modes.mode.as_str()),
            classes.join(","),
            text(modes.posting_dicts.as_str())
        ),
    );
    field(
        "policy",
        snapshot
            .policy
            .map_or_else(|| "null".to_owned(), |version| version.to_string()),
    );
    let listed: Vec<String> = snapshot
        .listed
        .iter()
        .map(|listed| {
            format!(
                "{{\"oid\":{},\"committed\":{},\"read\":{}}}",
                id(listed.oid.0),
                id(listed.committed.0),
                id(listed.read.0)
            )
        })
        .collect();
    field("listed", format!("[{}]", listed.join(",")));
    let merged: Vec<String> = snapshot
        .merged
        .iter()
        .map(|merged| {
            format!(
                "{{\"oid\":{},\"tier\":{},\"outcome\":{},\"committed\":{},\"read\":{}}}",
                id(merged.oid.0),
                merged.tier,
                text(&merged.outcome),
                id(merged.committed.0),
                id(merged.read.0)
            )
        })
        .collect();
    field("merged", format!("[{}]", merged.join(",")));
    let current: Vec<String> = record
        .read_current
        .iter()
        .map(|(oid, serial)| format!("{{\"oid\":{},\"serial\":{}}}", id(oid.0), id(serial.0)))
        .collect();
    field("read_current", format!("[{}]", current.join(",")));
    let stores: Vec<String> = snapshot
        .stores
        .iter()
        .map(|stored| {
            format!(
                "{{\"oid\":{},\"serial\":{},\"class\":{},\"data\":\"{}\"}}",
                id(stored.oid.0),
                id(stored.serial.0),
                stored
                    .class
                    .as_deref()
                    .map_or_else(|| "null".to_owned(), text),
                base64(&stored.data)
            )
        })
        .collect();
    field("stores", format!("[{}]", stores.join(",")));
    field(
        "read_set",
        record.read_set.map_or_else(
            || "null".to_owned(),
            |bytes| format!("\"{}\"", base64(bytes)),
        ),
    );
    out.push('}');
    out
}

/// Return the JSON object of a raised conflict.
fn raised_json(raised: &Raised) -> String {
    let serials = raised.serials.map_or_else(
        || "null".to_owned(),
        |(current, read)| format!("[{},{}]", id(current.0), id(read.0)),
    );
    format!(
        "{{\"error\":{},\"oid\":{},\"class\":{},\"serials\":{}}}",
        text(&raised.error),
        id(raised.oid.0),
        raised
            .class
            .as_deref()
            .map_or_else(|| "null".to_owned(), text),
        serials
    )
}

/// The alphabet of the standard base64.
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Return the standard base64 of `bytes`, with its padding.
pub fn base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, byte)| n | u32::from(*byte) << (16 - 8 * i));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Return the bytes of the standard base64 `text`, with or without its
/// padding, or `None` for another text.
pub fn unbase64(text: &str) -> Option<Vec<u8>> {
    let text = text.trim_end_matches('=');
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    let mut n = 0u32;
    let mut bits = 0;
    for byte in text.bytes() {
        let value = ALPHABET.iter().position(|c| *c == byte)? as u32;
        n = n << 6 | value;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((n >> bits) as u8);
        }
    }
    Some(out)
}

/// A record that `zoe replay` read from the file.
#[derive(Clone, Debug)]
pub struct Recorded {
    /// The id of the record.
    pub id: Tid,
    /// The name of the storage.
    pub storage: String,
    /// The side of the conflict.
    pub side: Side,
    /// The conflict that was raised.
    pub raised: Option<Raised>,
    /// The listed oids that the client did not store again.
    pub unresolved: Vec<Oid>,
    /// The fork tid.
    pub fork_tid: Tid,
    /// The keys of tier 1 of the store at the vote.
    pub modes: StructuralMerges,
    /// The version of the merge policy, or `None`.
    pub policy: Option<u64>,
    /// The conflicts that the vote listed.
    pub listed: Vec<Listed>,
    /// The results of the tiers in the vote.
    pub merged: Vec<Merged>,
    /// The read-current oids with their serials, in oid order.
    pub read_current: Vec<(Oid, Tid)>,
    /// The staged records, in oid order.
    pub stores: Vec<Stored>,
    /// The read set, or `None`.
    pub read_set: Option<Vec<u8>>,
}

impl Recorded {
    /// Read a line of the file. Return a text that says why it does not
    /// parse.
    pub fn parse(line: &str) -> Result<Recorded, String> {
        let json: Json = serde_json::from_str(line).map_err(|error| error.to_string())?;
        let side = match str_of(&json, "side")? {
            "server" => Side::Server,
            "client" => Side::Client,
            other => return Err(format!("the side {other:?}")),
        };
        let raised = match json.get("raised") {
            None | Some(Json::Null) => None,
            Some(raised) => Some(Raised {
                error: str_of(raised, "error")?.to_owned(),
                oid: Oid(id_in(raised, "oid")?),
                class: raised
                    .get("class")
                    .and_then(Json::as_str)
                    .map(str::to_owned),
                serials: match raised.get("serials") {
                    Some(Json::Array(pair)) if pair.len() == 2 => {
                        Some((Tid(id_value(&pair[0])?), Tid(id_value(&pair[1])?)))
                    }
                    _ => None,
                },
            }),
        };
        let unresolved = array_of(&json, "unresolved")?
            .iter()
            .map(|oid| id_value(oid).map(Oid))
            .collect::<Result<_, _>>()?;
        let modes = json.get("modes").ok_or("no modes")?;
        let mode = |name: &str| -> Result<Mode, String> {
            str_of(modes, name)?
                .parse::<Mode>()
                .map_err(|error| format!("{name}: {error}"))
        };
        let mut merges = StructuralMerges {
            mode: mode("structural-merges")?,
            posting_dicts: mode("posting-dicts")?,
            ..StructuralMerges::default()
        };
        if let Some(Json::Object(classes)) = modes.get("structural-merge-class") {
            for (class, value) in classes {
                let value = value.as_str().ok_or("a mode is not a string")?;
                let parsed = value.parse::<Mode>().map_err(|error| error.to_string())?;
                merges.classes.insert(class.clone(), parsed);
            }
        }
        let listed = array_of(&json, "listed")?
            .iter()
            .map(|item| {
                Ok(Listed {
                    oid: Oid(id_in(item, "oid")?),
                    committed: Tid(id_in(item, "committed")?),
                    read: Tid(id_in(item, "read")?),
                })
            })
            .collect::<Result<_, String>>()?;
        let merged = array_of(&json, "merged")?
            .iter()
            .map(|item| {
                Ok(Merged {
                    oid: Oid(id_in(item, "oid")?),
                    tier: item.get("tier").and_then(Json::as_u64).unwrap_or(0) as u8,
                    outcome: str_of(item, "outcome")?.to_owned(),
                    committed: Tid(id_in(item, "committed")?),
                    read: Tid(id_in(item, "read")?),
                })
            })
            .collect::<Result<_, String>>()?;
        let read_current = array_of(&json, "read_current")?
            .iter()
            .map(|item| Ok((Oid(id_in(item, "oid")?), Tid(id_in(item, "serial")?))))
            .collect::<Result<_, String>>()?;
        let stores = array_of(&json, "stores")?
            .iter()
            .map(|item| {
                Ok(Stored {
                    oid: Oid(id_in(item, "oid")?),
                    serial: Tid(id_in(item, "serial")?),
                    class: item.get("class").and_then(Json::as_str).map(str::to_owned),
                    data: unbase64(str_of(item, "data")?).ok_or("data is not base64")?,
                })
            })
            .collect::<Result<_, String>>()?;
        let read_set = match json.get("read_set") {
            None | Some(Json::Null) => None,
            Some(Json::String(text)) => Some(unbase64(text).ok_or("the read set is not base64")?),
            Some(_) => return Err("the read set is not a string".into()),
        };
        Ok(Recorded {
            id: Tid(id_in(&json, "id")?),
            storage: str_of(&json, "storage")?.to_owned(),
            side,
            raised,
            unresolved,
            fork_tid: Tid(id_in(&json, "fork_tid")?),
            modes: merges,
            policy: json.get("policy").and_then(Json::as_u64),
            listed,
            merged,
            read_current,
            stores,
            read_set,
        })
    }

    /// Return the oid of the conflict of the record: the oid of `raised`,
    /// else the first oid of `unresolved`, else the first listed oid.
    pub fn oid(&self) -> Option<Oid> {
        self.raised
            .as_ref()
            .map(|raised| raised.oid)
            .or_else(|| self.unresolved.first().copied())
            .or_else(|| self.listed.first().map(|listed| listed.oid))
    }
}

/// Return the string `name` of `json`.
fn str_of<'a>(json: &'a Json, name: &str) -> Result<&'a str, String> {
    json.get(name)
        .and_then(Json::as_str)
        .ok_or_else(|| format!("no string {name}"))
}

/// Return the array `name` of `json`.
fn array_of<'a>(json: &'a Json, name: &str) -> Result<&'a Vec<Json>, String> {
    json.get(name)
        .and_then(Json::as_array)
        .ok_or_else(|| format!("no array {name}"))
}

/// Return the oid or the tid `name` of `json`.
fn id_in(json: &Json, name: &str) -> Result<u64, String> {
    id_value(json.get(name).ok_or_else(|| format!("no {name}"))?)
}

/// Return the oid or the tid of a value `0x` and hex digits.
fn id_value(json: &Json) -> Result<u64, String> {
    json.as_str()
        .and_then(Tid::parse)
        .map(|tid| tid.0)
        .ok_or_else(|| format!("{json} is not an id"))
}

/// Call `each` with each line of the file `path` that parses, in the
/// order of the file. A line that does not parse is skipped: a crash can
/// cut the last write. `each` returns false to stop.
pub fn each_record(path: &Path, mut each: impl FnMut(Recorded) -> bool) -> io::Result<()> {
    let mut reader = BufReader::new(File::open(path)?);
    let mut line = Vec::new();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            return Ok(());
        }
        let Ok(text) = std::str::from_utf8(&line) else {
            continue;
        };
        if let Ok(record) = Recorded::parse(text.trim_end())
            && !each(record)
        {
            return Ok(());
        }
    }
}

/// Return the record `id` of the file `path` with its line, or `None` when
/// the file holds no such record.
pub fn find(path: &Path, id: Tid) -> io::Result<Option<(String, Recorded)>> {
    let prefix = format!("{{\"id\":\"{:#018x}\"", id.0);
    let mut reader = BufReader::new(File::open(path)?);
    let mut line = Vec::new();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            return Ok(None);
        }
        // Only the line of the id is parsed.
        if !line.starts_with(prefix.as_bytes()) {
            continue;
        }
        if let Ok(text) = std::str::from_utf8(&line)
            && let Ok(record) = Recorded::parse(text.trim_end())
        {
            return Ok(Some((text.trim_end().to_owned(), record)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_reads_back() {
        for bytes in [&b""[..], b"a", b"ab", b"abc", b"abcd", &[0, 255, 7, 128, 9]] {
            assert_eq!(unbase64(&base64(bytes)).unwrap(), bytes);
        }
        assert_eq!(base64(b"ab"), "YWI=");
        assert_eq!(unbase64("!"), None);
    }

    #[test]
    fn the_open_reads_the_last_id_and_ends_a_cut_line() {
        let dir = std::env::temp_dir().join(format!("zoe-conflicts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("log");
        let long = "x".repeat(200_000);
        std::fs::write(
            &path,
            format!(
                "{{\"id\":\"0x0000000000000005\",\"pad\":\"{long}\"}}\n{{\"id\":\"0x0000000000000009\",\"pad\":\"{long}\"}}\n{{\"id\":\"0x"
            ),
        )
        .unwrap();
        let log = ConflictLog::open(&path, DEFAULT_SIZE, StructuralMerges::default(), 1).unwrap();
        let state = log.state.lock().unwrap();
        assert_eq!(state.last, Tid(9));
        drop(state);
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.ends_with("{\"id\":\"0x\n"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
