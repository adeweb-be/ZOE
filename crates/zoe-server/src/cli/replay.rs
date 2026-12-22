//! `zoe replay`: raise a recorded conflict again on a fork (ADR 0068,
//! sections 5 and 6).
//!
//! `--conflict ID` reads the record `ID` of the conflict log, makes a fork
//! of the store at the fork tid of the record (ADR 0063), and prints the
//! read set, the read-current oids, the write set and the recorded
//! conflict. Then it begins a transaction on the fork, stores each pickle
//! of the record with its serial, checks the read-current oids, votes as
//! `zoe serve` does with the modes of the record, prints the outcome and
//! aborts. The fork stays for the operator. The base keeps its bytes.
//!
//! A conflict of the side `server` replays when the vote raises the same
//! exception class on the same oid, with the same class. A conflict of the
//! side `client` replays when the vote lists the first unresolved oid with
//! its recorded serials, or, with `--python`, when the resolver of ZODB
//! raises `ConflictError` on that oid with its class. Another outcome
//! exits with 1, and so does a merge policy of the fork whose version is
//! not the version of the record.
//!
//! `--python` runs the vote in the interpreter of the console script of the
//! wheel, through the resolver that it gives to [`super::main_with`]. The
//! binary has no interpreter: it refuses `--python` with 1.
//!
//! `TID` makes a fork at the transaction before TID, prints the read set
//! of TID from its extension and its write set, stores the records of TID
//! again over their previous serials, votes and aborts. The vote passes
//! unless the store is damaged.
//!
//! `--list` prints one line for each record of the conflict log: its id,
//! its side, the oid, the class and the exception class of its conflict,
//! its fork tid and its time.
//!
//! The report holds oids, tids and class names, never pickle bytes.

use std::io::Write;
use std::path::{Path, PathBuf};

use clap::Args;
use rmpv::Value;
use zoe_core::{Oid, Options, Store, Tid, Txn, ZoeError};

use super::{Boolish, Failure, KeyArgs, export, restore, store_failure};
use crate::conflicts::{self, CONFLICT_ERROR, READ_SET, Raised, Recorded, Side};
use crate::extension;

/// The message of `--python` in a build without the resolver of Python.
const NO_PYTHON: &str = "--python runs the resolver of ZODB, and this binary has no Python: \
    run the console script zoe of the wheel zoedb, installed in the environment of the site";

/// The vote of `zoe replay --python` in Python (ADR 0068, section 5). The
/// console script of the wheel `zoedb` gives one to [`super::main_with`].
/// The binary has none.
pub trait PythonResolver {
    /// Vote the record `line`, one line of a conflict log, on the fork in
    /// `fork` with the resolver of ZODB. Run the Python file `script` on a
    /// database over the fork before the abort. Return the conflict that
    /// the vote raised, or `None` when the vote passed. Return a text that
    /// says why the vote did not run.
    fn vote(
        &self,
        fork: &Path,
        line: &str,
        script: Option<&Path>,
    ) -> Result<Option<Raised>, String>;
}

/// The options of `zoe replay`. The command takes one of `--conflict ID`,
/// `TID` and `--list`.
#[derive(Debug, Args)]
pub(super) struct ReplayArgs {
    /// The directory of the store. No process may hold it: the command
    /// forks it, and writes no byte of it.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: Option<PathBuf>,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

    /// The directory of the new fork. It must be missing or empty, and
    /// outside the directories of the store and of each base below it. The
    /// fork stays after the command.
    #[arg(long, env = "ZOE_FORK", value_name = "DIR")]
    fork: Option<PathBuf>,

    /// The id of the record to replay, in ZODB form, as the conflict log
    /// and --list give it. Needs --conflict-log.
    #[arg(long, env = "ZOE_CONFLICT", value_name = "ID", value_parser = export::tid)]
    conflict: Option<Tid>,

    /// The conflict log of zoe serve or of zoe.Storage.
    #[arg(long, env = "ZOE_CONFLICT_LOG", value_name = "FILE")]
    conflict_log: Option<PathBuf>,

    /// Replay the committed transaction TID, in ZODB form, on a fork at the
    /// transaction before it.
    #[arg(env = "ZOE_TID", value_name = "TID", value_parser = export::tid)]
    tid: Option<Tid>,

    /// Print one line for each record of --conflict-log: its id, its side,
    /// the oid, the class and the exception class of its conflict, its
    /// fork tid and its time.
    #[arg(long, env = "ZOE_LIST", boolish = false)]
    list: bool,

    /// With --list, print only the records of the conflicts on this oid,
    /// in ZODB form.
    #[arg(long, env = "ZOE_OID", value_name = "OID", value_parser = oid)]
    oid: Option<Oid>,

    /// With --list, print only the records from this time on: a tid in
    /// ZODB form, or a UTC time YYYY-MM-DDTHH:MM:SS.
    #[arg(long, env = "ZOE_SINCE", value_name = "TIME", value_parser = since)]
    since: Option<Tid>,

    /// With --conflict, vote with the resolver of ZODB in Python, so that
    /// the _p_resolveConflict of each class of the site runs. Only the
    /// console script zoe of the wheel zoedb has it.
    #[arg(long, env = "ZOE_PYTHON", boolish = false)]
    python: bool,

    /// With --python, run this Python file on a ZODB database over the fork
    /// before the abort. It finds the database as db, the record as record
    /// and the raised conflict, or None, as raised.
    #[arg(long, env = "ZOE_PYTHON_SCRIPT", value_name = "SCRIPT")]
    python_script: Option<PathBuf>,

    #[command(flatten)]
    key: KeyArgs,
}

/// Read an oid in ZODB form.
fn oid(value: &str) -> Result<Oid, String> {
    Oid::parse(value)
        .ok_or_else(|| format!("{value:?} is not an oid in ZODB form: 0x and 1 to 16 hex digits"))
}

/// Read the time of `--since`: a tid in ZODB form, or a UTC time
/// `YYYY-MM-DDTHH:MM:SS`, which gives the tid of that time.
fn since(value: &str) -> Result<Tid, String> {
    if value.starts_with("0x") {
        return export::tid(value);
    }
    utc_tid(value).ok_or_else(|| {
        format!("{value:?} is neither a tid in ZODB form nor a UTC time YYYY-MM-DDTHH:MM:SS")
    })
}

/// Return the tid of the UTC time `YYYY-MM-DDTHH:MM:SS`, as ZODB's
/// `TimeStamp` gives it: the minutes since 1900 in the high 32 bits, every
/// month 31 days long, and the seconds in units of 60 / 2^32 seconds in
/// the low 32 bits.
fn utc_tid(value: &str) -> Option<Tid> {
    let bytes = value.as_bytes();
    let shape = bytes.len() == 19
        && [4, 7].iter().all(|&i| bytes[i] == b'-')
        && bytes[10] == b'T'
        && [13, 16].iter().all(|&i| bytes[i] == b':');
    if !shape {
        return None;
    }
    let field = |from: usize, to: usize| -> Option<u64> {
        let text = value.get(from..to)?;
        text.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| text.parse().ok())?
    };
    let (year, month, day) = (field(0, 4)?, field(5, 7)?, field(8, 10)?);
    let (hour, minute, second) = (field(11, 13)?, field(14, 16)?, field(17, 19)?);
    let valid = year >= 1900
        && (1..=12).contains(&month)
        && (1..=31).contains(&day)
        && hour < 24
        && minute < 60
        && second < 60;
    if !valid {
        return None;
    }
    let minutes = ((((year - 1900) * 12 + month - 1) * 31 + day - 1) * 24 + hour) * 60 + minute;
    Some(Tid((minutes << 32) | ((second << 32) / 60)))
}

/// Check the options of `args` that clap does not check. A refusal is a
/// usage error.
pub(super) fn check(args: &ReplayArgs) -> Result<(), String> {
    let given = [args.conflict.is_some(), args.tid.is_some(), args.list]
        .iter()
        .filter(|given| **given)
        .count();
    if given != 1 {
        return Err("give one of --conflict ID, TID and --list".to_owned());
    }
    if (args.conflict.is_some() || args.list) && args.conflict_log.is_none() {
        return Err("--conflict and --list need --conflict-log".to_owned());
    }
    if !args.list && (args.path.is_none() || args.fork.is_none()) {
        return Err("a replay needs --path and --fork".to_owned());
    }
    if !args.list && (args.oid.is_some() || args.since.is_some()) {
        return Err("--oid and --since need --list".to_owned());
    }
    if args.python && args.conflict.is_none() {
        return Err("--python needs --conflict".to_owned());
    }
    if args.python_script.is_some() && !args.python {
        return Err("--python-script needs --python".to_owned());
    }
    Ok(())
}

/// Run `zoe replay` and write the report to `out`. `python` is the
/// resolver of Python of the console script, or `None` in the binary.
pub(super) fn run(
    args: &ReplayArgs,
    python: Option<&dyn PythonResolver>,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    if args.python && python.is_none() {
        return Err(Failure::Message(NO_PYTHON.to_owned()));
    }
    match (args.conflict, args.tid, &args.conflict_log) {
        (_, _, Some(log)) if args.list => list(args, log, out),
        (Some(id), _, Some(log)) => conflict(args, id, log, python, out),
        (_, Some(tid), _) => committed(args, tid, out),
        _ => Err(Failure::Message(
            "give one of --conflict ID, TID and --list".to_owned(),
        )),
    }
}

/// The paths of a replay: the store and the fork.
fn paths(args: &ReplayArgs) -> Result<(&Path, &Path), Failure> {
    match (&args.path, &args.fork) {
        (Some(path), Some(fork)) => Ok((path, fork)),
        _ => Err(Failure::Message(
            "a replay needs --path and --fork".to_owned(),
        )),
    }
}

/// Make the fork of `args` at `at`, and return the fork tid.
fn fork(
    args: &ReplayArgs,
    at: Tid,
    key: Option<&zoe_core::crypt::WrappingKey>,
) -> Result<Tid, Failure> {
    let (path, fork) = paths(args)?;
    Store::create_fork_with(path, fork, Some(at), args.blob_dir.as_deref(), key).map_err(|error| {
        match error {
            ZoeError::Fork(text) => Failure::Message(text),
            error => Failure::Message(format!("{}: {error}", fork.display())),
        }
    })
}

/// The outcome of the vote of a replay.
enum Replayed {
    /// The vote raised a conflict.
    Raised(Raised),
    /// The vote listed conflicts for the client to resolve: each with its
    /// committed serial, the serial that the transaction read, and the
    /// class of its staged pickle.
    Listed(Vec<(conflicts::Listed, Option<String>)>),
    /// The vote passed.
    Passed,
}

/// Replay the record `id` of the conflict log `log`.
fn conflict(
    args: &ReplayArgs,
    id: Tid,
    log: &Path,
    python: Option<&dyn PythonResolver>,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    let (line, record) = conflicts::find(log, id)
        .map_err(|error| Failure::Message(format!("{}: {error}", log.display())))?
        .ok_or_else(|| Failure::Message(format!("{}: no record {}", log.display(), id.hex())))?;
    let key = args.key.key()?;
    let fork_tid = fork(args, record.fork_tid, key.as_ref())?;
    let (_, dir) = paths(args)?;
    writeln!(
        out,
        "conflict {}: side {}, storage {}",
        record.id.hex(),
        record.side.as_str(),
        record.storage
    )?;
    writeln!(out, "fork {} at {}", dir.display(), fork_tid.hex())?;
    let options = Options {
        structural_merges: record.modes.clone(),
        encryption_key: key,
        ..Options::default()
    };
    let store = Store::open_with(dir, options).map_err(|e| store_failure(dir, e))?;
    let policy = store
        .merge_policy_version()
        .map_err(|e| store_failure(dir, e))?;
    if policy != record.policy {
        return Err(Failure::Message(format!(
            "the merge policy of the fork is {}, and the record has {}",
            version(policy),
            version(record.policy)
        )));
    }
    writeln!(out, "merge policy: {}", version(policy))?;
    write_read_set(out, record.read_set.as_deref())?;
    writeln!(out, "read current: {}", record.read_current.len())?;
    for (oid, serial) in &record.read_current {
        writeln!(out, "  {} {}", oid.hex(), serial.hex())?;
    }
    writeln!(out, "write set: {}", record.stores.len())?;
    for stored in &record.stores {
        writeln!(
            out,
            "  {} {} {}",
            stored.oid.hex(),
            stored.serial.hex(),
            class_text(stored.class.as_deref())
        )?;
    }
    if let Some(raised) = &record.raised {
        writeln!(out, "recorded: {}", raised_text(raised))?;
    }
    for listed in &record.listed {
        writeln!(
            out,
            "recorded: {}",
            listed_text(listed, class_of(&record, listed.oid))
        )?;
    }
    if !record.unresolved.is_empty() {
        let oids: Vec<String> = record.unresolved.iter().map(|oid| oid.hex()).collect();
        writeln!(out, "unresolved: {}", oids.join(" "))?;
    }
    let replayed = match python {
        Some(python) if args.python => {
            drop(store);
            // The report comes before what the script prints.
            out.flush()?;
            match python.vote(dir, &line, args.python_script.as_deref()) {
                Ok(Some(raised)) => Replayed::Raised(raised),
                Ok(None) => Replayed::Passed,
                Err(text) => return Err(Failure::Message(text)),
            }
        }
        _ => vote(&store, &record).map_err(|e| store_failure(dir, e))?,
    };
    match &replayed {
        Replayed::Raised(raised) => writeln!(out, "replayed: {}", raised_text(raised))?,
        Replayed::Listed(listed) => {
            for (listed, class) in listed {
                writeln!(out, "replayed: {}", listed_text(listed, class.as_deref()))?;
            }
        }
        Replayed::Passed => writeln!(out, "replayed: the vote passes")?,
    }
    if same(&record, &replayed) {
        writeln!(out, "outcome: the recorded conflict")?;
        Ok(())
    } else {
        writeln!(out, "outcome: another outcome")?;
        Err(Failure::Message(format!(
            "the replay of {} does not raise the recorded conflict",
            record.id.hex()
        )))
    }
}

/// Stage the transaction of `record` on `store`, vote with the tiers of
/// the core, abort, and return the outcome.
fn vote(store: &Store, record: &Recorded) -> Result<Replayed, ZoeError> {
    let mut txn = store.tpc_begin(b"", b"zoe replay", b"")?;
    for stored in &record.stores {
        if stored.data.is_empty() {
            txn.delete(stored.oid, stored.serial)?;
        } else {
            txn.store(stored.oid, stored.serial, &stored.data)?;
        }
    }
    for (oid, serial) in &record.read_current {
        txn.check_current_serial(*oid, *serial)?;
    }
    outcome(txn)
}

/// Vote `txn` with `vote_resolving`, abort it, and return the outcome.
fn outcome(mut txn: Txn<&Store>) -> Result<Replayed, ZoeError> {
    let replayed = match txn.vote_resolving() {
        Ok(conflicts) if conflicts.is_empty() => Replayed::Passed,
        Ok(conflicts) => {
            let mut listed = Vec::with_capacity(conflicts.len());
            for (oid, committed) in conflicts {
                let read = txn.staged(oid)?.map_or(Tid::ZERO, |(read, _)| read);
                let class = txn.staged_class_name(oid);
                listed.push((
                    conflicts::Listed {
                        oid,
                        committed: committed.tid,
                        read,
                    },
                    class,
                ));
            }
            Replayed::Listed(listed)
        }
        Err(error) => match Raised::of(&error, &txn) {
            Some(raised) => Replayed::Raised(raised),
            None => return Err(error),
        },
    };
    txn.abort();
    Ok(replayed)
}

/// Tell if `replayed` is the conflict of `record`.
fn same(record: &Recorded, replayed: &Replayed) -> bool {
    match record.side {
        Side::Server => match (&record.raised, replayed) {
            (Some(recorded), Replayed::Raised(raised)) => {
                raised.error == recorded.error
                    && raised.oid == recorded.oid
                    && raised.class == recorded.class
            }
            _ => false,
        },
        Side::Client => {
            let Some(&oid) = record.unresolved.first() else {
                return false;
            };
            match replayed {
                Replayed::Listed(listed) => {
                    let recorded = record.listed.iter().find(|listed| listed.oid == oid);
                    listed.iter().any(|(listed, _)| Some(listed) == recorded)
                }
                Replayed::Raised(raised) => {
                    raised.error == CONFLICT_ERROR
                        && raised.oid == oid
                        && raised.class.as_deref() == class_of(record, oid)
                }
                Replayed::Passed => false,
            }
        }
    }
}

/// Replay the committed transaction `tid`.
fn committed(args: &ReplayArgs, tid: Tid, out: &mut dyn Write) -> Result<(), Failure> {
    let (path, dir) = paths(args)?;
    if tid == Tid::ZERO {
        return Err(Failure::Message(
            "the tid 0x00 has no transaction before it".to_owned(),
        ));
    }
    let key = args.key.key()?;
    let transaction = {
        let options = Options {
            blob_dir: args.blob_dir.clone(),
            encryption_key: key.clone(),
            ..Options::default()
        };
        let base = Store::open_read_only_with(path, options).map_err(|e| store_failure(path, e))?;
        let found = base
            .iterator(Some(tid), Some(tid))
            .map_err(|e| store_failure(path, e))?
            .next();
        match found {
            Some(Ok(transaction)) if transaction.tid == tid => transaction,
            Some(Err(error)) => return Err(store_failure(path, error)),
            _ => {
                return Err(Failure::Message(format!(
                    "{}: no transaction {}",
                    path.display(),
                    tid.hex()
                )));
            }
        }
    };
    let fork_tid = fork(args, Tid(tid.0 - 1), key.as_ref())?;
    writeln!(out, "transaction {}", tid.hex())?;
    writeln!(out, "fork {} at {}", dir.display(), fork_tid.hex())?;
    let options = Options {
        encryption_key: key,
        ..Options::default()
    };
    let store = Store::open_with(dir, options).map_err(|e| store_failure(dir, e))?;
    write_read_set(out, read_set_of(&transaction.extension).as_deref())?;
    // The serial of each record before TID is the current serial of its
    // oid on the fork. A new object has none.
    let mut writes = Vec::with_capacity(transaction.records.len());
    for record in &transaction.records {
        let serial = match store.history(record.oid, 1) {
            Ok(entries) => entries.first().map_or(Tid::ZERO, |entry| entry.tid),
            Err(ZoeError::NotFound { .. }) => Tid::ZERO,
            Err(error) => return Err(store_failure(dir, error)),
        };
        writes.push((record, serial));
    }
    writeln!(out, "write set: {}", writes.len())?;
    for (record, serial) in &writes {
        let class = record
            .data
            .as_deref()
            .and_then(|data| zoe_pickle::decode_class_key(data).ok().flatten());
        writeln!(
            out,
            "  {} {} {} {}",
            record.oid.hex(),
            serial.hex(),
            record.tid.hex(),
            class_text(class.as_deref())
        )?;
    }
    let replayed = {
        let staged = || -> Result<Txn<&Store>, ZoeError> {
            let mut txn = store.tpc_begin(b"", b"zoe replay", b"")?;
            for (record, serial) in &writes {
                match &record.data {
                    Some(data) => txn.store(record.oid, *serial, data)?,
                    None => txn.delete(record.oid, *serial)?,
                }
            }
            Ok(txn)
        };
        staged()
            .and_then(outcome)
            .map_err(|e| store_failure(dir, e))?
    };
    match &replayed {
        Replayed::Passed => {
            writeln!(out, "replayed: the vote passes")?;
            Ok(())
        }
        Replayed::Raised(raised) => {
            writeln!(out, "replayed: {}", raised_text(raised))?;
            Err(Failure::Message(format!(
                "the vote of {} on the fork fails",
                tid.hex()
            )))
        }
        Replayed::Listed(listed) => {
            for (listed, class) in listed {
                writeln!(out, "replayed: {}", listed_text(listed, class.as_deref()))?;
            }
            Err(Failure::Message(format!(
                "the vote of {} on the fork lists conflicts",
                tid.hex()
            )))
        }
    }
}

/// Return the read set in the extension pickle `extension`, or `None`.
fn read_set_of(extension: &[u8]) -> Option<Vec<u8>> {
    match extension::unpickle(extension).ok()? {
        Value::Map(pairs) => pairs
            .into_iter()
            .find_map(|(key, value)| match (key, value) {
                (Value::String(key), Value::Binary(bytes)) if key.as_str() == Some(READ_SET) => {
                    Some(bytes)
                }
                _ => None,
            }),
        _ => None,
    }
}

/// Print the read set `bytes`: each oid with its serial.
fn write_read_set(out: &mut dyn Write, bytes: Option<&[u8]>) -> std::io::Result<()> {
    let Some(bytes) = bytes else {
        return writeln!(out, "read set: none");
    };
    writeln!(out, "read set: {} pairs", bytes.len() / 16)?;
    for pair in bytes.as_chunks::<16>().0 {
        let (oid, serial) = pair.split_at(8);
        let oid = u64::from_be_bytes(oid.try_into().unwrap_or_default());
        let serial = u64::from_be_bytes(serial.try_into().unwrap_or_default());
        writeln!(out, "  {} {}", Oid(oid).hex(), Tid(serial).hex())?;
    }
    Ok(())
}

/// Print one line for each record of the conflict log `log` that the
/// filters of `args` keep.
fn list(args: &ReplayArgs, log: &Path, out: &mut dyn Write) -> Result<(), Failure> {
    let mut written = Ok(());
    conflicts::each_record(log, |record| {
        let oid = record.oid();
        let kept = args.oid.is_none_or(|wanted| oid == Some(wanted))
            && args.since.is_none_or(|since| record.id >= since);
        if kept {
            written = list_line(out, &record);
        }
        written.is_ok()
    })
    .map_err(|error| Failure::Message(format!("{}: {error}", log.display())))?;
    Ok(written?)
}

/// Print the line of `record` in `--list`.
fn list_line(out: &mut dyn Write, record: &Recorded) -> std::io::Result<()> {
    let oid = record.oid();
    let (error, class) = match &record.raised {
        Some(raised) => (raised.error.as_str(), raised.class.as_deref()),
        None => (CONFLICT_ERROR, oid.and_then(|oid| class_of(record, oid))),
    };
    writeln!(
        out,
        "{} {} {} {} {} fork {} {}",
        record.id.hex(),
        record.side.as_str(),
        oid.map_or_else(|| "-".to_owned(), Oid::hex),
        class_text(class),
        error,
        record.fork_tid.hex(),
        restore::utc(record.id)
    )
}

/// Return the class of the pickle that `record` stored for `oid`.
fn class_of(record: &Recorded, oid: Oid) -> Option<&str> {
    record
        .stores
        .iter()
        .find(|stored| stored.oid == oid)
        .and_then(|stored| stored.class.as_deref())
}

/// Return the text of a class, `-` for none.
fn class_text(class: Option<&str>) -> &str {
    class.unwrap_or("-")
}

/// Return the text of the version of a merge policy.
fn version(policy: Option<u64>) -> String {
    match policy {
        Some(version) => format!("version {version}"),
        None => "none".to_owned(),
    }
}

/// Return the text of a raised conflict.
fn raised_text(raised: &Raised) -> String {
    let serials = match raised.serials {
        Some((current, read)) => format!("{} {}", current.hex(), read.hex()),
        None => "-".to_owned(),
    };
    format!(
        "{} oid {} class {} serials {serials}",
        raised.error,
        raised.oid.hex(),
        class_text(raised.class.as_deref())
    )
}

/// Return the text of a listed conflict, with the class of its staged
/// pickle.
fn listed_text(listed: &conflicts::Listed, class: Option<&str>) -> String {
    format!(
        "listed oid {} class {} serials {} {}",
        listed.oid.hex(),
        class_text(class),
        listed.committed.hex(),
        listed.read.hex()
    )
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::cli::{Cli, Command};

    fn replay(args: &[&str]) -> Result<ReplayArgs, String> {
        let mut line = vec!["zoe", "replay"];
        line.extend(args);
        match Cli::try_parse_from(line)
            .map_err(|e| e.to_string())?
            .command
        {
            Command::Replay(args) => check(&args).map(|()| args),
            other => panic!("not replay: {other:?}"),
        }
    }

    #[test]
    fn a_utc_time_gives_the_tid_of_zodb() {
        // `TimeStamp(2024, 2, 29, 6, 7, 8)` of `persistent`.
        assert_eq!(
            utc_tid("2024-02-29T06:07:08"),
            Some(Tid(0x03f6_db4f_2222_2222))
        );
        assert_eq!(since("0x0100"), Ok(Tid(0x0100)));
        assert!(since("2024-02-29 06:07:08").is_err());
        assert!(since("2024-13-01T00:00:00").is_err());
    }

    #[test]
    fn the_options_take_one_kind_of_replay() {
        let base = ["--path", "s", "--fork", "f"];
        let with = |more: &[&str]| {
            let mut all = base.to_vec();
            all.extend(more);
            replay(&all)
        };
        assert!(with(&["--conflict", "0x01", "--conflict-log", "l"]).is_ok());
        assert!(with(&["0x0100"]).is_ok());
        assert!(replay(&["--list", "--conflict-log", "l"]).is_ok());
        assert!(with(&[]).is_err());
        assert!(with(&["--conflict", "0x01"]).is_err());
        assert!(with(&["0x0100", "--conflict", "0x01", "--conflict-log", "l"]).is_err());
        assert!(replay(&["--conflict", "0x01", "--conflict-log", "l"]).is_err());
        assert!(with(&["0x0100", "--python"]).is_err());
        assert!(with(&["0x0100", "--oid", "0x01"]).is_err());
        assert!(
            with(&[
                "--conflict",
                "0x01",
                "--conflict-log",
                "l",
                "--python-script",
                "x.py"
            ])
            .is_err()
        );
        assert!(
            with(&[
                "--conflict",
                "0x01",
                "--conflict-log",
                "l",
                "--python",
                "--python-script",
                "x.py"
            ])
            .is_ok()
        );
    }
}
