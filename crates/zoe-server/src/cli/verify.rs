//! `zoe verify`: check the checksums, the blob files, the references and
//! the classes of a store, or compare the dumps of a backup directory with
//! the store.
//!
//! `zoe_convert::verify` and `zoe_convert::verify_backup` do the work. The
//! command opens the store read-only, so it changes no byte of a store
//! that was closed cleanly. It writes `zoe.redb` only when it repairs a
//! store that a writer left open, and then says so on stderr. A damaged
//! write-ahead log is the finding `log`: the check then reads the tables
//! alone (ADR 0056). A header of a retention window that does not read is
//! a finding with its pack tid (ADR 0066, section 3). With `--backup`, it
//! opens the store only after it
//! built its copy of the dumps, with the key of the store: sealed dumps
//! need it (ADR 0065, section 11). It fails with a report that lists a
//! finding.

use std::collections::BTreeSet;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use clap::{Args, ValueEnum};
use serde_json::{Value, json};
use zoe_convert::{BackupCheck, IdForm, LogProblem, Verification};
use zoe_core::{Options, Store, VectorTotals, WindowState, civil_from_days, encoding_name};

use super::{
    Failure, KeyArgs, blob_dir_failure, closed_by_reader, open_repairing, open_with_blobs,
    store_failure, write_counts,
};

/// The width of the names of the counts of the report.
const COUNTS: usize = 17;

/// The format of the report.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(super) enum Format {
    /// Lines for a person.
    Text,
    /// One JSON document for a program. Oids and tids are integers.
    Json,
}

/// The options of `zoe verify`.
#[derive(Debug, Args)]
pub(super) struct VerifyArgs {
    /// The directory of the store.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: PathBuf,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    ///
    /// The store does not record its blob directory. A store with blobs whose
    /// blob directory has no layout file, or is the one of another store,
    /// fails the command before the check.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

    #[command(flatten)]
    key: KeyArgs,

    /// The format of the report.
    #[arg(
        long,
        env = "ZOE_FORMAT",
        value_name = "FORMAT",
        value_enum,
        default_value_t = Format::Text
    )]
    format: Format,

    /// A file of the classes that the application provides, one
    /// module.name per line.
    ///
    /// A class of the store that the file does not name is a finding.
    #[arg(long, env = "ZOE_CLASSES", value_name = "FILE")]
    classes: Option<PathBuf>,

    /// Compare the dumps of this backup directory with the store, in place
    /// of the check of the store.
    ///
    /// The command restores the dumps into a copy in the scratch directory
    /// before it opens the store. Then it opens the store read-only,
    /// compares the copy with the store up to the last tid of the dumps,
    /// and removes the copy. A difference is a finding. A dump that does
    /// not restore fails the command before the open.
    #[arg(
        long,
        env = "ZOE_BACKUP",
        value_name = "DIR",
        conflicts_with = "classes"
    )]
    backup: Option<PathBuf>,

    /// The directory of the copy of --backup, on a filesystem with room for
    /// the whole store. The default is the temporary directory (TMPDIR).
    ///
    /// The command writes the copy only there, and removes it at the end,
    /// also when the check fails. It removes a copy that a killed check
    /// left there.
    #[arg(long, env = "ZOE_SCRATCH", value_name = "SCRATCH", requires = "backup")]
    scratch: Option<PathBuf>,
}

/// Run `zoe verify` and write its report to `out`.
pub(super) fn run(args: &VerifyArgs, out: &mut dyn Write) -> Result<(), Failure> {
    if let Some(dumps) = &args.backup {
        return run_backup(args, dumps, out);
    }
    let known = args.classes.as_deref().map(read_classes).transpose()?;
    let path = &args.path;
    let options = Options {
        blob_dir: args.blob_dir.clone(),
        ..args.key.options()?
    };
    // A read-only open changes no byte of a clean store. It writes
    // `zoe.redb` only when it repairs a store that a writer left open. It
    // fails on a directory without a store. A wrong blob directory fails
    // here, so the report does not list each blob.
    let (store, log) = open_checked(path, options)?;
    let mut report = zoe_convert::verify(&store, known.as_ref());
    report.log = log;
    drop(store);
    let written = match args.format {
        Format::Text => write_text(out, path, &report),
        Format::Json => write_json(out, &report),
    }
    .and_then(|()| out.flush());
    found(path, report.problems(), "finding", written)
}

/// Open the store in `path` for the check, with `options`, as
/// `open_with_blobs` does.
///
/// The open takes `Options::damaged_headers`: a header of a retention
/// window that does not read does not fail it, and the check reports the
/// header (ADR 0066, section 3). A header in the state reverting fails it.
///
/// A damaged write-ahead log fails the open of the tools with `CorruptTxn`
/// (ADR 0056). Then the call opens the tables alone with
/// `Store::open_read_only_tables`, and returns the damage as the finding
/// `log`. The open of the tools repaired `zoe.redb` before it read the log,
/// so the strict open of the tables reads the file.
pub(super) fn open_checked(
    path: &Path,
    options: Options,
) -> Result<(Store, Option<LogProblem>), Failure> {
    let options = Options {
        damaged_headers: true,
        ..options
    };
    let (store, log) = match open_repairing(path, options.clone()) {
        Ok(store) => (store, None),
        Err(error) => match LogProblem::of(&error) {
            Some(log) => {
                let store = Store::open_read_only_tables(path, options)
                    .map_err(|e| store_failure(path, e))?;
                (store, Some(log))
            }
            None => return Err(store_failure(path, error)),
        },
    };
    store
        .check_blob_dir()
        .map_err(|e| blob_dir_failure(path, e))?;
    Ok((store, log))
}

/// Compare the dumps in `dumps` with the store of `args`, and write the
/// report to `out`.
fn run_backup(args: &VerifyArgs, dumps: &Path, out: &mut dyn Write) -> Result<(), Failure> {
    let path = &args.path;
    let scratch = args.scratch.clone().unwrap_or_else(std::env::temp_dir);
    let options = Options {
        blob_dir: args.blob_dir.clone(),
        ..args.key.options()?
    };
    // The check builds its copy before it opens the store, and drops the
    // store before it returns. Sealed dumps need the key of the store, and
    // with a key the copy is encrypted.
    let key = options.encryption_key.clone();
    let check = zoe_convert::verify_backup_with(dumps, &scratch, key.as_ref(), || {
        open_with_blobs(path, options)
    })?;
    let written = match args.format {
        Format::Text => write_backup_text(out, path, dumps, &check),
        Format::Json => write_backup_json(out, &check),
    }
    .and_then(|()| out.flush());
    found(path, check.differences.len(), "finding", written)
}

/// Return the comparison of the dumps as one JSON value.
fn backup_to_json(check: &BackupCheck) -> Value {
    let restored = &check.restored;
    json!({
        "dumps": restored.dumps,
        "last_tid": restored.last_tid.0,
        "transactions": restored.transactions,
        "records": restored.records,
        "blobs": restored.blobs,
        "sequences": restored.sequences,
        "durable_rows": restored.durable_rows,
        "deltas": restored.deltas,
        "marks": restored.marks,
        "kept": restored.kept,
        "vectors": restored.vectors,
        "vectors_left_out": restored.vectors_left_out,
        "differences": check.differences,
        "missing": check.missing,
    })
}

/// Write the comparison of the dumps as one JSON document.
fn write_backup_json(out: &mut dyn Write, check: &BackupCheck) -> io::Result<()> {
    serde_json::to_writer_pretty(&mut *out, &backup_to_json(check)).map_err(io::Error::from)?;
    writeln!(out)
}

/// Write the comparison of the dumps for a person.
fn write_backup_text(
    out: &mut dyn Write,
    path: &Path,
    dumps: &Path,
    check: &BackupCheck,
) -> io::Result<()> {
    let restored = &check.restored;
    writeln!(
        out,
        "Compared the dumps in {} with the store {}",
        dumps.display(),
        path.display()
    )?;
    write_counts(
        out,
        COUNTS,
        &[
            ("dumps", &restored.dumps),
            ("last tid", &restored.last_tid.hex()),
            ("transactions", &restored.transactions),
            ("records", &restored.records),
            ("blobs", &restored.blobs),
            ("sequences", &restored.sequences),
            ("durable rows", &restored.durable_rows),
            ("deltas", &restored.deltas),
            ("marks", &restored.marks),
            ("kept", &restored.kept),
            ("vectors", &restored.vectors),
        ],
    )?;
    writeln!(out, "Differences: {}", check.differences.len())?;
    for difference in &check.differences {
        writeln!(out, "  {difference}")?;
    }
    if check.missing > 0 {
        writeln!(
            out,
            "Current records that the dumps lack: {}. A revert of a pack gave them back, and the \
             chain is incomplete: write a new full dump into a new directory",
            check.missing
        )?;
    }
    Ok(())
}

/// Return the result of a check that found `n` items of the kind `noun`,
/// such as findings, in the store `path` and wrote its report with the
/// result `written`.
///
/// A store with an item fails, also when the report does not go out. A
/// reader that closes stdout, as `head` does, got the start of the report.
pub(super) fn found(
    path: &Path,
    n: usize,
    noun: &str,
    written: io::Result<()>,
) -> Result<(), Failure> {
    let (findings, them) = match n {
        0 => return Ok(written?),
        1 => (format!("1 {noun}"), "it"),
        n => (format!("{n} {noun}s"), "them"),
    };
    let path = path.display();
    Err(Failure::Message(match written {
        Err(error) if !closed_by_reader(&error) => {
            format!("{path}: {findings}; cannot write the report: {error}")
        }
        _ => format!("{path}: {findings}: the report lists {them}"),
    }))
}

/// Read the classes of the file `path`: one `module.name` per line. Blank
/// lines do not count.
fn read_classes(path: &Path) -> Result<BTreeSet<String>, Failure> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Failure::Message(format!("{}: {e}", path.display())))?;
    Ok(text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect())
}

/// Return the names of the encodings of `totals`, in the order of their
/// bytes, joined by `+`: `f16`, or `f16+f32` while a pass of the follower
/// moves the texts of a model to another encoding.
fn encodings(totals: &VectorTotals) -> String {
    totals
        .encodings
        .iter()
        .map(|&encoding| encoding_name(encoding))
        .collect::<Vec<_>>()
        .join("+")
}

/// Return the report as one JSON value, with the oids and the tids as
/// numbers and every finding.
fn to_json(report: &Verification) -> Value {
    let mut value = report.to_json(IdForm::Number, usize::MAX);
    value["object_count"] = json!(report.object_count);
    value["namespaces"] = json!({
        "ephemeral_keys": report.ephemeral_keys,
        "durable_keys": report.durable_keys,
        "expired_keys": report.expired_keys,
    });
    value["vectors"] = json!(
        report
            .vectors
            .iter()
            .map(|((catalog, model), totals)| json!({
                "catalog": catalog.0,
                "model": model,
                "texts": totals.texts,
                "passages": totals.passages,
                "bytes": totals.bytes,
                "dimension": totals.dimension,
                "encoding": encodings(totals),
            }))
            .collect::<Vec<Value>>()
    );
    value["derivations"] = json!(
        report
            .derivations
            .iter()
            .map(|(kind, totals)| (
                kind.clone(),
                json!({"values": totals.values, "bytes": totals.bytes})
            ))
            .collect::<serde_json::Map<String, Value>>()
    );
    value["marks"] = json!({
        "marks": report.marks,
        "kept": report.kept,
        "kept_bytes": report.kept_bytes,
    });
    value["windows"] = json!(
        report
            .windows
            .iter()
            .map(|window| {
                let header = window.header.map(|header| {
                    json!({
                        "time": header.time,
                        "watermark": header.watermark.0,
                        "state": state(header.state),
                        "close": header.close,
                    })
                });
                json!({
                    "pack": window.pack.0,
                    "header": header,
                    "damaged": window.damaged,
                    "rows": window.rows,
                    "bytes": window.bytes,
                })
            })
            .collect::<Vec<Value>>()
    );
    value["outbox"] = json!({
        "messages": report.messages,
        "pending": report.pending,
        "consumers": report
            .consumers
            .iter()
            .map(|consumer| json!({
                "topic": consumer.topic,
                "consumer": consumer.name,
                "position": consumer.position.0,
                "state": match consumer.state {
                    zoe_core::ConsumerState::Live => "live",
                    zoe_core::ConsumerState::Dropped => "dropped",
                },
            }))
            .collect::<Vec<Value>>(),
    });
    value["count"] = json!(
        report
            .count
            .map(|c| json!({"stored": c.stored, "counted": c.counted}))
    );
    value
}

/// Write the report as one JSON document.
fn write_json(out: &mut dyn Write, report: &Verification) -> io::Result<()> {
    serde_json::to_writer_pretty(&mut *out, &to_json(report)).map_err(io::Error::from)?;
    writeln!(out)
}

/// Write the report for a person.
fn write_text(out: &mut dyn Write, path: &Path, report: &Verification) -> io::Result<()> {
    writeln!(out, "Verified the store {}", path.display())?;
    if let Some(fork) = &report.fork {
        writeln!(
            out,
            "  fork of          {} at {}, branch {}",
            fork.base.display(),
            fork.tid.hex(),
            fork.branch
        )?;
    }
    write_counts(
        out,
        COUNTS,
        &[
            ("transactions", &report.transactions),
            ("sequences", &report.sequences),
            ("ephemeral keys", &report.ephemeral_keys),
            ("durable keys", &report.durable_keys),
            ("expired keys", &report.expired_keys),
            ("records", &report.records),
            ("objects", &report.objects),
            ("blobs", &report.blobs),
        ],
    )?;
    for ((catalog, model), totals) in &report.vectors {
        writeln!(
            out,
            "  vectors of catalog {} for {model:?}: {} texts, {} passages, {} bytes, \
             dimension {}, encoding {}",
            catalog.hex(),
            totals.texts,
            totals.passages,
            totals.bytes,
            totals.dimension,
            encodings(totals)
        )?;
    }
    for (kind, totals) in &report.derivations {
        writeln!(
            out,
            "  derivations of {kind:?}: {} values, {} bytes",
            totals.values, totals.bytes
        )?;
    }
    for (topic, messages) in &report.messages {
        writeln!(out, "  messages of {topic:?}: {messages}")?;
    }
    if report.marks > 0 || report.kept > 0 {
        writeln!(
            out,
            "  marks            {}, {} kept revisions ({} bytes)",
            report.marks, report.kept, report.kept_bytes
        )?;
    }
    for window in &report.windows {
        let pack = window.pack.hex();
        let (rows, bytes) = (window.rows, window.bytes);
        match window.header {
            Some(header) => writeln!(
                out,
                "  window of {pack}: packed {}, closes {}, {}, {rows} rows ({bytes} bytes)",
                utc_millis(header.time),
                utc_millis(header.close),
                state(header.state)
            )?,
            None if window.damaged => writeln!(
                out,
                "  window of {pack}: the header does not read, {rows} rows ({bytes} bytes)"
            )?,
            None => writeln!(
                out,
                "  window of {pack}: closing, {rows} rows ({bytes} bytes)"
            )?,
        }
    }
    if !report.consumers.is_empty() || report.pending > 0 {
        writeln!(
            out,
            "  outbox           {} consumers, {} messages pending",
            report.consumers.len(),
            report.pending
        )?;
    }
    match report.object_count {
        Some(count) => writeln!(out, "  object count     {count}")?,
        None => writeln!(out, "  object count     none: the store has no count yet")?,
    }
    writeln!(out, "Findings: {}", report.problems())?;
    writeln!(out, "  checksums        {}", report.checksums.len())?;
    for p in &report.checksums {
        let oid = p.oid.map(|o| format!("oid {}, ", o.hex()));
        let tid = p.tid.map(|t| format!("tid {}: ", t.hex()));
        let (oid, tid) = (oid.unwrap_or_default(), tid.unwrap_or_default());
        writeln!(out, "    {oid}{tid}{}", p.error)?;
    }
    writeln!(out, "  blob files       {}", report.blob_files.len())?;
    for p in &report.blob_files {
        let (oid, tid) = (p.oid.hex(), p.tid.hex());
        writeln!(out, "    oid {oid}, tid {tid}: {}", p.error)?;
    }
    writeln!(out, "  references       {}", report.references.len())?;
    for d in &report.references {
        let (oid, tid, missing) = (d.oid.hex(), d.tid.hex(), d.missing.hex());
        writeln!(
            out,
            "    oid {oid}, tid {tid}: oid {missing} has no current record"
        )?;
    }
    writeln!(out, "  pickles          {}", report.pickles.len())?;
    for p in &report.pickles {
        let (oid, tid) = (p.oid.hex(), p.tid.hex());
        writeln!(out, "    oid {oid}, tid {tid}: {}", p.error)?;
    }
    writeln!(out, "  unknown classes  {}", report.unknown_classes.len())?;
    for class in &report.unknown_classes {
        writeln!(out, "    {class}")?;
    }
    writeln!(
        out,
        "  count mismatch   {}",
        usize::from(report.count.is_some())
    )?;
    if let Some(c) = report.count {
        writeln!(
            out,
            "    the store counts {} objects, and {} oids have records",
            c.stored, c.counted
        )?;
    }
    writeln!(
        out,
        "  log              {}",
        usize::from(report.log.is_some())
    )?;
    if let Some(log) = &report.log {
        writeln!(
            out,
            "    tid {}: {}; the check read the tables alone",
            log.tid.hex(),
            log.error
        )?;
    }
    writeln!(out, "Classes: {}", report.classes.len())?;
    let width = report
        .classes
        .values()
        .map(|n| n.to_string().len())
        .max()
        .unwrap_or(1);
    for (class, n) in &report.classes {
        writeln!(out, "  {n:>width$}  {class}")?;
    }
    Ok(())
}

/// Return the name of the state of a retention window.
fn state(state: WindowState) -> &'static str {
    match state {
        WindowState::Open => "open",
        WindowState::Reverting => "reverting",
    }
}

/// Return `millis`, milliseconds since the Unix epoch, as
/// `YYYY-MM-DD HH:MM:SS UTC`.
fn utc_millis(millis: u64) -> String {
    let secs = millis / 1000;
    // The days of a u64 of milliseconds fit an i64.
    let (year, month, day) = civil_from_days((secs / 86_400) as i64);
    let in_day = secs % 86_400;
    let (hour, minute, second) = (in_day / 3_600, in_day % 3_600 / 60, in_day % 60);
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02} UTC")
}

#[cfg(test)]
mod tests {
    use zoe_convert::{Dangling, FrameProblem};
    use zoe_core::{Oid, Tid};

    use super::*;

    fn report() -> Verification {
        Verification {
            checksums: vec![FrameProblem {
                oid: None,
                tid: Some(Tid(5)),
                error: "corrupt transaction row".to_owned(),
            }],
            references: vec![Dangling {
                oid: Oid(0),
                tid: Tid(3),
                missing: Oid(99),
            }],
            classes: [("app.Thing".to_owned(), 2)].into(),
            ..Verification::default()
        }
    }

    #[test]
    fn the_json_has_integers_and_null_for_no_oid() {
        let json = to_json(&report());
        assert_eq!(json["checksums"][0]["oid"], Value::Null);
        assert_eq!(json["checksums"][0]["tid"], 5);
        assert_eq!(json["references"][0]["missing"], 99);
        assert_eq!(json["classes"]["app.Thing"], 2);
        assert_eq!(json["unknown_classes"], json!([]));
    }

    #[test]
    fn the_text_names_each_finding() {
        let mut out = Vec::new();
        write_text(&mut out, Path::new("store"), &report()).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("Findings: 2\n"), "{text}");
        assert!(text.contains("\n  sequences        0\n"), "{text}");
        assert!(
            text.contains("    tid 0x0000000000000005: corrupt transaction row\n"),
            "{text}"
        );
        let dangling = "oid 0x0000000000000063 has no current record";
        assert!(text.contains(dangling), "{text}");
        assert!(text.contains("\n  2  app.Thing\n"), "{text}");
    }

    #[test]
    fn the_report_gives_each_retention_window() {
        let header = zoe_core::WindowHeader {
            time: 1_709_186_828_000,
            watermark: Tid(0),
            state: WindowState::Open,
            close: 1_709_186_828_000 + 7 * 86_400_000,
        };
        let report = Verification {
            windows: vec![
                zoe_core::PackWindow {
                    pack: Tid(0x10),
                    header: Some(header),
                    damaged: false,
                    rows: 3,
                    bytes: 300,
                },
                zoe_core::PackWindow {
                    pack: Tid(0x20),
                    header: None,
                    damaged: false,
                    rows: 1,
                    bytes: 40,
                },
                zoe_core::PackWindow {
                    pack: Tid(0x30),
                    header: None,
                    damaged: true,
                    rows: 2,
                    bytes: 80,
                },
            ],
            ..Verification::default()
        };
        let mut out = Vec::new();
        write_text(&mut out, Path::new("store"), &report).unwrap();
        let text = String::from_utf8(out).unwrap();
        let open = "\n  window of 0x0000000000000010: packed 2024-02-29 06:07:08 UTC, \
                    closes 2024-03-07 06:07:08 UTC, open, 3 rows (300 bytes)\n";
        assert!(text.contains(open), "{text}");
        let closing = "\n  window of 0x0000000000000020: closing, 1 rows (40 bytes)\n";
        assert!(text.contains(closing), "{text}");
        let damaged = "\n  window of 0x0000000000000030: the header does not read, \
                       2 rows (80 bytes)\n";
        assert!(text.contains(damaged), "{text}");
        let json = to_json(&report);
        assert_eq!(json["windows"][0]["pack"], 0x10);
        assert_eq!(json["windows"][0]["header"]["state"], "open");
        assert_eq!(json["windows"][0]["header"]["close"], header.close);
        assert_eq!(json["windows"][1]["header"], Value::Null);
        assert_eq!(json["windows"][1]["damaged"], false);
        assert_eq!(json["windows"][1]["rows"], 1);
        assert_eq!(json["windows"][2]["header"], Value::Null);
        assert_eq!(json["windows"][2]["damaged"], true);
    }

    #[test]
    fn the_text_gives_the_object_count_and_a_count_that_differs() {
        let text = |report: &Verification| {
            let mut out = Vec::new();
            write_text(&mut out, Path::new("store"), report).unwrap();
            String::from_utf8(out).unwrap()
        };
        // A store without a count: one line, and no finding.
        let no_count = text(&Verification::default());
        assert!(
            no_count.contains("\n  object count     none: the store has no count yet"),
            "{no_count}"
        );
        assert!(no_count.contains("Findings: 0\n"), "{no_count}");

        let differs = Verification {
            object_count: Some(3),
            count: Some(zoe_convert::CountProblem {
                stored: 3,
                counted: 2,
            }),
            ..Verification::default()
        };
        let report = text(&differs);
        assert!(report.contains("\n  object count     3\n"), "{report}");
        assert!(report.contains("Findings: 1\n"), "{report}");
        assert!(report.contains("\n  count mismatch   1\n"), "{report}");
        assert!(
            report.contains("    the store counts 3 objects, and 2 oids have records\n"),
            "{report}"
        );
        let json = to_json(&differs);
        assert_eq!(json["object_count"], 3);
        assert_eq!(json["count"]["counted"], 2);
        assert_eq!(
            to_json(&Verification::default())["object_count"],
            Value::Null
        );
    }

    #[test]
    fn the_message_counts_the_findings_and_names_a_write_error() {
        let path = Path::new("store");
        let message = |n, written| match found(path, n, "finding", written) {
            Err(Failure::Message(message)) => message,
            other => panic!("{other:?}"),
        };
        assert_eq!(message(1, Ok(())), "store: 1 finding: the report lists it");
        let lists = "store: 2 findings: the report lists them";
        assert_eq!(message(2, Ok(())), lists);
        // A reader that closes stdout got the start of the report.
        let closed = io::Error::from(io::ErrorKind::BrokenPipe);
        assert_eq!(message(2, Err(closed)), lists);
        let full = io::Error::from(io::ErrorKind::StorageFull);
        let text = message(1, Err(full));
        assert!(
            text.starts_with("store: 1 finding; cannot write the report: "),
            "{text}"
        );

        assert!(found(path, 0, "finding", Ok(())).is_ok());
        let full = io::Error::from(io::ErrorKind::StorageFull);
        assert!(matches!(
            found(path, 0, "finding", Err(full)),
            Err(Failure::Report(_))
        ));
    }

    fn backup_check() -> BackupCheck {
        BackupCheck {
            restored: zoe_convert::Restored {
                dumps: 2,
                transactions: 8,
                records: 12,
                blobs: 2,
                sequences: 1,
                durable_rows: 0,
                deltas: 0,
                marks: 0,
                kept: 0,
                vectors: 0,
                vectors_left_out: 0,
                last_tid: Tid(0x10),
            },
            differences: vec!["the store lacks transaction 0x0000000000000010".to_owned()],
            missing: 0,
        }
    }

    #[test]
    fn the_comparison_of_the_dumps_lists_each_difference() {
        let mut out = Vec::new();
        write_backup_text(
            &mut out,
            Path::new("store"),
            Path::new("dumps"),
            &backup_check(),
        )
        .unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.starts_with("Compared the dumps in dumps with the store store\n"),
            "{text}"
        );
        assert!(
            text.contains("  last tid         0x0000000000000010\n"),
            "{text}"
        );
        assert!(
            text.contains("Differences: 1\n  the store lacks transaction"),
            "{text}"
        );

        let json = backup_to_json(&backup_check());
        assert_eq!(json["last_tid"], 16);
        assert_eq!(json["dumps"], 2);
        assert_eq!(json["differences"].as_array().map(Vec::len), Some(1));
    }

    #[test]
    fn the_comparison_of_an_incomplete_chain_counts_the_records_that_it_lacks() {
        let report = |missing| {
            let check = BackupCheck {
                differences: Vec::new(),
                missing,
                ..backup_check()
            };
            let mut out = Vec::new();
            write_backup_text(&mut out, Path::new("store"), Path::new("dumps"), &check).unwrap();
            assert_eq!(backup_to_json(&check)["missing"], missing);
            String::from_utf8(out).unwrap()
        };
        let text = report(3);
        assert!(
            text.contains("Differences: 0\nCurrent records that the dumps lack: 3. "),
            "{text}"
        );
        assert!(text.contains("the chain is incomplete"), "{text}");
        assert!(report(0).ends_with("Differences: 0\n"));
    }

    #[test]
    fn a_class_file_gives_one_class_per_line() {
        let dir = std::env::temp_dir().join(format!("zoe-verify-list-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("classes.txt");
        std::fs::write(&file, "a.B\n\n  c.D  \n").unwrap();
        let classes = read_classes(&file).unwrap();
        assert_eq!(
            classes,
            BTreeSet::from(["a.B".to_owned(), "c.D".to_owned()])
        );
        assert!(read_classes(&dir.join("absent")).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
