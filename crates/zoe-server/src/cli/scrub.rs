//! `zoe scrub`: walk every frame and every blob file of a store, check each
//! checksum and each blob hash, and list every fault (N13).
//!
//! `Store::scrub` does the work. The command opens the store as `zoe
//! verify` does: read-only, so it changes no byte of a store that was
//! closed cleanly. It takes no key: it opens an encrypted store with
//! `Options::without_key`, and checks the stored bytes of each frame.
//! It opens no seal (ADR 0065, section 12). It opens a store whose header
//! of a retention window does not read, and the walk names the header
//! (ADR 0066, section 3). It writes `zoe.redb` only when it repairs a store that a
//! writer left open, and then says so on stderr. A damaged write-ahead log
//! is the fault of the key space `log`, and the walk then reads the tables
//! alone. The report names each fault by its key space and its key, never
//! with a payload, a text or a key of a namespace. The command fails with a
//! report that lists a fault.

use std::io::{self, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use clap::Args;
use serde_json::{Map, Value, json};
use zoe_core::{Fault, Options, Row, ScrubReport, Space};

use super::verify::{Format, found, open_checked};
use super::{Failure, write_counts};

/// The width of the names of the counts of the report.
const COUNTS: usize = 17;

/// The options of `zoe scrub`.
#[derive(Debug, Args)]
pub(super) struct ScrubArgs {
    /// The directory of the store.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: PathBuf,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    ///
    /// The store does not record its blob directory. A store with blobs whose
    /// blob directory has no layout file, or is the one of another store,
    /// fails the command before the walk.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

    /// The format of the report.
    #[arg(
        long,
        env = "ZOE_FORMAT",
        value_name = "FORMAT",
        value_enum,
        default_value_t = Format::Text
    )]
    format: Format,
}

/// Run `zoe scrub` and write its report to `out`.
pub(super) fn run(args: &ScrubArgs, out: &mut dyn Write) -> Result<(), Failure> {
    let path = &args.path;
    let options = Options {
        blob_dir: args.blob_dir.clone(),
        without_key: true,
        ..Options::default()
    };
    let (store, log) = open_checked(path, options)?;
    // Nothing stops the walk of the command.
    let mut report = store
        .scrub(&mut |_| ControlFlow::Continue(()))
        .into_report();
    drop(store);
    if let Some(log) = log {
        let fault = Fault {
            space: Space::Log,
            row: Row::Txn { tid: log.tid },
            problem: log.error,
        };
        report.faults.insert(0, fault);
    }
    let written = match args.format {
        Format::Text => write_text(out, path, &report),
        Format::Json => write_json(out, &report),
    }
    .and_then(|()| out.flush());
    found(path, report.faults.len(), "fault", written)
}

/// Write the report for a person.
fn write_text(out: &mut dyn Write, path: &Path, report: &ScrubReport) -> io::Result<()> {
    writeln!(out, "Scrubbed the store {}", path.display())?;
    write_counts(
        out,
        COUNTS,
        &[
            ("frames", &report.frames),
            ("bytes", &report.bytes),
            ("blob files", &report.blob_files),
            ("log entries", &report.log_entries),
        ],
    )?;
    writeln!(out, "Faults: {}", report.faults.len())?;
    for fault in &report.faults {
        writeln!(out, "  {fault}")?;
    }
    Ok(())
}

/// Return the fields of the key of `row`, with the oids and the tids as
/// numbers.
fn row_to_json(row: &Row) -> Map<String, Value> {
    let value = match row {
        Row::Record { oid, tid } => json!({"oid": oid.0, "tid": tid.0}),
        Row::Txn { tid } => json!({"tid": tid.0}),
        Row::Index { tid, oid } => json!({"tid": tid.0, "oid": oid.0}),
        Row::Sequence { name } => json!({"name": name}),
        Row::Kv {
            namespace,
            key_hash,
        } => json!({"namespace": namespace, "key_hash": key_hash}),
        Row::Text {
            catalog,
            index,
            rid,
            tid,
        } => json!({"catalog": catalog.0, "index": index, "rid": rid, "tid": tid.0}),
        Row::Vector {
            catalog,
            index,
            rid,
            tid,
            model,
            number,
        } => json!({
            "catalog": catalog.0, "index": index, "rid": rid, "tid": tid.0, "model": model,
            "number": number
        }),
        Row::Message { topic, tid, index } => {
            json!({"topic": topic, "tid": tid.0, "index": index})
        }
        Row::Consumer { topic, consumer } => json!({"topic": topic, "consumer": consumer}),
        Row::Derivation {
            oid,
            tid,
            kind,
            name,
            part,
        } => json!({"oid": oid.0, "tid": tid.0, "kind": kind, "name": name, "part": part}),
        Row::Mark { oid, tid, owner } => json!({"oid": oid.0, "tid": tid.0, "owner": owner}),
        Row::Header { pack } => json!({"pack": pack.0}),
        Row::Window { pack, space, row } => {
            let mut fields = row_to_json(row);
            fields.insert("pack".to_owned(), json!(pack.0));
            fields.insert("row_space".to_owned(), json!(space.name()));
            Value::Object(fields)
        }
        Row::Key { hash } => json!({"key_hash": hash}),
        Row::Scan => json!({}),
    };
    match value {
        Value::Object(fields) => fields,
        _ => Map::new(),
    }
}

/// Return the report as one JSON value.
fn to_json(report: &ScrubReport) -> Value {
    let faults: Vec<Value> = report
        .faults
        .iter()
        .map(|fault| {
            let mut fields = Map::new();
            fields.insert("space".to_owned(), json!(fault.space.name()));
            fields.extend(row_to_json(&fault.row));
            fields.insert("problem".to_owned(), json!(fault.problem));
            Value::Object(fields)
        })
        .collect();
    json!({
        "frames": report.frames,
        "bytes": report.bytes,
        "blob_files": report.blob_files,
        "log_entries": report.log_entries,
        "faults": faults,
    })
}

/// Write the report as one JSON document.
fn write_json(out: &mut dyn Write, report: &ScrubReport) -> io::Result<()> {
    serde_json::to_writer_pretty(&mut *out, &to_json(report)).map_err(io::Error::from)?;
    writeln!(out)
}

#[cfg(test)]
mod tests {
    use zoe_core::{Oid, Tid};

    use super::*;

    fn report() -> ScrubReport {
        ScrubReport {
            faults: vec![
                Fault {
                    space: Space::Records,
                    row: Row::Record {
                        oid: Oid(1),
                        tid: Tid(2),
                    },
                    problem: "the frame fails its checksum".to_owned(),
                },
                Fault {
                    space: Space::KvDurable,
                    row: Row::Kv {
                        namespace: Some("registry".to_owned()),
                        key_hash: 7,
                    },
                    problem: "the frame fails its checksum".to_owned(),
                },
            ],
            frames: 10,
            bytes: 1_000,
            blob_files: 1,
            log_entries: 0,
        }
    }

    #[test]
    fn the_json_report_names_each_fault_by_its_key_space_and_its_key() {
        let json = to_json(&report());
        assert_eq!(json["frames"], 10);
        assert_eq!(
            json["faults"][0],
            json!({
                "space": "records",
                "oid": 1,
                "tid": 2,
                "problem": "the frame fails its checksum",
            })
        );
        assert_eq!(json["faults"][1]["space"], "kv_durable");
        assert_eq!(json["faults"][1]["namespace"], "registry");
        assert_eq!(json["faults"][1]["key_hash"], 7);
    }

    #[test]
    fn the_text_report_gives_one_line_for_each_fault() {
        let mut out = Vec::new();
        write_text(&mut out, Path::new("store"), &report()).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.starts_with("Scrubbed the store store\n"), "{text}");
        assert!(text.contains("Faults: 2\n"), "{text}");
        assert!(
            text.contains(
                "  records oid 0x0000000000000001, tid 0x0000000000000002: \
                 the frame fails its checksum\n"
            ),
            "{text}"
        );
    }
}
