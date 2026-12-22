//! `zoe rename-class`: rename classes in the current records of a store,
//! from a map of old and new class names, without Python.
//!
//! `zoe_convert::rename_classes` does the work. The command reads the map
//! before it opens the store, so a map that does not read changes nothing.
//! A rename opens the store for writes, as `zoe pack` does, so it takes the
//! lock of the store. A dry run opens the store read-only: it changes no
//! byte of a store that was closed cleanly, and it takes the lock too. A
//! changed record of a blob gets a blob file with the same content, so the
//! command takes the blob directory of the store. The command fails when
//! the report lists a record that the rename cannot change. The report
//! holds class names, oids and counts, never pickle bytes.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use clap::Args;
use serde_json::{Value, json};
use zoe_convert::{ClassMap, RenameReport};
use zoe_core::Options;

use super::pack::open_existing;
use super::verify::Format;
use super::{Boolish, Failure, KeyArgs, closed_by_reader, open_read_only, write_counts};

/// The width of the names of the counts of the report.
const COUNTS: usize = 14;

/// The options of `zoe rename-class`.
#[derive(Debug, Args)]
pub(super) struct RenameClassArgs {
    /// The directory of the store.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: PathBuf,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    ///
    /// The store does not record its blob directory. A store with blobs whose
    /// blob directory has no layout file, or is the one of another store,
    /// fails the command before it changes the store. A dry run reads no blob
    /// file and does not check the directory.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

    #[command(flatten)]
    key: KeyArgs,

    /// The map of the classes: one line for each old class, with its name
    /// and its new name, each as module.name, separated by spaces.
    ///
    /// Blank lines do not count. The command reads the map before it opens
    /// the store.
    #[arg(long, env = "ZOE_MAP", value_name = "FILE")]
    map: PathBuf,

    /// Report what the rename would change, and change nothing.
    ///
    /// With --dry-run=false the command renames, also when the twin asks for
    /// a dry run.
    #[arg(long, env = "ZOE_DRY_RUN", boolish = false)]
    dry_run: bool,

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

/// Run `zoe rename-class` and write its report to `out`.
pub(super) fn run(args: &RenameClassArgs, out: &mut dyn Write) -> Result<(), Failure> {
    let map = read_map(&args.map)?;
    let path = &args.path;
    // The description of each transaction names the map.
    let description = format!("zoe rename-class --map {}", args.map.display());
    let options = Options {
        blob_dir: args.blob_dir.clone(),
        ..args.key.options()?
    };
    let renamed = if args.dry_run {
        let store = open_read_only(path, options)?;
        zoe_convert::rename_classes(&store, &map, &description, true)
    } else {
        let store = open_existing(path, options)?;
        zoe_convert::rename_classes(&store, &map, &description, false)
    };
    let report = renamed.map_err(|e| Failure::Message(format!("{}: {e}", path.display())))?;
    let written = match args.format {
        Format::Text => write_text(out, path, &args.map, &report),
        Format::Json => write_json(out, &report),
    }
    .and_then(|()| out.flush());
    finished(path, report.problems(), written)
}

/// Read the map of the file `path`.
fn read_map(path: &Path) -> Result<ClassMap, Failure> {
    let failure = |e: &dyn std::fmt::Display| Failure::Message(format!("{}: {e}", path.display()));
    let text = std::fs::read_to_string(path).map_err(|e| failure(&e))?;
    ClassMap::parse(&text).map_err(|e| failure(&e))
}

/// Return the result of a rename of the store `path` whose report lists
/// `n` records that the rename cannot change, and that wrote its report
/// with the result `written`.
///
/// Such a record fails the command, also when the report does not go out.
/// A reader that closes stdout, as `head` does, got the start of the
/// report.
fn finished(path: &Path, n: usize, written: io::Result<()>) -> Result<(), Failure> {
    let (records, them) = match n {
        0 => return Ok(written?),
        1 => ("1 record".to_owned(), "it"),
        n => (format!("{n} records"), "them"),
    };
    let path = path.display();
    let found = format!("{path}: {records} that the rename cannot change");
    Err(Failure::Message(match written {
        Err(error) if !closed_by_reader(&error) => {
            format!("{found}; cannot write the report: {error}")
        }
        _ => format!("{found}: the report lists {them}"),
    }))
}

/// Return the report as one JSON value, with the oids and the tids as
/// numbers.
fn to_json(report: &RenameReport) -> Value {
    let classes: Vec<Value> = report
        .classes
        .iter()
        .map(|c| {
            json!({
                "old": c.old,
                "new": c.new,
                "records": c.records,
                "states": c.states,
                "references": c.references,
                "unchanged": c.unchanged,
            })
        })
        .collect();
    let unchanged: Vec<Value> = report
        .unchanged
        .iter()
        .map(|r| json!({"oid": r.oid.0, "tid": r.tid.0, "classes": r.classes}))
        .collect();
    let unreadable: Vec<Value> = report
        .unreadable
        .iter()
        .map(|r| json!({"oid": r.oid.0, "tid": r.tid.0, "error": r.error}))
        .collect();
    json!({
        "dry_run": report.dry_run,
        "records": report.records,
        "rewritten": report.rewritten,
        "transactions": report.transactions,
        "classes": classes,
        "unchanged": unchanged,
        "unreadable": unreadable,
    })
}

/// Write the report as one JSON document.
fn write_json(out: &mut dyn Write, report: &RenameReport) -> io::Result<()> {
    serde_json::to_writer_pretty(&mut *out, &to_json(report)).map_err(io::Error::from)?;
    writeln!(out)
}

/// Write the report for a person: the counts, a line for each class of the
/// map, then the records that the rename cannot change.
fn write_text(
    out: &mut dyn Write,
    path: &Path,
    map: &Path,
    report: &RenameReport,
) -> io::Result<()> {
    let (path, map) = (path.display(), map.display());
    if report.dry_run {
        writeln!(
            out,
            "A rename of the classes of the map {map} in the store {path} would change:"
        )?;
    } else {
        writeln!(
            out,
            "Renamed the classes of the map {map} in the store {path}:"
        )?;
    }
    write_counts(
        out,
        COUNTS,
        &[
            ("records", &report.records),
            ("rewritten", &report.rewritten),
            ("transactions", &report.transactions),
            ("unchanged", &report.unchanged.len()),
            ("unreadable", &report.unreadable.len()),
        ],
    )?;
    // Each number column is as wide as its header or its widest number.
    let digits = |n: u64| n.to_string().len();
    let mut widths = ["records", "states", "references", "unchanged"].map(str::len);
    for c in &report.classes {
        let counts = [c.records, c.states, c.references, c.unchanged];
        for (width, n) in widths.iter_mut().zip(counts) {
            *width = (*width).max(digits(n));
        }
    }
    let [records, states, references, unchanged] = widths;
    writeln!(out, "  by class:")?;
    writeln!(
        out,
        "    {:>records$}  {:>states$}  {:>references$}  {:>unchanged$}  class",
        "records", "states", "references", "unchanged"
    )?;
    for c in &report.classes {
        writeln!(
            out,
            "    {:>records$}  {:>states$}  {:>references$}  {:>unchanged$}  {} -> {}",
            c.records, c.states, c.references, c.unchanged, c.old, c.new
        )?;
    }
    if !report.unchanged.is_empty() {
        writeln!(out, "  unchanged records:")?;
        for r in &report.unchanged {
            let classes = r.classes.join(", ");
            let (oid, tid) = (r.oid.hex(), r.tid.hex());
            writeln!(out, "    oid {oid} tid {tid}: {classes}")?;
        }
    }
    if !report.unreadable.is_empty() {
        writeln!(out, "  unreadable records:")?;
        for r in &report.unreadable {
            let (oid, tid) = (r.oid.hex(), r.tid.hex());
            writeln!(out, "    oid {oid} tid {tid}: {}", r.error)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use zoe_convert::{ClassCounts, UnchangedRecord, UnreadableRecord};
    use zoe_core::{Oid, Tid};

    use super::*;

    /// A report with a record that the rename cannot change and a record
    /// that does not decode.
    fn report(dry_run: bool) -> RenameReport {
        RenameReport {
            dry_run,
            records: 12,
            rewritten: 9,
            transactions: 1,
            classes: vec![ClassCounts {
                old: "app.old.Item".to_owned(),
                new: "app.new.Item".to_owned(),
                records: 8,
                states: 1,
                references: 1_234,
                unchanged: 1,
            }],
            unchanged: vec![UnchangedRecord {
                oid: Oid(7),
                tid: Tid(0x10),
                classes: vec!["app.old.Item".to_owned()],
            }],
            unreadable: vec![UnreadableRecord {
                oid: Oid(8),
                tid: Tid(0x11),
                error: "cannot decode at offset 2: an unknown opcode".to_owned(),
            }],
        }
    }

    fn text(report: &RenameReport) -> String {
        let mut out = Vec::new();
        write_text(&mut out, Path::new("zoe"), Path::new("classes.map"), report).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn a_report_has_a_line_for_each_class_and_each_record_it_cannot_change() {
        assert_eq!(
            text(&report(false)),
            "Renamed the classes of the map classes.map in the store zoe:\n\
             \x20 records       12\n\
             \x20 rewritten     9\n\
             \x20 transactions  1\n\
             \x20 unchanged     1\n\
             \x20 unreadable    1\n\
             \x20 by class:\n\
             \x20   records  states  references  unchanged  class\n\
             \x20         8       1        1234          1  app.old.Item -> app.new.Item\n\
             \x20 unchanged records:\n\
             \x20   oid 0x0000000000000007 tid 0x0000000000000010: app.old.Item\n\
             \x20 unreadable records:\n\
             \x20   oid 0x0000000000000008 tid 0x0000000000000011: \
             cannot decode at offset 2: an unknown opcode\n"
        );
        let dry = text(&report(true));
        assert!(dry.starts_with(
            "A rename of the classes of the map classes.map in the store zoe would change:\n"
        ));
    }

    #[test]
    fn a_json_report_gives_oids_and_tids_as_numbers() {
        let value = to_json(&report(true));
        assert_eq!(value["dry_run"], true);
        assert_eq!(value["classes"][0]["references"], 1_234);
        assert_eq!(value["unchanged"][0]["oid"], 7);
        assert_eq!(value["unreadable"][0]["tid"], 0x11);
    }

    #[test]
    fn a_record_that_the_rename_cannot_change_fails_the_command() {
        let path = Path::new("zoe");
        assert!(finished(path, 0, Ok(())).is_ok());
        let message = |n, written| match finished(path, n, written) {
            Err(Failure::Message(message)) => message,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            message(1, Ok(())),
            "zoe: 1 record that the rename cannot change: the report lists it"
        );
        assert_eq!(
            message(2, Ok(())),
            "zoe: 2 records that the rename cannot change: the report lists them"
        );
        let closed = io::Error::from(io::ErrorKind::BrokenPipe);
        assert!(message(2, Err(closed)).ends_with("the report lists them"));
        let full = io::Error::other("disk full");
        assert_eq!(
            message(1, Err(full)),
            "zoe: 1 record that the rename cannot change; cannot write the report: disk full"
        );
    }
}
