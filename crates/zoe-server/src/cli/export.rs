//! `zoe export --parquet`: write the current records of one class, with
//! the attributes that the operator names, as a Parquet file (F25).
//!
//! `zoe_convert::export_parquet` does the work. The command opens the
//! store as Loupe opens a folder: read-only, so it changes no byte of a
//! store that was closed cleanly. It writes `zoe.redb` only when it
//! repairs a store that a writer left open, and then says so on stderr. A
//! damaged write-ahead log fails the command, so an export never misses a
//! commit. The report names the class, the named attributes and counts:
//! never a value. A record that does not decode is skipped and counted,
//! and the command then fails after it wrote the file.
//!
//! The command writes no file in the directory of the store or in its blob
//! directory, nor in those of a base below a fork.
//! `zoe_convert::outside_open_store` checks the path of the file before the
//! export creates it. The command has no `--blob-dir`: `export_parquet`
//! refuses a file in each blob directory, also in one in another place.
//!
//! The console script of the wheel has no Parquet writer: its extension
//! is built without the feature `parquet`. There, the command fails with
//! 1 and names the `zoe` binary.

use std::collections::HashSet;
use std::path::PathBuf;

use clap::Args;
use zoe_core::Tid;

use super::{Failure, KeyArgs};

/// The names of the columns that the file has before the attributes.
const KEYS: [&str; 2] = ["oid", "tid"];

/// The options of `zoe export`.
#[derive(Debug, Args)]
pub(super) struct ExportArgs {
    /// The Parquet file to write, outside the directory of the store. The
    /// command replaces a file that exists.
    #[arg(long, env = "ZOE_PARQUET", value_name = "FILE")]
    parquet: PathBuf,

    /// The directory of the store.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: PathBuf,

    #[command(flatten)]
    key: KeyArgs,

    /// The class of the records, as module.name. Each current record of
    /// the class is one row.
    #[arg(long, env = "ZOE_CLASS", value_name = "CLASS")]
    class: String,

    /// The attributes, one column each, after the columns oid and tid, in
    /// this order. Give several names after one --attribute, or separate
    /// them with commas.
    #[arg(
        long = "attribute",
        env = "ZOE_ATTRIBUTE",
        value_name = "NAME",
        required = true,
        num_args = 1..,
        value_delimiter = ','
    )]
    attributes: Vec<String>,

    /// Read the store as of this tid, in ZODB form, such as 0x03f1a2b3c4d5e6f7.
    /// The default is the last tid of the store. A tid before the pack
    /// watermark fails the command.
    #[arg(long, env = "ZOE_AS_OF", value_name = "TID", value_parser = tid)]
    as_of: Option<Tid>,
}

/// Read a tid in ZODB form.
pub(super) fn tid(value: &str) -> Result<Tid, String> {
    Tid::parse(value)
        .ok_or_else(|| format!("{value:?} is not a tid in ZODB form: 0x and 1 to 16 hex digits"))
}

/// Check the attributes of `args`: each is a name that is not empty, not
/// `oid` or `tid`, and comes once. A refusal is a usage error.
pub(super) fn check(args: &ExportArgs) -> Result<(), String> {
    let mut seen = HashSet::new();
    for name in &args.attributes {
        if name.is_empty() {
            return Err("an attribute name is empty".to_owned());
        }
        if KEYS.contains(&name.as_str()) {
            return Err(format!(
                "the attribute {name:?} has the name of the column {name} of the file"
            ));
        }
        if !seen.insert(name) {
            return Err(format!("the attribute {name:?} comes twice"));
        }
    }
    Ok(())
}

/// Write the export and its report to `out`.
#[cfg(feature = "parquet")]
pub(super) fn run(args: &ExportArgs, out: &mut dyn std::io::Write) -> Result<(), Failure> {
    use std::io::Write as _;

    use super::{repair_line, store_failure, write_counts};

    /// The width of the names of the counts and of the columns.
    const COUNTS: usize = 17;

    let path = &args.path;
    let options = args.key.options()?;
    let folder = zoe_loupe::Folder::open_with(path, options).map_err(|error| match error {
        zoe_loupe::Error::Store(error) => store_failure(path, error),
        other => Failure::Message(other.to_string()),
    })?;
    if folder.store().repaired() {
        let mut stderr = std::io::stderr().lock();
        let _ = writeln!(stderr, "{}", repair_line(path));
        let _ = stderr.flush();
    }
    let exported = zoe_convert::outside_open_store(folder.store(), &args.parquet)
        .and_then(|()| {
            zoe_convert::export_parquet(
                &folder,
                &args.parquet,
                &args.class,
                &args.attributes,
                args.as_of,
            )
        })
        .map_err(|error| Failure::Message(format!("{}: {error}", path.display())))?;
    drop(folder);

    let written = (|| {
        writeln!(
            out,
            "Exported the class {} of the store {} as of {} into {}",
            args.class,
            path.display(),
            exported.tid.hex(),
            args.parquet.display()
        )?;
        write_counts(
            out,
            COUNTS,
            &[
                ("rows", &exported.rows),
                ("not decoded", &exported.not_decoded),
            ],
        )?;
        writeln!(out, "Columns:")?;
        let keys = KEYS.map(|key| (key, "uint64"));
        let attributes = exported
            .columns
            .iter()
            .map(|(name, kind)| (name.as_str(), kind.name()));
        for (name, kind) in keys.into_iter().chain(attributes) {
            write_counts(out, COUNTS, &[(name, &kind)])?;
        }
        out.flush()
    })();
    let (records, them) = match exported.not_decoded {
        0 => return Ok(written?),
        1 => ("1 record does not decode".to_owned(), "it"),
        n => (format!("{n} records do not decode"), "them"),
    };
    Err(Failure::Message(format!(
        "{}: {records}: the file leaves {them} out",
        path.display()
    )))
}

/// Fail: this build has no Parquet writer.
#[cfg(not(feature = "parquet"))]
pub(super) fn run(_args: &ExportArgs, _out: &mut dyn std::io::Write) -> Result<(), Failure> {
    Err(Failure::Message(
        "this build has no Parquet writer; run the `zoe` binary".to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::super::{Cli, Command};
    use super::*;

    /// Parse `zoe export` with the options of a file, a store and a class,
    /// and `args` after them.
    fn export(args: &[&str]) -> Result<ExportArgs, clap::Error> {
        let start = ["zoe", "export", "--parquet", "f", "--path", "s"];
        let line = start.iter().chain(["--class", "m.C"].iter()).chain(args);
        match Cli::try_parse_from(line)?.command {
            Command::Export(args) => Ok(args),
            other => panic!("not export: {other:?}"),
        }
    }

    #[test]
    fn the_attributes_come_in_one_option_or_in_several() {
        let one = export(&["--attribute", "a", "b,c"]).unwrap();
        assert_eq!(one.attributes, ["a", "b", "c"]);
        let several = export(&["--attribute", "a", "--attribute", "b"]).unwrap();
        assert_eq!(several.attributes, ["a", "b"]);
        assert!(export(&[]).is_err(), "an attribute is necessary");
    }

    #[test]
    fn an_attribute_named_as_a_key_column_or_twice_is_refused() {
        for names in [&["oid"][..], &["tid"], &["a", "a"], &[""]] {
            let mut args = vec!["--attribute"];
            args.extend(names);
            let parsed = export(&args).unwrap();
            assert!(check(&parsed).is_err(), "{names:?}");
        }
        assert!(check(&export(&["--attribute", "a", "b"]).unwrap()).is_ok());
    }

    #[test]
    fn as_of_takes_a_tid_in_zodb_form() {
        let args = export(&["--attribute", "a", "--as-of", "0x0100"]).unwrap();
        assert_eq!(args.as_of, Some(Tid(0x0100)));
        assert!(export(&["--attribute", "a", "--as-of", "256"]).is_err());
    }
}
