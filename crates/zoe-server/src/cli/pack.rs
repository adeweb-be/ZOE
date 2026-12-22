//! `zoe pack`: pack a store as of a number of days ago, report what that
//! pack would remove, or give back the retention window of the last pack.
//!
//! `--days N` gives the pack tid: the ZODB `TimeStamp` of the time of the
//! clock minus N days of 86,400 seconds, as ZODB's `DB.pack(days=N)`
//! computes it. The command reads the time through the `Clock` trait, so a
//! test can give its own time.
//!
//! The pack is the full pack (`Store::pack_full`): batches of 1,000 rows
//! and no pause between them, because no other process holds the store.
//! The packs of `zoe serve` run in steps (ADR 0066, section 8).
//!
//! `--pack-retention N` moves the rows that the pack removes into a
//! retention window that closes N days after the pack. `--revert` gives
//! back the window of the pack at the pack watermark (ADR 0066, section
//! 3).
//!
//! A pack removes the blob files of the records that it removes, so the
//! command takes the blob directory of the store.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Args;
use zoe_core::{Clock, Options, PackReport, PackRevert, Store, Tid, timestamp};

use super::{Boolish, Failure, KeyArgs, blob_dir_failure, open_read_only, store_failure};

/// The seconds in a day.
const DAY: u64 = 86_400;

/// The options of `zoe pack`.
#[derive(Debug, Args)]
pub(super) struct PackArgs {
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

    /// Pack as of N days ago.
    ///
    /// The pack keeps every revision after that time. Of the older
    /// revisions, it keeps the newest one of each object that a reader at
    /// that time can reach, and removes the others. Necessary, except with
    /// --revert.
    #[arg(long, env = "ZOE_DAYS", value_name = "N")]
    days: Option<u64>,

    /// The days of the retention window of the pack, 0 by default.
    ///
    /// Above 0, the pack moves each row that it removes into a window that
    /// closes DAYS days after the pack, and zoe pack --revert gives the
    /// rows back until then. 0 removes them for good. A pack or a server
    /// with the store closes each window whose close time passed, whatever
    /// this option.
    #[arg(
        long,
        env = "ZOE_PACK_RETENTION",
        value_name = "DAYS",
        default_value_t = 0
    )]
    pack_retention: u64,

    /// Give back the retention window of the last pack, and pack nothing.
    ///
    /// The revert first checks every row of the window and writes nothing
    /// when a row is damaged or when an object of the window was written
    /// again. It keeps the commits after the pack. A revert that stops
    /// goes on at the next zoe pack --revert; until then, the store does
    /// not open.
    #[arg(long, env = "ZOE_REVERT", boolish = false)]
    revert: bool,

    /// Collect garbage, the default.
    ///
    /// With --pack-gc=false the pack removes old revisions only, as the
    /// pack-gc of FileStorage does: of the revisions at or before the pack
    /// time, it keeps the newest one of each object, also when no reader
    /// can reach the object. An object whose newest revision there is a
    /// deletion goes. A dry run reports what such a pack would remove.
    #[arg(long, env = "ZOE_PACK_GC", boolish = true)]
    pack_gc: bool,

    /// Keep the marked revisions, the default.
    ///
    /// A pack moves each marked revision that it would remove into the
    /// kept revisions, where `loadSerial` and `loadBlob` still read it. With
    /// --keep=false the pack obeys no mark: it removes every mark, every
    /// kept revision and every revision that only a mark kept. A dry run
    /// counts the kept revisions and their bytes.
    #[arg(long, env = "ZOE_KEEP", boolish = true)]
    keep: bool,

    /// Report what the pack would remove, by class, and change nothing.
    ///
    /// With --dry-run=false the command packs, also when the twin asks for a
    /// dry run.
    #[arg(long, env = "ZOE_DRY_RUN", boolish = false)]
    dry_run: bool,
}

/// Check the options of `args` that clap cannot check. A boolean option
/// that the command line or its twin sets to false is present for clap, so
/// clap cannot tell `--revert=false` from `--revert`. The checks read the
/// values: `--days` is necessary without `--revert`, and `--revert` takes
/// neither `--days` nor `--dry-run`.
pub(super) fn check(args: &PackArgs) -> Result<(), String> {
    match (args.revert, args.days, args.dry_run) {
        (false, None, _) => Err("--days is necessary without --revert".to_owned()),
        (true, Some(_), _) => Err("--revert takes no --days".to_owned()),
        (true, None, true) => Err("--revert takes no --dry-run".to_owned()),
        _ => Ok(()),
    }
}

/// Run `zoe pack` and write its report to `out`.
pub(super) fn run(args: &PackArgs, clock: &dyn Clock, out: &mut dyn Write) -> Result<(), Failure> {
    let path = &args.path;
    if args.revert {
        let options = Options {
            pack_revert: true,
            blob_dir: args.blob_dir.clone(),
            ..args.key.options()?
        };
        let store = open_existing(path, options)?;
        let revert = store.pack_revert().map_err(|e| store_failure(path, e))?;
        write_revert(out, path, &revert)?;
        return Ok(());
    }
    // `check` refuses a pack without --days before this runs.
    let Some(days) = args.days else {
        return Err(Failure::Message(
            "--days is necessary without --revert".to_owned(),
        ));
    };
    let at = days_ago(clock.now(), days);
    let options = Options {
        pack_gc: args.pack_gc,
        pack_keep: args.keep,
        pack_retention: args.pack_retention,
        blob_dir: args.blob_dir.clone(),
        ..args.key.options()?
    };
    let (report, title) = if args.dry_run {
        // A dry run only reads. A read-only open changes no byte of a
        // clean store. It repairs a store that a writer left open.
        let store = open_read_only(path, options)?;
        let report = store.pack_dry_run(at).map_err(|e| store_failure(path, e))?;
        let title = format!(
            "A pack of the store {} as of tid {} would remove:",
            path.display(),
            at.hex()
        );
        (report, title)
    } else {
        let store = open_existing(path, options)?;
        // `zoe pack` runs offline, so it runs the full pack: batches of 1,000
        // and no pause (ADR 0066, section 8).
        let report = store.pack_full(at).map_err(|e| store_failure(path, e))?;
        let title = format!(
            "Packed the store {} as of tid {}. It removed:",
            path.display(),
            at.hex()
        );
        (report, title)
    };
    write_report(out, &title, &report)?;
    Ok(())
}

/// Return the tid of the time `days` days before `now`, by ZODB's
/// `TimeStamp` rule. A time before the Unix epoch gives the tid of the
/// epoch.
fn days_ago(now: SystemTime, days: u64) -> Tid {
    let back = Duration::from_secs(days.saturating_mul(DAY));
    timestamp(now.checked_sub(back).unwrap_or(UNIX_EPOCH))
}

/// Open the existing store in `path` for writes, with `options`. A
/// directory without a store fails, and the call creates nothing. A store
/// with blob records whose blob directory has no layout file, or is the one
/// of another store, fails with the message of `open_with_blobs`: a writer
/// open makes that check itself.
pub(super) fn open_existing(path: &Path, options: Options) -> Result<Store, Failure> {
    if !Store::exists(path) {
        return Err(Failure::Message(format!("no store in {}", path.display())));
    }
    Store::open_with(path, options).map_err(|e| blob_dir_failure(path, e))
}

/// Write the report of a pack: the totals, then a line for each class.
fn write_report(out: &mut dyn Write, title: &str, report: &PackReport) -> io::Result<()> {
    writeln!(out, "{title}")?;
    let (records, bytes) = (report.records, report.bytes);
    writeln!(out, "  records  {records} ({bytes} bytes)")?;
    writeln!(out, "  objects  {}", report.objects)?;
    let (blobs, blob_bytes) = (report.blobs, report.blob_bytes);
    writeln!(out, "  blobs    {blobs} ({blob_bytes} bytes)")?;
    let (texts, clears) = (report.text_deltas, report.clear_deltas);
    writeln!(out, "  deltas   {texts} text deltas, {clears} clear deltas")?;
    let (kept, kept_bytes) = (report.kept, report.kept_bytes);
    writeln!(
        out,
        "  kept     {kept} marked revisions ({kept_bytes} bytes), into the kept revisions"
    )?;
    writeln!(out, "  marks    {}", report.marks)?;
    if let Some(pack) = report.window {
        writeln!(
            out,
            "  window   the rows go into the retention window of the pack at tid {}",
            pack.hex()
        )?;
    }
    if report.by_class.is_empty() {
        return Ok(());
    }
    // Each number column is as wide as its header or its widest number.
    let digits = |n: u64| n.to_string().len();
    let (mut records, mut bytes) = ("records".len(), "bytes".len());
    for totals in report.by_class.values() {
        records = records.max(digits(totals.records));
        bytes = bytes.max(digits(totals.bytes));
    }
    writeln!(out, "  by class:")?;
    writeln!(
        out,
        "    {:>records$}  {:>bytes$}  class",
        "records", "bytes"
    )?;
    for (class, totals) in &report.by_class {
        let (n, size) = (totals.records, totals.bytes);
        writeln!(out, "    {n:>records$}  {size:>bytes$}  {class}")?;
    }
    Ok(())
}

/// Write the report of a revert: the rows that came back, by key space.
fn write_revert(out: &mut dyn Write, path: &Path, revert: &PackRevert) -> io::Result<()> {
    writeln!(
        out,
        "Reverted the pack of the store {} at tid {}. It gave back:",
        path.display(),
        revert.pack.hex()
    )?;
    writeln!(out, "  records  {}", revert.records)?;
    writeln!(out, "  txns     {}", revert.txns)?;
    writeln!(out, "  deltas   {}", revert.text_deltas)?;
    writeln!(out, "  kept     {}", revert.kept)?;
    writeln!(out, "  marks    {}", revert.marks)?;
    writeln!(
        out,
        "A chain of dumps that started after that pack does not hold these rows: \
         its next zoe backup needs a new directory."
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The time `secs` seconds after the Unix epoch.
    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn the_report_of_a_revert_says_when_the_next_backup_needs_a_new_directory() {
        let revert = PackRevert {
            pack: Tid(0x10),
            records: 3,
            txns: 2,
            text_deltas: 0,
            kept: 0,
            marks: 0,
        };
        let mut out = Vec::new();
        write_revert(&mut out, Path::new("store"), &revert).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("  records  3\n  txns     2\n"), "{text}");
        assert!(
            text.ends_with("its next zoe backup needs a new directory.\n"),
            "{text}"
        );
    }

    #[test]
    fn days_ago_is_the_timestamp_of_now_minus_whole_days() {
        let now = at(1_709_186_828);
        assert_eq!(days_ago(now, 0), timestamp(now));
        assert_eq!(days_ago(now, 7), timestamp(at(1_709_186_828 - 7 * DAY)));
        // `persistent.timestamp.TimeStamp` gives this tid for this time.
        assert_eq!(days_ago(now, 0), Tid(0x03f6_db4f_2222_2222));
    }

    #[test]
    fn days_before_the_epoch_give_the_tid_of_the_epoch() {
        let now = at(1_709_186_828);
        assert_eq!(days_ago(now, 1_000_000), timestamp(UNIX_EPOCH));
        assert_eq!(days_ago(now, u64::MAX), timestamp(UNIX_EPOCH));
    }

    #[test]
    fn a_report_has_a_line_for_each_class() {
        let mut report = PackReport {
            records: 3,
            bytes: 1_500,
            objects: 1,
            kept: 2,
            kept_bytes: 300,
            ..PackReport::default()
        };
        let classes = [
            ("app.content.Document", 2, 1_400),
            (PackReport::UNKNOWN_CLASS, 1, 100),
        ];
        for (class, records, bytes) in classes {
            let totals = report.by_class.entry(class.to_owned()).or_default();
            totals.records = records;
            totals.bytes = bytes;
        }
        let mut out = Vec::new();
        write_report(&mut out, "Title", &report).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("records  3 (1500 bytes)"), "{text}");
        let kept = "\n  kept     2 marked revisions (300 bytes), into the kept revisions\n";
        assert!(text.contains(kept), "{text}");
        assert!(text.contains("\n  marks    0\n"), "{text}");
        assert!(text.contains("\n  by class:\n"), "{text}");
        let document = "\n          2   1400  app.content.Document\n";
        assert!(text.contains(document), "{text}");
        assert!(text.contains("\n          1    100  <unknown>\n"), "{text}");
        assert!(!text.contains("window"), "{text}");
    }

    #[test]
    fn a_report_names_the_window_of_the_pack() {
        let report = PackReport {
            window: Some(Tid(0x03f6_db4f_2222_2222)),
            ..PackReport::default()
        };
        let mut out = Vec::new();
        write_report(&mut out, "Title", &report).unwrap();
        let text = String::from_utf8(out).unwrap();
        let line = "\n  window   the rows go into the retention window of the pack at tid 0x03f6db4f22222222\n";
        assert!(text.contains(line), "{text}");
    }
}
