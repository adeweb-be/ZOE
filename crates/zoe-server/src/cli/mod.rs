//! The `zoe` command line.
//!
//! [`main_with`] parses the arguments, runs one subcommand and returns the
//! exit code. The binary `zoe` calls it through [`main`]. The console
//! script of the `zoedb` wheel calls it with the resolver of Python of
//! `zoe replay --python`. So both run the same code.
//!
//! Every option has a `ZOE_*` environment twin, and the help of the option
//! names it. An option on the command line wins over its twin.
//!
//! The options of the wrapping key of an encrypted store are the
//! exception (ADR 0065, section 6): `--encryption-key-file` and
//! `--encryption-key-command` (`KeyArgs`) name the source of the store,
//! and the environment gives the key of a store that names none:
//! `ZOE_ENCRYPTION_KEY_FILE`, `ZOE_ENCRYPTION_KEY_COMMAND` or the key text
//! in `ZOE_ENCRYPTION_KEY`. A source that the store names wins over the
//! environment, and two sources of the environment fail. The core reads
//! these variables (`zoe_core::crypt::resolve`), so clap does not.
//!
//! The report of a subcommand goes to stdout. A message goes to stderr.
//! The exit code is [`SUCCESS`], [`FAILURE`] or [`USAGE`]. The command
//! parses all its arguments before it opens a file, so a usage error
//! changes nothing on disk. `zoe serve` also reads its configuration file
//! before it opens a file.

mod admin;
mod backup;
mod catalog;
#[cfg(feature = "serve")]
mod config;
mod convert;
#[cfg(feature = "serve")]
mod descriptors;
mod export;
mod feed;
mod fork;
mod mcp;
mod migrate;
mod new_identity;
mod pack;
mod rekey;
mod rename_class;
mod replay;
mod restore;
mod scrub;
mod serve;
#[cfg(feature = "serve")]
mod tail;
mod verify;

use std::cell::Cell;
use std::ffi::OsString;
use std::fmt;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use clap::{Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use zoe_core::crypt::WrappingKey;
use zoe_core::{Clock, Options, Store, SystemClock, ZoeError};

pub use replay::PythonResolver;

/// A boolean option of the command line: `--NAME` is true, `--NAME=BOOL`
/// takes `true`, `false`, `yes`, `no`, `on`, `off`, `1` or `0`, and so does
/// its twin. A field takes it with the attribute `boolish = DEFAULT`.
trait Boolish {
    /// Make the option a boolean option whose value is `default` when
    /// neither the command line nor the twin gives it.
    fn boolish(self, default: bool) -> Self;
}

impl Boolish for clap::Arg {
    fn boolish(self, default: bool) -> Self {
        self.value_name("BOOL")
            .num_args(0..=1)
            .require_equals(true)
            .default_missing_value("true")
            .default_value(if default { "true" } else { "false" })
            .value_parser(clap::builder::BoolishValueParser::new())
            .action(clap::ArgAction::Set)
    }
}

/// The source of the wrapping key of an encrypted store (ADR 0065,
/// section 6). Without an option, the key comes from the environment.
#[derive(Debug, Args)]
struct KeyArgs {
    /// A file that holds the wrapping key of an encrypted store: 64
    /// hexadecimal digits or the base64 of 32 bytes. Twin:
    /// ZOE_ENCRYPTION_KEY_FILE.
    ///
    /// Without this option and --encryption-key-command, the key comes
    /// from ZOE_ENCRYPTION_KEY_FILE, ZOE_ENCRYPTION_KEY_COMMAND or
    /// ZOE_ENCRYPTION_KEY, the key text. Two of them fail the command. A
    /// plain store takes no key.
    #[arg(long, value_name = "PATH", conflicts_with = "encryption_key_command")]
    encryption_key_file: Option<PathBuf>,

    /// A command that prints the wrapping key of an encrypted store. Twin:
    /// ZOE_ENCRYPTION_KEY_COMMAND.
    ///
    /// The command splits on white space into a program and its
    /// arguments, and runs with no shell, with the standard input closed.
    /// It prints the key on its standard output. A failure, a run of more
    /// than 30 seconds or an output that is not a key fails the command.
    #[arg(long, value_name = "COMMAND")]
    encryption_key_command: Option<String>,
}

impl KeyArgs {
    /// Return the wrapping key that the options or the environment give,
    /// or `None`. A source that does not give a key fails.
    fn key(&self) -> Result<Option<WrappingKey>, Failure> {
        zoe_core::crypt::resolve(
            self.encryption_key_file.as_deref(),
            self.encryption_key_command.as_deref(),
        )
        .map_err(|error| Failure::Message(error.to_string()))
    }

    /// Return the default options of a store, with the wrapping key.
    fn options(&self) -> Result<Options, Failure> {
        Ok(Options {
            encryption_key: self.key()?,
            ..Options::default()
        })
    }
}

/// Write each row of `rows` as a line of counts of a report: two spaces,
/// the name of the row padded to `width` characters, then its value. A
/// report keeps one width for its rows, so its values form a column.
fn write_counts(
    out: &mut dyn Write,
    width: usize,
    rows: &[(&str, &dyn fmt::Display)],
) -> io::Result<()> {
    for (name, value) in rows {
        writeln!(out, "  {name:<width$}{value}")?;
    }
    Ok(())
}

/// The exit code of a command that succeeds.
pub const SUCCESS: i32 = 0;

/// The exit code of a command that fails. A conversion that does not
/// verify fails.
pub const FAILURE: i32 = 1;

/// The exit code of a usage error.
pub const USAGE: i32 = 2;

/// The command line of ZOE, the Zope Object Engine.
#[derive(Debug, Parser)]
#[command(
    name = "zoe",
    bin_name = "zoe",
    version,
    subcommand_required = true,
    arg_required_else_help = true,
    after_help = "Exit codes: 0 on success, 1 on a failure, 2 on a usage error."
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

/// The subcommands.
#[derive(Debug, Subcommand)]
enum Command {
    /// Convert a Data.fs into a store, or a store into a Data.fs.
    Convert(convert::ConvertArgs),
    /// Pack a store as of a number of days ago, or report what that pack
    /// would remove.
    Pack(pack::PackArgs),
    /// Serve stores with the ZEO 6 msgpack protocol until SIGTERM, each
    /// under its own storage name.
    Serve(Box<serve::ServeArgs>),
    /// Serve the read-only ops tools of a store to an agent, over MCP on
    /// stdin and stdout.
    Mcp(mcp::McpArgs),
    /// Print the committed transactions of a storage of zoe serve after a
    /// tid, one JSON line each, from its admin port, and follow the new
    /// ones.
    Feed(feed::FeedArgs),
    /// Call the admin port of zoe serve: drain a storage into maintenance
    /// mode or resume it, manage the named consumers of its feed, and list
    /// its clients and the locks of their voted transactions.
    Admin(admin::AdminArgs),
    /// Check the checksums, the blob files, the references and the classes
    /// of a store, or compare the dumps of a backup directory with it, and
    /// change nothing. Exit with 1 on a finding.
    Verify(verify::VerifyArgs),
    /// Walk every frame and every blob file of a store, check each checksum
    /// and each blob hash, list every fault, and change nothing. Exit with
    /// 1 on a fault.
    Scrub(scrub::ScrubArgs),
    /// Write a dump of a store into a backup directory: the full dump the
    /// first time, then the transactions after the last dump. The dumps of
    /// an encrypted store are sealed under its key.
    Backup(backup::BackupArgs),
    /// Rebuild a store from the dumps of a backup directory.
    Restore(restore::RestoreArgs),
    /// Write the current records of one class, with the attributes that
    /// --attribute names, as a Parquet file. Exit with 1 when a record of
    /// the class does not decode.
    Export(export::ExportArgs),
    /// Make a fork of a store: a new store that reads the base as of a tid
    /// and writes only in its own folder. Print the fork tid.
    Fork(fork::ForkArgs),
    /// Move a store that no process holds to the format of this build:
    /// ZOE format 6, 5, 4 or 3 to ZOE format 7. A store of ZOE format 7
    /// stays as it is.
    Migrate(migrate::MigrateArgs),
    /// Give a store that no process holds, and its blob directory, a new
    /// identity. Run it on a copy of the folder of a store: the copy has the
    /// identity of the original.
    NewIdentity(new_identity::NewIdentityArgs),
    /// The tools of the catalogs of a store: rebuild-text rebuilds the
    /// text index of each registered catalog from the deltas,
    /// rebuild-vectors embeds the live texts of each catalog with retrieval
    /// again, or makes its vector indexes again.
    Catalog(catalog::CatalogArgs),
    /// Rename classes in the current records of a store, from a map of old
    /// and new class names, without Python. Exit with 1 when the rename
    /// cannot change a record that names an old class.
    RenameClass(rename_class::RenameClassArgs),
    /// Wrap the data key of an encrypted store under a new wrapping key.
    /// No frame changes.
    Rekey(rekey::RekeyArgs),
    /// Raise a recorded conflict again on a fork of a store, or replay a
    /// committed transaction there, and print what the vote does. Exit
    /// with 1 when the replay does not raise the recorded conflict.
    Replay(replay::ReplayArgs),
}

impl Command {
    /// Return the name of the subcommand.
    fn name(&self) -> &'static str {
        match self {
            Self::Convert(_) => "convert",
            Self::Pack(_) => "pack",
            Self::Serve(_) => "serve",
            Self::Mcp(_) => "mcp",
            Self::Feed(_) => "feed",
            Self::Admin(_) => "admin",
            Self::Verify(_) => "verify",
            Self::Scrub(_) => "scrub",
            Self::Backup(_) => "backup",
            Self::Restore(_) => "restore",
            Self::Export(_) => "export",
            Self::Fork(_) => "fork",
            Self::Migrate(_) => "migrate",
            Self::NewIdentity(_) => "new-identity",
            Self::Catalog(_) => "catalog",
            Self::RenameClass(_) => "rename-class",
            Self::Rekey(_) => "rekey",
            Self::Replay(_) => "replay",
        }
    }
}

thread_local! {
    /// The name of the subcommand that runs on this thread. The line of a
    /// repair starts with it, as a failure does.
    static COMMAND: Cell<&'static str> = const { Cell::new("") };
}

/// Why a subcommand failed. The command writes it to stderr and exits with
/// [`FAILURE`].
#[derive(Debug)]
enum Failure {
    /// The work failed, or a conversion does not verify.
    Message(String),
    /// The command cannot write its report.
    Report(io::Error),
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(message) => f.write_str(message),
            Self::Report(error) => write!(f, "cannot write the report: {error}"),
        }
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Report(error)
    }
}

impl From<zoe_convert::Error> for Failure {
    fn from(error: zoe_convert::Error) -> Self {
        Self::Message(error.to_string())
    }
}

/// Return the failure of the store in `path`.
fn store_failure(path: &Path, error: ZoeError) -> Failure {
    Failure::Message(format!("{}: {error}", path.display()))
}

/// Open the existing store in `path` read-only, with `options`, for a
/// command that only reads the store.
///
/// The open repairs a store that a writer left open (ADR 0032), and writes
/// one line to stderr that says so. On a store that was closed cleanly, it
/// changes no byte and creates nothing. A store whose repair fails gives
/// the failure, which says that the store was not closed cleanly and gives
/// the error of the system.
fn open_read_only(path: &Path, options: Options) -> Result<Store, Failure> {
    open_repairing(path, options).map_err(|e| store_failure(path, e))
}

/// Open the existing store in `path` read-only, with `options`, as
/// `open_read_only` does, and give the error of the store.
fn open_repairing(path: &Path, options: Options) -> Result<Store, ZoeError> {
    let store = Store::open_read_only_repairing(path, options)?;
    if store.repaired() {
        let mut stderr = io::stderr().lock();
        let _ = writeln!(stderr, "{}", repair_line(path));
        let _ = stderr.flush();
    }
    Ok(store)
}

/// Return the line of a repair of the store in `path`, for the subcommand
/// that runs on this thread.
fn repair_line(path: &Path) -> String {
    format!("zoe {}: {}", COMMAND.get(), Store::repair_message(path))
}

/// Open the store in `path` read-only, with `options`, for a command that
/// reads the blob files, as `open_read_only` does. The blob files are in
/// `Options::blob_dir`, or in `blobs` in `path` when it is `None`.
///
/// A store with blob records whose blob directory has no layout file, or
/// is the one of another store, fails: that directory is not the one of the
/// store (ADR 0027). The message names the blob directory and `--blob-dir`.
fn open_with_blobs(path: &Path, options: Options) -> Result<Store, Failure> {
    let store = open_read_only(path, options)?;
    store
        .check_blob_dir()
        .map_err(|e| blob_dir_failure(path, e))?;
    Ok(store)
}

/// Return the failure of the store in `path`, for a command that takes
/// `--blob-dir`. The messages of `MissingBlobDir` and `ForeignBlobDir` name
/// the blob directory and `--blob-dir`.
fn blob_dir_failure(path: &Path, error: ZoeError) -> Failure {
    match error {
        ZoeError::MissingBlobDir { path: blobs } => Failure::Message(format!(
            "{}: {}",
            path.display(),
            zoe_convert::missing_blob_dir(&blobs)
        )),
        ZoeError::ForeignBlobDir { path: blobs } => Failure::Message(format!(
            "{}: {}",
            path.display(),
            zoe_convert::foreign_blob_dir(&blobs)
        )),
        e => store_failure(path, e),
    }
}

/// Tell if `error` comes from a reader that closed its end of the output,
/// as `head` does.
fn closed_by_reader(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::BrokenPipe
}

/// Run the `zoe` command with `args`, the program name first, and return
/// the exit code.
///
/// The binary `zoe` calls this function. `zoe pack --days` reads the time
/// of the system clock.
pub fn main(args: Vec<OsString>) -> i32 {
    main_with(args, None)
}

/// Run the `zoe` command with `args`, as [`main`] does, with the resolver
/// of Python that `zoe replay --python` needs. The console script of the
/// wheel gives it; the binary gives `None`, and `--python` then fails.
pub fn main_with(args: Vec<OsString>, python: Option<&dyn PythonResolver>) -> i32 {
    match parse(args) {
        // Each write takes the lock of stdout. `zoe mcp` writes to stdout
        // from other threads, so the command does not hold the lock.
        Ok(cli) => run_with(&cli, &SystemClock, &mut io::stdout(), python),
        Err(error) => usage(&error),
    }
}

/// Parse `args`, the program name first. `zoe serve` also takes options
/// and stores from its configuration file.
fn parse(args: Vec<OsString>) -> Result<Cli, clap::Error> {
    let mut command = Cli::command();
    let matches = command.try_get_matches_from_mut(&args)?;
    let cli = Cli::from_arg_matches(&matches).map_err(|error| error.format(&mut command))?;
    let checked = match &cli.command {
        Command::Catalog(options) => {
            catalog::check(options).map_err(|message| ("catalog", message))
        }
        Command::Export(options) => export::check(options).map_err(|message| ("export", message)),
        Command::Pack(options) => pack::check(options).map_err(|message| ("pack", message)),
        _ => Ok(()),
    };
    if let Err((name, message)) = checked {
        return Err(match command.find_subcommand_mut(name) {
            Some(subcommand) => subcommand.error(clap::error::ErrorKind::ValueValidation, message),
            None => command.error(clap::error::ErrorKind::ValueValidation, message),
        });
    }
    if let Command::Replay(options) = &cli.command {
        replay::check(options).map_err(|message| {
            let subcommand = command.find_subcommand_mut("replay");
            match subcommand {
                Some(subcommand) => {
                    subcommand.error(clap::error::ErrorKind::ArgumentConflict, message)
                }
                None => command.error(clap::error::ErrorKind::ArgumentConflict, message),
            }
        })?;
    }
    serve::configure(cli, &matches, args)
}

/// Write the help, the version or the usage error of `error`, and return
/// the exit code.
fn usage(error: &clap::Error) -> i32 {
    // clap writes the help and the version to stdout, and a usage error to
    // stderr.
    let code = if error.use_stderr() { USAGE } else { SUCCESS };
    let printed = error.print().and_then(|()| {
        io::stdout().flush()?;
        io::stderr().flush()
    });
    match printed {
        Err(error) if !closed_by_reader(&error) => FAILURE,
        _ => code,
    }
}

/// Run the subcommand of `cli` with the time of `clock`. Write the report
/// to `out` and a failure to stderr. Return the exit code.
#[cfg(test)]
fn run(cli: &Cli, clock: &dyn Clock, out: &mut dyn Write) -> i32 {
    run_with(cli, clock, out, None)
}

/// Run the subcommand of `cli` with the time of `clock` and the resolver
/// of Python `python` of `zoe replay --python`. Write the report to `out`
/// and a failure to stderr. Return the exit code.
fn run_with(
    cli: &Cli,
    clock: &dyn Clock,
    out: &mut dyn Write,
    python: Option<&dyn PythonResolver>,
) -> i32 {
    let name = cli.command.name();
    COMMAND.set(name);
    let result = match &cli.command {
        Command::Convert(args) => convert::run(args, out),
        Command::Pack(args) => pack::run(args, clock, out),
        Command::Serve(args) => serve::run(args, out),
        Command::Mcp(args) => mcp::run(args),
        Command::Feed(args) => feed::run(args, out),
        Command::Admin(args) => admin::run(args, out),
        Command::Verify(args) => verify::run(args, out),
        Command::Scrub(args) => scrub::run(args, out),
        Command::Backup(args) => backup::run(args, out),
        Command::Restore(args) => restore::run(args, out),
        Command::Export(args) => export::run(args, out),
        Command::Fork(args) => fork::run(args, out),
        Command::Migrate(args) => migrate::run(args, out),
        Command::NewIdentity(args) => new_identity::run(args, out),
        Command::Catalog(args) => catalog::run(args, out),
        Command::RenameClass(args) => rename_class::run(args, out),
        Command::Rekey(args) => rekey::run(args, out),
        Command::Replay(args) => replay::run(args, python, out),
    };
    // The console script runs this code in the Python process. Nothing
    // flushes stdout there when the process ends, so flush it here.
    let flushed = out.flush().map_err(Failure::from);
    match result.and(flushed) {
        Ok(()) => SUCCESS,
        // The work is done when the report goes out. So a reader that
        // stops reading does not fail the command.
        Err(Failure::Report(error)) if closed_by_reader(&error) => SUCCESS,
        Err(failure) => {
            let mut stderr = io::stderr().lock();
            let _ = writeln!(stderr, "zoe {name}: {failure}");
            let _ = stderr.flush();
            FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use clap::CommandFactory;
    use zoe_core::{Oid, Store, Tid, timestamp};

    use super::*;

    /// A clock that always gives the same time.
    struct Fixed(SystemTime);

    impl Clock for Fixed {
        fn now(&self) -> SystemTime {
            self.0
        }
    }

    /// The time `days` days after a fixed start.
    fn day(days: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_700_000_000 + days * 86_400)
    }

    /// A root record with the title `title`.
    fn root(title: u8) -> Vec<u8> {
        let mut p = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.".to_vec();
        p.extend_from_slice(b"\x80\x03}X\x05\x00\x00\x00titleX\x01\x00\x00\x00");
        p.push(title);
        p.extend_from_slice(b"s.");
        p
    }

    /// A store in a new directory, with a revision of the root at each of
    /// `tids`.
    fn store_with_roots(name: &str, tids: &[Tid]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("zoe-cli-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Store::open(&dir).unwrap();
        for (title, &tid) in (b'a'..).zip(tids) {
            let mut txn = store.tpc_begin_restore(tid, b"", b"", b"").unwrap();
            txn.restore(Oid(0), Some(&root(title))).unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
        dir
    }

    #[test]
    fn the_command_is_valid() {
        Cli::command().debug_assert();
    }

    /// Run `zoe migrate` on `dir`. Return the exit code and the report.
    fn migrate(dir: &Path) -> (i32, String) {
        let cli = Cli::try_parse_from(["zoe", "migrate", dir.to_str().unwrap()]).unwrap();
        let mut out = Vec::new();
        let code = run(&cli, &Fixed(day(0)), &mut out);
        (code, String::from_utf8(out).unwrap())
    }

    #[test]
    fn migrate_moves_a_store_of_format_3_and_changes_nothing_on_format_4() {
        let dir = store_with_roots("migrate", &[Tid(10)]);
        {
            let store = Store::open(&dir).unwrap();
            zoe_core::testing::write_previous_format(&store).unwrap();
        }
        assert!(Store::open(&dir).is_err());
        let (code, report) = migrate(&dir);
        assert_eq!(code, SUCCESS, "{report}");
        assert!(report.contains("Moved"), "{report}");
        let (code, report) = migrate(&dir);
        assert_eq!(code, SUCCESS, "{report}");
        assert!(report.contains("already"), "{report}");
        let store = Store::open(&dir).unwrap();
        assert_eq!(store.load(Oid(0)).unwrap().1, Tid(10));
        // Another format exits with 1 and keeps its name.
        zoe_core::testing::write_meta(&store, "format", b"ZOE format 2").unwrap();
        drop(store);
        assert_eq!(migrate(&dir).0, FAILURE);
        assert_eq!(migrate(&dir).0, FAILURE);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_line_of_a_repair_names_the_command_and_the_store() {
        COMMAND.set("verify");
        assert_eq!(
            repair_line(Path::new("/srv/store")),
            "zoe verify: /srv/store: the store was not closed cleanly: repaired the store"
        );
    }

    #[test]
    fn a_wrong_blob_directory_names_the_option() {
        let blobs = PathBuf::from("elsewhere");
        let error = ZoeError::MissingBlobDir { path: blobs };
        let Failure::Message(message) = blob_dir_failure(Path::new("store"), error) else {
            panic!("not a message");
        };
        assert!(message.starts_with("store: "), "{message}");
        assert!(message.contains(" elsewhere "), "{message}");
        assert!(message.contains("--blob-dir (ZOE_BLOB_DIR)"), "{message}");

        let other = blob_dir_failure(Path::new("store"), ZoeError::ReadOnly);
        assert!(matches!(other, Failure::Message(m) if !m.contains("--blob-dir")));
    }

    #[test]
    fn the_blob_directory_of_another_store_names_the_option() {
        let blobs = PathBuf::from("elsewhere");
        let error = ZoeError::ForeignBlobDir { path: blobs };
        let Failure::Message(message) = blob_dir_failure(Path::new("store"), error) else {
            panic!("not a message");
        };
        assert!(message.starts_with("store: "), "{message}");
        assert!(message.contains(" elsewhere "), "{message}");
        assert!(message.contains("another store"), "{message}");
        assert!(message.contains("--blob-dir (ZOE_BLOB_DIR)"), "{message}");
    }

    #[test]
    fn the_help_of_the_dump_options_names_their_twins() {
        let expected: [(&str, &[&str]); 3] = [
            ("backup", &["ZOE_PATH", "ZOE_TO"]),
            ("restore", &["ZOE_FROM", "ZOE_PATH"]),
            ("verify", &["ZOE_PATH", "ZOE_BACKUP", "ZOE_SCRATCH"]),
        ];
        let mut command = Cli::command();
        for (name, twins) in expected {
            let subcommand = command.find_subcommand_mut(name).unwrap();
            let help = subcommand.render_long_help().to_string();
            for twin in twins {
                assert!(help.contains(twin), "{name}: no {twin} in:\n{help}");
            }
        }
    }

    #[test]
    fn pack_counts_the_days_back_from_the_clock() {
        let tids = [0, 1, 5].map(|days| timestamp(day(days)));
        let dir = store_with_roots("pack-clock", &tids);
        let clock = Fixed(day(10));
        let pack = |days: &str| {
            let path = dir.to_str().unwrap();
            let args = ["zoe", "pack", "--path", path, "--days", days];
            let cli = Cli::try_parse_from(args).unwrap();
            let mut out = Vec::new();
            let code = run(&cli, &clock, &mut out);
            (code, String::from_utf8(out).unwrap())
        };
        let kept = |tid: Tid| {
            let store = Store::open(&dir).unwrap();
            store.load_serial(Oid(0), tid).is_ok()
        };

        // As of day 0, the first revision is the newest one, so it stays.
        let (code, report) = pack("10");
        assert_eq!(code, SUCCESS, "{report}");
        assert!(tids.into_iter().all(kept), "{report}");
        let at = format!("{:#018x}", tids[0].0);
        assert!(report.contains(&at), "{at} is not in:\n{report}");

        // As of day 2, the revision of day 1 is the newest one.
        let (code, report) = pack("8");
        assert_eq!(code, SUCCESS, "{report}");
        assert!(!kept(tids[0]), "{report}");
        assert!(kept(tids[1]) && kept(tids[2]), "{report}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_dry_run_repairs_a_store_that_a_writer_left_open() {
        let tid = timestamp(day(1));
        let dir = store_with_roots("dry-run-repair", &[tid]);
        // A copy of the database of an open store is what a crash leaves.
        let copy = dir.with_extension("copy");
        let _ = std::fs::remove_dir_all(&copy);
        std::fs::create_dir_all(&copy).unwrap();
        let store = Store::open(&dir).unwrap();
        std::fs::copy(dir.join("zoe.redb"), copy.join("zoe.redb")).unwrap();
        drop(store);
        let strict = Store::open_read_only(&copy);
        assert!(matches!(strict, Err(ZoeError::NotClosedCleanly)));

        let path = copy.to_str().unwrap();
        let args = ["zoe", "pack", "--path", path, "--days", "0", "--dry-run"];
        let cli = Cli::try_parse_from(args).unwrap();
        let mut out = Vec::new();
        assert_eq!(run(&cli, &Fixed(day(2)), &mut out), SUCCESS);

        let store = Store::open_read_only(&copy).unwrap();
        assert_eq!(store.last_transaction(), tid);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&copy);
    }
}
