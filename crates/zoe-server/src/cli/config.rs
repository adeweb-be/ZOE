//! The configuration file of `zoe serve`, a TOML file that `--config`
//! (`ZOE_CONFIG`) names.
//!
//! The top-level keys are the options of `zoe serve` without `--`, except
//! `config` and `storage`. A key takes a string, an integer or a boolean,
//! with the syntax of its option. Each `[storages.NAME]` table adds a store
//! that the server serves under the storage name NAME. Its keys are `path`,
//! which is necessary, `blob-dir`, `read-only`, `pack-gc`, `quota`,
//! `outbox-max-age`, `pack-retention`, `pack-step`, `pack-pause`,
//! `encryption-key-file`, `encryption-key-command`, the `embed-*` keys
//! and the `vector-*` keys.
//! The key `quota` takes a string or an integer with the syntax of `--quota`, the key
//! `outbox-max-age` with the syntax of `--outbox-max-age`, the key
//! `pack-retention` an integer of days of 0 or more, the key `pack-step` an
//! integer of rows of 1 or more, and the key `pack-pause` an integer of
//! milliseconds of 0 or more. A table names one source of the key of its
//! store at most. The `embed-*` keys of a table give the embedding provider
//! of its store, with the syntax of their options; a table inherits none of
//! the top-level `embed-*` keys, which give the provider of the store of
//! `--path` only. The `vector-*` keys of a table give the vector index of
//! its store, with the same rule.
//! The table
//! `[structural-merge-classes]` gives the mode of classes of tier 1, as
//! `"BTrees.IOBTree.IOBucket" = "shadow"`.
//!
//! An option on the command line or in its twin wins over the file. So the
//! file gives only the options that neither of them gives. The stores of
//! the file add to the stores of `--path` and `--storage`.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use clap::parser::ValueSource;
use clap::{ArgMatches, Command};
use toml::{Table, Value};

use super::serve::{Storage, size_limit, whole_seconds};
use crate::defaults;

/// The top-level key of the stores.
const STORAGES: &str = "storages";

/// The top-level table of the modes of the classes of tier 1, whose pairs
/// become `--structural-merge-class` options.
const MERGE_CLASSES: &str = "structural-merge-classes";

/// The options of `zoe serve` that are not keys of the file. The
/// `[storages.NAME]` tables take the place of `--storage`, and the table
/// `[structural-merge-classes]` the place of `--structural-merge-class`.
const NOT_KEYS: [&str; 4] = ["config", "storage", "structural_merge_class", "help"];

/// What the configuration file adds to the command line.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Config {
    /// The options that neither the command line nor the twins give, each
    /// as `--KEY=VALUE`.
    pub(super) args: Vec<OsString>,
    /// The stores of the `[storages.NAME]` tables, in the order of their
    /// names.
    pub(super) storages: Vec<Storage>,
}

/// Return the options of the table `[structural-merge-classes]`: one
/// `--structural-merge-class=CLASS=MODE` for each key, in the order of the
/// keys.
fn merge_classes(value: &Value) -> Result<Vec<OsString>, String> {
    let Value::Table(table) = value else {
        return Err(format!("{MERGE_CLASSES} is a table of CLASS = MODE"));
    };
    table
        .iter()
        .map(|(class, mode)| match mode {
            Value::String(mode) => {
                let pair = format!("{class}={mode}");
                zoe_core::merge::class_mode(&pair)
                    .map(|_| format!("--structural-merge-class={pair}").into())
                    .map_err(|error| format!("{MERGE_CLASSES}: {error}"))
            }
            _ => Err(format!("{MERGE_CLASSES}.{class} takes on, shadow or off")),
        })
        .collect()
}

/// Read the configuration file `path` of the command `serve`. `matches`
/// are the arguments of the command line and of the twins.
pub(super) fn read(path: &Path, serve: &Command, matches: &ArgMatches) -> Result<Config, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("the configuration file {}: {error}", path.display()))?;
    parse(&text, serve, matches)
        .map_err(|error| format!("the configuration file {}: {error}", path.display()))
}

/// Parse the text of a configuration file.
fn parse(text: &str, serve: &Command, matches: &ArgMatches) -> Result<Config, String> {
    let table: Table = text
        .parse()
        .map_err(|error: toml::de::Error| error.to_string())?;
    let mut config = Config::default();
    for (key, value) in &table {
        if key == STORAGES {
            config.storages = storages(value)?;
            continue;
        }
        if key == MERGE_CLASSES {
            let given = matches.value_source("structural_merge_class");
            let classes = merge_classes(value)?;
            if !matches!(
                given,
                Some(ValueSource::CommandLine | ValueSource::EnvVariable)
            ) {
                config.args.extend(classes);
            }
            continue;
        }
        let arg = serve
            .get_arguments()
            .filter(|arg| !NOT_KEYS.contains(&arg.get_id().as_str()))
            .find(|arg| arg.get_long() == Some(key.as_str()))
            .ok_or_else(|| format!("{key} is not a key of the file"))?;
        let value = match value {
            Value::String(text) => text.clone(),
            Value::Integer(n) => n.to_string(),
            Value::Boolean(flag) => flag.to_string(),
            _ => return Err(format!("{key} takes a string, an integer or a boolean")),
        };
        let given = matches.value_source(arg.get_id().as_str());
        if !matches!(
            given,
            Some(ValueSource::CommandLine | ValueSource::EnvVariable)
        ) {
            config.args.push(format!("--{key}={value}").into());
        }
    }
    Ok(config)
}

/// Return the stores of the `[storages.NAME]` tables.
fn storages(value: &Value) -> Result<Vec<Storage>, String> {
    let tables = value
        .as_table()
        .ok_or_else(|| format!("{STORAGES} takes a [{STORAGES}.NAME] table for each store"))?;
    tables
        .iter()
        .map(|(name, value)| storage(name, value))
        .collect()
}

/// Return the store of the table `[storages.NAME]`.
fn storage(name: &str, value: &Value) -> Result<Storage, String> {
    let table = value
        .as_table()
        .ok_or_else(|| format!("{STORAGES}.{name} is not a table"))?;
    if name.is_empty() {
        return Err(format!("a table of {STORAGES} has an empty name"));
    }
    let mut path = None;
    let mut blob_dir = None;
    let mut read_only = None;
    let mut pack_gc = None;
    let mut quota = None;
    let mut key_file = None;
    let mut key_command = None;
    let mut outbox_max_age = None;
    let mut pack_retention = None;
    let mut pack_step = None;
    let mut pack_pause = None;
    let mut embedding = zoe_vectors::Settings::default();
    let mut vectors = zoe_vectors::index::IndexKeys::default();
    let mut qdrant = crate::qdrant::QdrantKeys::default();
    for (key, value) in table {
        let boolean = || {
            value
                .as_bool()
                .ok_or_else(|| format!("{STORAGES}.{name}.{key} takes true or false"))
        };
        match key.as_str() {
            "path" => path = Some(path_of(name, key, value)?),
            "blob-dir" => blob_dir = Some(path_of(name, key, value)?),
            "read-only" => read_only = Some(boolean()?),
            "pack-gc" => pack_gc = Some(boolean()?),
            "quota" => quota = Some(bytes(name, key, value)?),
            "encryption-key-file" => key_file = Some(path_of(name, key, value)?),
            "encryption-key-command" => key_command = Some(text(name, key, value)?),
            "outbox-max-age" => outbox_max_age = Some(seconds(name, key, value)?),
            "pack-retention" => {
                let days = value
                    .as_integer()
                    .and_then(|days| u64::try_from(days).ok())
                    .ok_or_else(|| {
                        format!("{STORAGES}.{name}.{key} takes an integer of days, 0 or more")
                    })?;
                pack_retention = Some(days);
            }
            "pack-step" => {
                let rows = value
                    .as_integer()
                    .and_then(|rows| u64::try_from(rows).ok())
                    .filter(|&rows| rows > 0)
                    .ok_or_else(|| {
                        format!("{STORAGES}.{name}.{key} takes an integer of rows, 1 or more")
                    })?;
                pack_step = Some(rows);
            }
            "pack-pause" => {
                let pause = value
                    .as_integer()
                    .and_then(|pause| u64::try_from(pause).ok())
                    .filter(|pause| *pause <= defaults::PACK_PAUSE_MAX)
                    .ok_or_else(|| {
                        format!(
                            "{STORAGES}.{name}.{key} takes an integer of milliseconds, \
                             0 to {}",
                            defaults::PACK_PAUSE_MAX
                        )
                    })?;
                pack_pause = Some(pause);
            }
            key if zoe_vectors::settings::KEYS.contains(&key) => {
                let text = match value {
                    Value::String(text) => text.clone(),
                    Value::Integer(n) => n.to_string(),
                    Value::Boolean(flag) => flag.to_string(),
                    _ => {
                        return Err(format!(
                            "{STORAGES}.{name}.{key} takes a string, an integer or a boolean"
                        ));
                    }
                };
                embedding
                    .set(key, &text)
                    .map_err(|error| format!("{STORAGES}.{name}.{error}"))?;
            }
            key if zoe_vectors::index::keys::KEYS.contains(&key) => {
                let text = match value {
                    Value::String(text) => text.clone(),
                    Value::Integer(n) => n.to_string(),
                    _ => {
                        return Err(format!(
                            "{STORAGES}.{name}.{key} takes a string or an integer"
                        ));
                    }
                };
                vectors
                    .set(key, &text)
                    .map_err(|error| format!("{STORAGES}.{name}.{error}"))?;
            }
            key if crate::qdrant::KEYS.contains(&key) => {
                let text = value
                    .as_str()
                    .ok_or_else(|| format!("{STORAGES}.{name}.{key} takes a string"))?;
                qdrant
                    .set(key, text)
                    .map_err(|error| format!("{STORAGES}.{name}.{error}"))?;
            }
            _ => return Err(format!("{key} is not a key of {STORAGES}.{name}")),
        }
    }
    let path = path.ok_or_else(|| format!("{STORAGES}.{name} has no path"))?;
    if key_file.is_some() && key_command.is_some() {
        return Err(format!(
            "{STORAGES}.{name} gives encryption-key-file and encryption-key-command: give one"
        ));
    }
    let defaults = Storage::new(name, path);
    Ok(Storage {
        blob_dir,
        read_only: read_only.unwrap_or(defaults.read_only),
        pack_gc: pack_gc.unwrap_or(defaults.pack_gc),
        quota,
        encryption_key_file: key_file,
        encryption_key_command: key_command,
        outbox_max_age,
        pack_retention,
        pack_step,
        pack_pause,
        embedding,
        vectors,
        qdrant,
        ..defaults
    })
}

/// Return the text that the key `key` of `[storages.NAME]` gives. It is a
/// string that is not empty.
fn text(name: &str, key: &str, value: &Value) -> Result<String, String> {
    match value.as_str() {
        Some(text) if !text.is_empty() => Ok(text.to_owned()),
        _ => Err(format!("{STORAGES}.{name}.{key} takes a string")),
    }
}

/// Return the time that the key `key` of `[storages.NAME]` gives: a string
/// or an integer with the syntax of `--outbox-max-age`.
fn seconds(name: &str, key: &str, value: &Value) -> Result<std::time::Duration, String> {
    let text = match value {
        Value::String(text) => text.clone(),
        Value::Integer(number) => number.to_string(),
        _ => return Err(format!("{STORAGES}.{name}.{key} takes a number of seconds")),
    };
    whole_seconds(&text).map_err(|error| format!("{STORAGES}.{name}.{key}: {error}"))
}

/// Return the bytes that the key `key` of `[storages.NAME]` gives: a
/// string or an integer with the syntax of a size limit, 1 or more.
fn bytes(name: &str, key: &str, value: &Value) -> Result<u64, String> {
    let text = match value {
        Value::String(text) => text.clone(),
        Value::Integer(number) => number.to_string(),
        _ => return Err(format!("{STORAGES}.{name}.{key} takes a number of bytes")),
    };
    size_limit(&text).map_err(|error| format!("{STORAGES}.{name}.{key}: {error}"))
}

/// Return the path that the key `key` of `[storages.NAME]` gives. It is a
/// string that is not empty.
fn path_of(name: &str, key: &str, value: &Value) -> Result<PathBuf, String> {
    match value.as_str() {
        Some(text) if !text.is_empty() => Ok(PathBuf::from(text)),
        _ => Err(format!("{STORAGES}.{name}.{key} takes a path")),
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::super::Cli;
    use super::*;

    /// Parse `text` as the configuration file of `zoe serve` with `args`.
    fn parse_with(text: &str, args: &[&str]) -> Result<Config, String> {
        let command = Cli::command();
        let line = ["zoe", "serve"].iter().chain(args);
        let matches = command.clone().try_get_matches_from(line).unwrap();
        let serve = command.find_subcommand("serve").unwrap();
        parse(text, serve, matches.subcommand_matches("serve").unwrap())
    }

    fn args(config: &Config) -> Vec<&str> {
        config
            .args
            .iter()
            .map(|arg| arg.to_str().unwrap())
            .collect()
    }

    #[test]
    fn the_keys_become_options_of_the_command_line() {
        let config = parse_with(
            "path = \"store\"\nlisten = \"127.0.0.1:0\"\nlock-timeout = 2\n\
             max-frame-size = 1024\n",
            &[],
        )
        .unwrap();
        assert_eq!(
            args(&config),
            [
                "--listen=127.0.0.1:0",
                "--lock-timeout=2",
                "--max-frame-size=1024",
                "--path=store"
            ]
        );
        assert!(config.storages.is_empty());
    }

    #[test]
    fn blob_dir_and_shared_blob_dir_are_keys_of_the_file() {
        let config = parse_with("blob-dir = \"b\"\nshared-blob-dir = true\n", &[]).unwrap();
        assert_eq!(args(&config), ["--blob-dir=b", "--shared-blob-dir=true"]);
        let given = ["--blob-dir", "a", "--shared-blob-dir=false"];
        let config = parse_with("blob-dir = \"b\"\nshared-blob-dir = true\n", &given).unwrap();
        assert!(config.args.is_empty());
    }

    #[test]
    fn an_option_of_the_command_line_wins_over_its_key() {
        let config = parse_with(
            "listen = \"192.0.2.1:1\"\nlock-timeout = \"2m\"\n",
            &["--listen", "127.0.0.1:0"],
        )
        .unwrap();
        assert_eq!(args(&config), ["--lock-timeout=2m"]);
    }

    #[test]
    fn the_tables_give_the_stores_in_the_order_of_their_names() {
        let config = parse_with(
            "[storages.main]\npath = \"m\"\nread-only = false\n\n\
             [storages.catalog]\npath = \"c\"\nblob-dir = \"cb\"\n",
            &[],
        )
        .unwrap();
        assert!(config.args.is_empty());
        assert_eq!(
            config.storages,
            [
                Storage {
                    name: "catalog".into(),
                    path: "c".into(),
                    blob_dir: Some("cb".into()),
                    read_only: false,
                    pack_gc: true,
                    quota: None,
                    encryption_key_file: None,
                    encryption_key_command: None,
                    outbox_max_age: None,
                    pack_retention: None,
                    pack_step: None,
                    pack_pause: None,
                    embedding: zoe_vectors::Settings::default(),
                    vectors: zoe_vectors::index::IndexKeys::default(),
                    qdrant: crate::qdrant::QdrantKeys::default(),
                },
                Storage {
                    name: "main".into(),
                    path: "m".into(),
                    blob_dir: None,
                    read_only: false,
                    pack_gc: true,
                    quota: None,
                    encryption_key_file: None,
                    encryption_key_command: None,
                    outbox_max_age: None,
                    pack_retention: None,
                    pack_step: None,
                    pack_pause: None,
                    embedding: zoe_vectors::Settings::default(),
                    vectors: zoe_vectors::index::IndexKeys::default(),
                    qdrant: crate::qdrant::QdrantKeys::default(),
                },
            ]
        );
        assert_eq!(parse_with("[storages]\n", &[]).unwrap(), Config::default());
    }

    #[test]
    fn a_table_names_one_source_of_the_key_of_its_store() {
        let config = parse_with(
            "[storages.a]\npath = \"a\"\nencryption-key-file = \"a.key\"\n\n\
             [storages.b]\npath = \"b\"\nencryption-key-command = \"print-key b\"\n",
            &[],
        )
        .unwrap();
        let sources: Vec<_> = config
            .storages
            .iter()
            .map(|storage| {
                (
                    storage.encryption_key_file.clone(),
                    storage.encryption_key_command.clone(),
                )
            })
            .collect();
        assert_eq!(
            sources,
            [
                (Some(PathBuf::from("a.key")), None),
                (None, Some("print-key b".to_owned())),
            ]
        );
        let both = "[storages.a]\npath = \"a\"\nencryption-key-file = \"a.key\"\n\
                    encryption-key-command = \"print-key\"\n";
        let error = parse_with(both, &[]).unwrap_err();
        assert!(error.contains("give one"), "{error}");
        let empty = "[storages.a]\npath = \"a\"\nencryption-key-command = \"\"\n";
        assert!(parse_with(empty, &[]).is_err());
    }

    #[test]
    fn read_only_makes_one_store_read_only() {
        let config = parse_with(
            "[storages.archive]\npath = \"a\"\nread-only = true\n\n\
             [storages.live]\npath = \"l\"\n",
            &[],
        )
        .unwrap();
        let read_only: Vec<(&str, bool)> = config
            .storages
            .iter()
            .map(|storage| (storage.name.as_str(), storage.read_only))
            .collect();
        assert_eq!(read_only, [("archive", true), ("live", false)]);
    }

    #[test]
    fn pack_gc_false_packs_one_store_without_gc() {
        let config = parse_with(
            "[storages.kept]\npath = \"k\"\npack-gc = false\n\n\
             [storages.main]\npath = \"m\"\npack-gc = true\n\n\
             [storages.other]\npath = \"o\"\n",
            &[],
        )
        .unwrap();
        let pack_gc: Vec<(&str, bool)> = config
            .storages
            .iter()
            .map(|storage| (storage.name.as_str(), storage.pack_gc))
            .collect();
        assert_eq!(pack_gc, [("kept", false), ("main", true), ("other", true)]);
    }

    #[test]
    fn pack_retention_sets_the_window_of_one_store() {
        let config = parse_with(
            "[storages.a]\npath = \"a\"\npack-retention = 7\n\n\
             [storages.b]\npath = \"b\"\n",
            &[],
        )
        .unwrap();
        let days: Vec<(&str, Option<u64>)> = config
            .storages
            .iter()
            .map(|storage| (storage.name.as_str(), storage.pack_retention))
            .collect();
        assert_eq!(days, [("a", Some(7)), ("b", None)]);
        for bad in ["-1", "\"7\"", "1.5"] {
            let text = format!("[storages.a]\npath = \"a\"\npack-retention = {bad}\n");
            let error = parse_with(&text, &[]).unwrap_err();
            assert!(
                error.contains("storages.a.pack-retention"),
                "{bad}: {error}"
            );
        }
    }

    #[test]
    fn pack_step_and_pack_pause_set_the_steps_of_one_store() {
        let config = parse_with(
            "[storages.a]\npath = \"a\"\npack-step = 500\npack-pause = 0\n\n\
             [storages.b]\npath = \"b\"\n",
            &[],
        )
        .unwrap();
        let steps: Vec<(&str, Option<u64>, Option<u64>)> = config
            .storages
            .iter()
            .map(|storage| (storage.name.as_str(), storage.pack_step, storage.pack_pause))
            .collect();
        assert_eq!(steps, [("a", Some(500), Some(0)), ("b", None, None)]);
        for (key, bad) in [
            ("pack-step", "0"),
            ("pack-step", "-1"),
            ("pack-step", "\"100\""),
            ("pack-pause", "-1"),
            ("pack-pause", "1.5"),
        ] {
            let text = format!("[storages.a]\npath = \"a\"\n{key} = {bad}\n");
            let error = parse_with(&text, &[]).unwrap_err();
            assert!(
                error.contains(&format!("storages.a.{key}")),
                "{bad}: {error}"
            );
        }
    }

    #[test]
    fn pack_pause_takes_0_to_1000_milliseconds() {
        let config = parse_with("[storages.a]\npath = \"a\"\npack-pause = 1000\n", &[]).unwrap();
        assert_eq!(config.storages[0].pack_pause, Some(1000));
        let error = parse_with("[storages.a]\npath = \"a\"\npack-pause = 1001\n", &[]);
        assert!(error.unwrap_err().contains("0 to 1000"));
        // The top-level key goes to the option, which takes the same range.
        let option = |args: &[&str]| {
            let line = ["zoe", "serve"].iter().chain(args);
            Cli::command().try_get_matches_from(line).is_ok()
        };
        assert!(option(&["--pack-pause", "0"]));
        assert!(option(&["--pack-pause", "1000"]));
        assert!(!option(&["--pack-pause", "1001"]));
        assert!(!option(&["--pack-pause", "-1"]));
        assert!(option(&["--pack-step", "1"]));
        assert!(option(&["--pack-step", "18446744073709551615"]));
        assert!(!option(&["--pack-step", "0"]));
    }

    #[test]
    fn outbox_max_age_sets_the_bound_of_the_outbox_of_one_store() {
        let config = parse_with(
            "[storages.a]\npath = \"a\"\noutbox-max-age = \"1d\"\n\n\
             [storages.b]\npath = \"b\"\noutbox-max-age = 60\n\n\
             [storages.c]\npath = \"c\"\n",
            &[],
        )
        .unwrap();
        let ages: Vec<(&str, Option<std::time::Duration>)> = config
            .storages
            .iter()
            .map(|storage| (storage.name.as_str(), storage.outbox_max_age))
            .collect();
        assert_eq!(
            ages,
            [
                ("a", Some(std::time::Duration::from_secs(86_400))),
                ("b", Some(std::time::Duration::from_secs(60))),
                ("c", None),
            ]
        );
        let error = parse_with("[storages.a]\npath = \"a\"\noutbox-max-age = true\n", &[]);
        assert!(error.unwrap_err().contains("outbox-max-age"));
    }

    #[test]
    fn quota_sets_the_quota_of_one_store() {
        let config = parse_with(
            "[storages.full]\npath = \"f\"\nquota = \"64KB\"\n\n\
             [storages.main]\npath = \"m\"\n\n\
             [storages.number]\npath = \"n\"\nquota = 4096\n",
            &[],
        )
        .unwrap();
        let quotas: Vec<_> = config
            .storages
            .iter()
            .map(|storage| (storage.name.as_str(), storage.quota))
            .collect();
        assert_eq!(
            quotas,
            [
                ("full", Some(64 << 10)),
                ("main", None),
                ("number", Some(4096))
            ]
        );
    }

    #[test]
    fn the_table_of_the_classes_gives_their_modes() {
        let text = "structural-merges = \"shadow\"\nposting-dicts = \"on\"\n\n\
                    [structural-merge-classes]\n\
                    \"BTrees.IOBTree.IOBucket\" = \"on\"\n\"BTrees.Length.Length\" = \"off\"\n";
        let config = parse_with(text, &[]).unwrap();
        assert_eq!(
            args(&config),
            [
                "--posting-dicts=on",
                "--structural-merge-class=BTrees.IOBTree.IOBucket=on",
                "--structural-merge-class=BTrees.Length.Length=off",
                "--structural-merges=shadow",
            ]
        );
        // The command line wins over the table.
        let line = ["--structural-merge-class", "BTrees.OOBTree.OOBucket=off"];
        let config = parse_with(text, &line).unwrap();
        assert!(!args(&config).iter().any(|arg| arg.contains("IOBucket")));
        for (text, error) in [
            (
                "[structural-merge-classes]\n\"IOBucket\" = \"on\"\n",
                "is not a class",
            ),
            (
                "[structural-merge-classes]\n\"A.B\" = 1\n",
                "takes on, shadow or off",
            ),
            (
                "structural-merge-class = \"A.B=on\"\n",
                "is not a key of the file",
            ),
        ] {
            let found = parse_with(text, &[]).unwrap_err();
            assert!(found.contains(error), "{text}: {found}");
        }
    }

    #[test]
    fn a_bad_file_is_refused() {
        for (text, error) in [
            ("[storages.main\n", "TOML parse error"),
            ("no-such-key = 1\n", "no-such-key is not a key of the file"),
            ("config = \"other.toml\"\n", "config is not a key"),
            ("storage = \"a=b\"\n", "storage is not a key"),
            ("help = true\n", "help is not a key"),
            ("listen = 1.5\n", "listen takes a string"),
            ("listen = [\"a\"]\n", "listen takes a string"),
            ("storages = 1\n", "storages takes a [storages.NAME] table"),
            ("[storages]\nmain = 1\n", "storages.main is not a table"),
            (
                "[storages.main]\nread-only = false\n",
                "storages.main has no path",
            ),
            ("[storages.main]\npath = \"\"\n", "storages.main.path takes"),
            ("[storages.main]\npath = 1\n", "storages.main.path takes"),
            (
                "[storages.main]\npath = \"m\"\nsize = 1\n",
                "size is not a key",
            ),
            (
                "[storages.main]\npath = \"m\"\nread-only = 1\n",
                "takes true or false",
            ),
            (
                "[storages.main]\npath = \"m\"\npack-gc = \"no\"\n",
                "storages.main.pack-gc takes true or false",
            ),
            (
                "[storages.main]\npath = \"m\"\nquota = 0\n",
                "storages.main.quota: a size limit is 1 byte or more",
            ),
            (
                "[storages.main]\npath = \"m\"\nquota = \"much\"\n",
                "storages.main.quota",
            ),
            (
                "[storages.main]\npath = \"m\"\nquota = true\n",
                "storages.main.quota takes a number of bytes",
            ),
            ("[storages.\"\"]\npath = \"m\"\n", "empty name"),
        ] {
            let found = parse_with(text, &[]).unwrap_err();
            assert!(found.contains(error), "{text:?}: {found}");
        }
    }
}
