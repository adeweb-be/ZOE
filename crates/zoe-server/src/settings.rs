//! The settings of a store of `zoe serve`: one table for the command line,
//! the configuration file and `serve::ServeOptions`.
//!
//! `StoreSettings::set` gives the name, the parser and the range of each
//! key, and `StoreSettings::options` the `Options` of the core. The module
//! compiles without the feature `serve`.

use std::time::Duration;

use clap::builder::{BoolishValueParser, TypedValueParser};
use zoe_core::{Compression, MAX_PACK_PAUSE, Options};

use crate::defaults;

/// The keys that a `[storages.NAME]` table takes too, each with the values
/// that it takes there.
pub const TABLE_KEYS: [(&str, &str); 6] = [
    ("pack-gc", "true or false"),
    ("quota", "a number of bytes"),
    ("outbox-max-age", "a number of seconds"),
    ("pack-retention", "an integer of days, 0 or more"),
    ("pack-step", "an integer of rows, 1 or more"),
    ("pack-pause", "an integer of milliseconds, 0 to 1000"),
];

/// The settings of a server for its stores, or those of one store. Each
/// field holds the key of its name, or `None` when the key is not given.
/// The sizes are in bytes, `pack_retention` in days, `pack_step` in rows.
/// The help of `zoe serve` says what each key does.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoreSettings {
    pub(crate) lock_timeout: Option<Duration>,
    pub(crate) cache_size: Option<usize>,
    pub(crate) compression: Option<Compression>,
    pub(crate) max_record_size: Option<u64>,
    pub(crate) max_transaction_size: Option<u64>,
    pub(crate) max_blob_size: Option<u64>,
    pub(crate) staging_memory: Option<usize>,
    pub(crate) lock_warn: Option<Duration>,
    pub(crate) transaction_warn: Option<Duration>,
    pub(crate) pack_gc: Option<bool>,
    pub(crate) quota: Option<u64>,
    pub(crate) outbox_max_age: Option<Duration>,
    pub(crate) pack_retention: Option<u64>,
    pub(crate) pack_step: Option<u64>,
    pub(crate) pack_pause: Option<Duration>,
}

impl StoreSettings {
    /// Read `text`, the value of the key `key`, with the syntax and the
    /// range of the key. The error names the key.
    pub fn set(&mut self, key: &str, text: &str) -> Result<(), String> {
        self.read(key, text)
            .map_err(|error| format!("{key}: {error}"))
    }

    /// Read a value as `set` does, with an error that does not name the
    /// key: clap names the option.
    pub(crate) fn read(&mut self, key: &str, text: &str) -> Result<(), String> {
        match key {
            "lock-timeout" => self.lock_timeout = Some(whole_seconds(text)?),
            "cache-size" => self.cache_size = Some(byte_size(text)?),
            "compression" => self.compression = Some(text.parse()?),
            "max-record-size" => self.max_record_size = Some(size_limit(text)?),
            "max-transaction-size" => self.max_transaction_size = Some(size_limit(text)?),
            "max-blob-size" => self.max_blob_size = Some(size_limit(text)?),
            "staging-memory" => self.staging_memory = Some(byte_size(text)?),
            "lock-warn" => self.lock_warn = Some(whole_seconds(text)?),
            "transaction-warn" => self.transaction_warn = Some(whole_seconds(text)?),
            // The parser that `boolish` gives to an option.
            "pack-gc" => {
                let flag =
                    BoolishValueParser::new().parse_ref(&<_>::default(), None, text.as_ref());
                self.pack_gc = Some(flag.map_err(|_| "value was not a boolean")?);
            }
            "quota" => self.quota = Some(size_limit(text)?),
            "outbox-max-age" => self.outbox_max_age = Some(whole_seconds(text)?),
            "pack-retention" => self.pack_retention = Some(number(text, 0, u64::MAX)?),
            "pack-step" => self.pack_step = Some(number(text, 1, u64::MAX)?),
            "pack-pause" => {
                let pause = number(text, 0, MAX_PACK_PAUSE.as_secs() * 1_000)?;
                self.pack_pause = Some(Duration::from_millis(pause));
            }
            _ => return Err("not a key of a store".to_owned()),
        }
        Ok(())
    }

    /// The options of a store with the settings `own`, in a server with the
    /// settings `self`. A value of `own` wins, but a pack collects garbage
    /// only when neither says false, and only `own` gives a quota. A key
    /// that is not given takes the default of the core, but `compression`
    /// takes the one of the server.
    pub fn options(&self, own: &Self) -> Options {
        fn pick<T>(own: Option<T>, server: Option<T>, core: T) -> T {
            own.or(server).unwrap_or(core)
        }
        let core = Options::default();
        let step = pick(own.pack_step, self.pack_step, core.pack_step as u64);
        Options {
            lock_timeout: self.lock_timeout.unwrap_or(core.lock_timeout),
            cache_size: self.cache_size,
            compression: self.compression.unwrap_or(defaults::COMPRESSION),
            max_record_size: self.max_record_size,
            max_transaction_size: self.max_transaction_size,
            max_blob_size: self.max_blob_size,
            staging_memory: self.staging_memory.unwrap_or(core.staging_memory),
            lock_warn: self.lock_warn,
            transaction_warn: self.transaction_warn,
            pack_gc: self.pack_gc != Some(false) && own.pack_gc != Some(false),
            quota: own.quota,
            outbox_max_age: pick(own.outbox_max_age, self.outbox_max_age, core.outbox_max_age),
            pack_retention: pick(own.pack_retention, self.pack_retention, core.pack_retention),
            pack_step: usize::try_from(step).unwrap_or(usize::MAX),
            pack_pause: pick(own.pack_pause, self.pack_pause, core.pack_pause),
            ..core
        }
    }
}

/// Read a whole number, `min` to `max`, with the error texts of a range of
/// clap.
fn number(text: &str, min: u64, max: u64) -> Result<u64, String> {
    let number = text.parse::<u64>().map_err(|error| error.to_string())?;
    let end = if max == u64::MAX { "" } else { "=" };
    (min..=max)
        .contains(&number)
        .then_some(number)
        .ok_or_else(|| format!("{number} is not in {min}..{end}{max}"))
}

/// Parse a time in whole seconds, as ZConfig's `time-interval` does: a
/// whole number, 0 or more, with the suffix `s`, `m`, `h` or `d` in any
/// case, or none for seconds.
pub(crate) fn whole_seconds(value: &str) -> Result<Duration, String> {
    let text = value.trim().to_ascii_lowercase();
    let (number, unit) = match text.as_bytes().last() {
        Some(b's') => (&text[..text.len() - 1], 1),
        Some(b'm') => (&text[..text.len() - 1], 60),
        Some(b'h') => (&text[..text.len() - 1], 3_600),
        Some(b'd') => (&text[..text.len() - 1], 86_400),
        _ => (text.as_str(), 1),
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .map(Duration::from_secs)
        .ok_or_else(|| format!("{value} is not a whole number of seconds, 0 or more"))
}

/// Read a size limit or a quota of a store: a byte size of `byte_size`, 1
/// or more.
pub(crate) fn size_limit(value: &str) -> Result<u64, String> {
    u64::try_from(byte_size(value)?)
        .ok()
        .filter(|&bytes| bytes > 0)
        .ok_or_else(|| "a size limit is 1 byte or more".to_owned())
}

/// Parse a size in bytes, as ZConfig's `byte-size` does: a whole number,
/// 0 or more, with the suffix `KB`, `MB` or `GB` in any case, or none for
/// bytes. A suffix is a power of 1024.
pub(crate) fn byte_size(value: &str) -> Result<usize, String> {
    let text = value.trim().to_ascii_lowercase();
    let (number, unit) = match text.len().checked_sub(2).map(|n| text.split_at(n)) {
        Some((number, "kb")) => (number, 1 << 10),
        Some((number, "mb")) => (number, 1 << 20),
        Some((number, "gb")) => (number, 1 << 30),
        _ => (text.as_str(), 1),
    };
    number
        .trim_end()
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .ok_or_else(|| format!("{value} is not a whole number of bytes, 0 or more"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_key_takes_its_default_back_and_names_itself_in_an_error() {
        let step = defaults::PACK_STEP.to_string();
        // The key, its default, another value, and a value that it refuses.
        let keys = [
            ("lock-timeout", Some("10"), "1m", "-1"),
            ("cache-size", None, "16MB", "-1"),
            ("compression", Some("zstd:1"), "zstd:7", "lz4"),
            ("max-record-size", None, "1", "0"),
            ("max-transaction-size", None, "1KB", "0"),
            ("max-blob-size", None, "1GB", "0"),
            ("staging-memory", Some("16MB"), "0", "lots"),
            ("lock-warn", None, "5", "5x"),
            ("transaction-warn", None, "5s", "1.5"),
            ("pack-gc", Some("true"), "false", "2"),
            ("quota", None, "10GB", "0"),
            ("outbox-max-age", Some(defaults::OUTBOX_MAX_AGE), "0", "-1"),
            ("pack-retention", Some("0"), "7", "-1"),
            ("pack-step", Some(&step), "18446744073709551615", "0"),
            ("pack-pause", Some(defaults::PACK_PAUSE), "1000", "1001"),
        ];
        let none = StoreSettings::default();
        let mut all = StoreSettings::default();
        // The defaults of a server are those of the core, but for the
        // compression.
        let server = Options {
            compression: Compression::Zstd { level: 1 },
            ..Options::default()
        };
        assert_eq!(none.options(&none), server);
        for (key, default, value, refused) in keys {
            if let Some(text) = default {
                let mut settings = StoreSettings::default();
                settings.set(key, text).unwrap();
                for options in [settings.options(&none), none.options(&settings)] {
                    assert_eq!(options, server, "{key}");
                }
            }
            all.set(key, value).unwrap();
            let before = all.clone();
            let error = all.set(key, refused).unwrap_err();
            assert!(error.starts_with(&format!("{key}: ")), "{error}");
            assert_eq!(all, before, "{key}");
        }
        // The list holds each field, and each key of a table.
        assert!(!format!("{all:?}").contains("None"), "{all:?}");
        for (key, _) in TABLE_KEYS {
            assert!(keys.iter().any(|row| row.0 == key), "{key}");
        }
        let error = all.set("path", "store").unwrap_err();
        assert_eq!(error, "path: not a key of a store");
    }

    #[test]
    fn a_number_is_refused_with_the_text_of_a_range_of_clap() {
        for (key, text, error) in [
            ("pack-step", "0", "0 is not in 1..18446744073709551615"),
            ("pack-pause", "1001", "1001 is not in 0..=1000"),
            ("pack-retention", "a week", "invalid digit found in string"),
        ] {
            let read = StoreSettings::default().read(key, text);
            assert_eq!(read, Err(error.to_owned()), "{key}");
        }
    }

    #[test]
    fn a_value_of_the_store_wins_and_only_the_store_gives_a_quota() {
        let settings = |pairs: &[(&str, &str)]| {
            let mut settings = StoreSettings::default();
            for (key, text) in pairs {
                settings.set(key, text).unwrap();
            }
            settings
        };
        let server = settings(&[("pack-step", "5"), ("pack-pause", "7"), ("quota", "1")]);
        let options = server.options(&settings(&[("pack-step", "6")]));
        assert_eq!(options.pack_step, 6);
        assert_eq!(options.pack_pause, Duration::from_millis(7));
        assert_eq!(options.quota, None);
        let options = server.options(&settings(&[("quota", "2")]));
        assert_eq!((options.pack_step, options.quota), (5, Some(2)));
    }
}
