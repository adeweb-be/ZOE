//! The backend `qdrant` of the vector indexes of `zoe serve` (ADR 0073,
//! section 5) and its keys.
//!
//! `qdrant-url`, `qdrant-api-key-file` and `qdrant-prefix` are keys of
//! `zoe serve` only: of its options, their twins and its configuration
//! file. They compile in every build, so the command line of the console
//! script reads them too. The client (`backend`) compiles only with the
//! feature `serve`, so the extension module links neither qdrant-client
//! nor tonic (ADR 0035).

use std::fs;
use std::path::{Path, PathBuf};

use zoe_vectors::index::Backend;

#[cfg(feature = "serve")]
mod backend;

#[cfg(feature = "serve")]
pub use backend::{Client, Qdrant};

/// The keys of the backend `qdrant`, in the order of ADR 0073.
pub const KEYS: [&str; 3] = ["qdrant-url", "qdrant-api-key-file", "qdrant-prefix"];

/// The most bytes of `qdrant-prefix`.
const PREFIX_BYTES: usize = 64;

/// The keys of the backend `qdrant` of one store. `None` is a key that is
/// not given.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QdrantKeys {
    /// `qdrant-url`: the gRPC address of Qdrant, `http://` or `https://`.
    pub url: Option<String>,
    /// `qdrant-api-key-file`: the file that holds the API key.
    pub api_key_file: Option<PathBuf>,
    /// `qdrant-prefix`: the prefix of the names of the collections of the
    /// store.
    pub prefix: Option<String>,
}

impl QdrantKeys {
    /// Read `text`, the value of the key `key`, with the syntax of the key:
    /// a URL with the scheme `http` or `https` and a host for
    /// `qdrant-url`; a path for `qdrant-api-key-file`; 1 to 64 ASCII
    /// letters, digits, `_` or `-` for `qdrant-prefix`. The error names the
    /// key.
    pub fn set(&mut self, key: &str, text: &str) -> Result<(), String> {
        let text = text.trim();
        match key {
            "qdrant-url" => {
                let host = text
                    .strip_prefix("http://")
                    .or_else(|| text.strip_prefix("https://"));
                if host.is_none_or(|host| host.is_empty() || host.starts_with('/')) {
                    return Err(format!(
                        "qdrant-url: {text} is not an http:// or https:// URL with a host"
                    ));
                }
                self.url = Some(text.to_owned());
            }
            "qdrant-api-key-file" => {
                if text.is_empty() {
                    return Err("qdrant-api-key-file: the path is empty".to_owned());
                }
                self.api_key_file = Some(PathBuf::from(text));
            }
            "qdrant-prefix" => {
                let valid = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'-';
                if text.is_empty() || text.len() > PREFIX_BYTES || !text.bytes().all(valid) {
                    return Err(format!(
                        "qdrant-prefix: {text} is not 1 to {PREFIX_BYTES} ASCII letters, \
                         digits, _ or -"
                    ));
                }
                self.prefix = Some(text.to_owned());
            }
            _ => return Err(format!("{key} is not a key of the backend qdrant")),
        }
        Ok(())
    }

    /// The keys that are given, in the order of `KEYS`.
    pub fn given(&self) -> Vec<&'static str> {
        let given = [
            self.url.is_some(),
            self.api_key_file.is_some(),
            self.prefix.is_some(),
        ];
        KEYS.iter()
            .zip(given)
            .filter_map(|(key, given)| given.then_some(*key))
            .collect()
    }

    /// Check the keys for the backend `backend`. `qdrant` needs
    /// `qdrant-url` and `qdrant-prefix`, which have no default; `builtin`
    /// takes none of the keys. The error names the key.
    pub fn check(&self, backend: Backend) -> Result<(), String> {
        match backend {
            Backend::Builtin => match self.given().first() {
                Some(key) => Err(format!(
                    "{key} does not apply to vector-backend builtin: it is a key of \
                     vector-backend qdrant"
                )),
                None => Ok(()),
            },
            Backend::Qdrant => {
                if self.url.is_none() {
                    return Err(
                        "qdrant-url: necessary with vector-backend qdrant, as the gRPC address \
                         of Qdrant"
                            .to_owned(),
                    );
                }
                if self.prefix.is_none() {
                    return Err(
                        "qdrant-prefix: necessary with vector-backend qdrant: the oids of the \
                         catalogs repeat from store to store, so each store that shares one \
                         Qdrant needs a prefix of its own"
                            .to_owned(),
                    );
                }
                Ok(())
            }
        }
    }

    /// Read the API key of `qdrant-api-key-file`, when the key is given:
    /// one line of visible ASCII. The error names the key and the path,
    /// never the API key.
    pub fn api_key(&self) -> Result<Option<String>, String> {
        let Some(path) = &self.api_key_file else {
            return Ok(None);
        };
        let path = home(path);
        let refused = |what: &str| format!("qdrant-api-key-file: {}: {what}", path.display());
        let text = fs::read_to_string(&path).map_err(|e| refused(&e.kind().to_string()))?;
        let text = text.strip_suffix('\n').unwrap_or(&text);
        let text = text.strip_suffix('\r').unwrap_or(text);
        if text.is_empty() || !text.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(refused(
                "the file must hold one line with the API key, in visible ASCII",
            ));
        }
        Ok(Some(text.to_owned()))
    }
}

/// `path` with a leading `~` read as the home directory.
fn home(path: &Path) -> PathBuf {
    match (path.strip_prefix("~"), std::env::var_os("HOME")) {
        (Ok(rest), Some(home)) => PathBuf::from(home).join(rest),
        _ => path.to_path_buf(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_keys_read_their_syntax_and_check_their_backend() {
        let mut keys = QdrantKeys::default();
        assert!(keys.given().is_empty());
        assert_eq!(keys.check(Backend::Builtin), Ok(()));
        let refused = keys.check(Backend::Qdrant).unwrap_err();
        assert!(refused.contains("qdrant-url"), "{refused}");

        assert!(keys.set("qdrant-url", "localhost:6334").is_err());
        assert!(keys.set("qdrant-url", "http://").is_err());
        keys.set("qdrant-url", "http://127.0.0.1:6334").unwrap();
        let refused = keys.check(Backend::Qdrant).unwrap_err();
        assert!(refused.contains("qdrant-prefix"), "{refused}");
        assert!(keys.set("qdrant-prefix", "a/b").is_err());
        assert!(keys.set("qdrant-prefix", "").is_err());
        assert!(keys.set("qdrant-prefix", &"a".repeat(65)).is_err());
        keys.set("qdrant-prefix", "site-1").unwrap();
        assert_eq!(keys.check(Backend::Qdrant), Ok(()));
        let refused = keys.check(Backend::Builtin).unwrap_err();
        assert!(refused.contains("qdrant-url"), "{refused}");
        assert!(keys.set("qdrant-other", "1").is_err());
        assert_eq!(keys.given(), vec!["qdrant-url", "qdrant-prefix"]);
        assert_eq!(keys.api_key(), Ok(None));
    }

    #[test]
    fn the_api_key_file_holds_one_line_that_no_error_gives() {
        let dir = zoe_core::testing::fresh_dir("qdrant-api-key");
        let path = dir.path().join("key");
        let mut keys = QdrantKeys::default();
        keys.set("qdrant-api-key-file", path.to_str().unwrap())
            .unwrap();
        let missing = keys.api_key().unwrap_err();
        assert!(missing.contains("qdrant-api-key-file"), "{missing}");
        fs::write(&path, "secret-key\n").unwrap();
        assert_eq!(keys.api_key(), Ok(Some("secret-key".to_owned())));
        fs::write(&path, "secret key\nmore\n").unwrap();
        let refused = keys.api_key().unwrap_err();
        assert!(!refused.contains("secret"), "{refused}");
    }
}
