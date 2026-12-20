//! The keys of the vector index of a store (ADR 0073, section 5):
//! `vector-backend`, `vector-memory` and `vector-graph-rows`.
//!
//! Their faces are those of the keys of a provider (ADR 0072, section 8):
//! `zoe serve` reads them from its options, their twins and its
//! configuration file, `zoe.Storage` from its keyword arguments.
//! `IndexKeys::set` reads the text of a key, `IndexKeys::check` checks the
//! values, and `IndexKeys::holder` gives the settings of the holder.

use super::holder::{HolderConfig, MEMORY};
use crate::builtin::{GRAPH_ROWS, Settings};
use crate::settings::byte_size;

/// The keys of the vector index, in the order of ADR 0073.
pub const KEYS: [&str; 3] = ["vector-backend", "vector-memory", "vector-graph-rows"];

/// The backend of the vector index: the value of `vector-backend`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Backend {
    /// The index of ZOE, the default.
    #[default]
    Builtin,
    /// A Qdrant server, in `zoe serve` only.
    Qdrant,
}

impl Backend {
    /// The value of `vector-backend`, and of the label `backend`.
    pub fn name(self) -> &'static str {
        match self {
            Backend::Builtin => "builtin",
            Backend::Qdrant => "qdrant",
        }
    }
}

impl std::str::FromStr for Backend {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text.trim() {
            "builtin" => Ok(Backend::Builtin),
            "qdrant" => Ok(Backend::Qdrant),
            _ => Err(format!("vector-backend: {text} is not builtin or qdrant")),
        }
    }
}

/// Where the keys come from: a process that holds the store, or `zoe
/// serve`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Face {
    /// `<zoe>`, `zoe://` and `zoe.Storage`.
    InProcess,
    /// `zoe serve`.
    Server,
}

/// The keys of the vector index of one store. `None` is a key that is not
/// given.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexKeys {
    /// `vector-backend`.
    pub backend: Option<Backend>,
    /// `vector-memory`, in bytes.
    pub memory: Option<usize>,
    /// `vector-graph-rows`.
    pub graph_rows: Option<usize>,
}

impl IndexKeys {
    /// Read `text`, the value of the key `key`, with the syntax of the key:
    /// `builtin` or `qdrant` for `vector-backend`; a size with `KB`, `MB`
    /// or `GB` (powers of 1024) for `vector-memory`; a whole number for
    /// `vector-graph-rows`. The ranges are for `check`. The error names the
    /// key.
    pub fn set(&mut self, key: &str, text: &str) -> Result<(), String> {
        let bad = |what: &str| format!("{key}: {text} is not {what}");
        match key {
            "vector-backend" => self.backend = Some(text.parse()?),
            "vector-memory" => {
                self.memory = Some(byte_size(text).ok_or_else(|| bad("a size in bytes"))?);
            }
            "vector-graph-rows" => {
                let rows = text.trim().parse::<usize>();
                self.graph_rows = Some(rows.map_err(|_| bad("a whole number"))?);
            }
            _ => return Err(format!("{key} is not a key of the vector index")),
        }
        Ok(())
    }

    /// The keys that are given, in the order of `KEYS`.
    pub fn given(&self) -> Vec<&'static str> {
        let given = [
            self.backend.is_some(),
            self.memory.is_some(),
            self.graph_rows.is_some(),
        ];
        KEYS.iter()
            .zip(given)
            .filter_map(|(key, given)| given.then_some(*key))
            .collect()
    }

    /// Check the values for the face `face`. `qdrant` is a backend of `zoe
    /// serve` only, and this build has no client of Qdrant. The error
    /// names the key.
    pub fn check(&self, face: Face) -> Result<(), String> {
        if self.memory == Some(0) {
            return Err("vector-memory: 1 byte or more".to_owned());
        }
        match (self.backend.unwrap_or_default(), face) {
            (Backend::Builtin, _) => Ok(()),
            (Backend::Qdrant, Face::InProcess) => Err(
                "vector-backend qdrant is a backend of zoe serve only: serve the store with \
                 zoe serve, or give vector-backend builtin"
                    .to_owned(),
            ),
            (Backend::Qdrant, Face::Server) => {
                Err("vector-backend qdrant: this build has no backend qdrant".to_owned())
            }
        }
    }

    /// The settings of the holder of these keys, with the defaults of the
    /// keys that are not given. The host adds the directory and the rest.
    pub fn holder(&self) -> HolderConfig {
        HolderConfig {
            memory: self.memory.unwrap_or(MEMORY),
            settings: Settings {
                graph_rows: self.graph_rows.unwrap_or(GRAPH_ROWS),
                ..Settings::default()
            },
            ..HolderConfig::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_keys_read_their_syntax_and_check_their_backend() {
        let mut keys = IndexKeys::default();
        assert!(keys.given().is_empty());
        assert_eq!(keys.holder().memory, MEMORY);
        assert_eq!(keys.holder().settings.graph_rows, GRAPH_ROWS);
        keys.set("vector-backend", "builtin").unwrap();
        keys.set("vector-memory", "512MB").unwrap();
        keys.set("vector-graph-rows", "0").unwrap();
        assert_eq!(keys.given(), KEYS.to_vec());
        assert_eq!(keys.holder().memory, 512 << 20);
        assert_eq!(keys.holder().settings.graph_rows, 0);
        assert_eq!(keys.check(Face::InProcess), Ok(()));
        assert_eq!(keys.check(Face::Server), Ok(()));

        assert!(
            keys.set("vector-backend", "faiss")
                .unwrap_err()
                .contains("vector-backend")
        );
        assert!(
            keys.set("vector-memory", "lots")
                .unwrap_err()
                .contains("vector-memory")
        );
        assert!(keys.set("vector-graph-rows", "-1").is_err());
        assert!(keys.set("vector-other", "1").is_err());

        keys.set("vector-memory", "0").unwrap();
        assert!(
            keys.check(Face::Server)
                .unwrap_err()
                .contains("vector-memory")
        );
        keys.set("vector-memory", "1GB").unwrap();
        keys.set("vector-backend", "qdrant").unwrap();
        let refused = keys.check(Face::InProcess).unwrap_err();
        assert!(refused.contains("zoe serve"), "{refused}");
        assert!(keys.check(Face::Server).is_err());
    }
}
