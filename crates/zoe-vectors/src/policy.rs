//! The policy of the passages of one catalog: the model, the text indexes
//! that give passages, the cut, and the overrides for each `portal_type`.
//!
//! The policy is a JSON object. The store keeps it in the durable namespace
//! `zoe.vectors`, under the 8 bytes of the oid of the catalog, as
//! `zoe.text` keeps the settings of the text index:
//!
//! ```json
//! {"model": "stub-384", "indexes": ["SearchableText"], "size": 1000,
//!  "overlap": 200, "types": {"File": {"size": 2000}, "Image": null}}
//! ```
//!
//! A type with `null` gives no passage. A type without an entry takes the
//! cut of the catalog.

use std::collections::BTreeMap;

use serde::Deserialize;

use crate::chunk::Chunking;

/// The override of one `portal_type`.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TypeRule {
    /// The most characters of a passage.
    pub size: Option<usize>,
    /// The characters that two passages share.
    pub overlap: Option<usize>,
}

/// The policy of one catalog.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    /// The id of the model.
    pub model: String,
    /// The text indexes that give passages.
    #[serde(default = "default_indexes")]
    pub indexes: Vec<String>,
    /// The most characters of a passage.
    #[serde(default = "default_size")]
    pub size: usize,
    /// The characters that two passages share.
    #[serde(default = "default_overlap")]
    pub overlap: usize,
    /// The overrides by `portal_type`: `None` gives no passage.
    #[serde(default)]
    pub types: BTreeMap<String, Option<TypeRule>>,
}

fn default_indexes() -> Vec<String> {
    vec!["SearchableText".to_owned()]
}

fn default_size() -> usize {
    Chunking::default().size
}

fn default_overlap() -> usize {
    Chunking::default().overlap
}

impl Policy {
    /// Parse a policy from its JSON bytes.
    pub fn parse(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }

    /// Return the default policy for `model`.
    pub fn new(model: &str) -> Self {
        Self {
            model: model.to_owned(),
            indexes: default_indexes(),
            size: default_size(),
            overlap: default_overlap(),
            types: BTreeMap::new(),
        }
    }

    /// Return the cut of a text of `portal_type`, or `None` when the type
    /// gives no passage. An unknown type takes the cut of the catalog.
    pub fn chunking(&self, portal_type: Option<&str>) -> Option<Chunking> {
        let base = Chunking {
            size: self.size,
            overlap: self.overlap,
        };
        match portal_type.and_then(|t| self.types.get(t)) {
            None => Some(base),
            Some(None) => None,
            Some(Some(rule)) => Some(Chunking {
                size: rule.size.unwrap_or(base.size),
                overlap: rule.overlap.unwrap_or(base.overlap),
            }),
        }
    }

    /// Tell if `index` gives passages.
    pub fn takes(&self, index: &str) -> bool {
        self.indexes.iter().any(|i| i == index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_policy_parses_with_its_defaults() {
        let policy =
            Policy::parse(br#"{"model": "m", "types": {"Image": null, "File": {"size": 2000}}}"#)
                .expect("parses");
        assert!(policy.takes("SearchableText"));
        assert!(!policy.takes("Title"));
        assert_eq!(policy.chunking(Some("Image")), None);
        assert_eq!(policy.chunking(Some("File")).map(|c| c.size), Some(2000));
        assert_eq!(policy.chunking(Some("Document")), Some(Chunking::default()));
        assert!(Policy::parse(br#"{"model": "m", "bad": 1}"#).is_err());
    }
}
