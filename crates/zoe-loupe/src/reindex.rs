//! The reindex queue of `zoe.plone`: the keys that a commit of the editor
//! stages for Plone ("Application invariants", guard 3).
//!
//! The backend `reindex` of `zoe.plone` writes the marker of the queue in
//! the durable namespace [`REINDEX_NAMESPACE`] of the store: the key
//! [`REINDEX_MARKER`], with the paths of the sites of the store as JSON,
//! `{"sites": [...]}`. While the store holds the marker, each commit of
//! the editor stages one key in that namespace for each object that it
//! writes, in the transaction of the commit, so the key commits or aborts
//! with the edit. The key is the 8 bytes of the oid, big-endian. The value
//! is the time of the commit in microseconds since the Unix epoch, 8
//! bytes, big-endian. A thread of each Plone instance with the backend
//! reindexes the object in the catalog of its site, then deletes the key.
//! Without the marker, a commit stages no key.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use zoe_core::Oid;

/// The durable namespace of the reindex queue of `zoe.plone`.
pub const REINDEX_NAMESPACE: &str = "zoe.plone.reindex";

/// The key of the marker of the queue in [`REINDEX_NAMESPACE`]. It is not
/// 8 bytes long, so it is never the key of an object.
pub const REINDEX_MARKER: &[u8] = b"marker";

/// The reindex queue of `zoe.plone` in a store, as its marker gives it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReindexQueue {
    /// The paths of the sites that the marker lists.
    pub sites: Vec<String>,
}

impl ReindexQueue {
    /// Return the queue of the marker `value`. A value that is not the
    /// JSON of the backend lists no site: the store still holds the
    /// marker.
    pub(crate) fn from_marker(value: &[u8]) -> ReindexQueue {
        serde_json::from_slice(value).unwrap_or_default()
    }
}

/// Return the key of `oid` in the queue.
pub(crate) fn key(oid: Oid) -> [u8; 8] {
    oid.0.to_be_bytes()
}

/// Return the value of a key that a commit stages now.
pub(crate) fn value() -> [u8; 8] {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_micros());
    u64::try_from(micros).unwrap_or(u64::MAX).to_be_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_marker_gives_its_sites_and_a_marker_that_does_not_parse_gives_none() {
        assert_eq!(
            ReindexQueue::from_marker(br#"{"sites":["/plone","/second"]}"#),
            ReindexQueue {
                sites: vec!["/plone".into(), "/second".into()],
            }
        );
        assert_eq!(ReindexQueue::from_marker(b"\xff"), ReindexQueue::default());
        assert_eq!(
            ReindexQueue::from_marker(br#"{"sites":"/plone"}"#),
            ReindexQueue::default()
        );
    }

    #[test]
    fn a_key_is_the_oid_and_the_marker_is_no_key() {
        assert_eq!(key(Oid(0x0102)), [0, 0, 0, 0, 0, 0, 1, 2]);
        assert_ne!(REINDEX_MARKER.len(), 8);
        assert!(u64::from_be_bytes(value()) > 1_600_000_000_000_000);
    }
}
