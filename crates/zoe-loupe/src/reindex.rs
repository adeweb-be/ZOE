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
//!
//! A commit that changes the local roles or a permission of an object also
//! stages its security key: the 8 bytes of the oid, then the byte `s`, with
//! the same value. The thread then reindexes the security of the object and
//! of the objects below it. The security key is a key of its own, so a
//! later edit of the object does not overwrite it. A commit stages none for
//! an object that it creates or deletes.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use zoe_core::Oid;

use crate::diff;

/// The durable namespace of the reindex queue of `zoe.plone`.
pub const REINDEX_NAMESPACE: &str = "zoe.plone.reindex";

/// The key of the marker of the queue in [`REINDEX_NAMESPACE`]. It is not
/// 8 bytes long, so it is never the key of an object.
pub const REINDEX_MARKER: &[u8] = b"marker";

/// The end of a security key, after the 8 bytes of the oid.
const SECURITY: u8 = b's';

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

/// Return the security key of `oid` in the queue.
pub(crate) fn security_key(oid: Oid) -> [u8; 9] {
    let mut bytes = [SECURITY; 9];
    bytes[..8].copy_from_slice(&key(oid));
    bytes
}

/// Tell if the security of an object changes from the record `before` to
/// the record `after`. Return true when a record does not decode.
pub(crate) fn changes_security(before: &[u8], after: &[u8]) -> bool {
    match (
        zoe_pickle::decode_record(before),
        zoe_pickle::decode_record(after),
    ) {
        (Ok(before), Ok(after)) => diff::attributes_differ(&before, &after, is_security),
        _ => true,
    }
}

/// Tell if the attribute `name` of an object is a part of its security: its
/// local roles, their block, or the roles of a permission.
fn is_security(name: &str) -> bool {
    matches!(name, "__ac_local_roles__" | "__ac_local_roles_block__")
        || (name.starts_with('_') && name.ends_with("_Permission"))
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
    use zoe_pickle::testing::{record, text};

    use super::*;

    /// A record whose state is the dict of `attributes`, each a name and
    /// the text of its value.
    fn object(attributes: &[(&str, &str)]) -> Vec<u8> {
        let mut state = b"}(".to_vec();
        for (name, value) in attributes {
            state.extend(text(name));
            state.extend(text(value));
        }
        state.push(b'u');
        record("m", "C", &state)
    }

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
        assert_eq!(security_key(Oid(0x0102)), *b"\0\0\0\0\0\0\x01\x02s");
    }

    #[test]
    fn the_security_changes_with_the_local_roles_and_with_a_permission() {
        let plain = object(&[("title", "a"), ("x_Permission", "a")]);
        for name in [
            "__ac_local_roles__",
            "__ac_local_roles_block__",
            "_View_Permission",
        ] {
            let one = object(&[("title", "a"), (name, "one")]);
            let two = object(&[("title", "a"), (name, "two")]);
            let moved = object(&[(name, "one"), ("title", "b")]);
            assert!(changes_security(&one, &two), "{name} changes");
            assert!(changes_security(&plain, &one), "{name} appears");
            assert!(changes_security(&one, &plain), "{name} goes");
            assert!(!changes_security(&one, &moved), "{name} stays");
        }
        let other = object(&[("title", "b"), ("x_Permission", "b")]);
        assert!(!changes_security(&plain, &other));
    }

    #[test]
    fn the_security_of_an_object_with_slots_is_in_each_part_of_its_state() {
        // The state is the pair `(None, slots)`.
        let slots = |value: &str| {
            let name = text("_View_Permission");
            let state = [&b"N}"[..], &name, &text(value), b"s\x86"].concat();
            record("m", "C", &state)
        };
        assert!(changes_security(&slots("one"), &slots("two")));
        assert!(!changes_security(&slots("one"), &slots("one")));
    }

    #[test]
    fn a_record_that_does_not_decode_changes_the_security() {
        let plain = object(&[("title", "a")]);
        assert!(changes_security(&plain, b"\x80\x03"));
        assert!(changes_security(b"\x80\x03", &plain));
        // A state without attributes has no security.
        let count = record("BTrees.Length", "Length", b"K\x01");
        assert!(!changes_security(&count, &count));
    }
}
