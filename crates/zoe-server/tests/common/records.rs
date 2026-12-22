//! Records of the tests that `common::record` does not give: a class of
//! the test, references, and a large value.

use zoe_core::Oid;
use zoe_pickle::testing::{record_with_put, reference_to_put};

/// The class of `common::record` and of `instance(MAPPING, ...)`.
pub const MAPPING: (&str, &str) = ("persistent.mapping", "PersistentMapping");
/// The class of a list.
pub const LIST: (&str, &str) = ("persistent.list", "PersistentList");
/// The class of a tree.
pub const TREE: (&str, &str) = ("BTrees.OOBTree", "OOBTree");

/// The record of a `ZODB.blob.Blob`, with an empty state.
pub const BLOB_RECORD: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// Return a record of an instance of `module.name` whose state is a dict
/// that holds `value` under the key `v`, as `common::record` gives it for
/// a `PersistentMapping`.
pub fn instance((module, name): (&str, &str), value: &[u8]) -> Vec<u8> {
    let length = u8::try_from(value.len()).unwrap();
    let state = [
        &b"}q\x00X\x01\x00\x00\x00vq\x01C"[..],
        &[length],
        value,
        b"q\x02s",
    ];
    record_with_put(module, name, &state.concat())
}

/// Return a record of a `PersistentMapping` whose state holds `value`,
/// which can have 256 bytes or more, under the key `v`.
pub fn large_record(value: &[u8]) -> Vec<u8> {
    let length = u32::try_from(value.len()).unwrap().to_le_bytes();
    let state = [
        &b"}q\x00X\x01\x00\x00\x00vq\x01B"[..],
        &length,
        value,
        b"q\x02s",
    ];
    record_with_put("persistent.mapping", "PersistentMapping", &state.concat())
}

/// Return a record of a `PersistentMapping` whose state holds the list of
/// the references to `refs` under the key `refs`.
pub fn mapping(refs: &[u64]) -> Vec<u8> {
    let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.".to_vec();
    pickle.extend_from_slice(b"\x80\x03}X\x04\x00\x00\x00refs]");
    for oid in refs {
        pickle.extend_from_slice(b"(C\x08");
        pickle.extend_from_slice(&oid.to_be_bytes());
        pickle.extend_from_slice(b"cpersistent.mapping\nPersistentMapping\ntQa");
    }
    pickle.extend_from_slice(b"s.");
    pickle
}

/// Return a record of the class `m.C` whose state is a dict that holds a
/// reference to each oid of `refs`.
pub fn references(refs: &[Oid]) -> Vec<u8> {
    let mut state = b"}".to_vec();
    if !refs.is_empty() {
        state.push(b'(');
        for (key, oid) in (0u8..).zip(refs) {
            state.extend([b'K', key]);
            state.extend(reference_to_put(oid.0));
        }
        state.push(b'u');
    }
    record_with_put("m", "C", &state)
}
