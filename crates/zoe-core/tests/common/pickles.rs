//! The records that the tests store, and bytes that no codec shrinks.

use zoe_core::Oid;
use zoe_core::testing;
use zoe_pickle::python::{Heap, Value};

/// A protocol-3 ZODB record of a `PersistentMapping`: the class pickle,
/// then the state pickle. The state does not unpickle: its opcode `g` has
/// no end of line. It is for the tests that only store and load bytes.
pub const PICKLE: &[u8] =
    b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x04\x00\x00\x00datag\x01s.";

/// The record of an empty `PersistentMapping`: the class pickle, then the
/// state pickle.
pub const MAPPING_PICKLE: &[u8] =
    b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x04\x00\x00\x00dataq\x02}q\x03s.";

/// The record of a blob: the class pickle of `ZODB.blob.Blob`, then the
/// state `None`.
pub const BLOB_PICKLE: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// Write the opcode that names the class `module.name`.
pub fn global(p: &mut Vec<u8>, module: &str, name: &str) {
    p.push(b'c');
    p.extend_from_slice(module.as_bytes());
    p.push(b'\n');
    p.extend_from_slice(name.as_bytes());
    p.push(b'\n');
}

/// Write `s` as a pickle text.
pub fn text(p: &mut Vec<u8>, s: &str) {
    p.push(b'X');
    p.extend_from_slice(&(s.len() as u32).to_le_bytes());
    p.extend_from_slice(s.as_bytes());
}

/// Return the protocol-3 class pickle of `module.name`.
fn class(module: &str, name: &str) -> Vec<u8> {
    let mut p = b"\x80\x03".to_vec();
    global(&mut p, module, name);
    p.push(b'.');
    p
}

/// Return a record: the class pickle `class`, then a dict state with a
/// title and a `(oid, class)` reference for each of `refs`, under its key.
pub fn titled_record(class: Vec<u8>, title: &str, refs: &[(&str, Oid)]) -> Vec<u8> {
    let mut p = class;
    p.extend_from_slice(b"\x80\x03}(");
    text(&mut p, "title");
    text(&mut p, title);
    for &(key, oid) in refs {
        text(&mut p, key);
        p.extend_from_slice(b"C\x08");
        p.extend_from_slice(&oid.0.to_be_bytes());
        global(&mut p, "app.content", "Item");
        p.extend_from_slice(b"\x86Q");
    }
    p.extend_from_slice(b"u.");
    p
}

/// Return the titled record of `class` with a reference to each oid of
/// `refs`, under the keys `ref0`, `ref1` and so on.
fn numbered_record(class: Vec<u8>, title: &str, refs: &[Oid]) -> Vec<u8> {
    let keys: Vec<String> = (0..refs.len()).map(|i| format!("ref{i}")).collect();
    let refs: Vec<(&str, Oid)> = keys
        .iter()
        .map(String::as_str)
        .zip(refs.iter().copied())
        .collect();
    titled_record(class, title, &refs)
}

/// Return a protocol-3 record of a mapping whose state holds `title` and a
/// reference to each oid of `refs`.
pub fn record(title: &str, refs: &[Oid]) -> Vec<u8> {
    numbered_record(
        class("persistent.mapping", "PersistentMapping"),
        title,
        refs,
    )
}

/// Return a record of the class `app.content.Item` with a title and a
/// persistent reference, `(oid, class)`, to each oid of `refs`.
pub fn item(title: &str, refs: &[Oid]) -> Vec<u8> {
    numbered_record(class("app.content", "Item"), title, refs)
}

/// Return a record of class `m.C` whose state is a dict that holds a
/// reference to each oid of `refs`.
pub fn refs_record(refs: &[Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03cm\nC\nq\x00.\x80\x03}".to_vec();
    if !refs.is_empty() {
        p.push(b'(');
        for (i, oid) in refs.iter().enumerate() {
            p.extend_from_slice(b"K");
            p.push(u8::try_from(i).unwrap());
            p.extend_from_slice(b"C\x08");
            p.extend_from_slice(&oid.0.to_be_bytes());
            p.extend_from_slice(b"h\x00\x86Q");
        }
        p.push(b'u');
    }
    p.push(b'.');
    p
}

/// Return the pickle of a blob record whose state is an empty dict.
pub fn blob_record() -> Vec<u8> {
    let mut p = class("ZODB.blob", "Blob");
    p.extend_from_slice(b"\x80\x03}.");
    p
}

/// Return a small protocol-3 record whose state is the text `s`.
pub fn small(s: &str) -> Vec<u8> {
    let mut p = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03".to_vec();
    text(&mut p, s);
    p.push(b'.');
    p
}

/// Return the record of a `BTrees.Length.Length` of `value`.
pub fn length(value: i128) -> Vec<u8> {
    let mut heap = Heap::new();
    let class = heap.new_class("BTrees.Length", "Length");
    testing::record(&heap, class, Value::Int(value))
}

/// Return `len` bytes that repeat every 256 bytes.
pub fn content(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 7 + 3) as u8).collect()
}

/// Return `len` bytes that zstd cannot shrink.
pub fn noise(len: usize) -> Vec<u8> {
    seeded_noise(len, 1)
}

/// Return `len` bytes that no codec shrinks: a xorshift sequence from
/// `seed`.
pub fn seeded_noise(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}
