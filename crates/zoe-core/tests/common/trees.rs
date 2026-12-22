//! The records of a BTree, the policy of the split merge and a transaction
//! that stores records.

use zoe_core::testing::record;
use zoe_core::{Oid, Store, Tid, Txn};
use zoe_pickle::btrees::new_bucket_state;
use zoe_pickle::python::{Heap, Value};

/// The module of the BTrees of [`bucket`] and [`node`]: keys and values of
/// C ints.
const MODULE: &str = "BTrees.IIBTree";
const BUCKET: &str = "IIBucket";
const TREE: &str = "IIBTree";

/// Return a reference to `oid` of the class `module.name`.
pub fn reference(heap: &mut Heap, oid: Oid, module: &str, name: &str) -> Value {
    let bytes = heap.new_bytes(&oid.0.to_be_bytes());
    let class = heap.new_class(module, name);
    let data = heap.new_tuple(vec![bytes, class]);
    heap.new_reference(data).unwrap()
}

/// Return the oid of the reference `value`.
pub fn oid_of(heap: &Heap, value: Value) -> Oid {
    let oid = &heap.reference(value).unwrap().oid;
    Oid(u64::from_be_bytes(oid[..].try_into().unwrap()))
}

/// Return the record of an `IIBucket` of `keys`, each with the value 1,
/// with its next bucket.
pub fn bucket(keys: &[i128], next: Option<Oid>) -> Vec<u8> {
    let mut heap = Heap::with_instances();
    let class = heap.new_class(MODULE, BUCKET);
    let items = keys
        .iter()
        .flat_map(|&key| [Value::Int(key), Value::Int(1)])
        .collect();
    let next = next.map(|oid| reference(&mut heap, oid, MODULE, BUCKET));
    let state = new_bucket_state(&mut heap, items, next);
    record(&heap, class, state)
}

/// Return the record of an `IIBTree` node whose children are buckets: its
/// first child, then each separator and its child.
pub fn node(first: Oid, children: &[(i128, Oid)]) -> Vec<u8> {
    let mut heap = Heap::with_instances();
    let class = heap.new_class(MODULE, TREE);
    let mut items = vec![reference(&mut heap, first, MODULE, BUCKET)];
    for &(separator, oid) in children {
        items.push(Value::Int(separator));
        items.push(reference(&mut heap, oid, MODULE, BUCKET));
    }
    let children = heap.new_tuple(items);
    let first = reference(&mut heap, first, MODULE, BUCKET);
    let state = heap.new_tuple(vec![children, first]);
    record(&heap, class, state)
}

/// Return the record of a policy that sets `split_merges` to `mode`, when
/// it is given, and the mode of tier 1 of each class of `tier1`.
pub fn policy(mode: Option<&str>, tier1: &[(&str, &str)]) -> Vec<u8> {
    let mut heap = Heap::new();
    let class = heap.new_class("zoe.policy", "MergePolicy");
    let mut entries = Vec::new();
    for (name, mode) in tier1 {
        let entry = vec![(heap.new_str("tier1"), heap.new_str(mode))];
        let entry = heap.new_dict(entry);
        entries.push((heap.new_str(name), entry));
    }
    let classes = heap.new_dict(entries);
    let mut items = vec![
        (heap.new_str("version"), Value::Int(1)),
        (heap.new_str("classes"), classes),
    ];
    if let Some(mode) = mode {
        items.push((heap.new_str("split_merges"), heap.new_str(mode)));
    }
    let state = heap.new_dict(items);
    record(&heap, class, state)
}

/// Begin a transaction that stores `writes`, each with the serial that it
/// read, for a client that takes only the records that it stored, as a
/// stock `ZEO.ClientStorage`.
pub fn stock<'s>(store: &'s Store, writes: &[(Oid, Tid, Vec<u8>)]) -> Txn<&'s Store> {
    let mut txn = store.tpc_begin(b"user", b"split", b"").unwrap();
    for (oid, serial, data) in writes {
        txn.store(*oid, *serial, data).unwrap();
    }
    txn
}
