//! The record of a tree or of a bucket, written again from its decoded
//! state with the writers of `zoe_catalog::testing`.

use std::collections::HashSet;

use zoe_catalog::read::Record;
use zoe_catalog::testing::{II, II_SET, IO, Item, OI, OO, TreeRecord, bucket_record, tree_record};
use zoe_catalog::value::Val;
use zoe_pickle::btrees::{self, TreeState};
use zoe_pickle::python::{Heap, Object, Value};

/// The oid and the class of a persistent reference.
pub fn reference(heap: &Heap, value: Value) -> (u64, &'static str, &'static str) {
    let r = heap.reference(value).expect("a reference");
    let oid = u64::from_be_bytes(r.oid.as_slice().try_into().unwrap());
    let parts = heap.tuple(r.data).unwrap();
    let (module, name) = heap.class(parts[1]).unwrap();
    (oid, leak(module), leak(name))
}

/// The text for the rest of the process, as an `Item` holds a class name.
fn leak(text: &str) -> &'static str {
    Box::leak(text.to_owned().into_boxed_str())
}

/// The items of a bucket state, or of the inline bucket of a tree.
pub fn items(heap: &Heap, set: bool, state: Value) -> Vec<(Val, Item)> {
    let state = btrees::bucket_state(heap, state, !set).unwrap();
    let step = if set { 1 } else { 2 };
    state
        .items
        .chunks(step)
        .map(|pair| {
            let key = Val::read(heap, pair[0]).unwrap();
            let value = if set {
                Item::Val(Val::None)
            } else {
                match heap.object(pair[1]) {
                    Some(Object::Reference(_)) => {
                        let (oid, module, name) = reference(heap, pair[1]);
                        Item::Ref(oid, module, name)
                    }
                    _ => Item::Val(Val::read(heap, pair[1]).unwrap()),
                }
            };
            (key, value)
        })
        .collect()
}

/// Tells if the value holds a str object twice.
pub fn shares(heap: &Heap, value: Value) -> bool {
    let mut seen = HashSet::new();
    let mut todo = vec![value];
    while let Some(v) = todo.pop() {
        let Value::Object(id) = v else { continue };
        match heap.get(id) {
            Object::Str(_) if !seen.insert(id) => return true,
            Object::Tuple(items) | Object::List(items) => todo.extend(items.iter().copied()),
            _ => {}
        }
    }
    false
}

/// The record of a tree or a bucket as the writers of `testing` give it,
/// or `None` for another class or a record whose values share an object.
pub fn tree_or_bucket(record: &Record) -> Option<Vec<u8>> {
    let heap = &record.heap;
    let family = [IO, II, OI, OO, II_SET].into_iter().find(|f| {
        f.module == record.module && (f.tree == record.name || f.bucket == record.name)
    })?;
    if shares(heap, record.state) {
        return None;
    }
    if family.tree == record.name {
        let state = match btrees::tree_state(heap, record.state).unwrap() {
            TreeState::Empty => TreeRecord::Empty,
            TreeState::Inline(bucket) => TreeRecord::Inline(items(heap, family.set, bucket)),
            TreeState::Split => {
                let whole = heap.tuple(record.state).unwrap();
                let parts = heap.tuple(whole[0]).unwrap();
                TreeRecord::Split {
                    first: reference(heap, whole[1]).0,
                    children: parts
                        .iter()
                        .step_by(2)
                        .map(|c| {
                            let (oid, _, name) = reference(heap, *c);
                            (oid, name == family.tree)
                        })
                        .collect(),
                    keys: parts
                        .iter()
                        .skip(1)
                        .step_by(2)
                        .map(|k| Val::read(heap, *k).unwrap())
                        .collect(),
                }
            }
        };
        Some(tree_record(family, &state))
    } else {
        let state = btrees::bucket_state(heap, record.state, !family.set).unwrap();
        let next = state.next.map(|n| reference(heap, n).0);
        Some(bucket_record(
            family,
            &items(heap, family.set, record.state),
            next,
        ))
    }
}
