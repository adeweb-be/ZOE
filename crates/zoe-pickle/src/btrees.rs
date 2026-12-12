//! The classes of BTrees and the shapes of their states, as their
//! `__getstate__` gives them and their `__setstate__` reads them.
//!
//! - A bucket: `(items,)`, or `(items, next)` for a bucket of a BTree that
//!   has a next bucket. `items` holds each key, then its value.
//! - A set: the same, with the keys alone.
//! - A BTree or a tree set: `None` when it is empty; `((bucket,),)` when it
//!   holds one bucket that has no oid, so that its state is inline; else
//!   `(children, firstbucket)`.
//! - `BTrees.Length.Length`: an int.
//!
//! A bucket of an int family keeps C numbers. Its `__setstate__` converts
//! each key and each value, and its `__getstate__` gives new Python ints
//! or floats. [`KeyType::stored`] and [`ValueType::stored`] give the value
//! after that round trip.
//!
//! The states read and build on two models. The conflict resolution of
//! the core reads them on the model of `python` ([`bucket_state`],
//! [`tree_state`]). The editor of Loupe reads them as nodes of the tree of
//! a record ([`read_bucket`], [`read_tree`]), changes them, and builds
//! the new states as nodes ([`bucket_node`], [`tree_node`]). A bucket that
//! an insert takes above [`max_leaf_size`] splits as `bucket_split` of
//! BTrees splits it ([`split_bucket`]).

use crate::python::{Heap, Value};
use crate::tree::{Node, Resolver, Tuple};

/// The type of the keys of a family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyType {
    /// Any object: `O`.
    Object,
    /// A C `int`: `I`.
    Int32,
    /// A C `unsigned int`: `U`.
    Uint32,
    /// A C `long long`: `L`.
    Int64,
    /// A C `unsigned long long`: `Q`.
    Uint64,
}

/// The type of the values of a family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueType {
    /// Any object: `O`.
    Object,
    /// A C `int`: `I`.
    Int32,
    /// A C `unsigned int`: `U`.
    Uint32,
    /// A C `long long`: `L`.
    Int64,
    /// A C `unsigned long long`: `Q`.
    Uint64,
    /// A C `float`: `F`.
    Float32,
}

/// A family of BTrees: the type of its keys and of its values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Family {
    /// The type of the keys.
    pub keys: KeyType,
    /// The type of the values. A set has keys alone, but its family names
    /// a type of values all the same.
    pub values: ValueType,
}

/// The families of BTrees: the two letters of each module.
const FAMILIES: [&str; 21] = [
    "OO", "OI", "OU", "OL", "OQ", "IO", "II", "IU", "IF", "UO", "UI", "UU", "UF", "LO", "LL", "LQ",
    "LF", "QO", "QL", "QQ", "QF",
];

/// The kind of a class of a BTrees family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// `XYBucket`: a mapping of one bucket.
    Bucket,
    /// `XYSet`: a set of one bucket.
    Set,
    /// `XYBTree`: a mapping.
    Tree,
    /// `XYTreeSet`: a set.
    TreeSet,
}

impl Shape {
    /// Tells if the shape holds values: a bucket or a BTree.
    pub fn is_mapping(self) -> bool {
        matches!(self, Shape::Bucket | Shape::Tree)
    }
}

/// A class of BTrees whose conflicts BTrees resolves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// A bucket, a set, a BTree or a tree set of a family.
    Family(Shape, Family),
    /// `BTrees.Length.Length`.
    Length,
}

/// Returns the class of BTrees of `module` and `name`, if it is one. The
/// fs family, whose keys and values are bytes of a fixed size, is not one.
pub fn classify(module: &str, name: &str) -> Option<Class> {
    if (module, name) == ("BTrees.Length", "Length") {
        return Some(Class::Length);
    }
    let letters = module.strip_prefix("BTrees.")?.strip_suffix("BTree")?;
    if !FAMILIES.contains(&letters) {
        return None;
    }
    let shape = match name.strip_prefix(letters)? {
        "Bucket" => Shape::Bucket,
        "Set" => Shape::Set,
        "BTree" => Shape::Tree,
        "TreeSet" => Shape::TreeSet,
        _ => return None,
    };
    let bytes = letters.as_bytes();
    let keys = match bytes[0] {
        b'O' => KeyType::Object,
        b'I' => KeyType::Int32,
        b'U' => KeyType::Uint32,
        b'L' => KeyType::Int64,
        _ => KeyType::Uint64,
    };
    let values = match bytes[1] {
        b'O' => ValueType::Object,
        b'I' => ValueType::Int32,
        b'U' => ValueType::Uint32,
        b'L' => ValueType::Int64,
        b'Q' => ValueType::Uint64,
        _ => ValueType::Float32,
    };
    Some(Class::Family(shape, Family { keys, values }))
}

/// Returns the int of `value` if it is an int in `range`. A bool is not
/// one: the model keeps it apart.
fn int_in(value: Value, low: i128, high: i128) -> Option<Value> {
    match value {
        Value::Int(int) if (low..=high).contains(&int) => Some(value),
        _ => None,
    }
}

impl KeyType {
    /// Returns the key that a bucket of this type keeps for `value`, as its
    /// `__getstate__` gives it back. `None` when the type does not take it,
    /// or when the model cannot tell.
    pub fn stored(self, value: Value) -> Option<Value> {
        match self {
            KeyType::Object => Some(value),
            KeyType::Int32 => int_in(value, i32::MIN.into(), i32::MAX.into()),
            KeyType::Uint32 => int_in(value, 0, u32::MAX.into()),
            KeyType::Int64 => int_in(value, i64::MIN.into(), i64::MAX.into()),
            KeyType::Uint64 => int_in(value, 0, u64::MAX.into()),
        }
    }
}

impl ValueType {
    /// Returns the value that a bucket of this type keeps for `value`, as
    /// its `__getstate__` gives it back: a float goes through a C `float`.
    /// `None` when the type does not take it, or when the model cannot
    /// tell.
    pub fn stored(self, value: Value) -> Option<Value> {
        match self {
            ValueType::Object => Some(value),
            ValueType::Int32 => int_in(value, i32::MIN.into(), i32::MAX.into()),
            ValueType::Uint32 => int_in(value, 0, u32::MAX.into()),
            ValueType::Int64 => int_in(value, i64::MIN.into(), i64::MAX.into()),
            ValueType::Uint64 => int_in(value, 0, u64::MAX.into()),
            ValueType::Float32 => match value {
                Value::Float(float) => Some(Value::Float(f64::from(float as f32))),
                _ => None,
            },
        }
    }
}

/// The state of a bucket or a set.
#[derive(Clone, Debug, PartialEq)]
pub struct BucketState {
    /// For a bucket, each key and then its value. For a set, the keys.
    pub items: Vec<Value>,
    /// The next bucket in its BTree, if the state names one.
    pub next: Option<Value>,
}

/// Reads the state of a bucket or a set: `(items,)` or `(items, next)`.
/// `None` for another shape. A bucket whose items are odd in number is
/// another shape: its `__setstate__` would drop the last item.
pub fn bucket_state(heap: &Heap, state: Value, mapping: bool) -> Option<BucketState> {
    let (items, next) = match *heap.tuple(state)? {
        [items] => (items, None),
        [items, next] => (items, Some(next)),
        _ => return None,
    };
    let items = heap.tuple(items)?.to_vec();
    if mapping && items.len() % 2 != 0 {
        return None;
    }
    Some(BucketState { items, next })
}

/// Returns a new state of a bucket or a set: `(items,)`, or
/// `(items, next)`.
pub fn new_bucket_state(heap: &mut Heap, items: Vec<Value>, next: Option<Value>) -> Value {
    let items = heap.new_tuple(items);
    match next {
        Some(next) => heap.new_tuple(vec![items, next]),
        None => heap.new_tuple(vec![items]),
    }
}

/// The state of a BTree or a tree set, as its conflict resolution reads it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum TreeState {
    /// `None`: an empty tree.
    Empty,
    /// `((bucket,),)`: one bucket, inline. The value is the state of the
    /// bucket.
    Inline(Value),
    /// `(children, firstbucket)`: a tree of more than one bucket, or of a
    /// bucket that has its own oid.
    Split,
}

/// Reads the state of a BTree or a tree set, as `get_bucket_state` of
/// `BTreeTemplate.c` does. `None` for another shape.
pub fn tree_state(heap: &Heap, state: Value) -> Option<TreeState> {
    if state == Value::None {
        return Some(TreeState::Empty);
    }
    match *heap.tuple(state)? {
        [_, _] => Some(TreeState::Split),
        [inner] => match *heap.tuple(inner)? {
            [bucket] => {
                heap.tuple(bucket)?;
                Some(TreeState::Inline(bucket))
            }
            _ => None,
        },
        _ => None,
    }
}

/// Returns a new state of a BTree or a tree set that holds one bucket:
/// `((bucket,),)`.
pub fn new_tree_state(heap: &mut Heap, bucket: Value) -> Value {
    let inner = heap.new_tuple(vec![bucket]);
    heap.new_tuple(vec![inner])
}

/// Returns the largest number of keys of a bucket of a BTree or a tree set
/// of `family`: the `max_leaf_size` that BTrees gives the class. A key type
/// `O` gives 60 and the int key types give 120. A family whose values are
/// objects halves it, as `bucket_size_for_value` does, and so do its tree
/// sets.
pub fn max_leaf_size(family: Family) -> usize {
    let size = match family.keys {
        KeyType::Object => 60,
        _ => 120,
    };
    if family.values == ValueType::Object {
        size / 2
    } else {
        size
    }
}

/// Returns the largest number of children of a node of a BTree or a tree
/// set of `family` below its root: the `max_internal_size` that BTrees
/// gives the class, 250 for the key type `O` and 500 for the int key
/// types. A node below the root splits above it. The root splits when it
/// has twice as many children.
pub fn max_internal_size(family: Family) -> usize {
    match family.keys {
        KeyType::Object => 250,
        _ => 500,
    }
}

/// The state of a bucket or a set as nodes, for a write. The nodes hold no
/// memo put and no memo get, so they can go into another record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketNodes {
    /// For a bucket, each key and then its value. For a set, the keys.
    pub items: Vec<Node>,
    /// The persistent reference to the next bucket, if the state names
    /// one.
    pub next: Option<Node>,
}

/// The state of a BTree or a tree set as nodes, for a write. The nodes hold
/// no memo put and no memo get.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TreeNodes {
    /// `None`: an empty tree.
    Empty,
    /// `((bucket,),)`: one bucket without an oid, inline.
    Inline(BucketNodes),
    /// `((child, key, child, ...), firstbucket)`.
    Children {
        /// The persistent references to the children, in order.
        children: Vec<Node>,
        /// The keys between the children: `keys[i]` comes before
        /// `children[i + 1]`. There is one key less than children.
        keys: Vec<Node>,
        /// The persistent reference to the first bucket of the tree.
        first: Node,
    },
}

/// Reads the state `state` of a bucket or a set, a node of the tree of
/// `resolver`: `(items,)` or `(items, next)`. `None` for another shape, for
/// a bucket whose items are odd in number, and for an item or a next
/// bucket that [`detach`] does not copy.
pub fn read_bucket(resolver: &Resolver<'_>, state: &Node, mapping: bool) -> Option<BucketNodes> {
    let Node::Tuple(state) = resolver.resolve(state)? else {
        return None;
    };
    let (items, next) = match &state.items[..] {
        [items] => (items, None),
        [items, next] => (items, Some(next)),
        _ => return None,
    };
    let Node::Tuple(items) = resolver.resolve(items)? else {
        return None;
    };
    if mapping && items.items.len() % 2 != 0 {
        return None;
    }
    let items = items
        .items
        .iter()
        .map(|item| detach(resolver, item))
        .collect::<Option<Vec<_>>>()?;
    let next = match next {
        Some(next) => Some(reference(resolver, next)?),
        None => None,
    };
    Some(BucketNodes { items, next })
}

/// Reads the state `state` of a BTree or a tree set, a node of the tree of
/// `resolver`, as `_BTree_setstate` reads it. `None` for another shape, and
/// for a child or a first bucket that is not a persistent reference.
pub fn read_tree(resolver: &Resolver<'_>, state: &Node, mapping: bool) -> Option<TreeNodes> {
    let state = resolver.resolve(state)?;
    if matches!(state, Node::None) {
        return Some(TreeNodes::Empty);
    }
    let Node::Tuple(state) = state else {
        return None;
    };
    match &state.items[..] {
        [inner] => {
            let Node::Tuple(inner) = resolver.resolve(inner)? else {
                return None;
            };
            let [bucket] = &inner.items[..] else {
                return None;
            };
            let bucket = read_bucket(resolver, bucket, mapping)?;
            bucket.next.is_none().then_some(TreeNodes::Inline(bucket))
        }
        [data, first] => {
            let Node::Tuple(data) = resolver.resolve(data)? else {
                return None;
            };
            if data.items.len() % 2 != 1 {
                return None;
            }
            let mut children = Vec::new();
            let mut keys = Vec::new();
            for (i, item) in data.items.iter().enumerate() {
                if i % 2 == 0 {
                    children.push(reference(resolver, item)?);
                } else {
                    keys.push(detach(resolver, item)?);
                }
            }
            let first = reference(resolver, first)?;
            Some(TreeNodes::Children {
                children,
                keys,
                first,
            })
        }
        _ => None,
    }
}

/// Returns the state of a bucket or a set: `(items,)`, or `(items, next)`.
pub fn bucket_node(bucket: BucketNodes) -> Node {
    let items = tuple(bucket.items);
    match bucket.next {
        Some(next) => tuple(vec![items, next]),
        None => tuple(vec![items]),
    }
}

/// Returns the state of a BTree or a tree set, as `BTree_getstate` gives
/// it.
pub fn tree_node(tree: TreeNodes) -> Node {
    match tree {
        TreeNodes::Empty => Node::None,
        TreeNodes::Inline(bucket) => tuple(vec![tuple(vec![bucket_node(bucket)])]),
        TreeNodes::Children {
            children,
            keys,
            first,
        } => {
            let mut data = Vec::with_capacity(children.len() + keys.len());
            let mut keys = keys.into_iter();
            for (i, child) in children.into_iter().enumerate() {
                if i > 0 {
                    data.extend(keys.next());
                }
                data.push(child);
            }
            tuple(vec![tuple(data), first])
        }
    }
}

/// Splits `bucket`, which an insert took above its largest size, as
/// `bucket_split` of BTrees does. The bucket keeps its first `len / 2`
/// keys, and the returned bucket gets the other keys and the next bucket
/// of `bucket`. Then `next`, the persistent reference to the returned
/// bucket, is the next bucket of `bucket`. The parent of `bucket` takes
/// the returned bucket after it, with its first key.
pub fn split_bucket(bucket: &mut BucketNodes, next: Node, mapping: bool) -> BucketNodes {
    let width = if mapping { 2 } else { 1 };
    let index = bucket.items.len() / width / 2;
    let items = bucket.items.split_off(index * width);
    BucketNodes {
        items,
        next: bucket.next.replace(next),
    }
}

/// Returns a copy of a key or a value of a bucket without memo puts or
/// gets: a scalar, a class, or a persistent reference whose id is a
/// scalar or a tuple of scalars and classes, such as `(oid, class)`.
/// `None` for another node. The copy has a fixed depth, so it needs no
/// stack.
pub fn detach(resolver: &Resolver<'_>, node: &Node) -> Option<Node> {
    match resolver.resolve(node)? {
        Node::Persistent(id) => {
            let id = match resolver.resolve(id)? {
                Node::Tuple(items) => Node::Tuple(Tuple {
                    items: items
                        .items
                        .iter()
                        .map(|item| scalar(resolver, item))
                        .collect::<Option<Vec<_>>>()?,
                    marked: items.marked,
                }),
                other => scalar(resolver, other)?,
            };
            Some(Node::Persistent(Box::new(id)))
        }
        other => scalar(resolver, other),
    }
}

/// Returns a copy of a persistent reference, as [`detach`] does. `None`
/// for another node.
fn reference(resolver: &Resolver<'_>, node: &Node) -> Option<Node> {
    detach(resolver, node).filter(|node| matches!(node, Node::Persistent(_)))
}

/// Returns a copy of a scalar or a class node. `None` for another node.
fn scalar(resolver: &Resolver<'_>, node: &Node) -> Option<Node> {
    match resolver.resolve(node)? {
        node @ (Node::None
        | Node::Bool(_)
        | Node::Int(_)
        | Node::Float(_)
        | Node::Bytes(_)
        | Node::ByteString(_)
        | Node::Unicode(_)
        | Node::Global(_)) => Some(node.clone()),
        _ => None,
    }
}

/// Returns a tuple node of `items`, in the form that the pickler of
/// protocol 3 writes: TUPLE1 to TUPLE3 for up to three items, else MARK
/// and TUPLE.
fn tuple(items: Vec<Node>) -> Node {
    let marked = items.len() > 3;
    Node::Tuple(Tuple { items, marked })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode_record;

    #[test]
    fn classify_names_every_family_and_shape() {
        assert_eq!(classify("BTrees.Length", "Length"), Some(Class::Length));
        let io = Family {
            keys: KeyType::Int32,
            values: ValueType::Object,
        };
        assert_eq!(
            classify("BTrees.IOBTree", "IOBucket"),
            Some(Class::Family(Shape::Bucket, io))
        );
        assert_eq!(
            classify("BTrees.IOBTree", "IOBTree"),
            Some(Class::Family(Shape::Tree, io))
        );
        let qf = Family {
            keys: KeyType::Uint64,
            values: ValueType::Float32,
        };
        assert_eq!(
            classify("BTrees.QFBTree", "QFTreeSet"),
            Some(Class::Family(Shape::TreeSet, qf))
        );
        for (module, name) in [
            ("BTrees.fsBTree", "fsBucket"),
            ("BTrees.OOBTree", "IOBucket"),
            ("BTrees.OFBTree", "OFBucket"),
            ("BTrees.OOBTree", "OOBTreeItems"),
            ("persistent.mapping", "PersistentMapping"),
        ] {
            assert_eq!(classify(module, name), None, "{module}.{name}");
        }
    }

    #[test]
    fn stored_values_take_the_c_types() {
        assert_eq!(KeyType::Int32.stored(Value::Int(1 << 31)), None);
        assert_eq!(KeyType::Uint32.stored(Value::Int(-1)), None);
        assert_eq!(KeyType::Int64.stored(Value::Bool(true)), None);
        assert_eq!(
            KeyType::Uint64.stored(Value::Int(u64::MAX.into())),
            Some(Value::Int(u64::MAX.into()))
        );
        assert_eq!(
            ValueType::Float32.stored(Value::Float(0.1)),
            Some(Value::Float(f64::from(0.1f32)))
        );
        assert_eq!(ValueType::Float32.stored(Value::Int(1)), None);
    }

    /// Loads the state pickle `state` of a record of `m.C`.
    fn load(heap: &mut Heap, state: &[u8]) -> Value {
        let record = [&b"\x80\x03cm\nC\nq\x00."[..], state].concat();
        heap.load(&decode_record(&record).unwrap()).unwrap().1
    }

    #[test]
    fn bucket_and_tree_states_read_and_build() {
        let mut heap = Heap::new();
        // ((((1, 2),),),): an IIBTree of one inline bucket.
        let state = load(
            &mut heap,
            b"\x80\x03K\x01K\x02\x86q\x01\x85q\x02\x85q\x03\x85q\x04.",
        );
        let Some(TreeState::Inline(bucket)) = tree_state(&heap, state) else {
            panic!("{state:?}");
        };
        let read = bucket_state(&heap, bucket, true).unwrap();
        assert_eq!(read.items, [Value::Int(1), Value::Int(2)]);
        assert_eq!(read.next, None);
        assert_eq!(bucket_state(&heap, bucket, false).unwrap().items.len(), 2);
        let built = new_bucket_state(&mut heap, read.items, None);
        let tree = new_tree_state(&mut heap, built);
        let mut pickler = crate::python::Pickler::new(&heap);
        pickler.dump(tree).unwrap();
        assert_eq!(
            pickler.into_bytes(),
            b"\x80\x03K\x01K\x02\x86q\x00\x85q\x01\x85q\x02\x85q\x03."
        );
        assert_eq!(tree_state(&heap, Value::None), Some(TreeState::Empty));
        // A tree of two buckets: (children, firstbucket).
        let split = load(&mut heap, b"\x80\x03NN\x86q\x01.");
        assert_eq!(tree_state(&heap, split), Some(TreeState::Split));
        // Odd items are another shape for a bucket.
        let odd = load(&mut heap, b"\x80\x03K\x01\x85q\x01\x85q\x02.");
        assert_eq!(bucket_state(&heap, odd, true), None);
        assert!(bucket_state(&heap, odd, false).is_some());
    }

    #[test]
    fn the_largest_sizes_are_those_of_btrees() {
        let family = |keys, values| Family { keys, values };
        let oo = family(KeyType::Object, ValueType::Object);
        let oi = family(KeyType::Object, ValueType::Int32);
        let io = family(KeyType::Int32, ValueType::Object);
        let ii = family(KeyType::Int32, ValueType::Int32);
        let lq = family(KeyType::Int64, ValueType::Uint64);
        assert_eq!((max_leaf_size(oo), max_internal_size(oo)), (30, 250));
        assert_eq!((max_leaf_size(oi), max_internal_size(oi)), (60, 250));
        assert_eq!((max_leaf_size(io), max_internal_size(io)), (60, 500));
        assert_eq!((max_leaf_size(ii), max_internal_size(ii)), (120, 500));
        assert_eq!((max_leaf_size(lq), max_internal_size(lq)), (120, 500));
    }

    /// Returns the tree of a record of `m.C` with the state pickle `state`,
    /// and a BINPUT 0 of the class.
    fn record(state: &[u8]) -> crate::Tree {
        let record = [&b"\x80\x03cm\nC\nq\x00.\x80\x03"[..], state, b"."].concat();
        decode_record(&record).unwrap()
    }

    /// The pickle of a persistent reference `(oid, class)` to the oid `n`,
    /// with a BINGET 0 of the class.
    fn reference_pickle(n: u8) -> Vec<u8> {
        [&b"C\x08\0\0\0\0\0\0\0"[..], &[n], b"h\x00\x86Q"].concat()
    }

    /// The pickle of the str `text`: BINUNICODE.
    fn text_pickle(text: &str) -> Vec<u8> {
        let len = u32::try_from(text.len()).unwrap().to_le_bytes();
        [&b"X"[..], &len, text.as_bytes()].concat()
    }

    #[test]
    fn tree_nodes_read_without_memo_and_build_the_same_state() {
        // An OOBTree of one inline bucket: (((("a", ref 1, "b", ref 2),),),).
        let state = [
            &b"("[..],
            &text_pickle("a"),
            &reference_pickle(1),
            &text_pickle("b"),
            &reference_pickle(2),
            b"t\x85\x85\x85",
        ]
        .concat();
        let tree = record(&state);
        let resolver = tree.resolver();
        let Some(TreeNodes::Inline(bucket)) = read_tree(&resolver, tree.state(), true) else {
            panic!("{:?}", tree.state());
        };
        assert_eq!(bucket.items.len(), 4);
        assert!(bucket.next.is_none());
        // The class of each reference is a GLOBAL now, not a memo get.
        let Node::Persistent(id) = &bucket.items[1] else {
            panic!("{:?}", bucket.items[1]);
        };
        let Node::Tuple(id) = &**id else {
            panic!("{id:?}");
        };
        assert!(matches!(&id.items[1], Node::Global(global) if global.name == "C"));
        let built = tree_node(TreeNodes::Inline(bucket.clone()));
        let again = decode_record(&crate::encode_with_state(&tree, &built).unwrap()).unwrap();
        assert_eq!(
            read_tree(&again.resolver(), again.state(), true),
            Some(TreeNodes::Inline(bucket))
        );

        // A tree of two buckets: ((ref 1, "m", ref 2), ref 1).
        let state = [
            &b"("[..],
            &reference_pickle(1),
            &text_pickle("m"),
            &reference_pickle(2),
            b"t",
            &reference_pickle(1),
            b"\x86",
        ]
        .concat();
        let tree = record(&state);
        let read = read_tree(&tree.resolver(), tree.state(), true).unwrap();
        let TreeNodes::Children {
            children,
            keys,
            first,
        } = &read
        else {
            panic!("{read:?}");
        };
        assert_eq!((children.len(), keys.len()), (2, 1));
        assert_eq!(first, &children[0]);
        let built = tree_node(read.clone());
        let again = decode_record(&crate::encode_with_state(&tree, &built).unwrap()).unwrap();
        assert_eq!(
            read_tree(&again.resolver(), again.state(), true),
            Some(read)
        );
        assert_eq!(
            read_tree(&tree.resolver(), &Node::None, true),
            Some(TreeNodes::Empty)
        );
        // A child that is not a persistent reference is another shape.
        let state = [&b"(K\x01"[..], &text_pickle("m"), b"K\x02tN\x86"].concat();
        let tree = record(&state);
        assert_eq!(read_tree(&tree.resolver(), tree.state(), true), None);
    }

    #[test]
    fn a_split_keeps_the_first_half_and_links_the_new_bucket() {
        let key = |i: usize| Node::Unicode(crate::Unicode::Binary(format!("k{i:02}")));
        let mut items = Vec::new();
        for i in 0..31 {
            items.push(key(i));
            items.push(Node::None);
        }
        let old_next = Node::Persistent(Box::new(Node::None));
        let mut bucket = BucketNodes {
            items,
            next: Some(old_next.clone()),
        };
        let new_next = Node::Persistent(Box::new(Node::Bool(crate::Bool::New(true))));
        let right = split_bucket(&mut bucket, new_next.clone(), true);
        // Of 31 keys, the bucket keeps 15 and the new bucket gets 16.
        assert_eq!(bucket.items.len(), 30);
        assert_eq!(right.items.len(), 32);
        assert_eq!(right.items[0], key(15));
        assert_eq!(bucket.next, Some(new_next));
        assert_eq!(right.next, Some(old_next));
        // Of a set of 5 keys, the bucket keeps 2.
        let mut set = BucketNodes {
            items: (0..5).map(key).collect(),
            next: None,
        };
        let right = split_bucket(&mut set, Node::None, false);
        assert_eq!((set.items.len(), right.items.len()), (2, 3));
        assert_eq!(right.next, None);
    }
}
