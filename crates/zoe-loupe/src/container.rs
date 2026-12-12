//! The Plone-aware container writes. An item of a folder with the data
//! structures of `BTreeFolder2` goes into or out of its `OOBTree` `_tree`
//! of the items by id, its `Length` `_count`, and its `OOBTree`
//! `_mt_index` of an `OIBTree` of ids for each meta type, as `_setOb` and
//! `_delOb` of `BTreeFolder2` change them.
//!
//! The BTrees change as their C code changes them (`_BTree_set` of
//! `BTreeTemplate.c`):
//!
//! - An insert into a bucket that takes it above `max_leaf_size` splits
//!   it: the bucket keeps the first half of its keys, a new bucket after
//!   it in the chain gets the rest, and the parent takes the new bucket
//!   after the bucket, with its first key. An inline bucket that splits
//!   gives a root of two new buckets. An insert that takes a node below
//!   the root above `max_internal_size`, or the root to twice it, needs a
//!   split of a node of the tree: the write refuses it.
//! - A removal of the key that separates a child from the child before it
//!   puts the new first key of the child in its place, at each level. A
//!   removal that empties a bucket takes it out of its parent and out of
//!   the chain: the bucket before it gets its next bucket, or the parent
//!   gets a new first bucket. The empty bucket keeps its next bucket, as
//!   BTrees writes it. A removal that empties the first bucket of a node
//!   below the root is refused.
//!
//! The keys are strs. A key whose raw-unicode-escape holds an escape of a
//! surrogate or of a code point out of range is refused, because Loupe
//! cannot compare it as Python does. After the write, a check reads
//! `_tree` and `_mt_index` as the plan leaves them, as `BTrees.check.check`
//! does, and refuses the plan unless `_count` is the number of keys of
//! `_tree` and `_mt_index` holds only ids of `_tree`, each under one meta
//! type.
//!
//! A folder of `plone.folder` can keep the order of its items in its
//! annotations, and Plone lists the items from that order. Loupe does not
//! write the order, so it refuses each write in a folder that keeps one,
//! with `OrderedFolder`.

use std::collections::{BTreeMap, BTreeSet};

use zoe_core::Oid;
use zoe_pickle::btrees::{self, BucketNodes, Class, Family, KeyType, Shape, TreeNodes, ValueType};
use zoe_pickle::{Bytes, Global, Node, Resolver, Tree, Tuple, Unicode};

use crate::crud::{Link, Note, Work, new_record, refused};
use crate::edit::value::{int_node, reference_node};
use crate::{Error, Result, path, text};

/// The class of the length of a folder.
const LENGTH: (&str, &str) = ("BTrees.Length", "Length");

/// The class of the ids of a meta type.
const IDS: (&str, &str) = ("BTrees.OIBTree", "OIBTree");

/// The data structures of a folder.
struct Folder {
    /// The oid of the folder.
    oid: Oid,
    /// The items by id.
    tree: Oid,
    /// The number of items.
    count: Oid,
    /// The ids of each meta type.
    index: Oid,
}

/// A BTree with str keys that the plan changes.
struct Btree {
    /// The oid of its root.
    root: Oid,
    /// Its family.
    family: Family,
    /// The module of its classes.
    module: String,
    /// The two letters of its family.
    letters: String,
}

impl Btree {
    /// The class of a bucket of the tree.
    fn bucket_class(&self) -> (String, String) {
        (self.module.clone(), format!("{}Bucket", self.letters))
    }

    /// The class of a node of the tree.
    fn tree_class(&self) -> (String, String) {
        (self.module.clone(), format!("{}BTree", self.letters))
    }

    /// A persistent reference to the bucket `oid`.
    fn bucket_reference(&self, oid: Oid) -> Node {
        reference_node(oid, Some(self.bucket_class()))
    }
}

/// A node of a BTree, read for a write.
enum Read {
    /// A BTree node.
    Tree(TreeNodes),
    /// A bucket.
    Bucket(BucketNodes),
}

/// One BTree node on the way from the root to a bucket.
struct Step {
    /// The oid of the node.
    oid: Oid,
    /// The record of the node.
    record: Tree,
    /// Its children.
    children: Vec<Node>,
    /// Its keys: `keys[i]` comes before `children[i + 1]`.
    keys: Vec<Node>,
    /// Its first bucket.
    first: Node,
    /// The index of the child on the way.
    index: usize,
}

impl Step {
    /// The new state of the node.
    fn state(&self) -> Node {
        btrees::tree_node(TreeNodes::Children {
            children: self.children.clone(),
            keys: self.keys.clone(),
            first: self.first.clone(),
        })
    }
}

/// Insert the reference to `target` into the folder of `link` as the item
/// `id`, as `_setOb` does: `_tree[id]`, `_count` plus one, and `id` in the
/// ids of `meta_type`. Without a meta type, take the meta type of an item
/// of the folder of the class of `target`, else refuse.
pub(crate) fn insert(
    work: &mut Work<'_>,
    link: &Link,
    id: &str,
    target: Oid,
    meta_type: Option<String>,
) -> Result<()> {
    let folder = folder(work, link)?;
    let class = work.class_of(target).map_err(refused)?;
    let meta_type = match meta_type {
        Some(meta_type) => meta_type,
        None => meta_type_of_class(work, &folder, class.as_ref())?.ok_or_else(|| {
            refused(format!(
                "oid {}: no meta type for the item {id}: give the meta type",
                target.repr()
            ))
        })?,
    };
    let tree = btree(work, folder.tree, ValueType::Object)?;
    insert_key(work, &tree, id, reference_node(target, class))
        .map_err(|error| in_folder(error, &folder, "_tree"))?;
    change_count(work, folder.count, 1)?;
    let index = btree(work, folder.index, ValueType::Object)?;
    match get(work, &index, &meta_type)? {
        Some(value) => {
            let oid = reference_oid(&value).ok_or_else(|| {
                refused(format!(
                    "the meta type {meta_type} of _mt_index is not a reference"
                ))
            })?;
            let ids = btree(work, oid, ValueType::Int32)?;
            insert_key(work, &ids, id, int_node(1))
                .map_err(|error| in_folder(error, &folder, "_mt_index"))?;
        }
        None => {
            let class = (IDS.0.to_owned(), IDS.1.to_owned());
            let ids = work.new_oid(Some(class.clone()))?;
            let bucket = BucketNodes {
                items: vec![key_node(id), int_node(1)],
                next: None,
            };
            let state = btrees::tree_node(TreeNodes::Inline(bucket));
            work.write(ids, new_record(IDS.0, IDS.1, &state)?);
            insert_key(work, &index, &meta_type, reference_node(ids, Some(class)))?;
        }
    }
    check(work, &folder)
}

/// Remove the item `id`, a reference to `target`, from the folder of
/// `link`, as `_delOb` does: `_tree[id]`, `_count` minus one, and `id` in
/// the ids of its meta type. A meta type without ids leaves `_mt_index`.
/// Return the meta type that held the id.
pub(crate) fn remove(
    work: &mut Work<'_>,
    link: &Link,
    id: &str,
    target: Oid,
) -> Result<Option<String>> {
    let folder = folder(work, link)?;
    let tree = btree(work, folder.tree, ValueType::Object)?;
    let value = remove_key(work, &tree, id).map_err(|error| in_folder(error, &folder, "_tree"))?;
    if reference_oid(&value) != Some(target) {
        return Err(refused(format!(
            "the item {id} of the folder {} is not a reference to oid {}",
            folder.oid.repr(),
            target.repr()
        )));
    }
    change_count(work, folder.count, -1)?;
    let index = btree(work, folder.index, ValueType::Object)?;
    let mut found = None;
    for (meta_type, value) in walk(work, &index)? {
        let oid = reference_oid(&value).ok_or_else(|| {
            refused(format!(
                "the meta type {meta_type} of _mt_index is not a reference"
            ))
        })?;
        let ids = btree(work, oid, ValueType::Int32)?;
        if get(work, &ids, id)?.is_none() {
            continue;
        }
        if found.is_some() {
            return Err(refused(format!(
                "the folder {} indexes the item {id} under two meta types",
                folder.oid.repr()
            )));
        }
        remove_key(work, &ids, id)?;
        if walk(work, &ids)?.is_empty() {
            remove_key(work, &index, &meta_type)?;
            work.note(Note::EmptyMetaType {
                meta_type: meta_type.clone(),
                ids: oid,
            });
        }
        found = Some(meta_type);
    }
    check(work, &folder)?;
    Ok(found)
}

/// Read the folder of `link` at the serial that the pane read, and mark it
/// read-current.
fn folder(work: &mut Work<'_>, link: &Link) -> Result<Folder> {
    let record = work.read_at(link.container, link.serial)?;
    work.mark(link.container);
    let oid = link.container;
    let tree = decode(oid, &record)?;
    let resolver = tree.resolver();
    let Some(state) = resolver.resolve(tree.state()) else {
        return Err(refused(format!(
            "oid {}: the state of the container does not resolve",
            oid.repr()
        )));
    };
    let attribute = |name: &str| {
        path::attribute(&resolver, state, name)
            .and_then(|node| path::reference(&resolver, node))
            .ok_or_else(|| {
                refused(format!(
                    "oid {}: the container has no reference {name}: it is not a folder with the data structures of BTreeFolder2",
                    oid.repr()
                ))
            })
    };
    let folder = Folder {
        oid,
        tree: attribute("_tree")?,
        count: attribute("_count")?,
        index: attribute("_mt_index")?,
    };
    if keeps_order(work, &resolver, state, oid)? {
        return Err(Error::OrderedFolder { folder: oid });
    }
    Ok(folder)
}

/// The keys of the annotations where the default ordering of
/// `plone.folder` keeps the order of a folder: the list of the ids, and
/// the position of each id.
const ORDER_KEYS: [&str; 2] = ["plone.folder.ordered.order", "plone.folder.ordered.pos"];

/// Tell if the folder `oid`, with the state `state`, keeps an order of
/// `plone.folder`. Plone lists the items of such a folder from its order,
/// and Loupe does not write the order.
///
/// The folder keeps an order when its `_ordering` is not `unordered`, or
/// when its annotations hold a key of [`ORDER_KEYS`]. Annotations of a
/// form that Loupe does not read are refused, because Loupe cannot tell.
fn keeps_order<'t>(
    work: &Work<'_>,
    resolver: &Resolver<'t>,
    state: &'t Node,
    oid: Oid,
) -> Result<bool> {
    if let Some(ordering) = path::attribute(resolver, state, "_ordering") {
        return Ok(text::text(resolver, ordering).as_deref() != Some("unordered"));
    }
    let Some(annotations) = path::attribute(resolver, state, "__annotations__") else {
        return Ok(false);
    };
    let unknown = || {
        refused(format!(
            "oid {}: Loupe does not read the annotations of the folder, so it cannot tell if the folder keeps an order of plone.folder",
            oid.repr()
        ))
    };
    if let Some(annotations) = path::reference(resolver, annotations) {
        for key in ORDER_KEYS {
            match path::btree_has(work.view(), annotations, key)? {
                Some(true) => return Ok(true),
                Some(false) => {}
                None => return Err(unknown()),
            }
        }
        return Ok(false);
    }
    match resolver.resolve(annotations) {
        Some(dict @ Node::Dict(_)) => Ok(ORDER_KEYS
            .iter()
            .any(|key| path::attribute(resolver, dict, key).is_some())),
        _ => Err(unknown()),
    }
}

/// Read the class of the BTree `oid`, which must be a BTree of str keys of
/// the family `O` and `values`.
fn btree(work: &mut Work<'_>, oid: Oid, values: ValueType) -> Result<Btree> {
    let record = work.read(oid)?;
    let (module, name) = zoe_pickle::decode_class_name(&record)
        .ok()
        .flatten()
        .ok_or_else(|| {
            refused(format!(
                "oid {}: the class pickle names no class",
                oid.repr()
            ))
        })?;
    let wanted = Family {
        keys: KeyType::Object,
        values,
    };
    let letters = match btrees::classify(&module, &name) {
        Some(Class::Family(Shape::Tree, family)) if family == wanted => {
            name.strip_suffix("BTree").unwrap_or_default().to_owned()
        }
        _ => {
            return Err(refused(format!(
                "oid {}: the class {module}.{name} is not the BTree that a folder of BTreeFolder2 holds",
                oid.repr()
            )));
        }
    };
    Ok(Btree {
        root: oid,
        family: wanted,
        module,
        letters,
    })
}

/// Add the oid of the folder and the name of its structure to a refusal.
fn in_folder(error: Error, folder: &Folder, name: &str) -> Error {
    match error {
        Error::Edit { at, reason } => Error::Edit {
            at,
            reason: format!("the {name} of the folder {}: {reason}", folder.oid.repr()),
        },
        other => other,
    }
}

/// Add `delta` to the `Length` of the oid `oid`.
fn change_count(work: &mut Work<'_>, oid: Oid, delta: i128) -> Result<()> {
    let record = work.read(oid)?;
    let class = zoe_pickle::decode_class_name(&record).ok().flatten();
    if class
        .as_ref()
        .map(|(module, name)| (module.as_str(), name.as_str()))
        != Some(LENGTH)
    {
        return Err(refused(format!(
            "oid {}: the _count of the folder is not a BTrees.Length.Length",
            oid.repr()
        )));
    }
    let tree = decode(oid, &record)?;
    let resolver = tree.resolver();
    let value = match resolver.resolve(tree.state()) {
        Some(Node::Int(int)) => int.to_i128(),
        _ => None,
    }
    .ok_or_else(|| {
        refused(format!(
            "oid {}: the state of the Length is not an int",
            oid.repr()
        ))
    })?;
    let value = value + delta;
    if value < 0 {
        return Err(refused(format!(
            "oid {}: the Length of the folder would go below 0",
            oid.repr()
        )));
    }
    rewrite(work, oid, &tree, &int_node(value))
}

/// Read the node `oid` of the BTree `bt` as the plan leaves it: a BTree
/// node or a bucket of its family.
fn read_node(work: &mut Work<'_>, bt: &Btree, oid: Oid) -> Result<(Tree, Read)> {
    let record = work.read(oid)?;
    let tree = decode(oid, &record)?;
    let class = tree
        .class_name()
        .map(|(module, name)| (module.to_owned(), name.to_owned()));
    let shape = |state: Option<Read>| {
        state.ok_or_else(|| {
            refused(format!(
                "oid {}: the state is not one that the BTree writes",
                oid.repr()
            ))
        })
    };
    let resolver = tree.resolver();
    let read = if class == Some(bt.bucket_class()) {
        shape(btrees::read_bucket(&resolver, tree.state(), true).map(Read::Bucket))?
    } else if class == Some(bt.tree_class()) {
        shape(btrees::read_tree(&resolver, tree.state(), true).map(Read::Tree))?
    } else {
        return Err(refused(format!(
            "oid {}: a node of the BTree {} has another class",
            oid.repr(),
            bt.root.repr()
        )));
    };
    drop(resolver);
    Ok((tree, read))
}

/// Read the root of the BTree `bt`.
fn read_root(work: &mut Work<'_>, bt: &Btree) -> Result<(Tree, TreeNodes)> {
    match read_node(work, bt, bt.root)? {
        (tree, Read::Tree(state)) => Ok((tree, state)),
        (_, Read::Bucket(_)) => Err(refused(format!(
            "oid {}: the root of the BTree is a bucket",
            bt.root.repr()
        ))),
    }
}

/// Return the index of the child whose keys hold `key`: the number of the
/// keys between the children that are at most `key`, as `BTREE_SEARCH`
/// gives it.
fn search(keys: &[Node], key: &str) -> Result<usize> {
    let mut count = 0;
    for separator in keys {
        if key_text(separator)?.as_str() <= key {
            count += 1;
        }
    }
    Ok(count)
}

/// Walk from the root of `bt` to the bucket that holds `key`. Return the
/// steps, the oid of the bucket, its record and its state. Mark each node
/// on the way read-current, as `_BTree_set` does. `None` for a root that
/// is empty or inline.
fn descend(
    work: &mut Work<'_>,
    bt: &Btree,
    root: Tree,
    state: TreeNodes,
    key: &str,
) -> Result<(Vec<Step>, Oid, Tree, BucketNodes)> {
    let mut path = Vec::new();
    let (mut oid, mut record, mut state) = (bt.root, root, state);
    loop {
        let TreeNodes::Children {
            children,
            keys,
            first,
        } = state
        else {
            return Err(refused(format!(
                "oid {}: a node below the root of the BTree is empty or inline",
                oid.repr()
            )));
        };
        work.mark(oid);
        let index = search(&keys, key)?;
        let child = reference_oid(&children[index])
            .ok_or_else(|| refused(format!("oid {}: a child is not a reference", oid.repr())))?;
        path.push(Step {
            oid,
            record,
            children,
            keys,
            first,
            index,
        });
        match read_node(work, bt, child)? {
            (tree, Read::Tree(next)) => (oid, record, state) = (child, tree, next),
            (tree, Read::Bucket(bucket)) => return Ok((path, child, tree, bucket)),
        }
    }
}

/// Insert `key` with `value` into the BTree `bt`. A key that the tree
/// holds is refused.
fn insert_key(work: &mut Work<'_>, bt: &Btree, key: &str, value: Node) -> Result<()> {
    let (root, state) = read_root(work, bt)?;
    let max_leaf = btrees::max_leaf_size(bt.family);
    match state {
        TreeNodes::Empty => {
            let bucket = BucketNodes {
                items: vec![key_node(key), value],
                next: None,
            };
            rewrite(
                work,
                bt.root,
                &root,
                &btrees::tree_node(TreeNodes::Inline(bucket)),
            )
        }
        TreeNodes::Inline(mut bucket) => {
            put(&mut bucket, key, value)?;
            if bucket.items.len() / 2 <= max_leaf {
                let state = btrees::tree_node(TreeNodes::Inline(bucket));
                return rewrite(work, bt.root, &root, &state);
            }
            // The inline bucket and the new bucket get oids, as the commit
            // of BTrees gives them to the two buckets of a root.
            let (module, name) = bt.bucket_class();
            let left = work.new_oid(Some(bt.bucket_class()))?;
            let right = work.new_oid(Some(bt.bucket_class()))?;
            let split = btrees::split_bucket(&mut bucket, bt.bucket_reference(right), true);
            let separator = split.items[0].clone();
            work.write(
                left,
                new_record(&module, &name, &btrees::bucket_node(bucket))?,
            );
            work.write(
                right,
                new_record(&module, &name, &btrees::bucket_node(split))?,
            );
            let state = btrees::tree_node(TreeNodes::Children {
                children: vec![bt.bucket_reference(left), bt.bucket_reference(right)],
                keys: vec![separator],
                first: bt.bucket_reference(left),
            });
            rewrite(work, bt.root, &root, &state)
        }
        state @ TreeNodes::Children { .. } => {
            let (mut path, oid, record, mut bucket) = descend(work, bt, root, state, key)?;
            put(&mut bucket, key, value)?;
            if bucket.items.len() / 2 <= max_leaf {
                return rewrite(work, oid, &record, &btrees::bucket_node(bucket));
            }
            let (module, name) = bt.bucket_class();
            let new = work.new_oid(Some(bt.bucket_class()))?;
            let split = btrees::split_bucket(&mut bucket, bt.bucket_reference(new), true);
            let separator = split.items[0].clone();
            rewrite(work, oid, &record, &btrees::bucket_node(bucket))?;
            work.write(
                new,
                new_record(&module, &name, &btrees::bucket_node(split))?,
            );
            let depth = path.len();
            let parent = path.last_mut().expect("a descent has a step");
            parent
                .children
                .insert(parent.index + 1, bt.bucket_reference(new));
            parent.keys.insert(parent.index, separator);
            let max_internal = btrees::max_internal_size(bt.family);
            let len = parent.children.len();
            if depth == 1 && len >= 2 * max_internal {
                return Err(refused(format!(
                    "the insert of {key} splits the root of the BTree {}: Loupe does not split a node of a BTree",
                    bt.root.repr()
                )));
            }
            if depth > 1 && len > max_internal {
                return Err(refused(format!(
                    "the insert of {key} splits a node of the BTree {}: Loupe does not split a node of a BTree",
                    bt.root.repr()
                )));
            }
            let state = parent.state();
            rewrite(work, parent.oid, &parent.record, &state)
        }
    }
}

/// Remove `key` from the BTree `bt`, and return its value. A key that the
/// tree does not hold is refused.
fn remove_key(work: &mut Work<'_>, bt: &Btree, key: &str) -> Result<Node> {
    let (root, state) = read_root(work, bt)?;
    match state {
        TreeNodes::Empty => Err(absent(key)),
        TreeNodes::Inline(mut bucket) => {
            let value = take(&mut bucket, key)?;
            let state = if bucket.items.is_empty() {
                TreeNodes::Empty
            } else {
                TreeNodes::Inline(bucket)
            };
            rewrite(work, bt.root, &root, &btrees::tree_node(state))?;
            Ok(value)
        }
        state @ TreeNodes::Children { .. } => {
            let (mut path, oid, record, mut bucket) = descend(work, bt, root, state, key)?;
            let value = take(&mut bucket, key)?;
            if let Some(first) = bucket.items.first().cloned() {
                rewrite(work, oid, &record, &btrees::bucket_node(bucket))?;
                // The new first key of a child takes the place of the key
                // that separated it, at each level.
                for step in &mut path {
                    if step.index > 0 && key_text(&step.keys[step.index - 1])? == key {
                        step.keys[step.index - 1] = first.clone();
                        let state = step.state();
                        rewrite(work, step.oid, &step.record, &state)?;
                    }
                }
                return Ok(value);
            }
            let next = bucket.next.clone();
            rewrite(work, oid, &record, &btrees::bucket_node(bucket))?;
            work.note(Note::EmptyBucket {
                bucket: oid,
                tree: bt.root,
            });
            let depth = path.len();
            let (upper, last) = path.split_at_mut(depth - 1);
            let parent = &mut last[0];
            if parent.index > 0 {
                let previous = reference_oid(&parent.children[parent.index - 1])
                    .ok_or_else(|| refused("a child of the BTree is not a reference"))?;
                let (previous_record, Read::Bucket(mut previous_bucket)) =
                    read_node(work, bt, previous)?
                else {
                    return Err(refused(format!(
                        "oid {}: a sibling of a bucket is not a bucket",
                        previous.repr()
                    )));
                };
                previous_bucket.next = next;
                rewrite(
                    work,
                    previous,
                    &previous_record,
                    &btrees::bucket_node(previous_bucket),
                )?;
                parent.children.remove(parent.index);
                parent.keys.remove(parent.index - 1);
            } else {
                if depth > 1 {
                    return Err(refused(format!(
                        "the removal of {key} empties the first bucket of a node of the BTree {}: Loupe does not write it",
                        bt.root.repr()
                    )));
                }
                parent.children.remove(0);
                if !parent.keys.is_empty() {
                    parent.keys.remove(0);
                }
                if parent.children.is_empty() {
                    return rewrite(work, parent.oid, &parent.record, &Node::None).map(|()| value);
                }
                parent.first = next.ok_or_else(|| {
                    refused(format!(
                        "oid {}: the first bucket of the BTree has no next bucket",
                        oid.repr()
                    ))
                })?;
            }
            let state = parent.state();
            rewrite(work, parent.oid, &parent.record, &state)?;
            for step in upper {
                if step.index > 0 && key_text(&step.keys[step.index - 1])? == key {
                    return Err(refused(format!(
                        "the removal of {key} changes a key of a node of the BTree {}: Loupe does not write it",
                        bt.root.repr()
                    )));
                }
            }
            Ok(value)
        }
    }
}

/// Return the value of `key` in the BTree `bt`, or `None`. Mark each node
/// on the way read-current.
fn get(work: &mut Work<'_>, bt: &Btree, key: &str) -> Result<Option<Node>> {
    let (root, state) = read_root(work, bt)?;
    let bucket = match state {
        TreeNodes::Empty => return Ok(None),
        TreeNodes::Inline(bucket) => {
            work.mark(bt.root);
            bucket
        }
        state @ TreeNodes::Children { .. } => {
            let (_, oid, _, bucket) = descend(work, bt, root, state, key)?;
            work.mark(oid);
            bucket
        }
    };
    Ok(position(&bucket, key)?
        .ok()
        .map(|index| bucket.items[2 * index + 1].clone()))
}

/// Return the position of `key` among the keys of `bucket`: `Ok` where it
/// is, `Err` where it goes.
fn position(bucket: &BucketNodes, key: &str) -> Result<std::result::Result<usize, usize>> {
    let keys = bucket
        .items
        .iter()
        .step_by(2)
        .map(key_text)
        .collect::<Result<Vec<_>>>()?;
    Ok(keys.binary_search_by(|probe| probe.as_str().cmp(key)))
}

/// Put `key` with `value` into `bucket`, in key order. A key that the
/// bucket holds is refused.
fn put(bucket: &mut BucketNodes, key: &str, value: Node) -> Result<()> {
    match position(bucket, key)? {
        Ok(_) => Err(refused(format!("the folder holds the id {key}"))),
        Err(index) => {
            bucket.items.insert(2 * index, value);
            bucket.items.insert(2 * index, key_node(key));
            Ok(())
        }
    }
}

/// Take `key` out of `bucket`, and return its value. A key that the bucket
/// does not hold is refused.
fn take(bucket: &mut BucketNodes, key: &str) -> Result<Node> {
    match position(bucket, key)? {
        Ok(index) => {
            let value = bucket.items.remove(2 * index + 1);
            bucket.items.remove(2 * index);
            Ok(value)
        }
        Err(_) => Err(absent(key)),
    }
}

/// The refusal of a key that a BTree does not hold.
fn absent(key: &str) -> Error {
    refused(format!("the folder does not hold the id {key}"))
}

/// Return the text of a str key. Another key is refused: the writes order
/// strs only.
fn key_text(node: &Node) -> Result<String> {
    match node {
        Node::Unicode(text) => text::exact_unicode(text).ok_or_else(|| {
            refused("a key of the BTree has a surrogate or a code point out of range")
        }),
        _ => Err(refused("a key of the BTree is not a str")),
    }
}

/// The node of a new str key.
fn key_node(key: &str) -> Node {
    Node::Unicode(Unicode::Binary(key.to_owned()))
}

/// Return the oid of a persistent reference node without memo gets.
fn reference_oid(node: &Node) -> Option<Oid> {
    let Node::Persistent(id) = node else {
        return None;
    };
    let oid = match &**id {
        Node::Tuple(Tuple { items, .. }) => items.first()?,
        other => other,
    };
    let bytes = match oid {
        Node::Bytes(Bytes { data, .. }) => data.clone(),
        Node::ByteString(string) => text::byte_string(string),
        _ => return None,
    };
    Some(Oid(u64::from_be_bytes(bytes.try_into().ok()?)))
}

/// Return the class of a persistent reference node, when its id names it.
fn reference_class(node: &Node) -> Option<(String, String)> {
    let Node::Persistent(id) = node else {
        return None;
    };
    match &**id {
        Node::Tuple(Tuple { items, .. }) => match items.get(1)? {
            Node::Global(Global { module, name }) => Some((module.clone(), name.clone())),
            _ => None,
        },
        _ => None,
    }
}

/// Decode the record of `oid`.
fn decode(oid: Oid, record: &[u8]) -> Result<Tree> {
    zoe_pickle::decode_record(record).map_err(|source| Error::Refused { oid, source })
}

/// Store the record of `tree` with the new state `state` for `oid`.
fn rewrite(work: &mut Work<'_>, oid: Oid, tree: &Tree, state: &Node) -> Result<()> {
    let record = zoe_pickle::encode_with_state(tree, state)
        .and_then(|record| zoe_pickle::decode_record(&record).map(|_| record))
        .map_err(|source| Error::Refused { oid, source })?;
    work.write(oid, record);
    Ok(())
}

/// Return the meta type of an item of `folder` whose class is `class`:
/// the first id of each meta type tells the class of its items.
fn meta_type_of_class(
    work: &mut Work<'_>,
    folder: &Folder,
    class: Option<&(String, String)>,
) -> Result<Option<String>> {
    let Some(class) = class else {
        return Ok(None);
    };
    let tree = btree(work, folder.tree, ValueType::Object)?;
    let index = btree(work, folder.index, ValueType::Object)?;
    for (meta_type, value) in walk(work, &index)? {
        let Some(ids) = reference_oid(&value) else {
            continue;
        };
        let ids = btree(work, ids, ValueType::Int32)?;
        let Some((id, _)) = walk(work, &ids)?.into_iter().next() else {
            continue;
        };
        let Some(item) = get(work, &tree, &id)? else {
            continue;
        };
        let item_class = match reference_class(&item) {
            Some(item_class) => Some(item_class),
            None => match reference_oid(&item) {
                Some(oid) => work.class_of(oid).map_err(refused)?,
                None => None,
            },
        };
        if item_class.as_ref() == Some(class) {
            return Ok(Some(meta_type));
        }
    }
    Ok(None)
}

/// Read the BTree `bt` as the plan leaves it, check it as
/// `BTrees.check.check` does, and return its items in key order. The keys
/// of each node and each bucket rise, each key lies between the keys of
/// the parent around its child, no bucket below the root is empty, the
/// chain of the next buckets goes through the buckets in key order and
/// ends, and each node names its leftmost bucket as its first bucket.
fn walk(work: &mut Work<'_>, bt: &Btree) -> Result<Vec<(String, Node)>> {
    let unsound =
        |reason: String| refused(format!("the BTree {} is unsound: {reason}", bt.root.repr()));
    let (_, state) = read_root(work, bt)?;
    let mut items = Vec::new();
    // The buckets in key order, with their next buckets.
    let mut leaves: Vec<(Oid, Option<Oid>)> = Vec::new();
    // The first bucket of each node, and the index of its leftmost bucket.
    let mut firsts: Vec<(Oid, usize)> = Vec::new();
    // The nodes to read, with the bounds of their keys.
    let mut stack: Vec<(Oid, Option<String>, Option<String>)> = Vec::new();
    let add = |bucket: &BucketNodes,
               low: &Option<String>,
               high: &Option<String>,
               items: &mut Vec<(String, Node)>|
     -> Result<()> {
        for pair in bucket.items.chunks(2) {
            let key = key_text(&pair[0])?;
            let rises = items.last().is_none_or(|(last, _)| *last < key);
            let above = low.as_ref().is_none_or(|low| *low <= key);
            let below = high.as_ref().is_none_or(|high| key < *high);
            if !(rises && above && below) {
                return Err(unsound(format!("the key {key} is out of order")));
            }
            items.push((key, pair[1].clone()));
        }
        Ok(())
    };
    let push = |stack: &mut Vec<(Oid, Option<String>, Option<String>)>,
                firsts: &mut Vec<(Oid, usize)>,
                leaves: usize,
                children: &[Node],
                keys: &[Node],
                first: &Node,
                low: Option<String>,
                high: Option<String>|
     -> Result<()> {
        let keys = keys.iter().map(key_text).collect::<Result<Vec<_>>>()?;
        if keys.windows(2).any(|pair| pair[0] >= pair[1]) || children.len() != keys.len() + 1 {
            return Err(unsound("the keys of a node do not rise".into()));
        }
        // The keys of a node are inside the bounds that its parent gives.
        let inside = |key: &String| {
            low.as_ref().is_none_or(|low| low <= key) && high.as_ref().is_none_or(|high| key < high)
        };
        if let Some(key) = keys.iter().find(|key| !inside(key)) {
            return Err(unsound(format!(
                "the key {key} of a node is out of the bounds of its parent"
            )));
        }
        let first = reference_oid(first)
            .ok_or_else(|| unsound("a first bucket is not a reference".into()))?;
        firsts.push((first, leaves));
        for (i, child) in children.iter().enumerate().rev() {
            let oid =
                reference_oid(child).ok_or_else(|| unsound("a child is not a reference".into()))?;
            let low = if i == 0 {
                low.clone()
            } else {
                Some(keys[i - 1].clone())
            };
            let high = if i == keys.len() {
                high.clone()
            } else {
                Some(keys[i].clone())
            };
            stack.push((oid, low, high));
        }
        Ok(())
    };
    match state {
        TreeNodes::Empty => return Ok(items),
        TreeNodes::Inline(bucket) => {
            add(&bucket, &None, &None, &mut items)?;
            return Ok(items);
        }
        TreeNodes::Children {
            children,
            keys,
            first,
        } => push(
            &mut stack,
            &mut firsts,
            0,
            &children,
            &keys,
            &first,
            None,
            None,
        )?,
    }
    let mut seen = BTreeSet::new();
    while let Some((oid, low, high)) = stack.pop() {
        if !seen.insert(oid) {
            return Err(unsound(format!("the node {} shows twice", oid.repr())));
        }
        match read_node(work, bt, oid)? {
            (_, Read::Bucket(bucket)) => {
                if bucket.items.is_empty() {
                    return Err(unsound(format!("the bucket {} is empty", oid.repr())));
                }
                add(&bucket, &low, &high, &mut items)?;
                let next = match &bucket.next {
                    Some(next) => Some(
                        reference_oid(next)
                            .ok_or_else(|| unsound("a next bucket is not a reference".into()))?,
                    ),
                    None => None,
                };
                leaves.push((oid, next));
            }
            (
                _,
                Read::Tree(TreeNodes::Children {
                    children,
                    keys,
                    first,
                }),
            ) => push(
                &mut stack,
                &mut firsts,
                leaves.len(),
                &children,
                &keys,
                &first,
                low,
                high,
            )?,
            (_, Read::Tree(_)) => {
                return Err(unsound(format!(
                    "the node {} below the root is empty or inline",
                    oid.repr()
                )));
            }
        }
    }
    for (i, (_, next)) in leaves.iter().enumerate() {
        if *next != leaves.get(i + 1).map(|(oid, _)| *oid) {
            return Err(unsound("the chain of the next buckets is broken".into()));
        }
    }
    for (first, index) in firsts {
        if leaves.get(index).map(|(oid, _)| *oid) != Some(first) {
            return Err(unsound("a first bucket is not the leftmost bucket".into()));
        }
    }
    Ok(items)
}

/// Check that the data structures of `folder` agree, as the plan leaves
/// them: `_tree` and `_mt_index` are sound BTrees, `_count` is the number
/// of keys of `_tree`, and `_mt_index` holds only ids of `_tree`, each
/// under one meta type, and no meta type without ids.
fn check(work: &mut Work<'_>, folder: &Folder) -> Result<()> {
    let disagree = |reason: String| {
        refused(format!(
            "the folder {} would be unsound: {reason}",
            folder.oid.repr()
        ))
    };
    let tree = btree(work, folder.tree, ValueType::Object)?;
    let keys: BTreeSet<String> = walk(work, &tree)?.into_iter().map(|(key, _)| key).collect();
    let record = work.read(folder.count)?;
    let count = decode(folder.count, &record)?;
    let resolver = count.resolver();
    let count = match resolver.resolve(count.state()) {
        Some(Node::Int(int)) => int.to_i128(),
        _ => None,
    };
    drop(resolver);
    if count != Some(keys.len() as i128) {
        return Err(disagree(format!(
            "_count is {count:?} and _tree holds {} keys",
            keys.len()
        )));
    }
    let index = btree(work, folder.index, ValueType::Object)?;
    let mut held: BTreeMap<String, String> = BTreeMap::new();
    for (meta_type, value) in walk(work, &index)? {
        let oid = reference_oid(&value)
            .ok_or_else(|| disagree(format!("the meta type {meta_type} is not a reference")))?;
        let ids = btree(work, oid, ValueType::Int32)?;
        let ids = walk(work, &ids)?;
        if ids.is_empty() {
            return Err(disagree(format!("the meta type {meta_type} has no id")));
        }
        for (id, _) in ids {
            if !keys.contains(&id) {
                return Err(disagree(format!(
                    "_mt_index holds the id {id}, which _tree does not hold"
                )));
            }
            if let Some(other) = held.insert(id.clone(), meta_type.clone()) {
                return Err(disagree(format!(
                    "_mt_index holds the id {id} under {other} and {meta_type}"
                )));
            }
        }
    }
    Ok(())
}
