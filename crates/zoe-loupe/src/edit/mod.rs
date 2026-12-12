//! The edit of a record: a change of the decoded tree of its state, by a
//! JSON pointer of the state, and the encode of the tree.
//!
//! A pointer names a value of the JSON state of the object, as
//! `src/state.rs` gives it: a key of a dict with text keys, `$dict`, the
//! index of a pair and `0` or `1` for another dict, and the index of an
//! item of a tuple or a list. An edit changes the tree at that place
//! only:
//!
//! - `set` replaces the value. A value equal to the old one, with its
//!   type, keeps the old node and its bytes. A date is the one opaque node
//!   that the editor changes: the REDUCE of a `datetime.date`,
//!   `datetime.time` or `datetime.datetime` whose layout
//!   `value::date_bytes` checks takes a new date in its state bytes
//!   only, with the same length, and keeps its class, its memo puts, its
//!   time zone and its fold bit. A reference to an object of the same
//!   class keeps the class node of its persistent id.
//! - `add` adds an item to a list, at an index or at the end (`-`), or a
//!   key to a dict.
//! - `remove` removes an item of a list or a key of a dict.
//!
//! The encoder writes each untouched node in the form that it keeps, so
//! the record changes only where the edit changed it. The editor refuses:
//!
//! - a pointer into an opaque node, a REDUCE or a persistent id, or
//!   through a memo get: the value there is not a value of this place;
//! - a set or a remove of a value that is an opaque node, other than the
//!   date above, or that holds one: each other opaque node, and each node
//!   inside one, stays as it is, byte for byte;
//! - a value whose memo put a memo get at another place uses, and a value
//!   inside such a value: the edit would change both places;
//! - a pointer that names no value.

pub(crate) mod value;

use std::collections::HashSet;

use zoe_pickle::opcode::{BINGET, GET, LONG_BINGET, argument_len, memo_index, memo_puts};
use zoe_pickle::{Batch, Node, Resolver, Tree};

pub use value::Typed;

use crate::{Error, text};
pub(crate) use value::ClassOf;
use value::{Classes, DateBytes};

/// An edit of the state of an object.
///
/// In JSON, an edit is `{"op": "set", "at": "/title", "value": {...}}`,
/// `{"op": "add", ...}` or `{"op": "remove", "at": ...}`. `at` is a JSON
/// pointer into the state. [`Typed`] gives the form of a value.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Edit {
    /// Replace the value at `at`.
    Set {
        /// The pointer of the value.
        at: String,
        /// The new value.
        value: Typed,
    },
    /// Add an item to the list that holds `at`, before the index of the
    /// last segment or at the end for `-`; or add the key of the last
    /// segment to the dict that holds `at`.
    Add {
        /// The pointer of the new value.
        at: String,
        /// The new value.
        value: Typed,
    },
    /// Remove the item or the key at `at`.
    Remove {
        /// The pointer of the value.
        at: String,
    },
}

impl Edit {
    /// Return the pointer of the edit.
    pub fn at(&self) -> &str {
        match self {
            Edit::Set { at, .. } | Edit::Add { at, .. } | Edit::Remove { at } => at,
        }
    }
}

/// What the editor of the window can do with the value at a pointer.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct Field {
    /// The kind of the value: `none`, `bool`, `int`, `float`, `str`,
    /// `bytes`, `date`, `reference`, `list`, `tuple`, `dict` or `other`.
    pub kind: &'static str,
    /// The value, for a kind that a typed editor sets.
    pub value: Option<Typed>,
    /// Why the editor refuses a set of the value, or `None`.
    pub refused: Option<String>,
}

/// One step from a node to a node under it.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// The value of a memo put.
    Put,
    /// An item of a tuple, or of a list counted across its batches.
    Item(usize),
    /// The key of an entry of a dict, counted across its batches.
    Key(usize),
    /// The value of an entry of a dict.
    Value(usize),
    /// The persistent id of a reference.
    Pid,
}

/// A value of the tree that a pointer names.
struct Located<'t> {
    /// The steps from the root of the state to the value.
    steps: Vec<Step>,
    /// The value, with its memo puts.
    node: &'t Node,
    /// The memo puts of the values that hold it.
    holders: Vec<u32>,
}

/// Split a JSON pointer into its segments.
fn segments(at: &str) -> Result<Vec<String>, String> {
    if at.is_empty() {
        return Ok(Vec::new());
    }
    let Some(rest) = at.strip_prefix('/') else {
        return Err(format!("{at}: a pointer starts with /"));
    };
    Ok(rest
        .split('/')
        .map(|segment| segment.replace("~1", "/").replace("~0", "~"))
        .collect())
}

/// The value at `at` in the state of `tree`.
fn locate<'t>(tree: &'t Tree, at: &str) -> Result<Located<'t>, String> {
    let resolver = tree.resolver();
    let segments = segments(at)?;
    let mut located = Located {
        steps: Vec::new(),
        node: tree.state(),
        holders: Vec::new(),
    };
    let mut segments = segments.iter();
    while let Some(segment) = segments.next() {
        // Go through the memo puts of the value that holds the segment.
        let mut node = located.node;
        while let Node::Put(put) = node {
            located.steps.push(Step::Put);
            located.holders.push(put.index);
            node = &put.value;
        }
        let index = |len: usize| -> Result<usize, String> {
            segment
                .parse::<usize>()
                .ok()
                .filter(|index| *index < len && (segment == "0" || !segment.starts_with('0')))
                .ok_or_else(|| format!("{at}: {segment} is no index of the value"))
        };
        let (step, next) = match node {
            Node::Get(_) => {
                return Err(format!(
                    "{at}: a memo get stands for a value that holds it, and another place shares that value"
                ));
            }
            Node::Opaque(_) => {
                return Err(format!(
                    "{at}: the value is inside an opaque node, which Loupe does not edit"
                ));
            }
            Node::Persistent(_) | Node::Reduce(_) | Node::Global(_) => {
                return Err(format!("{at}: Loupe edits this value as a whole"));
            }
            Node::Tuple(tuple) => {
                let i = index(tuple.items.len())?;
                (Step::Item(i), &tuple.items[i])
            }
            Node::List(list) => {
                let i = index(list.items().count())?;
                (Step::Item(i), list.items().nth(i).unwrap_or(node))
            }
            Node::Dict(dict) => {
                let entries: Vec<_> = dict.entries().collect();
                if segment == "$dict" {
                    let pair = segments
                        .next()
                        .and_then(|i| i.parse::<usize>().ok())
                        .filter(|i| *i < entries.len())
                        .ok_or_else(|| format!("{at}: no pair of the dict"))?;
                    match segments.next().map(String::as_str) {
                        Some("0") => (Step::Key(pair), &entries[pair].0),
                        Some("1") => (Step::Value(pair), &entries[pair].1),
                        _ => return Err(format!("{at}: a pair has the items 0 and 1")),
                    }
                } else {
                    // The last entry of a key wins, as in Python.
                    let found = entries
                        .iter()
                        .rposition(|(key, _)| {
                            text::text(&resolver, key).as_deref() == Some(segment)
                        })
                        .ok_or_else(|| format!("{at}: the dict has no key {segment}"))?;
                    (Step::Value(found), &entries[found].1)
                }
            }
            _ => return Err(format!("{at}: {segment} names no value")),
        };
        located.steps.push(step);
        located.node = next;
    }
    Ok(located)
}

/// Return the node at the end of `steps` in `node`.
fn node_at<'n>(mut node: &'n Node, steps: &[Step]) -> &'n Node {
    for step in steps {
        node = match (step, node) {
            (Step::Put, Node::Put(put)) => &put.value,
            (Step::Pid, Node::Persistent(pid)) => pid,
            (Step::Item(i), Node::Tuple(tuple)) => &tuple.items[*i],
            (Step::Item(i), Node::List(list)) => list.items().nth(*i).expect("the item exists"),
            (Step::Key(i), Node::Dict(dict)) => &dict.entries().nth(*i).expect("the entry").0,
            (Step::Value(i), Node::Dict(dict)) => &dict.entries().nth(*i).expect("the entry").1,
            (step, node) => unreachable!("the step {step:?} does not apply to {node:?}"),
        };
    }
    node
}

/// Return the node at the end of `steps` in `state`.
fn node_mut<'n>(mut node: &'n mut Node, steps: &[Step]) -> &'n mut Node {
    for step in steps {
        node = match (step, node) {
            (Step::Put, Node::Put(put)) => &mut put.value,
            (Step::Pid, Node::Persistent(pid)) => pid,
            (Step::Item(i), Node::Tuple(tuple)) => &mut tuple.items[*i],
            (Step::Item(i), Node::List(list)) => {
                let initial = list.initial.iter_mut().flatten();
                let batches = list.batches.iter_mut().flat_map(|batch| &mut batch.items);
                initial.chain(batches).nth(*i).expect("the item exists")
            }
            (Step::Key(i) | Step::Value(i), Node::Dict(dict)) => {
                let initial = dict.initial.iter_mut().flatten();
                let batches = dict.batches.iter_mut().flat_map(|batch| &mut batch.items);
                let entry = initial.chain(batches).nth(*i).expect("the entry exists");
                if matches!(step, Step::Key(_)) {
                    &mut entry.0
                } else {
                    &mut entry.1
                }
            }
            (step, node) => unreachable!("the step {step:?} does not apply to {node:?}"),
        };
    }
    node
}

/// The memo indexes that the opcodes of opaque bytes get.
fn opaque_gets(bytes: &[u8]) -> Vec<u32> {
    let mut gets = Vec::new();
    let mut pos = 0;
    while let Some(&opcode) = bytes.get(pos) {
        let rest = &bytes[pos + 1..];
        let Some(len) = argument_len(opcode, rest) else {
            break;
        };
        if matches!(opcode, BINGET | LONG_BINGET | GET) {
            gets.extend(memo_index(opcode, &rest[..len]));
        }
        pos += 1 + len;
    }
    gets
}

/// The memo uses of a record around one of its values.
#[derive(Default)]
struct Uses {
    /// The indexes that the value and the nodes under it put.
    puts_inside: HashSet<u32>,
    /// The indexes that the nodes outside the value get.
    gets_outside: HashSet<u32>,
    /// The indexes that any node of the record gets.
    gets: HashSet<u32>,
}

/// Collect the memo uses of `tree` around the node `inside`, in both
/// pickles.
fn uses(tree: &Tree, inside: &Node) -> Uses {
    let under: HashSet<*const Node> = inside.walk().map(|node| node as *const Node).collect();
    let mut uses = Uses::default();
    for root in [tree.class(), tree.state()] {
        for node in root.walk() {
            let is_inside = under.contains(&(node as *const Node));
            let (puts, gets) = match node {
                Node::Put(put) => (vec![put.index], Vec::new()),
                Node::Get(get) => (Vec::new(), vec![get.index]),
                Node::Opaque(opaque) => (memo_puts(&opaque.bytes), opaque_gets(&opaque.bytes)),
                _ => continue,
            };
            uses.gets.extend(&gets);
            if is_inside {
                uses.puts_inside.extend(puts);
            } else {
                uses.gets_outside.extend(gets);
            }
        }
    }
    uses
}

/// Refuse a change of `node` at `at` when another place shares it or a
/// value that holds it. `kept` are the memo indexes that the change keeps
/// in their place.
fn check_shared(
    tree: &Tree,
    at: &str,
    node: &Node,
    holders: &[u32],
    kept: &[u32],
) -> Result<(), String> {
    let uses = uses(tree, node);
    if uses
        .puts_inside
        .iter()
        .any(|index| uses.gets_outside.contains(index) && !kept.contains(index))
    {
        return Err(format!(
            "{at}: another place of the record shares the value through a memo get"
        ));
    }
    if holders.iter().any(|index| uses.gets.contains(index)) {
        return Err(format!(
            "{at}: another place of the record shares a value that holds it through a memo get"
        ));
    }
    Ok(())
}

/// Apply `edits` in order to the record `record`, and return the new
/// record. Each edit sees the record that the edits before it give.
pub(crate) fn apply(
    record: &[u8],
    edits: &[Edit],
    class_of: &ClassOf<'_>,
) -> crate::Result<Vec<u8>> {
    let mut record = record.to_vec();
    for edit in edits {
        let refused = |reason: String| Error::Edit {
            at: edit.at().to_owned(),
            reason,
        };
        let tree =
            zoe_pickle::decode_record(&record).map_err(|error| refused(error.to_string()))?;
        let classes = Classes::scan(&record);
        let mut state = tree.state().clone();
        match edit {
            Edit::Set { at, value } => set(&tree, &mut state, at, value, &classes, class_of),
            Edit::Add { at, value } => add(&tree, &mut state, at, value, class_of),
            Edit::Remove { at } => remove(&tree, &mut state, at),
        }
        .map_err(refused)?;
        record = zoe_pickle::encode_with_state(&tree, &state)
            .and_then(|record| {
                // The new record must decode, so the editor never writes
                // bytes that Loupe cannot read again.
                zoe_pickle::decode_record(&record).map(|_| record)
            })
            .map_err(|error| refused(error.to_string()))?;
    }
    Ok(record)
}

fn set(
    tree: &Tree,
    state: &mut Node,
    at: &str,
    value: &Typed,
    classes: &Classes,
    class_of: &ClassOf<'_>,
) -> Result<(), String> {
    let located = locate(tree, at)?;
    let resolver = tree.resolver();
    if value::same(&resolver, located.node, value, classes, 0) {
        return Ok(());
    }
    // A date of a checked layout changes in place: only its state bytes,
    // with the same length and its fold bit. The class, the memo puts and
    // the time zone stay.
    if let Node::Opaque(opaque) = located.node.value()
        && let Some(date) = value::date_bytes(opaque, classes)
    {
        let Typed::Date(text) = value else {
            return Err(format!(
                "{at}: the value is a date, an opaque node that takes only a new date"
            ));
        };
        let state_bytes = date.parse(opaque, text)?;
        check_shared(
            tree,
            at,
            located.node,
            &located.holders,
            &date_kept(opaque, &date),
        )?;
        let Node::Opaque(opaque) = value_mut(node_mut(state, &located.steps)) else {
            unreachable!("the steps lead to the same node")
        };
        opaque.bytes[date.offset..date.offset + state_bytes.len()].copy_from_slice(&state_bytes);
        return Ok(());
    }
    // Any other opaque node stays as it is.
    check_opaque(&resolver, at, located.node)?;
    // A reference to an object of the same class keeps the class.
    if let Typed::Reference(text) = value
        && same_class(tree, state, at, &located, text, class_of)?
    {
        return Ok(());
    }
    // Replace the whole value, with its memo puts.
    let new = value::node(value, class_of, 0)?;
    check_shared(tree, at, located.node, &located.holders, &[])?;
    *node_mut(state, &located.steps) = new;
    Ok(())
}

/// The memo indexes that the opaque bytes of a date put on values that
/// its new state does not change: the class and the time zone.
fn date_kept(opaque: &zoe_pickle::Opaque, date: &DateBytes) -> Vec<u32> {
    memo_puts(&opaque.bytes)
        .into_iter()
        .filter(|index| !date.changed_puts.contains(index))
        .collect()
}

/// Refuse a change of `node` at `at` when it is an opaque node, also
/// through a memo get, or holds one. The editor never replaces or
/// removes an opaque node.
fn check_opaque(resolver: &Resolver<'_>, at: &str, node: &Node) -> Result<(), String> {
    let is_opaque = |node: &Node| matches!(node, Node::Opaque(_));
    if resolver.resolve(node).is_some_and(is_opaque) || node.walk().any(is_opaque) {
        return Err(format!(
            "{at}: the value is or holds an opaque node, which Loupe does not replace"
        ));
    }
    Ok(())
}

/// Go through the memo puts of `node`. Add a step and a holder for each.
fn through_puts<'t>(steps: &mut Vec<Step>, holders: &mut Vec<u32>, mut node: &'t Node) -> &'t Node {
    while let Node::Put(put) = node {
        steps.push(Step::Put);
        holders.push(put.index);
        node = &put.value;
    }
    node
}

/// Return the value of a node under its memo puts.
fn value_mut(mut node: &mut Node) -> &mut Node {
    while let Node::Put(put) = node {
        node = &mut put.value;
    }
    node
}

/// When the value at `at` is a reference `(oid, class)` and the record of
/// the oid of `text` has the same class, replace the oid of the reference
/// only, and return true.
fn same_class(
    tree: &Tree,
    state: &mut Node,
    at: &str,
    located: &Located<'_>,
    text: &str,
    class_of: &ClassOf<'_>,
) -> Result<bool, String> {
    let resolver = tree.resolver();
    let (mut steps, mut holders) = (located.steps.clone(), located.holders.clone());
    let Node::Persistent(pid) = through_puts(&mut steps, &mut holders, located.node) else {
        return Ok(false);
    };
    steps.push(Step::Pid);
    let Node::Tuple(tuple) = through_puts(&mut steps, &mut holders, pid) else {
        return Ok(false);
    };
    let [oid_node, class_node] = &tuple.items[..] else {
        return Ok(false);
    };
    let Some(Node::Global(old)) = resolver.resolve(class_node) else {
        return Ok(false);
    };
    let oid = crate::parse_oid(text).map_err(|error| error.to_string())?;
    if class_of(oid)? != Some((old.module.clone(), old.name.clone())) {
        return Ok(false);
    }
    // A persistent id that another place shares keeps its oid. The caller
    // then replaces the whole reference, or refuses it.
    if check_shared(tree, at, oid_node, &holders, &[]).is_err() {
        return Ok(false);
    }
    steps.push(Step::Item(0));
    *node_mut(state, &steps) = value::oid_node(oid);
    Ok(true)
}

/// Split `at` into the pointer of its parent and its last segment.
fn parent(at: &str) -> Result<(&str, String), String> {
    let (parent, last) = at
        .rsplit_once('/')
        .ok_or_else(|| format!("{at}: the pointer names no item"))?;
    Ok((parent, last.replace("~1", "/").replace("~0", "~")))
}

/// Return the located container at `parent`, its value without its memo
/// puts, and the steps to that value. Refuse a container that another
/// place shares.
fn container<'t>(tree: &'t Tree, at: &str, parent: &str) -> Result<(Vec<Step>, &'t Node), String> {
    let located = locate(tree, parent)?;
    let mut steps = located.steps;
    let mut holders = located.holders;
    let mut node = located.node;
    while let Node::Put(put) = node {
        steps.push(Step::Put);
        holders.push(put.index);
        node = &put.value;
    }
    if matches!(node, Node::Get(_)) {
        return Err(format!(
            "{at}: another place of the record shares the value that holds it"
        ));
    }
    let uses = uses(tree, node);
    if holders.iter().any(|index| uses.gets.contains(index)) {
        return Err(format!(
            "{at}: another place of the record shares the value that holds it"
        ));
    }
    Ok((steps, node))
}

fn add(
    tree: &Tree,
    state: &mut Node,
    at: &str,
    value: &Typed,
    class_of: &ClassOf<'_>,
) -> Result<(), String> {
    let (parent_at, last) = parent(at)?;
    let (steps, node) = container(tree, at, parent_at)?;
    let new = value::node(value, class_of, 0)?;
    let resolver = tree.resolver();
    match node {
        Node::List(list) => {
            let len = list.items().count();
            let index = if last == "-" {
                len
            } else {
                last.parse::<usize>()
                    .ok()
                    .filter(|index| *index <= len)
                    .ok_or_else(|| format!("{at}: {last} is no index of the list"))?
            };
            let Node::List(list) = node_mut(state, &steps) else {
                unreachable!()
            };
            insert_item(list, index, new);
        }
        Node::Dict(dict) => {
            if last.starts_with('$') {
                return Err(format!("{at}: a new key cannot start with $"));
            }
            if dict
                .entries()
                .any(|(key, _)| text::text(&resolver, key).as_deref() == Some(last.as_str()))
            {
                return Err(format!("{at}: the dict has the key {last}: set it"));
            }
            let Node::Dict(dict) = node_mut(state, &steps) else {
                unreachable!()
            };
            let key = zoe_pickle::Node::Unicode(zoe_pickle::Unicode::Binary(last));
            dict.batches.push(Batch {
                items: vec![(key, new)],
                marked: false,
            });
        }
        _ => return Err(format!("{at}: only a list or a dict takes a new item")),
    }
    Ok(())
}

/// Insert `item` into a list at `index`, in the batch that holds the item
/// at `index`, so that every other batch keeps its form.
fn insert_item(list: &mut zoe_pickle::List, index: usize, item: Node) {
    let mut count = 0;
    if let Some(initial) = &mut list.initial {
        if index <= initial.len() && (index < initial.len() || list.batches.is_empty()) {
            initial.insert(index, item);
            return;
        }
        count = initial.len();
    }
    for b in 0..list.batches.len() {
        let len = list.batches[b].items.len();
        if index < count + len {
            if list.batches[b].marked {
                list.batches[b].items.insert(index - count, item);
            } else {
                // An APPEND holds one item: the new item takes one of its
                // own before it.
                list.batches.insert(
                    b,
                    Batch {
                        items: vec![item],
                        marked: false,
                    },
                );
            }
            return;
        }
        count += len;
    }
    list.batches.push(Batch {
        items: vec![item],
        marked: false,
    });
}

fn remove(tree: &Tree, state: &mut Node, at: &str) -> Result<(), String> {
    let located = locate(tree, at)?;
    let Some((last, steps)) = located.steps.split_last() else {
        return Err(format!("{at}: the state as a whole cannot go"));
    };
    let index = match last {
        Step::Item(i) | Step::Key(i) | Step::Value(i) => *i,
        _ => return Err(format!("{at}: only an item of a list or a dict can go")),
    };
    // The item goes, or the key and the value of the entry.
    let removed: Vec<&Node> = match node_at(tree.state(), steps) {
        Node::List(list) => list.items().nth(index).into_iter().collect(),
        Node::Dict(dict) => dict
            .entries()
            .nth(index)
            .into_iter()
            .flat_map(|(key, value)| [key, value])
            .collect(),
        _ => return Err(format!("{at}: only an item of a list or a dict can go")),
    };
    let resolver = tree.resolver();
    for node in removed {
        check_opaque(&resolver, at, node)?;
        check_shared(tree, at, node, &located.holders, &[])?;
    }
    match node_mut(state, steps) {
        Node::List(list) => remove_at(&mut list.initial, &mut list.batches, index),
        Node::Dict(dict) => remove_at(&mut dict.initial, &mut dict.batches, index),
        _ => return Err(format!("{at}: only an item of a list or a dict can go")),
    }
    Ok(())
}

/// Remove the item `index` of a list or a dict, counted across its
/// batches. A batch of one APPEND or SETITEM goes with its item.
fn remove_at<T>(initial: &mut Option<Vec<T>>, batches: &mut Vec<Batch<T>>, index: usize) {
    let mut count = 0;
    if let Some(initial) = initial {
        if index < initial.len() {
            initial.remove(index);
            return;
        }
        count = initial.len();
    }
    for b in 0..batches.len() {
        let len = batches[b].items.len();
        if index < count + len {
            batches[b].items.remove(index - count);
            if batches[b].items.is_empty() && !batches[b].marked {
                batches.remove(b);
            }
            return;
        }
        count += len;
    }
}

/// Return what the editor can do with the value at `at` in `record`.
pub(crate) fn field(record: &[u8], at: &str) -> crate::Result<Field> {
    let refused = |reason: String| Error::Edit {
        at: at.to_owned(),
        reason,
    };
    let tree = zoe_pickle::decode_record(record).map_err(|error| refused(error.to_string()))?;
    let classes = Classes::scan(record);
    let located = locate(&tree, at).map_err(refused)?;
    let resolver = tree.resolver();
    let date = match located.node.value() {
        Node::Opaque(opaque) => value::date_bytes(opaque, &classes).map(|date| (opaque, date)),
        _ => None,
    };
    let refused = match date {
        Some((opaque, date)) => {
            let kept = date_kept(opaque, &date);
            check_shared(&tree, at, located.node, &located.holders, &kept)
        }
        None => check_opaque(&resolver, at, located.node)
            .and_then(|()| check_shared(&tree, at, located.node, &located.holders, &[])),
    }
    .err();
    let value = value::typed(&resolver, located.node, &classes);
    let kind = match (&value, resolver.resolve(located.node)) {
        (Some(Typed::None), _) => "none",
        (Some(Typed::Bool(_)), _) => "bool",
        (Some(Typed::Int(_)), _) => "int",
        (Some(Typed::Float(_)), _) => "float",
        (Some(Typed::Str(_)), _) => "str",
        (Some(Typed::Bytes(_)), _) => "bytes",
        (Some(Typed::Date(_)), _) => "date",
        (Some(Typed::Reference(_)), _) => "reference",
        (_, Some(Node::List(_))) => "list",
        (_, Some(Node::Tuple(_))) => "tuple",
        (_, Some(Node::Dict(_))) => "dict",
        _ => "other",
    };
    Ok(Field {
        kind,
        value,
        refused,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The class pickle of the records of the tests.
    const CLASS: &[u8] = b"\x80\x03cm\nC\nq\x00.";

    fn record(state: &[u8]) -> Vec<u8> {
        [CLASS, b"\x80\x03", state, b"."].concat()
    }

    fn edit(record: &[u8], edits: &[Edit]) -> crate::Result<Vec<u8>> {
        apply(record, edits, &|_| Err("no reference".into()))
    }

    fn set(at: &str, value: Typed) -> Edit {
        Edit::Set {
            at: at.into(),
            value,
        }
    }

    #[test]
    fn a_value_that_another_place_shares_is_refused() {
        // `{"a": [1], "b": <the list of "a">}`.
        let shared = record(b"}q\x01(X\x01\x00\x00\x00a]q\x02K\x01aX\x01\x00\x00\x00bh\x02u");
        for refused in [
            set("/a/0", Typed::Int("2".into())),
            set("/a", Typed::None),
            Edit::Remove { at: "/a/0".into() },
            Edit::Add {
                at: "/a/-".into(),
                value: Typed::None,
            },
        ] {
            let result = edit(&shared, std::slice::from_ref(&refused));
            assert!(matches!(result, Err(Error::Edit { .. })), "{refused:?}");
        }
        // The get can take another value: the list keeps its place.
        assert_eq!(
            edit(&shared, &[set("/b", Typed::None)]).unwrap(),
            record(b"}q\x01(X\x01\x00\x00\x00a]q\x02K\x01aX\x01\x00\x00\x00bNu")
        );
    }

    #[test]
    fn an_edit_writes_each_other_node_in_its_form() {
        // `{"l": [1, 2], "k": 3}`, with MARK and APPENDS.
        let old = record(b"}q\x01(X\x01\x00\x00\x00l](K\x01K\x02eX\x01\x00\x00\x00kK\x03u");
        assert_eq!(
            edit(&old, &[Edit::Remove { at: "/l/0".into() }]).unwrap(),
            record(b"}q\x01(X\x01\x00\x00\x00l](K\x02eX\x01\x00\x00\x00kK\x03u")
        );
        assert_eq!(
            edit(&old, &[Edit::Remove { at: "/k".into() }]).unwrap(),
            record(b"}q\x01(X\x01\x00\x00\x00l](K\x01K\x02eu")
        );
        // A new key takes a SETITEM of its own, after the batch.
        assert_eq!(
            edit(
                &old,
                &[Edit::Add {
                    at: "/n".into(),
                    value: Typed::Str("x".into()),
                }]
            )
            .unwrap(),
            record(
                b"}q\x01(X\x01\x00\x00\x00l](K\x01K\x02eX\x01\x00\x00\x00kK\x03uX\x01\x00\x00\x00nX\x01\x00\x00\x00xs"
            )
        );
        // A set of a value of another type replaces the value only.
        assert_eq!(
            edit(&old, &[set("/k", Typed::Float(0.5))]).unwrap(),
            record(b"}q\x01(X\x01\x00\x00\x00l](K\x01K\x02eX\x01\x00\x00\x00kG?\xe0\x00\x00\x00\x00\x00\x00u")
        );
        // A key that exists takes a set, not an add.
        let add = Edit::Add {
            at: "/k".into(),
            value: Typed::None,
        };
        assert!(matches!(edit(&old, &[add]), Err(Error::Edit { .. })));
    }

    #[test]
    fn a_date_keeps_its_class_and_its_puts() {
        let old = record(
            b"}q\x01X\x01\x00\x00\x00wq\x02cdatetime\ndatetime\nq\x03C\n\x07\xe8\x01\x02\x03\x04\x05\x00\x00\x06q\x04\x85q\x05Rq\x06s",
        );
        let new = edit(
            &old,
            &[set("/w", Typed::Date("2025-06-07T08:09:10".into()))],
        )
        .unwrap();
        assert_eq!(
            new,
            record(
                b"}q\x01X\x01\x00\x00\x00wq\x02cdatetime\ndatetime\nq\x03C\n\x07\xe9\x06\x07\x08\x09\x0a\x00\x00\x00q\x04\x85q\x05Rq\x06s",
            )
        );
        let field = field(&new, "/w").unwrap();
        assert_eq!(field.kind, "date");
        assert_eq!(field.value, Some(Typed::Date("2025-06-07T08:09:10".into())));
        assert_eq!(field.refused, None);
    }

    #[test]
    fn a_date_keeps_its_fold_bit_and_its_time_zone() {
        // `{"w": <a datetime with the fold and the time zone of pytz>, "v":
        // <a datetime that gets the class and the time zone of "w">}`.
        let state = |w: &[u8]| {
            [
                &b"}q\x01(X\x01\x00\x00\x00wq\x02cdatetime\ndatetime\nq\x03C\n"[..],
                w,
                b"q\x04cpytz\n_UTC\nq\x05)Rq\x06\x86q\x07Rq\x08",
                b"X\x01\x00\x00\x00vq\x09h\x03C\n\x07\xe8\x01\x02\x03\x04\x05\x00\x00\x06",
                b"q\x0ah\x06\x86q\x0bRq\x0cu",
            ]
            .concat()
        };
        // The high bit of the month is the fold.
        let old = record(&state(b"\x07\xe8\x81\x02\x03\x04\x05\x00\x00\x06"));
        assert_eq!(
            field(&old, "/w").unwrap().value,
            Some(Typed::Date("2024-01-02T03:04:05.000006".into()))
        );
        // The put of the time zone is shared, and stays in its place.
        let new = edit(
            &old,
            &[set("/w", Typed::Date("2025-06-07T08:09:10".into()))],
        )
        .unwrap();
        assert_eq!(
            new,
            record(&state(b"\x07\xe9\x86\x07\x08\x09\x0a\x00\x00\x00"))
        );
        let field = field(&new, "/w").unwrap();
        assert_eq!(field.value, Some(Typed::Date("2025-06-07T08:09:10".into())));
        assert_eq!(field.refused, None);
        // The second date changes in place too.
        let both = edit(
            &new,
            &[set("/v", Typed::Date("2023-04-05T06:07:08".into()))],
        )
        .unwrap();
        assert!(
            both.windows(10)
                .any(|w| w == b"\x07\xe7\x04\x05\x06\x07\x08\x00\x00\x00")
        );
        assert_eq!(both.len(), new.len());
    }

    #[test]
    fn an_opaque_node_is_never_replaced_or_removed() {
        // `{"o": <an opaque REDUCE>, "l": [<an opaque REDUCE>], "d": <a
        // date>, "u": <a date whose state is also its second argument>,
        // "n": None}`.
        let old = record(
            &[
                &b"}q\x01(X\x01\x00\x00\x00ocopaque\nThing\n)R"[..],
                b"X\x01\x00\x00\x00l]copaque\nThing\n)Ra",
                b"X\x01\x00\x00\x00dcdatetime\ndate\nC\x04\x07\xe9\x06\x07\x85R",
                b"X\x01\x00\x00\x00ucdatetime\ndate\nC\x04\x07\xe9\x06\x07q\x10h\x10\x86R",
                b"X\x01\x00\x00\x00nNu",
            ]
            .concat(),
        );
        let date = || Typed::Date("2024-01-02".into());
        for refused in [
            set("/o", Typed::None),
            set("/o", date()),
            set("/l", Typed::List(Vec::new())),
            set("/d", Typed::None),
            set("/d", Typed::Str("2024-01-02".into())),
            set("/u", date()),
            Edit::Remove { at: "/o".into() },
            Edit::Remove { at: "/l/0".into() },
            Edit::Remove { at: "/d".into() },
        ] {
            let result = edit(&old, std::slice::from_ref(&refused));
            assert!(matches!(result, Err(Error::Edit { .. })), "{refused:?}");
        }
        for at in ["/o", "/l", "/u"] {
            assert!(field(&old, at).unwrap().refused.is_some(), "{at}");
        }
        assert_eq!(field(&old, "/d").unwrap().refused, None);
        // A new date is a new node: no opaque node of the record changes.
        let new = edit(
            &old,
            &[
                set("/n", date()),
                Edit::Add {
                    at: "/t".into(),
                    value: Typed::Date("08:09".into()),
                },
            ],
        )
        .unwrap();
        assert_eq!(
            field(&new, "/n").unwrap().value,
            Some(Typed::Date("2024-01-02".into()))
        );
        assert_eq!(
            field(&new, "/t").unwrap().value,
            Some(Typed::Date("08:09:00".into()))
        );
        assert!(new.starts_with(&old[..old.len() - 9]));
    }

    #[test]
    fn the_diff_of_a_one_value_edit_has_one_change_at_its_pointer() {
        // `{"a": 1, "b": [1, 2], "c": "x", "d": {"e": None}}`.
        let old = record(
            b"}q\x01(X\x01\x00\x00\x00aK\x01X\x01\x00\x00\x00b](K\x01K\x02eX\x01\x00\x00\x00cX\x01\x00\x00\x00xX\x01\x00\x00\x00d}X\x01\x00\x00\x00eNsu",
        );
        let before = zoe_pickle::decode_record(&old).unwrap();
        for (at, value) in [
            ("/a", Typed::Int("5".into())),
            ("/b/1", Typed::Int("3".into())),
            ("/b", Typed::None),
            ("/c", Typed::Str("y".into())),
            ("/d/e", Typed::Bool(true)),
        ] {
            let new = edit(&old, &[set(at, value)]).unwrap();
            let after = zoe_pickle::decode_record(&new).unwrap();
            let changes = crate::diff::diff(&before, &after);
            assert_eq!(changes.len(), 1, "{at}: {changes:?}");
            assert_eq!(changes[0].path, at);
        }
    }
}
