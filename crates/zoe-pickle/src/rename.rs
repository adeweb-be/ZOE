//! The rename of classes in a record.
//!
//! A map gives the new class of each old class. The rename replaces each
//! GLOBAL node of an old class in both pickles: the class of the record, a
//! class in the state, and the class of a persistent reference. A memo get
//! of such a GLOBAL then gives the new class too. The encoder writes every
//! other node in the form that it read, so only the bytes of the names
//! change.
//!
//! The rename never changes an opaque node. A record that names an old
//! class inside an opaque node, or with a pair of strings, stays as it is,
//! and the result reports the name. A record whose bytes hold no old name
//! is not decoded.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::decode::{Limits, decode_record_with};
use crate::encode::encode_record;
use crate::encode::order::{Op, Order};
use crate::error::Error;
use crate::opcode::{BINGET, BINPUT, GET, GLOBAL, INST, LONG_BINGET, LONG_BINPUT, PUT};
use crate::opcode::{argument_len, memo_index};
use crate::text::{raw_unicode, unquote};
use crate::tree::{ByteString, Global, Node, Resolver, Tree, Unicode};

/// A map of class names: the new class of each old class.
#[derive(Clone, Debug, Default)]
pub struct Renames {
    /// The new class, by the module and the name of the old class.
    classes: HashMap<String, HashMap<String, Global>>,
    /// Bytes that each form of each old name holds. A record without any
    /// of them names no old class.
    needles: BTreeSet<Vec<u8>>,
}

impl Renames {
    /// Returns an empty map.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds the rename of the class `old` to the class `new`. Returns the
    /// new class that the map gave to `old` before, if any.
    pub fn insert(&mut self, old: Global, new: Global) -> Option<Global> {
        // The longer part selects fewer records. A GLOBAL and a string
        // both hold each part as it is, and a protocol 0 str holds it in
        // raw-unicode-escape.
        let part = if old.module.len() >= old.name.len() {
            &old.module
        } else {
            &old.name
        };
        self.needles.insert(part.as_bytes().to_vec());
        if !part.is_ascii() {
            self.needles.insert(raw_unicode_escape(part));
        }
        self.classes
            .entry(old.module)
            .or_default()
            .insert(old.name, new)
    }

    /// Returns the new class of the class `module.name`, if the map names
    /// it.
    pub fn get(&self, module: &str, name: &str) -> Option<&Global> {
        self.classes.get(module)?.get(name)
    }

    /// Returns the number of old classes in the map.
    pub fn len(&self) -> usize {
        self.classes.values().map(HashMap::len).sum()
    }

    /// Tells if the map names no class.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Tells if the bytes of `record` can name an old class.
    fn may_name(&self, record: &[u8]) -> bool {
        self.needles
            .iter()
            .any(|needle| contains(record, needle))
    }
}

/// Where a record names one old class of a map.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Named {
    /// True when the class pickle names the old class with a GLOBAL: the
    /// class of the record.
    pub class: bool,
    /// The GLOBAL nodes of the old class, and the memo gets of one, outside
    /// the class of the record and the persistent references: a class in
    /// the state, for example.
    pub state: usize,
    /// The persistent references whose class is a GLOBAL of the old class.
    pub references: usize,
    /// The names of the old class that the rename does not change: a
    /// GLOBAL, an INST or a memo get inside an opaque node, or a pair of
    /// strings in the place of a class.
    pub unchanged: usize,
}

/// The result of [`Tree::rename_classes`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Renaming {
    /// Where the record names each old class, by its name `module.name`.
    pub classes: BTreeMap<String, Named>,
    /// True when the rename changed the tree.
    pub changed: bool,
}

/// The result of [`rename_record`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Renamed {
    /// The record with the new names, or `None` when the record stays as
    /// it is.
    pub record: Option<Vec<u8>>,
    /// Where the record names each old class, by its name `module.name`.
    pub classes: BTreeMap<String, Named>,
}

/// Renames the classes of a record with the map `renames`.
///
/// A record whose bytes hold no old name gives an empty result and is not
/// decoded. Else the call decodes the record with `limits`, renames the
/// classes of the tree with [`Tree::rename_classes`] and encodes it again.
/// A record that does not decode is an error, for example a record of
/// protocol 4 with STACK_GLOBAL.
pub fn rename_record(record: &[u8], renames: &Renames, limits: Limits) -> Result<Renamed, Error> {
    if !renames.may_name(record) {
        return Ok(Renamed::default());
    }
    let mut tree = decode_record_with(record, limits)?;
    let Renaming { classes, changed } = tree.rename_classes(renames);
    let record = if changed {
        Some(encode_record(&tree)?)
    } else {
        None
    };
    Ok(Renamed { record, classes })
}

impl Tree {
    /// Renames the classes of the tree with the map `renames`.
    ///
    /// Each GLOBAL node of an old class gets the module and the name of its
    /// new class. The call finds where the tree names each old class, by
    /// each GLOBAL node and by each memo get that resolves to one. It
    /// changes the tree only when it can change each name: no name inside
    /// an opaque node and no pair of strings. Else the tree stays as it is.
    pub fn rename_classes(&mut self, renames: &Renames) -> Renaming {
        if renames.is_empty() {
            return Renaming::default();
        }
        let classes = self.named(renames);
        let changed = !classes.is_empty() && classes.values().all(|named| named.unchanged == 0);
        if changed {
            replace(&mut self.class.root, renames);
            replace(&mut self.state.root, renames);
        }
        Renaming { classes, changed }
    }

    /// Returns where the tree names each old class of `renames`.
    fn named(&self, renames: &Renames) -> BTreeMap<String, Named> {
        let mut found = Found {
            renames,
            classes: BTreeMap::new(),
        };
        let slots = self.places(&mut found);
        self.replay_names(&slots, &mut found);
        found.classes
    }

    /// Counts the class of the record and the class of each persistent
    /// reference. Returns the address of each node in such a place, so the
    /// count of the state leaves them out.
    fn places(&self, found: &mut Found<'_>) -> HashSet<usize> {
        let resolver = self.resolver();
        let mut slots = HashSet::new();
        let root = self.class().value();
        let class = match root {
            Node::Tuple(tuple) if tuple.items.len() == 2 => tuple.items[0].value(),
            other => other,
        };
        slots.insert(address(class));
        match resolver.resolve(class) {
            Some(Node::Global(global)) => {
                if let Some(named) = found.named(&global.module, &global.name) {
                    named.class = true;
                }
            }
            Some(pair) => found.pair(pair, &resolver),
            None => {}
        }
        for node in self.class().walk().chain(self.state().walk()) {
            let Node::Persistent(pid) = node else {
                continue;
            };
            let Some(class) = reference_class(pid, &resolver) else {
                continue;
            };
            slots.insert(address(class));
            match resolver.resolve(class) {
                Some(Node::Global(global)) => {
                    if let Some(named) = found.named(&global.module, &global.name) {
                        named.references += 1;
                    }
                }
                Some(pair) => found.pair(pair, &resolver),
                None => {}
            }
        }
        slots
    }

    /// Runs the memo over both pickles, in pickle order. Counts each GLOBAL
    /// node and each memo get of an old class outside `slots`, and each
    /// name of an old class inside an opaque node.
    fn replay_names(&self, slots: &HashSet<usize>, found: &mut Found<'_>) {
        // An index gives the value of its latest put, or `None` if an
        // opaque node holds that put.
        let mut memo: HashMap<u32, Option<&Node>> = HashMap::new();
        for root in [self.class(), self.state()] {
            for op in Order::new(root) {
                let Ok(op) = op else {
                    return;
                };
                match op {
                    Op::Put(put, Node::Get(earlier)) => {
                        let value = memo.get(&earlier.index).copied().flatten();
                        memo.insert(put.index, value);
                    }
                    Op::Put(put, value) => {
                        memo.insert(put.index, Some(value));
                    }
                    Op::Leaf(node @ Node::Global(global)) => {
                        if !slots.contains(&address(node))
                            && let Some(named) = found.named(&global.module, &global.name)
                        {
                            named.state += 1;
                        }
                    }
                    Op::Leaf(node @ Node::Get(get)) => {
                        let value = memo.get(&get.index).copied().flatten();
                        if let Some(Node::Global(global)) = value
                            && !slots.contains(&address(node))
                            && let Some(named) = found.named(&global.module, &global.name)
                        {
                            named.state += 1;
                        }
                    }
                    Op::Leaf(Node::Opaque(opaque)) => found.opaque(&opaque.bytes, &mut memo),
                    Op::Leaf(_) | Op::Byte(_) => {}
                }
            }
        }
    }
}

/// The names of the old classes that a tree holds, while the passes run.
struct Found<'a> {
    renames: &'a Renames,
    classes: BTreeMap<String, Named>,
}

impl Found<'_> {
    /// Returns the entry of the class `module.name` when the map names it.
    fn named(&mut self, module: &str, name: &str) -> Option<&mut Named> {
        self.renames.get(module, name)?;
        Some(
            self.classes
                .entry(format!("{module}.{name}"))
                .or_default(),
        )
    }

    /// Counts a pair of strings `(module, name)` of an old class in the
    /// place of a class as a name that the rename does not change.
    fn pair<'a>(&mut self, node: &'a Node, resolver: &Resolver<'a>) {
        let Node::Tuple(tuple) = node else {
            return;
        };
        let [module, name] = &tuple.items[..] else {
            return;
        };
        let part = |node| resolver.resolve(node).and_then(string);
        if let (Some(module), Some(name)) = (part(module), part(name))
            && let Some(named) = self.named(&module, &name)
        {
            named.unchanged += 1;
        }
    }

    /// Counts each name of an old class in the bytes of an opaque node: a
    /// GLOBAL or an INST, and a memo get whose value is a GLOBAL of an old
    /// class. Each put of the node hides the value of its index.
    fn opaque<'n>(&mut self, bytes: &[u8], memo: &mut HashMap<u32, Option<&'n Node>>) {
        let mut pos = 0;
        while let Some(&opcode) = bytes.get(pos) {
            let rest = &bytes[pos + 1..];
            let Some(len) = argument_len(opcode, rest) else {
                break;
            };
            let argument = &rest[..len];
            match opcode {
                GLOBAL | INST => {
                    let mut lines = argument.split(|byte| *byte == b'\n');
                    let module = lines.next().and_then(|line| std::str::from_utf8(line).ok());
                    let name = lines.next().and_then(|line| std::str::from_utf8(line).ok());
                    if let (Some(module), Some(name)) = (module, name)
                        && let Some(named) = self.named(module, name)
                    {
                        named.unchanged += 1;
                    }
                }
                BINGET | LONG_BINGET | GET => {
                    let value = memo_index(opcode, argument)
                        .and_then(|index| memo.get(&index).copied().flatten());
                    if let Some(Node::Global(global)) = value
                        && let Some(named) = self.named(&global.module, &global.name)
                    {
                        named.unchanged += 1;
                    }
                }
                BINPUT | LONG_BINPUT | PUT => {
                    if let Some(index) = memo_index(opcode, argument) {
                        memo.insert(index, None);
                    }
                }
                _ => {}
            }
            pos += 1 + len;
        }
    }
}

/// Returns the node in the place of the class of a persistent reference:
/// the second item of `(oid, class)`, or the third item of the tuple of
/// `['m', (database, oid, class)]`. Other persistent ids have no class.
fn reference_class<'a>(pid: &'a Node, resolver: &Resolver<'a>) -> Option<&'a Node> {
    match resolver.resolve(pid)? {
        Node::Tuple(tuple) => match &tuple.items[..] {
            [_, class] => Some(class.value()),
            _ => None,
        },
        Node::List(list) => {
            let mut items = list.items();
            let (Some(kind), Some(args), None) = (items.next(), items.next(), items.next()) else {
                return None;
            };
            if resolver.resolve(kind).and_then(string).as_deref() != Some("m") {
                return None;
            }
            match resolver.resolve(args)? {
                Node::Tuple(tuple) => match &tuple.items[..] {
                    [_, _, class] => Some(class.value()),
                    _ => None,
                },
                _ => None,
            }
        }
        _ => None,
    }
}

/// Returns the text of a str node, or of a Python 2 str node that holds
/// UTF-8. Other nodes give `None`.
fn string(node: &Node) -> Option<Cow<'_, str>> {
    match node {
        Node::Unicode(Unicode::Binary(text)) => Some(Cow::Borrowed(text)),
        Node::Unicode(Unicode::Text(raw)) => Some(Cow::Owned(raw_unicode(raw, usize::MAX).0)),
        Node::ByteString(ByteString::Binary(bytes)) => {
            std::str::from_utf8(&bytes.data).ok().map(Cow::Borrowed)
        }
        Node::ByteString(ByteString::Text(quoted)) => {
            String::from_utf8(unquote(quoted, usize::MAX).0)
                .ok()
                .map(Cow::Owned)
        }
        _ => None,
    }
}

/// Gives each GLOBAL node of an old class under `root` its new class. The
/// walk keeps its nodes on a stack in the heap.
fn replace(root: &mut Node, renames: &Renames) {
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        match node {
            Node::Global(global) => {
                if let Some(new) = renames.get(&global.module, &global.name) {
                    *global = new.clone();
                }
            }
            other => other.children_mut(&mut stack),
        }
    }
}

/// Returns the address of a node, which names it while the tree does not
/// change.
fn address(node: &Node) -> usize {
    std::ptr::from_ref(node).addr()
}

/// Tells if `haystack` holds the bytes of `needle`.
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    let Some((&first, rest)) = needle.split_first() else {
        return true;
    };
    let mut start = 0;
    while let Some(found) = haystack[start..].iter().position(|byte| *byte == first) {
        let at = start + found + 1;
        if haystack[at..].starts_with(rest) {
            return true;
        }
        start = at;
    }
    false
}

/// Returns `text` as Python's raw-unicode-escape codec writes it: a
/// character below U+0100 as one byte, another one as `\uXXXX` or
/// `\UXXXXXXXX`.
fn raw_unicode_escape(text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len());
    for c in text.chars() {
        let code = u32::from(c);
        match u8::try_from(code) {
            Ok(byte) => out.push(byte),
            Err(_) if code <= 0xffff => out.extend(format!("\\u{code:04x}").as_bytes()),
            Err(_) => out.extend(format!("\\U{code:08x}").as_bytes()),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::decode_record;

    fn global(module: &str, name: &str) -> Global {
        Global {
            module: module.to_owned(),
            name: name.to_owned(),
        }
    }

    fn map(pairs: &[((&str, &str), (&str, &str))]) -> Renames {
        let mut renames = Renames::new();
        for ((module, name), (new_module, new_name)) in pairs {
            renames.insert(global(module, name), global(new_module, new_name));
        }
        renames
    }

    fn limits(record: &[u8]) -> Limits {
        Limits {
            node_budget: record.len(),
        }
    }

    #[test]
    fn a_map_gives_the_new_class_of_each_old_class() {
        let mut renames = map(&[(("a.b", "C"), ("d", "E"))]);
        assert_eq!(renames.get("a.b", "C"), Some(&global("d", "E")));
        assert_eq!(renames.get("a.b", "D"), None);
        assert_eq!(renames.get("a", "C"), None);
        assert_eq!(renames.len(), 1);
        let old = renames.insert(global("a.b", "C"), global("f", "G"));
        assert_eq!(old, Some(global("d", "E")));
        assert_eq!(renames.len(), 1);
        assert!(Renames::new().is_empty());
    }

    #[test]
    fn contains_finds_a_needle_anywhere() {
        assert!(contains(b"abcabd", b"abd"));
        assert!(contains(b"abd", b"abd"));
        assert!(!contains(b"abcab", b"abd"));
        assert!(!contains(b"", b"a"));
        assert!(contains(b"x", b""));
    }

    #[test]
    fn raw_unicode_escape_writes_as_python_does() {
        // `"é€😀a".encode("raw-unicode-escape")` in Python.
        assert_eq!(
            raw_unicode_escape("é€😀a"),
            b"\xe9\\u20ac\\U0001f600a".to_vec()
        );
    }

    #[test]
    fn a_record_without_the_bytes_of_an_old_name_is_not_decoded() {
        // Bytes that do not decode, but hold no old name.
        let renames = map(&[(("old.module", "Item"), ("new", "Item"))]);
        let result = rename_record(b"not a pickle", &renames, limits(b"x")).unwrap();
        assert_eq!(result, Renamed::default());
        // The same bytes with the name fail to decode.
        let bytes = b"not a pickle: old.module";
        assert!(rename_record(bytes, &renames, limits(bytes)).is_err());
    }

    #[test]
    fn a_protocol_0_class_name_finds_its_record() {
        // `((module, name), None)` in protocol 0 with a module that is not
        // ASCII: the record holds the module in raw-unicode-escape.
        let record = "((V\\u0440\\u0443\np0\nVItem\np1\ntp2\nNtp3\n.(dp4\n.".as_bytes();
        let renames = map(&[(("ру", "Item"), ("new", "Item"))]);
        let result = rename_record(record, &renames, limits(record)).unwrap();
        assert_eq!(result.record, None);
        assert_eq!(result.classes["ру.Item"].unchanged, 1);
    }

    #[test]
    fn a_weak_reference_and_a_reference_by_oid_have_no_class() {
        // `['w', (oid,)]` and a bare oid, then `['m', (db, oid, class)]`.
        let record = b"\x80\x03cm\nC\nq\x00.\x80\x03(]q\x01(X\x01\x00\x00\x00wq\x02\
            C\x01\x01\x85q\x03eQC\x01\x02Q]q\x04(X\x01\x00\x00\x00mq\x05X\x02\x00\x00\x00dbq\x06\
            C\x01\x03cold\nItem\nq\x07\x87q\x08eQt.";
        let renames = map(&[(("old", "Item"), ("new", "Item"))]);
        let tree = decode_record(record).unwrap();
        let named = tree.named(&renames);
        assert_eq!(
            named["old.Item"],
            Named {
                references: 1,
                ..Named::default()
            }
        );
        let result = rename_record(record, &renames, limits(record)).unwrap();
        let bytes = result.record.unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("cnew\nItem\n"), "{text}");
        assert!(!text.contains("old"), "{text}");
    }

    #[test]
    fn the_rename_of_a_deep_tree_uses_no_recursion() {
        // A state of 100,000 nested one-item lists that end in a GLOBAL.
        const DEPTH: usize = 100_000;
        let mut state = b"\x80\x03".to_vec();
        for _ in 0..DEPTH {
            state.push(b']');
        }
        state.extend(b"cold\nItem\n");
        for _ in 0..DEPTH {
            state.push(b'a');
        }
        state.push(b'.');
        let record = [&b"\x80\x03cm\nC\n."[..], &state].concat();
        let renames = map(&[(("old", "Item"), ("new", "Item"))]);
        let result = std::thread::Builder::new()
            .stack_size(1 << 20)
            .spawn(move || rename_record(&record, &renames, limits(&record)))
            .unwrap()
            .join()
            .unwrap()
            .unwrap();
        assert_eq!(result.classes["old.Item"].state, 1);
        assert!(result.record.is_some());
    }
}
