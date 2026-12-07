//! Acceptance test of the rename of classes in a record, on the round-trip
//! corpus. A rename of a class changes only the bytes of its name, in each
//! form that a pickler writes: the GLOBAL of the class of the record, a
//! GLOBAL in the state, and the class in a persistent reference tuple, also
//! through a memo get. STACK_GLOBAL is refused, as the decoder refuses it.
//! A name inside an opaque node is not changed: the record stays as it is,
//! and the rename reports the name. An empty map gives the record byte for
//! byte.

use std::collections::BTreeSet;
use std::path::PathBuf;

use zoe_pickle::opcode::{GLOBAL, INST, PROTO, STOP, argument_len};
use zoe_pickle::{
    Error, Global, Limits, Node, Renames, decode_record, encode_record, rename_record,
};

/// Returns every record of the corpus as (file stem, bytes), sorted.
fn corpus() -> Vec<(String, Vec<u8>)> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/corpus");
    let mut records: Vec<_> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "record"))
        .map(|path| {
            let stem = path.file_stem().unwrap().to_string_lossy().into_owned();
            (stem, std::fs::read(&path).unwrap())
        })
        .collect();
    records.sort();
    records
}

/// The limits of an offline tool: a node budget equal to the length of the
/// record.
fn limits(record: &[u8]) -> Limits {
    Limits {
        node_budget: record.len(),
    }
}

fn global(module: &str, name: &str) -> Global {
    Global {
        module: module.to_owned(),
        name: name.to_owned(),
    }
}

/// The new name of `old` in these tests: another module and another name,
/// of other lengths.
fn moved(old: &Global) -> Global {
    global(
        &format!("{}.moved", old.module),
        &format!("{}Moved", old.name),
    )
}

/// A map with one rename.
fn renames(old: &Global, new: &Global) -> Renames {
    let mut renames = Renames::new();
    assert_eq!(renames.insert(old.clone(), new.clone()), None);
    renames
}

/// Returns the argument of the GLOBAL of `class`.
fn global_argument(class: &Global) -> Vec<u8> {
    format!("{}\n{}\n", class.module, class.name).into_bytes()
}

/// Returns each opcode of the record: its offset, its opcode and its
/// argument. The scan reads the opcodes alone, with no tree.
fn opcodes(record: &[u8]) -> Vec<(usize, u8, &[u8])> {
    let mut found = Vec::new();
    let mut pos = 0;
    for _pickle in 0..2 {
        if record.get(pos) == Some(&PROTO) {
            found.push((pos, PROTO, &record[pos + 1..pos + 2]));
            pos += 2;
        }
        loop {
            let opcode = record[pos];
            if opcode == STOP {
                found.push((pos, STOP, &record[pos + 1..pos + 1]));
                pos += 1;
                break;
            }
            let rest = &record[pos + 1..];
            let len = argument_len(opcode, rest).expect("an opcode of the corpus");
            found.push((pos, opcode, &rest[..len]));
            pos += 1 + len;
        }
    }
    assert_eq!(pos, record.len(), "the record ends after its state pickle");
    found
}

/// Returns the record with each GLOBAL of `old` written for `new`, and the
/// number of these GLOBALs. Every other byte stays.
fn substitute(record: &[u8], old: &Global, new: &Global) -> (Vec<u8>, usize) {
    let (from, to) = (global_argument(old), global_argument(new));
    let mut out = Vec::with_capacity(record.len());
    let mut count = 0;
    for (pos, opcode, argument) in opcodes(record) {
        if opcode == GLOBAL && argument == from {
            out.push(GLOBAL);
            out.extend(&to);
            count += 1;
        } else {
            out.extend(&record[pos..pos + 1 + argument.len()]);
        }
    }
    (out, count)
}

/// Returns the classes of the GLOBAL and INST opcodes of `bytes`.
fn named_in(bytes: &[u8]) -> BTreeSet<(String, String)> {
    let mut names = BTreeSet::new();
    let mut pos = 0;
    while let Some(&opcode) = bytes.get(pos) {
        let rest = &bytes[pos + 1..];
        let len = argument_len(opcode, rest).expect("whole opcodes");
        if matches!(opcode, GLOBAL | INST) {
            let text = std::str::from_utf8(&rest[..len]).unwrap();
            let mut lines = text.split('\n');
            let (module, name) = (lines.next().unwrap(), lines.next().unwrap());
            names.insert((module.to_owned(), name.to_owned()));
        }
        pos += 1 + len;
    }
    names
}

/// Classes, each as its module and its name.
type Classes = BTreeSet<(String, String)>;

/// Returns the classes that the modelled GLOBAL nodes of a record name,
/// and the classes that a GLOBAL or an INST inside an opaque node names.
fn classes_of(record: &[u8]) -> (Classes, Classes) {
    let tree = decode_record(record).unwrap();
    let mut modelled = BTreeSet::new();
    let mut opaque = BTreeSet::new();
    for node in tree.class().walk().chain(tree.state().walk()) {
        match node {
            Node::Global(global) => {
                modelled.insert((global.module.clone(), global.name.clone()));
            }
            Node::Opaque(node) => opaque.extend(named_in(&node.bytes)),
            _ => {}
        }
    }
    (modelled, opaque)
}

#[test]
fn a_rename_changes_only_the_bytes_of_the_name_in_each_record_of_the_corpus() {
    let mut renamed = 0;
    let mut refused = 0;
    for (stem, record) in corpus() {
        let (modelled, opaque) = classes_of(&record);
        for (module, name) in modelled.union(&opaque) {
            let old = global(module, name);
            let new = moved(&old);
            let result = rename_record(&record, &renames(&old, &new), limits(&record))
                .unwrap_or_else(|e| panic!("{stem}: {module}.{name}: {e}"));
            let key = format!("{module}.{name}");
            let named = result
                .classes
                .get(&key)
                .unwrap_or_else(|| panic!("{stem}: {key} is not named: {result:?}"));
            if opaque.contains(&(module.clone(), name.clone())) {
                // A name inside an opaque node: the record stays.
                assert_eq!(result.record, None, "{stem}: {key}");
                assert!(named.unchanged > 0, "{stem}: {key}: {named:?}");
                refused += 1;
                continue;
            }
            let (expected, count) = substitute(&record, &old, &new);
            assert!(count > 0, "{stem}: {key}");
            assert_eq!(named.unchanged, 0, "{stem}: {key}: {named:?}");
            let bytes = result
                .record
                .unwrap_or_else(|| panic!("{stem}: {key}: the record does not change"));
            assert!(bytes == expected, "{stem}: {key}: other bytes changed");
            // The new record decodes, and names the new class where it
            // named the old one.
            let tree = decode_record(&bytes).unwrap();
            if named.class {
                assert_eq!(
                    tree.class_name(),
                    Some((new.module.as_str(), new.name.as_str())),
                    "{stem}: {key}"
                );
            }
            let (after, _) = classes_of(&bytes);
            assert!(!after.contains(&(module.clone(), name.clone())), "{stem}");
            renamed += 1;
        }
    }
    assert!(renamed > 100, "renamed {renamed}");
    assert!(refused > 0, "refused {refused}");
}

#[test]
fn a_rename_of_every_class_at_once_changes_only_their_names() {
    for (stem, record) in corpus() {
        let (modelled, opaque) = classes_of(&record);
        if !opaque.is_empty() {
            continue;
        }
        let mut map = Renames::new();
        let mut expected = record.clone();
        for (module, name) in &modelled {
            let old = global(module, name);
            let new = moved(&old);
            expected = substitute(&expected, &old, &new).0;
            map.insert(old, new);
        }
        let result = rename_record(&record, &map, limits(&record)).unwrap();
        assert_eq!(result.classes.len(), modelled.len(), "{stem}");
        assert!(result.record == Some(expected), "{stem}");
    }
}

#[test]
fn an_empty_map_gives_the_record_byte_for_byte() {
    let empty = Renames::new();
    for (stem, record) in corpus() {
        let result = rename_record(&record, &empty, limits(&record)).unwrap();
        assert_eq!(result.record, None, "{stem}");
        assert!(result.classes.is_empty(), "{stem}");
        let mut tree = decode_record(&record).unwrap();
        let renaming = tree.rename_classes(&empty);
        assert!(!renaming.changed, "{stem}");
        assert!(encode_record(&tree).unwrap() == record, "{stem}");
    }
}

#[test]
fn a_map_without_a_class_of_the_record_leaves_it_as_it_is() {
    let map = renames(&global("absent.module", "Absent"), &global("new", "Class"));
    for (stem, record) in corpus() {
        let result = rename_record(&record, &map, limits(&record)).unwrap();
        assert_eq!(result.record, None, "{stem}");
        assert!(result.classes.is_empty(), "{stem}");
    }
}

/// A record of the class `app.Holder`, BINPUT 0, whose state is a dict with
/// two persistent references to objects of the class `old.Item`: the first
/// writes the GLOBAL and BINPUT 3, the second a BINGET 3. Then a class
/// object in the state: BINGET 3 again.
const REFERENCES: &[u8] = b"\x80\x03capp\nHolder\nq\x00.\
    \x80\x03}q\x01(X\x01\x00\x00\x00aq\x02C\x08\x00\x00\x00\x00\x00\x00\x00\x01\
    cold\nItem\nq\x03\x86q\x04QX\x01\x00\x00\x00bq\x05C\x08\x00\x00\x00\x00\x00\x00\x00\x02\
    h\x03\x86q\x06QX\x01\x00\x00\x00kq\x07h\x03u.";

#[test]
fn a_class_in_a_persistent_reference_tuple_changes_with_its_memo_gets() {
    let (old, new) = (global("old", "Item"), global("new.place", "Thing"));
    let result = rename_record(REFERENCES, &renames(&old, &new), limits(REFERENCES)).unwrap();
    let named = result.classes["old.Item"];
    assert!(!named.class);
    assert_eq!(named.references, 2);
    assert_eq!(named.state, 1);
    assert_eq!(named.unchanged, 0);
    let (expected, count) = substitute(REFERENCES, &old, &new);
    assert_eq!(count, 1);
    assert_eq!(result.record.as_deref(), Some(&expected[..]));
}

#[test]
fn the_class_of_the_record_changes_and_its_gets_follow() {
    // The class of the record is `old.Item`, and the state refers to
    // another object of the class with BINGET 0.
    let record = b"\x80\x03cold\nItem\nq\x00.\
        \x80\x03}q\x01X\x01\x00\x00\x00aq\x02C\x08\x00\x00\x00\x00\x00\x00\x00\x01\
        h\x00\x86q\x03Qs.";
    let (old, new) = (global("old", "Item"), global("new", "Item"));
    let result = rename_record(record, &renames(&old, &new), limits(record)).unwrap();
    let named = result.classes["old.Item"];
    assert!(named.class);
    assert_eq!((named.references, named.state, named.unchanged), (1, 0, 0));
    let bytes = result.record.unwrap();
    assert_eq!(bytes, substitute(record, &old, &new).0);
    let tree = decode_record(&bytes).unwrap();
    assert_eq!(tree.class_name(), Some(("new", "Item")));
}

#[test]
fn a_name_inside_an_opaque_node_leaves_the_whole_record() {
    // The class of the record is `old.Item`, and the state holds an object
    // of the same class that NEWOBJ makes: an opaque node with a GLOBAL.
    let record = b"\x80\x03cold\nItem\nq\x00.\
        \x80\x03cold\nItem\nq\x01)\x81q\x02}q\x03b.";
    let (old, new) = (global("old", "Item"), global("new", "Item"));
    let result = rename_record(record, &renames(&old, &new), limits(record)).unwrap();
    assert_eq!(result.record, None);
    let named = result.classes["old.Item"];
    assert!(named.class);
    assert_eq!(named.unchanged, 1);

    // NEWOBJ of the class through a memo get of the class pickle: the
    // opaque node holds no GLOBAL, and still names the class.
    let record = b"\x80\x03cold\nItem\nq\x00.\x80\x03h\x00)\x81q\x01}q\x02b.";
    let result = rename_record(record, &renames(&old, &new), limits(record)).unwrap();
    assert_eq!(result.record, None);
    assert_eq!(result.classes["old.Item"].unchanged, 1);
}

#[test]
fn stack_global_is_refused_as_the_decoder_refuses_it() {
    // Protocol 4: SHORT_BINUNICODE m, MEMOIZE, SHORT_BINUNICODE Item,
    // MEMOIZE, STACK_GLOBAL.
    let record = b"\x80\x04\x8c\x01m\x94\x8c\x04Item\x94\x93\x94.\x80\x04}\x94.";
    let map = renames(&global("m", "Item"), &global("n", "Item"));
    assert!(matches!(
        rename_record(record, &map, limits(record)),
        Err(Error::Decode { .. })
    ));
}

#[test]
fn a_class_that_a_pair_of_strings_names_is_reported_and_not_changed() {
    // Format 3: `((module, name), None)`, the class of a persistent class.
    let record = b"\x80\x03X\x03\x00\x00\x00oldq\x00X\x04\x00\x00\x00Itemq\x01\x86q\x02N\x86q\x03.\
        \x80\x03}q\x04.";
    let map = renames(&global("old", "Item"), &global("new", "Item"));
    let result = rename_record(record, &map, limits(record)).unwrap();
    assert_eq!(result.record, None);
    let named = result.classes["old.Item"];
    assert!(!named.class);
    assert_eq!(named.unchanged, 1);
}
