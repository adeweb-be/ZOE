//! `rename_classes`: rewrite the class names of the current records of a
//! store, without Python.
//!
//! The walk reads the record keys of the store in chunks and the current
//! record of each oid. `zoe_pickle::rename_record` renames the classes of
//! the map in each record: the class of the record, a class in the state,
//! and the class of a persistent reference. No unpickler runs. The walk
//! stores each changed record over its serial, in transactions of at most
//! `RENAME_BATCH` records, with the user `RENAME_USER`. So the history shows
//! each change, an undo takes it back, and the old revisions keep the old
//! names. A record that names an old class in a form that the rename does
//! not change stays as it is, and the report lists it.
//!
//! The walk marks no record that it changed. So a map where a new class is
//! also an old class is refused: a second run, or a run after a stop, would
//! rename a changed record again.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};

use zoe_core::{Oid, Store, Tid, Txn, ZoeError};
use zoe_pickle::{Global, Limits, Renames, rename_record};

use crate::Error;
use crate::walk::OidVersions;

/// The user of each transaction of a rename.
pub const RENAME_USER: &str = "zoe:rename-class";

/// The most records that one transaction of a rename stores.
pub const RENAME_BATCH: usize = 1000;

/// A map of class names: the new name of each old class, `module.name`.
#[derive(Clone, Debug)]
pub struct ClassMap {
    /// The old and the new name of each class, in the order of the map.
    pairs: Vec<(String, String)>,
    renames: Renames,
}

impl ClassMap {
    /// Read the text of a map file. Each line names an old class and its
    /// new class, `old.module.Old new.module.New`, separated by white
    /// space. A blank line does not count. A class name is a module and a
    /// name, separated by the last dot.
    ///
    /// A line with another number of names, a name without a module, an
    /// old class that comes twice, an old class that is its new class, a
    /// new class that is also an old class and a map without a class are
    /// errors. The error gives the line.
    pub fn parse(text: &str) -> Result<ClassMap, String> {
        let mut pairs: Vec<(String, String)> = Vec::new();
        let mut numbers = Vec::new();
        let mut renames = Renames::new();
        for (index, line) in text.lines().enumerate() {
            let number = index + 1;
            let words: Vec<&str> = line.split_whitespace().collect();
            let (old, new) = match words[..] {
                [] => continue,
                [old, new] => (old, new),
                _ => {
                    return Err(format!(
                        "line {number}: a line is an old class and a new class, \
                         `old.module.Old new.module.New`"
                    ));
                }
            };
            let class = |name: &str| {
                split(name).ok_or_else(|| {
                    format!("line {number}: {name} is not a class name `module.name`")
                })
            };
            let (old_class, new_class) = (class(old)?, class(new)?);
            if old == new {
                return Err(format!("line {number}: {old} is its own new class"));
            }
            if renames.insert(old_class, new_class).is_some() {
                return Err(format!("line {number}: {old} comes twice"));
            }
            pairs.push((old.to_owned(), new.to_owned()));
            numbers.push(number);
        }
        if pairs.is_empty() {
            return Err("the map names no class".to_owned());
        }
        refuse_chain(&pairs, &numbers)?;
        Ok(ClassMap { pairs, renames })
    }

    /// Return the old and the new name of each class, in the order of the
    /// map.
    pub fn pairs(&self) -> &[(String, String)] {
        &self.pairs
    }
}

/// Fail when a new class of `pairs` is also an old class. `numbers` gives
/// the line of each pair. The error says how to rename with several maps:
/// the runs in that order give each record the class that the map asks for.
fn refuse_chain(pairs: &[(String, String)], numbers: &[usize]) -> Result<(), String> {
    let by_old: HashMap<&str, usize> = pairs
        .iter()
        .enumerate()
        .map(|(at, (old, _))| (old.as_str(), at))
        .collect();
    // The pair whose old class is the new class of the pair `at`.
    let next = |at: usize| by_old.get(pairs[at].1.as_str()).copied();
    let chained = (0..pairs.len()).find_map(|at| Some((at, next(at)?)));
    let Some((mut at, mut after)) = chained else {
        return Ok(());
    };
    // Follow the chain to its last pair. That pair can run alone first,
    // because no other pair renames its new class.
    for _ in pairs {
        let Some(then) = next(after) else {
            return Err(format!(
                "line {}: the new class {} is also the old class of line {}, so a second run \
                 would rename a record twice: rename in two runs with two maps, first line {} \
                 alone, then the other lines",
                numbers[at], pairs[at].1, numbers[after], numbers[after]
            ));
        };
        (at, after) = (after, then);
    }
    // The chain has no last pair, so `at` is in a cycle, such as a swap.
    // No order of its lines works: a class needs a free name for a time.
    let (old, new) = &pairs[at];
    Err(format!(
        "line {}: the new class {new} is also the old class of line {}, and the lines make a \
         cycle, so a second run would rename a record twice: rename in three runs with three \
         maps, first {old} alone to a class name that nothing uses, then the other lines, then \
         that name to {new}",
        numbers[at], numbers[after]
    ))
}

/// Split a class name `module.name` at its last dot.
fn split(name: &str) -> Option<Global> {
    let (module, name) = name.rsplit_once('.')?;
    if module.is_empty() || name.is_empty() || module.split('.').any(str::is_empty) {
        return None;
    }
    Some(Global {
        module: module.to_owned(),
        name: name.to_owned(),
    })
}

/// The counts of one old class of a rename. A record counts only when the
/// rename changes it, or would change it in a dry run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClassCounts {
    /// The old class, `module.name`.
    pub old: String,
    /// The new class, `module.name`.
    pub new: String,
    /// The records of the class: their class pickle names it.
    pub records: u64,
    /// The records whose state names the class outside a persistent
    /// reference, for example as a class object.
    pub states: u64,
    /// The persistent references whose class is the class.
    pub references: u64,
    /// The records that name the class in a form that the rename does not
    /// change. They stay as they are.
    pub unchanged: u64,
}

/// A current record that names an old class in a form that the rename
/// does not change: inside an opaque node, or a pair of strings in the
/// place of a class. The record stays as it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnchangedRecord {
    /// The oid of the record.
    pub oid: Oid,
    /// Its serial.
    pub tid: Tid,
    /// The old classes that it names in such a form, `module.name`.
    pub classes: Vec<String>,
}

/// A current record whose bytes hold the name of an old class and that
/// does not decode. The record stays as it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnreadableRecord {
    /// The oid of the record.
    pub oid: Oid,
    /// Its serial.
    pub tid: Tid,
    /// The error of the decoder.
    pub error: String,
}

/// What a rename changed, or what a dry run would change. The report holds
/// class names, oids and counts, never pickle bytes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RenameReport {
    /// True for a dry run, which writes nothing.
    pub dry_run: bool,
    /// The current records that the walk read.
    pub records: u64,
    /// The records that the rename stored with the new names, or that a dry
    /// run would store.
    pub rewritten: u64,
    /// The transactions that the rename committed, or that a dry run would
    /// commit.
    pub transactions: u64,
    /// The counts of each old class, in the order of the map.
    pub classes: Vec<ClassCounts>,
    /// The records that name an old class in a form that the rename does
    /// not change, in oid order.
    pub unchanged: Vec<UnchangedRecord>,
    /// The records that can name an old class and do not decode, in oid
    /// order.
    pub unreadable: Vec<UnreadableRecord>,
}

impl RenameReport {
    /// Return the number of records that still name an old class or can
    /// name one: the unchanged and the unreadable records. A rename that
    /// leaves none renamed each name of the map.
    pub fn problems(&self) -> usize {
        self.unchanged.len() + self.unreadable.len()
    }
}

/// Rename the classes of `map` in the current records of `store`, and
/// return the report.
///
/// Each changed record goes into a transaction of the store with the user
/// `RENAME_USER` and the text `description`, over the serial of the record.
/// A transaction holds at most `RENAME_BATCH` records. The changed record
/// of a blob keeps its blob file, by a hard link, or a copy where the
/// filesystem cannot link. On a fork, a blob of the base gets a copy, never
/// a link (ADR 0063, section 6). A dry run writes nothing, and its report gives
/// what the rename would change. A second rename with the same map finds
/// only what the first one left.
///
/// A failure of the store stops the walk. The transactions before it stay,
/// and the open transaction aborts, so each record is old or new.
pub fn rename_classes(
    store: &Store,
    map: &ClassMap,
    description: &str,
    dry_run: bool,
) -> Result<RenameReport, Error> {
    let mut report = RenameReport {
        dry_run,
        classes: map
            .pairs
            .iter()
            .map(|(old, new)| ClassCounts {
                old: old.clone(),
                new: new.clone(),
                ..ClassCounts::default()
            })
            .collect(),
        ..RenameReport::default()
    };
    let mut writer = Writer {
        store,
        description: description.as_bytes(),
        txn: None,
        staged: 0,
    };
    let mut walk = OidVersions::new(store);
    while let Some(versions) = walk.next()? {
        let Some(&(oid, tid)) = versions.last() else {
            continue;
        };
        let data = match store.load_serial(oid, tid) {
            Ok(data) => data,
            // A deletion: the oid has no current record.
            Err(ZoeError::NotFound { .. }) => continue,
            Err(error) => return Err(error.into()),
        };
        report.records += 1;
        let limits = Limits {
            node_budget: data.len(),
        };
        let renamed = match rename_record(&data, &map.renames, limits) {
            Ok(renamed) => renamed,
            Err(error) => {
                report.unreadable.push(UnreadableRecord {
                    oid,
                    tid,
                    error: error.to_string(),
                });
                continue;
            }
        };
        let Some(record) = renamed.record else {
            let classes: Vec<String> = renamed
                .classes
                .iter()
                .filter(|(_, named)| named.unchanged > 0)
                .map(|(class, _)| class.clone())
                .collect();
            for counts in &mut report.classes {
                if classes.contains(&counts.old) {
                    counts.unchanged += 1;
                }
            }
            if !classes.is_empty() {
                report.unchanged.push(UnchangedRecord { oid, tid, classes });
            }
            continue;
        };
        for counts in &mut report.classes {
            let Some(named) = renamed.classes.get(&counts.old) else {
                continue;
            };
            counts.records += u64::from(named.class);
            counts.states += u64::from(named.state > 0);
            counts.references += named.references as u64;
        }
        report.rewritten += 1;
        if !dry_run {
            writer.stage(oid, tid, &record)?;
        }
    }
    report.transactions = report.rewritten.div_ceil(RENAME_BATCH as u64);
    writer.commit()?;
    Ok(report)
}

/// The open transaction of a rename and its count of records.
struct Writer<'a> {
    store: &'a Store,
    description: &'a [u8],
    txn: Option<Txn<&'a Store>>,
    staged: usize,
}

impl Writer<'_> {
    /// Store `data` for `oid` over its serial `serial`, with the blob file
    /// of the record when it has one. Commit the transaction when it holds
    /// `RENAME_BATCH` records.
    fn stage(&mut self, oid: Oid, serial: Tid, data: &[u8]) -> Result<(), Error> {
        let store = self.store;
        let txn = match &mut self.txn {
            Some(txn) => txn,
            txn => txn.insert(store.tpc_begin(RENAME_USER.as_bytes(), self.description, b"")?),
        };
        match store.load_blob(oid, serial)? {
            None => txn.store(oid, serial, data)?,
            // An encrypted store takes no blob file by its path, and a blob
            // file of the base of a fork gets no link. The copy goes
            // through a blob file of the store, which seals it on an
            // encrypted store.
            Some(_) if store.is_encrypted() || !own_blob(store, oid, serial)? => {
                store.verify_blob(oid, serial)?;
                let mut reader = store.open_blob(oid, serial)?;
                let mut file = store.new_blob_file()?;
                io::copy(&mut reader, &mut file).map_err(ZoeError::from)?;
                txn.store_blob(oid, serial, data, file)?;
            }
            Some(_) => {
                let path = blob_copy(store, oid, serial)?;
                if let Err(error) = txn.store_blob_at(oid, serial, data, &path) {
                    // A refused call leaves the file in its place.
                    let _ = std::fs::remove_file(&path);
                    return Err(error.into());
                }
            }
        }
        self.staged += 1;
        if self.staged == RENAME_BATCH {
            self.commit()?;
        }
        Ok(())
    }

    /// Commit the open transaction, if any.
    fn commit(&mut self) -> Result<(), Error> {
        if let Some(mut txn) = self.txn.take() {
            self.staged = 0;
            txn.vote()?;
            txn.finish()?;
        }
        Ok(())
    }
}

/// Tell if the file of the blob that `tid` wrote for `oid` is in the blob
/// directory of `store` itself. On a fork, it can be in the one of a base.
fn own_blob(store: &Store, oid: Oid, tid: Tid) -> Result<bool, Error> {
    let temp = store.blob_temp_dir()?;
    let path = store.blob_path(oid, tid)?;
    Ok(temp.parent().is_some_and(|dir| path.starts_with(dir)))
}

/// Make a new file in the blob temporary directory of `store` with the
/// blob that `tid` wrote for `oid`, and return its path. The blob file must
/// be one of `store` itself (`own_blob`). The new file is a hard
/// link to the blob file, as an undo makes it. Where the filesystem cannot
/// link, it is a copy through the reader of the store, which checks the
/// size and the hash of the blob. A link first reads the whole blob with
/// that check, so a damaged blob never gets a new hash.
fn blob_copy(store: &Store, oid: Oid, tid: Tid) -> Result<PathBuf, Error> {
    store.verify_blob(oid, tid)?;
    let source = store.blob_path(oid, tid)?;
    let target = store
        .blob_temp_dir()?
        .join(format!("rename-class-{:016x}", oid.0));
    let failed = |path: &Path| {
        let path = path.to_path_buf();
        move |source| Error::Io { path, source }
    };
    // A file that a stopped rename left goes first.
    match std::fs::remove_file(&target) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            return Err(failed(&target)(error));
        }
        _ => {}
    }
    if std::fs::hard_link(&source, &target).is_ok() {
        return Ok(target);
    }
    let mut reader = store.open_blob(oid, tid)?;
    let copied = std::fs::File::create_new(&target).and_then(|mut file| {
        io::copy(&mut reader, &mut file)?;
        file.sync_all()
    });
    if let Err(error) = copied {
        let _ = std::fs::remove_file(&target);
        return Err(failed(&target)(error));
    }
    Ok(target)
}

#[cfg(test)]
mod tests {
    use zoe_core::vfs::MemVfs;
    use zoe_core::{Oid, Store};
    use zoe_pickle::testing::{record_with_put, reference, reference_to_put, text};

    use super::*;
    use crate::testing::commit;

    const OLD: &str = "app.old.Item";
    const NEW: &str = "app.new.Item";

    fn map(text: &str) -> ClassMap {
        ClassMap::parse(text).unwrap()
    }

    fn item(state: &[u8]) -> Vec<u8> {
        record_with_put("app.old", "Item", state)
    }

    fn thing(state: &[u8]) -> Vec<u8> {
        record_with_put("app.other", "Thing", state)
    }

    /// The state `{"v": value}`.
    fn dict(value: &[u8]) -> Vec<u8> {
        [&b"}"[..], &text("v"), value, b"s"].concat()
    }

    #[test]
    fn a_map_has_a_line_for_each_class() {
        let map = map("app.old.Item app.new.Item\n\n  a.B\tc.D  \n");
        assert_eq!(
            map.pairs(),
            [
                (OLD.to_owned(), NEW.to_owned()),
                ("a.B".to_owned(), "c.D".to_owned())
            ]
        );
    }

    #[test]
    fn a_map_refuses_a_line_that_does_not_name_two_classes() {
        for (text, error) in [
            ("a.B\n", "line 1: a line is an old class"),
            ("a.B c.D e.F\n", "line 1: a line is an old class"),
            ("\na.B Item\n", "line 2: Item is not a class name"),
            ("a. c.D\n", "line 1: a. is not a class name"),
            (".B c.D\n", "line 1: .B is not a class name"),
            ("a..B c.D\n", "line 1: a..B is not a class name"),
            ("a.B a.B\n", "line 1: a.B is its own new class"),
            ("a.B c.D\na.B e.F\n", "line 2: a.B comes twice"),
            ("\n \n", "the map names no class"),
        ] {
            let found = ClassMap::parse(text).unwrap_err();
            assert!(found.starts_with(error), "{text:?}: {found}");
        }
    }

    #[test]
    fn a_map_refuses_a_new_class_that_is_also_an_old_class() {
        for (text, start, advice) in [
            // A chain, in both orders of its lines.
            (
                "a.A a.B\na.B a.C\n",
                "line 1: the new class a.B is also the old class of line 2",
                "first line 2 alone, then the other lines",
            ),
            (
                "a.B a.C\n\na.A a.B\n",
                "line 3: the new class a.B is also the old class of line 1",
                "first line 1 alone, then the other lines",
            ),
            // A longer chain: the last line runs first.
            (
                "a.A a.B\na.B a.C\na.C a.D\n",
                "line 2: the new class a.C is also the old class of line 3",
                "first line 3 alone, then the other lines",
            ),
            // A swap, and a chain that ends in a swap.
            (
                "a.A a.B\na.B a.A\n",
                "line 1: the new class a.B is also the old class of line 2",
                "first a.A alone to a class name that nothing uses, then the other lines, \
                 then that name to a.B",
            ),
            (
                "a.X a.A\na.A a.B\na.B a.A\n",
                "line 2: the new class a.B is also the old class of line 3",
                "first a.A alone to a class name that nothing uses, then the other lines, \
                 then that name to a.B",
            ),
        ] {
            let error = ClassMap::parse(text).unwrap_err();
            assert!(error.starts_with(start), "{text:?}: {error}");
            assert!(error.ends_with(advice), "{text:?}: {error}");
        }
    }

    #[test]
    fn a_map_takes_two_old_classes_with_one_new_class() {
        let map = map("a.A a.C\na.B a.C\n");
        assert_eq!(map.pairs().len(), 2);
    }

    #[test]
    fn a_rename_rewrites_the_records_that_name_the_class_and_no_other() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let old_item = item(&dict(&text("x")));
        commit(
            &store,
            &[
                // Two records of the old class; the second refers to the
                // first with a class hint, BINGET 0.
                (1, Some(old_item.clone())),
                (2, Some(item(&dict(&reference_to_put(1))))),
                // A record of another class that refers to an item with a
                // class hint, one that holds the class, and one that names
                // nothing old.
                (3, Some(thing(&dict(&reference(1, "app.old", "Item"))))),
                (4, Some(thing(&dict(b"capp.old\nItem\n")))),
                (5, Some(thing(&dict(&text("app.old.Item"))))),
                (6, Some(item(&dict(&text("y"))))),
            ],
        );
        // A deleted record has no current record.
        let before = commit(&store, &[(6, None)]);
        let map = map("app.old.Item app.new.Item\n");

        let dry = rename_classes(&store, &map, "the map", true).unwrap();
        assert_eq!(store.last_transaction(), before, "a dry run writes");
        let report = rename_classes(&store, &map, "the map", false).unwrap();
        assert_eq!(
            report,
            RenameReport {
                dry_run: false,
                ..dry.clone()
            }
        );
        assert_eq!((report.records, report.rewritten), (5, 4));
        assert_eq!(report.transactions, 1);
        assert_eq!(
            report.classes,
            [ClassCounts {
                old: OLD.to_owned(),
                new: NEW.to_owned(),
                records: 2,
                states: 1,
                references: 2,
                unchanged: 0,
            }]
        );
        assert_eq!(report.problems(), 0);

        // One transaction of the rename, with its user and description.
        let txn = store
            .iterator(Some(Tid(before.0 + 1)), None)
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        assert_eq!(txn.len(), 1);
        assert_eq!(txn[0].user, RENAME_USER.as_bytes());
        assert_eq!(txn[0].description, b"the map");
        let oids: Vec<u64> = txn[0].records.iter().map(|r| r.oid.0).collect();
        assert_eq!(oids, [1, 2, 3, 4]);

        // The new records name the new class, and the old revision stays.
        let (data, _) = store.load(Oid(1)).unwrap();
        assert_eq!(data, record_with_put("app.new", "Item", &dict(&text("x"))));
        let (data, _) = store.load(Oid(3)).unwrap();
        assert_eq!(data, thing(&dict(&reference(1, "app.new", "Item"))));
        assert_eq!(store.load(Oid(5)).unwrap().1, Tid(1));
        assert_eq!(store.load_serial(Oid(1), Tid(1)).unwrap(), old_item);

        // A second rename finds nothing.
        let renamed = store.last_transaction();
        let again = rename_classes(&store, &map, "the map", false).unwrap();
        assert_eq!(
            (again.records, again.rewritten, again.transactions),
            (5, 0, 0)
        );
        assert_eq!(store.last_transaction(), renamed);
    }

    #[test]
    fn a_name_inside_an_opaque_node_leaves_the_record_and_is_reported() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        // NEWOBJ of the old class in the state of a thing.
        let opaque = thing(&dict(b"capp.old\nItem\nq\x01)\x81q\x02}q\x03b"));
        let tid = commit(&store, &[(1, Some(opaque.clone())), (2, Some(item(b"}")))]);
        let map = map("app.old.Item app.new.Item\n");
        let report = rename_classes(&store, &map, "the map", false).unwrap();
        assert_eq!(report.rewritten, 1);
        assert_eq!(
            report.unchanged,
            [UnchangedRecord {
                oid: Oid(1),
                tid,
                classes: vec![OLD.to_owned()],
            }]
        );
        assert_eq!(report.classes[0].unchanged, 1);
        assert_eq!(report.problems(), 1);
        assert_eq!(store.load(Oid(1)).unwrap(), (opaque, tid));
    }

    #[test]
    fn a_record_that_names_an_old_class_and_does_not_decode_is_reported() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        // Protocol 4 with STACK_GLOBAL, and bytes with no old name.
        let stack_global = b"\x80\x04\x8c\x08app.old\x94\x8c\x04Item\x94\x93\x94.\x80\x04}\x94.";
        let tid = commit(
            &store,
            &[
                (1, Some(stack_global.to_vec())),
                (2, Some(b"junk".to_vec())),
            ],
        );
        let map = map("app.old.Item app.new.Item\n");
        let report = rename_classes(&store, &map, "the map", false).unwrap();
        assert_eq!(report.records, 2);
        assert_eq!(report.unreadable.len(), 1);
        assert_eq!(
            (report.unreadable[0].oid, report.unreadable[0].tid),
            (Oid(1), tid)
        );
        assert!(report.unreadable[0].error.contains("not supported"));
        assert_eq!(report.problems(), 1);
        assert_eq!(store.last_transaction(), tid);
    }

    #[test]
    fn a_rename_commits_at_most_a_batch_of_records_in_one_transaction() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let writes: Vec<(u64, Option<Vec<u8>>)> = (1..=RENAME_BATCH as u64 * 2 + 1)
            .map(|oid| (oid, Some(item(b"}"))))
            .collect();
        let before = commit(&store, &writes);
        let map = map("app.old.Item app.new.Item\n");
        let report = rename_classes(&store, &map, "the map", false).unwrap();
        assert_eq!(report.rewritten, RENAME_BATCH as u64 * 2 + 1);
        assert_eq!(report.transactions, 3);
        let sizes: Vec<usize> = store
            .iterator(Some(Tid(before.0 + 1)), None)
            .unwrap()
            .map(|txn| txn.unwrap().records.len())
            .collect();
        assert_eq!(sizes, [RENAME_BATCH, RENAME_BATCH, 1]);
    }
}
