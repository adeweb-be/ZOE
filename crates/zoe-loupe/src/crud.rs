//! Create, delete, move and copy: the operations of the editor that write
//! more than one record in one transaction.
//!
//! An [`Operation`] gives a [`Plan`]: the records that the transaction
//! stores, each over the serial that the plan read, the objects that it
//! deletes, and the objects that it marks read-current. The dry run shows
//! the plan, and the commit writes it with `Editor::write_plan`, through
//! the gates of `Editor::write`: expert mode, a description, one
//! transaction of Loupe, and a conflict for a vote that fails, resolves or
//! merges.
//!
//! A container takes the reference to an object in one of two places
//! ([`Place`]). A raw place is a JSON pointer of the state of the
//! container: an attribute, or the key of a mapping. A Plone-aware place
//! is an item of a folder with the data structures of `BTreeFolder2`: the
//! write changes `_tree`, `_count` and `_mt_index` as `_setOb` and
//! `_delOb` change them (`src/container.rs`).
//!
//! A delete reads the reverse-reference index at the last tid. It refuses
//! an object that an object that stays refers to, so it never leaves a
//! reference that the index knew without its object.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize, Serializer};
use zoe_core::{Oid, Tid};
use zoe_pickle::Node;

use crate::admin::{EXCLUSIVE, Lock};
use crate::diff::{self, Change};
use crate::edit::value::{self, Typed};
use crate::edit::{self, Edit};
use crate::ids::{deserialize_oid, deserialize_tid, serialize_oid, serialize_tid};
use crate::inbound::ReverseIndex;
use crate::reindex::ReindexQueue;
use crate::snapshot::{Snapshot, bounded_references};
use crate::source::Source;
use crate::write::{
    BLOB_CLASS, Editor, check_commit, current_record, is_blob, read_locks, read_queue,
    serialize_current, serialize_oids,
};
use crate::{Error, Result, container, parse_oid, state};

/// The first provisional oid of a plan for a dry run. The next ones count
/// down from it. No commit stores them.
const PROVISIONAL: u64 = u64::MAX - 1;

/// The most objects that a walk up the inbound references of the index
/// visits. Each step reads the index in memory only.
const WALK_UP_BUDGET: usize = 100_000;

/// The most objects that a walk down the references from the object of a
/// move visits. Each step reads and decodes a record.
const WALK_DOWN_BUDGET: usize = 10_000;

/// Where a container holds the reference to an object.
///
/// In JSON, the container is an oid and the serial a tid, in ZODB form.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Link {
    /// The oid of the container.
    #[serde(serialize_with = "serialize_oid", deserialize_with = "deserialize_oid")]
    pub container: Oid,
    /// The serial of the container that the pane read. The commit stores
    /// the container over it, or marks it read-current.
    #[serde(serialize_with = "serialize_tid", deserialize_with = "deserialize_tid")]
    pub serial: Tid,
    /// The place of the reference in the container.
    pub place: Place,
}

/// The place of a reference in a container.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Place {
    /// A raw place: the JSON pointer of a value of the state of the
    /// container, an attribute or the key of a mapping, as the pane shows
    /// it. A link adds the key or the list item at `at`, and an unlink
    /// removes it. The write changes the record of the container only.
    Attribute {
        /// The JSON pointer.
        at: String,
    },
    /// A Plone-aware place: the item `id` of a folder with the data
    /// structures of `BTreeFolder2`. The write changes `_tree`, `_count`
    /// and `_mt_index`, and the `id` of the object.
    Item {
        /// The id of the item in the folder.
        id: String,
        /// The meta type of the object, for `_mt_index`. Without it, the
        /// link takes the meta type that the source folder of a move gives,
        /// then the `meta_type` of the state of the object, then the meta
        /// type of an item of the folder with the class of the object. When
        /// none gives a meta type, the link is refused.
        #[serde(default)]
        meta_type: Option<String>,
    },
}

/// What a delete does with the object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Removal {
    /// Remove the reference of the container only. The object stays, and
    /// it is garbage when nothing else refers to it.
    Unlink,
    /// Delete the object with `deleteObject`.
    Delete,
    /// Delete the object, and each object that the delete leaves without
    /// a reference, until none is left.
    Cascade,
}

/// An operation of the editor.
///
/// In JSON, `op` names the operation, and oids and tids are in ZODB form.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Operation {
    /// Create an object of the class `module.Name` with a new oid and the
    /// state `state`, and link it from a container.
    Create {
        /// The dotted name of the class.
        class: String,
        /// The state of the object.
        state: Typed,
        /// The container that refers to the object, or `None` for an
        /// object that is garbage at once.
        link: Option<Link>,
    },
    /// Remove an object from a container, delete it, or delete it with the
    /// objects that the delete leaves without a reference.
    Delete {
        /// The oid of the object.
        #[serde(serialize_with = "serialize_oid", deserialize_with = "deserialize_oid")]
        oid: Oid,
        /// The serial of the object that the pane read.
        #[serde(serialize_with = "serialize_tid", deserialize_with = "deserialize_tid")]
        serial: Tid,
        /// The container to remove the reference from.
        link: Option<Link>,
        /// What the delete does with the object.
        removal: Removal,
    },
    /// Move an object from a container to a container. When the plan does
    /// not store the object, the commit marks it read-current. So a later
    /// change of the object fails the vote.
    Move {
        /// The oid of the object.
        #[serde(serialize_with = "serialize_oid", deserialize_with = "deserialize_oid")]
        oid: Oid,
        /// The serial of the object that the pane read.
        #[serde(serialize_with = "serialize_tid", deserialize_with = "deserialize_tid")]
        serial: Tid,
        /// The container that refers to the object now.
        from: Link,
        /// The container that refers to it after the move.
        to: Link,
    },
    /// Copy the record of an object to a new oid, and link the copy from a
    /// container. The copy refers to the same objects as the original. The
    /// commit marks the original read-current.
    Copy {
        /// The oid of the object.
        #[serde(serialize_with = "serialize_oid", deserialize_with = "deserialize_oid")]
        oid: Oid,
        /// The serial of the object that the pane read.
        #[serde(serialize_with = "serialize_tid", deserialize_with = "deserialize_tid")]
        serial: Tid,
        /// The container of the copy.
        to: Link,
    },
}

/// Where a plan takes its new oids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NewOids {
    /// Oids that no store gives, for a dry run on a source that cannot
    /// write. The commit refuses such a plan.
    Provisional,
    /// New oids of the source: `new_oid` of a folder, `new_oids` of a
    /// server.
    Allocate,
}

/// A record that a plan stores.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    /// The oid.
    pub oid: Oid,
    /// The serial that the plan read, or `Tid::ZERO` for a new object.
    pub serial: Tid,
    /// The new record.
    pub record: Vec<u8>,
}

/// What a commit of an operation writes, in one transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    /// The records that the commit stores, in oid order.
    pub stores: Vec<Stored>,
    /// The objects that the commit deletes, with the serial that the plan
    /// read, in oid order.
    pub deletes: Vec<(Oid, Tid)>,
    /// The objects that the commit marks read-current at the serial that
    /// the plan read, in oid order. The plan neither stores nor deletes
    /// them.
    pub reads: Vec<(Oid, Tid)>,
    /// The new objects of the operation: the created object or the copy.
    /// The new records of the data structures of a folder are not in it.
    pub created: Vec<Oid>,
    /// The objects of the operation that no path of references from the
    /// root reaches after it: an object that no container links, or that
    /// an unlink leaves alone. `None` when the plan cannot tell.
    pub garbage: Option<Vec<Oid>>,
    /// True when the garbage comes from walks up to the root in a current
    /// index. When false, only the records of the plan count, and an
    /// object that a record of the plan refers to is not garbage, also
    /// when no path from the root reaches that record.
    pub rooted: bool,
    /// What the operator must know.
    pub notes: Vec<Note>,
    /// True for a plan with provisional oids, for a dry run only.
    pub provisional: bool,
}

impl Plan {
    /// Return the oids that the commit of the plan writes: the stores,
    /// then the deletions.
    pub(crate) fn written(&self) -> impl Iterator<Item = Oid> + '_ {
        let stores = self.stores.iter().map(|stored| stored.oid);
        stores.chain(self.deletes.iter().map(|&(oid, _)| oid))
    }

    /// Return each record that the commit of the plan stores, with its oid
    /// and the serial under it.
    pub(crate) fn records(&self) -> impl Iterator<Item = (Oid, Tid, &[u8])> {
        self.stores
            .iter()
            .map(|stored| (stored.oid, stored.serial, &stored.record[..]))
    }
}

/// What the operator must know about a plan.
///
/// In JSON, `kind` names the note, and the oids are in ZODB form.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Note {
    /// A removal empties a bucket, which leaves its BTree. Nothing refers
    /// to it after the commit, and pack removes it.
    EmptyBucket {
        /// The bucket.
        #[serde(serialize_with = "serialize_oid")]
        bucket: Oid,
        /// The root of its BTree.
        #[serde(serialize_with = "serialize_oid")]
        tree: Oid,
    },
    /// A removal empties the ids of a meta type, which leave `_mt_index`.
    /// Nothing refers to them after the commit, and pack removes them.
    EmptyMetaType {
        /// The meta type.
        meta_type: String,
        /// The `OIBTree` of its ids.
        #[serde(serialize_with = "serialize_oid")]
        ids: Oid,
    },
    /// The copy refers to the same objects as the original: Loupe copies
    /// one record.
    SharedCopy {
        /// The copy.
        #[serde(serialize_with = "serialize_oid")]
        copy: Oid,
        /// The original.
        #[serde(serialize_with = "serialize_oid")]
        original: Oid,
        /// The number of strong references of the record.
        references: usize,
    },
    /// The state of the object has no str `id`, so the object keeps its
    /// id in a folder.
    NoId {
        /// The object.
        #[serde(serialize_with = "serialize_oid")]
        oid: Oid,
    },
}

/// What the commit does with a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// A new object.
    Create,
    /// A new record of an object.
    Update,
    /// A deletion.
    Delete,
    /// A read-current mark.
    Read,
}

/// One object of a plan, as the dry run shows it.
///
/// In JSON, the oid and the tids are in ZODB form.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Planned {
    /// The oid.
    #[serde(serialize_with = "serialize_oid")]
    pub oid: Oid,
    /// What the commit does with it.
    pub action: Action,
    /// The class of its new record, or of its record for a deletion and a
    /// mark.
    pub class: Option<String>,
    /// The serial that the plan read, or `None` for a new object.
    #[serde(serialize_with = "serialize_current")]
    pub serial: Option<Tid>,
    /// The serial of the current record, or `None` when the object has no
    /// current record.
    #[serde(serialize_with = "serialize_current")]
    pub current: Option<Tid>,
    /// The diff of the decoded states. A new object and a deletion have
    /// one change of the whole state.
    pub changes: Vec<Change>,
    /// The size of the new record in bytes, 0 for a deletion and a mark.
    pub size: u64,
}

/// What a commit of a plan would change.
///
/// In JSON, the oids are in ZODB form.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PlanDryRun {
    /// Each object of the plan: the stores, then the deletions, then the
    /// marks.
    pub objects: Vec<Planned>,
    /// Tell if another transaction changed an object of the plan since the
    /// plan read it. The commit then fails with `Conflict`.
    pub changed: bool,
    /// The new objects of the operation.
    #[serde(serialize_with = "serialize_oids")]
    pub created: Vec<Oid>,
    /// The objects of the operation that no path of references from the
    /// root reaches after it, or `None` when the plan cannot tell.
    #[serde(serialize_with = "serialize_garbage")]
    pub garbage: Option<Vec<Oid>>,
    /// True when the garbage comes from walks up to the root in a current
    /// index, as [`Plan::rooted`] says.
    pub rooted: bool,
    /// What the operator must know.
    pub notes: Vec<Note>,
    /// True for a plan with provisional oids.
    pub provisional: bool,
    /// The locks that the voted transactions of the server hold on the
    /// objects that the commit stores or deletes, and their exclusive
    /// locks on the objects that it marks read-current, with their
    /// holders, as the admin port lists them: in oid order. A commit waits
    /// for them. `None` when the source cannot tell: a folder, a server
    /// without its admin address, or a read of the lock table that failed
    /// (see `locks_error`).
    pub locks: Option<Vec<Lock>>,
    /// The error of the read of the lock table, when it failed or gave no
    /// reply within 5 seconds. The dry run itself does not fail.
    pub locks_error: Option<String>,
    /// The reindex queue of `zoe.plone`, when the store holds its marker.
    /// The commit then stages the key of each object of the plan that it
    /// writes, and Plone reindexes those that the catalog of a site indexes
    /// at their paths. `None` when the store holds no marker, or when the
    /// read of the marker failed.
    pub reindex: Option<ReindexQueue>,
    /// The error of the read of the marker of the reindex queue, when it
    /// failed. The dry run itself does not fail.
    pub reindex_error: Option<String>,
}

fn serialize_garbage<S: Serializer>(
    oids: &Option<Vec<Oid>>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match oids {
        Some(oids) => serialize_oids(oids, serializer),
        None => serializer.serialize_none(),
    }
}

/// The refusal of an operation, with its reason.
pub(crate) fn refused(reason: impl Into<String>) -> Error {
    Error::Edit {
        at: String::new(),
        reason: reason.into(),
    }
}

/// The records of a plan while it grows. Each read sees the new records
/// of the plan before the records of the source.
pub(crate) struct Work<'e> {
    editor: &'e dyn Editor,
    view: Snapshot<'e>,
    oids: NewOids,
    /// The new record of each oid that the plan stores.
    records: BTreeMap<Oid, Vec<u8>>,
    /// The serial that the plan read for each oid of the source.
    serials: BTreeMap<Oid, Tid>,
    deletes: BTreeSet<Oid>,
    marks: BTreeSet<Oid>,
    /// The class of each new oid.
    new: BTreeMap<Oid, Option<(String, String)>>,
    created: Vec<Oid>,
    notes: Vec<Note>,
}

impl<'e> Work<'e> {
    fn new(editor: &'e dyn Editor, oids: NewOids) -> Result<Self> {
        let source: &'e dyn Source = editor;
        Ok(Work {
            editor,
            view: source.latest()?,
            oids,
            records: BTreeMap::new(),
            serials: BTreeMap::new(),
            deletes: BTreeSet::new(),
            marks: BTreeSet::new(),
            new: BTreeMap::new(),
            created: Vec::new(),
            notes: Vec::new(),
        })
    }

    /// Return the record of `oid` as the plan leaves it: its new record,
    /// or its record at the serial that the plan read, or its current
    /// record. The first read of an oid of the source keeps its serial.
    pub(crate) fn read(&mut self, oid: Oid) -> Result<Vec<u8>> {
        if self.deletes.contains(&oid) {
            return Err(refused(format!("oid {}: the plan deletes it", oid.repr())));
        }
        if let Some(record) = self.records.get(&oid) {
            return Ok(record.clone());
        }
        if let Some(&serial) = self.serials.get(&oid) {
            return self.editor.load_serial(oid, serial);
        }
        match self.current(oid)? {
            Some((record, serial)) => {
                self.serials.insert(oid, serial);
                Ok(record)
            }
            None => Err(refused(format!("oid {}: no current record", oid.repr()))),
        }
    }

    /// Return the current record of `oid` in the source and its serial. The
    /// plan reads it at the tid of its view.
    fn current(&self, oid: Oid) -> Result<Option<(Vec<u8>, Tid)>> {
        current_record(self.editor, oid, self.view.tid())
    }

    /// Return the record that `serial` wrote for `oid`: the serial that the
    /// pane read. A later read of `oid` gives the same record.
    pub(crate) fn read_at(&mut self, oid: Oid, serial: Tid) -> Result<Vec<u8>> {
        if let Some(&read) = self.serials.get(&oid)
            && read != serial
        {
            return Err(refused(format!(
                "oid {}: the operation reads it at the serials {} and {}",
                oid.repr(),
                read.repr(),
                serial.repr()
            )));
        }
        if self.deletes.contains(&oid) || self.records.contains_key(&oid) {
            return self.read(oid);
        }
        let record = self.editor.load_serial(oid, serial)?;
        if record.is_empty() {
            return Err(refused(format!(
                "the record of oid {} at tid {} is a deletion",
                oid.repr(),
                serial.repr()
            )));
        }
        self.serials.insert(oid, serial);
        Ok(record)
    }

    /// Store `record` for `oid`, an oid that the plan read or a new oid.
    pub(crate) fn write(&mut self, oid: Oid, record: Vec<u8>) {
        debug_assert!(self.serials.contains_key(&oid) || self.new.contains_key(&oid));
        self.records.insert(oid, record);
    }

    /// Return the view of the last tid of the source, which the plan reads.
    pub(crate) fn view(&self) -> &Snapshot<'e> {
        &self.view
    }

    /// Mark `oid`, an oid that the plan read, read-current. The plan drops
    /// the mark when it stores or deletes `oid`.
    pub(crate) fn mark(&mut self, oid: Oid) {
        self.marks.insert(oid);
    }

    /// Add a note for the operator.
    pub(crate) fn note(&mut self, note: Note) {
        if !self.notes.contains(&note) {
            self.notes.push(note);
        }
    }

    /// Return a new oid for a record of the class `class`.
    pub(crate) fn new_oid(&mut self, class: Option<(String, String)>) -> Result<Oid> {
        let oid = match self.oids {
            NewOids::Allocate => self
                .editor
                .new_oids(1)?
                .pop()
                .ok_or_else(|| refused("the source gives no new oid"))?,
            NewOids::Provisional => Oid(PROVISIONAL - self.new.len() as u64),
        };
        self.new.insert(oid, class);
        Ok(oid)
    }

    /// Tell if `oid` is a new oid of the plan.
    pub(crate) fn is_new(&self, oid: Oid) -> bool {
        self.new.contains_key(&oid)
    }

    /// Return the class of the record of `oid` as the plan leaves it, for
    /// a new reference to it. `None` when its class pickle does not name
    /// one class.
    pub(crate) fn class_of(
        &self,
        oid: Oid,
    ) -> std::result::Result<Option<(String, String)>, String> {
        if let Some(class) = self.new.get(&oid) {
            return Ok(class.clone());
        }
        let record = match self.records.get(&oid) {
            Some(record) => record.clone(),
            None => match self.current(oid) {
                Ok(Some((record, _))) => record,
                Ok(None) => return Err(format!("oid {}: no current record", oid.repr())),
                Err(error) => return Err(error.to_string()),
            },
        };
        Ok(zoe_pickle::decode_class_name(&record).ok().flatten())
    }

    /// Add a reference to `target` at the place of `link`. `found` is the
    /// meta type that the source folder of a move gives.
    fn link(&mut self, link: &Link, target: Oid, found: Option<String>) -> Result<()> {
        match &link.place {
            Place::Attribute { at } => {
                let record = self.read_at(link.container, link.serial)?;
                let class = self.class_of(target).map_err(refused)?;
                let class_of = move |oid: Oid| {
                    if oid == target {
                        Ok(class.clone())
                    } else {
                        Err(format!("oid {}: not the object of the link", oid.repr()))
                    }
                };
                let value = Typed::Reference(target.repr());
                let record = edit::apply(
                    &record,
                    &[Edit::Add {
                        at: at.clone(),
                        value,
                    }],
                    &class_of,
                )?;
                self.write(link.container, record);
            }
            Place::Item { id, meta_type } => {
                self.set_id(target, id)?;
                let meta_type = match meta_type.clone().or(found) {
                    Some(meta_type) => Some(meta_type),
                    None => self.state_meta_type(target)?,
                };
                container::insert(self, link, id, target, meta_type)?;
            }
        }
        Ok(())
    }

    /// Remove the reference to `target` at the place of `link`. Return the
    /// meta type under which a folder indexed the item.
    fn unlink(&mut self, link: &Link, target: Oid) -> Result<Option<String>> {
        match &link.place {
            Place::Attribute { at } => {
                let record = self.read_at(link.container, link.serial)?;
                let field = edit::field(&record, at)?;
                let holds = matches!(
                    &field.value,
                    Some(Typed::Reference(text)) if parse_oid(text).ok() == Some(target)
                );
                if !holds {
                    return Err(Error::Edit {
                        at: at.clone(),
                        reason: format!("the value is not a reference to oid {}", target.repr()),
                    });
                }
                let no_class = |oid: Oid| -> std::result::Result<Option<(String, String)>, String> {
                    Err(format!("oid {}: an unlink adds no reference", oid.repr()))
                };
                let record = edit::apply(&record, &[Edit::Remove { at: at.clone() }], &no_class)?;
                self.write(link.container, record);
                Ok(None)
            }
            Place::Item { id, .. } => container::remove(self, link, id, target),
        }
    }

    /// Set the str `id` of the state of `oid` to `id`, as the record of a
    /// Plone item holds it. A state without a str `id` keeps its state,
    /// and the plan notes it.
    fn set_id(&mut self, oid: Oid, id: &str) -> Result<()> {
        let record = self.read(oid)?;
        let current = match edit::field(&record, "/id") {
            Ok(field) => field.value,
            Err(_) => None,
        };
        match current {
            Some(Typed::Str(current)) if current == id => Ok(()),
            Some(Typed::Str(_)) => {
                let no_class = |oid: Oid| -> std::result::Result<Option<(String, String)>, String> {
                    Err(format!("oid {}: the id is a str", oid.repr()))
                };
                let set = Edit::Set {
                    at: "/id".into(),
                    value: Typed::Str(id.to_owned()),
                };
                let record = edit::apply(&record, &[set], &no_class)?;
                self.write(oid, record);
                Ok(())
            }
            _ => {
                self.note(Note::NoId { oid });
                Ok(())
            }
        }
    }

    /// Return the str `meta_type` of the state of `oid`, if it has one.
    fn state_meta_type(&mut self, oid: Oid) -> Result<Option<String>> {
        let record = self.read(oid)?;
        Ok(match edit::field(&record, "/meta_type") {
            Ok(field) => match field.value {
                Some(Typed::Str(meta_type)) => Some(meta_type),
                _ => None,
            },
            Err(_) => None,
        })
    }

    /// Return the objects of the plan that refer to `target` after it: the
    /// sources of the index that the plan neither deletes nor writes
    /// without the reference, and the records of the plan that refer to
    /// it.
    fn sources_after(&self, index: &ReverseIndex, target: Oid) -> Result<Vec<Oid>> {
        let mut sources = BTreeSet::new();
        for source in index.inbound(target) {
            if self.deletes.contains(&source) {
                continue;
            }
            if let Some(record) = self.records.get(&source)
                && !references(source, record)?.contains(&target)
            {
                continue;
            }
            sources.insert(source);
        }
        for (&oid, record) in &self.records {
            if !self.deletes.contains(&oid) && references(oid, record)?.contains(&target) {
                sources.insert(oid);
            }
        }
        Ok(sources.into_iter().collect())
    }

    /// Tell if a record that the plan stores refers to `target`.
    fn plan_refers_to(&self, target: Oid) -> Result<bool> {
        for (&oid, record) in &self.records {
            if !self.deletes.contains(&oid) && references(oid, record)?.contains(&target) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Add to the deletions each object that the deletions leave without
    /// a reference, until none is left: a reference count, so a cycle
    /// stays. The root, the objects that the plan writes and the oids
    /// without a current record stay.
    fn cascade(&mut self, index: &ReverseIndex) -> Result<()> {
        let mut queue = VecDeque::new();
        for &oid in &self.deletes {
            let record = self.read_deleted(oid)?;
            queue.extend(bounded_references(&record).unwrap_or_default());
        }
        while let Some(candidate) = queue.pop_front() {
            if candidate == Oid(0)
                || self.deletes.contains(&candidate)
                || self.records.contains_key(&candidate)
                || self.is_new(candidate)
            {
                continue;
            }
            let Some((record, serial)) = self.current(candidate)? else {
                continue;
            };
            if !self.sources_after(index, candidate)?.is_empty() {
                continue;
            }
            self.serials.insert(candidate, serial);
            self.deletes.insert(candidate);
            queue.extend(bounded_references(&record).unwrap_or_default());
        }
        Ok(())
    }

    /// Return the record of a deleted oid at the serial that the plan read.
    fn read_deleted(&self, oid: Oid) -> Result<Vec<u8>> {
        let serial = self.serials[&oid];
        self.editor.load_serial(oid, serial)
    }

    /// Refuse a deletion that an object that stays refers to.
    fn check_deletes(&self, index: &ReverseIndex) -> Result<()> {
        for &oid in &self.deletes {
            let sources = self.sources_after(index, oid)?;
            if !sources.is_empty() {
                return Err(Error::Referenced { oid, sources });
            }
        }
        Ok(())
    }

    /// Return the strong references of each record that the plan stores
    /// and does not delete.
    fn plan_references(&self) -> Result<BTreeMap<Oid, BTreeSet<Oid>>> {
        let mut found = BTreeMap::new();
        for (&oid, record) in &self.records {
            if !self.deletes.contains(&oid) {
                found.insert(oid, references(oid, record)?.into_iter().collect());
            }
        }
        Ok(found)
    }

    /// Tell if a path of references leads from the root to `start` after
    /// the plan, without `avoid`. The walk goes up from `start` along the
    /// sources that the index and the records of the plan give, as
    /// `sources_after` gives them, with `plan` from `plan_references`.
    /// Return `None` when the walk passes [`WALK_UP_BUDGET`] objects.
    fn rooted(
        &self,
        index: &ReverseIndex,
        plan: &BTreeMap<Oid, BTreeSet<Oid>>,
        start: Oid,
        avoid: Option<Oid>,
    ) -> Option<bool> {
        let mut seen: BTreeSet<Oid> = [Some(start), avoid].into_iter().flatten().collect();
        let mut queue = VecDeque::from([start]);
        while let Some(oid) = queue.pop_front() {
            if oid == Oid(0) {
                return Some(true);
            }
            let stored = if self.is_new(oid) {
                Vec::new()
            } else {
                index.inbound(oid)
            };
            let stored = stored.into_iter().filter(|source| {
                !self.deletes.contains(source)
                    && plan
                        .get(source)
                        .is_none_or(|targets| targets.contains(&oid))
            });
            let planned = plan
                .iter()
                .filter(|(_, targets)| targets.contains(&oid))
                .map(|(source, _)| *source);
            for source in stored.chain(planned) {
                if seen.insert(source) {
                    if seen.len() > WALK_UP_BUDGET {
                        return None;
                    }
                    queue.push_back(source);
                }
            }
        }
        Some(false)
    }

    /// Refuse a move of `oid` into the container `target` when the target
    /// is the object or lies below it: the move then takes the object and
    /// the objects below it out of the tree of the containers.
    ///
    /// The walk goes down from the object along the references of the
    /// records after the plan, and must not find the target. A walk that
    /// passes [`WALK_DOWN_BUDGET`] objects, and a record whose references
    /// zoe-pickle refuses, refuse the move, because Loupe cannot tell. A
    /// walk up cannot tell: a path from the root to the target that does
    /// not go through the object, such as the key references of the
    /// `IntIds` of Plone, does not take the target out of the subtree of
    /// the object.
    ///
    /// With an index, a path from the root must also reach the target
    /// after the plan, so a target that no path from the root reaches is
    /// refused too.
    fn check_move(&self, index: Option<&ReverseIndex>, oid: Oid, target: Oid) -> Result<()> {
        let below = || {
            refused(format!(
                "oid {}: the target {} is the object or lies below it, so the move takes the object out of the tree of its containers",
                oid.repr(),
                target.repr()
            ))
        };
        let unknown = || {
            refused(format!(
                "oid {}: Loupe cannot tell if the target {} lies below the object: the walk of the references passed its budget or found a record that it cannot read",
                oid.repr(),
                target.repr()
            ))
        };
        if target == oid {
            return Err(below());
        }
        let mut seen = BTreeSet::from([oid]);
        let mut queue = VecDeque::from([oid]);
        while let Some(next) = queue.pop_front() {
            let record = match self.records.get(&next) {
                Some(record) => record.clone(),
                None => match self.current(next)? {
                    Some((record, _)) => record,
                    None => continue,
                },
            };
            let Ok(targets) = bounded_references(&record) else {
                return Err(unknown());
            };
            for child in targets {
                if child == target {
                    return Err(below());
                }
                if !self.deletes.contains(&child) && seen.insert(child) {
                    if seen.len() > WALK_DOWN_BUDGET {
                        return Err(unknown());
                    }
                    queue.push_back(child);
                }
            }
        }
        if let Some(index) = index {
            let plan = self.plan_references()?;
            match self.rooted(index, &plan, target, Some(oid)) {
                Some(true) => {}
                Some(false) => {
                    return Err(refused(format!(
                        "oid {}: no path from the root reaches the target {}, so the move leaves the object with no path from the root",
                        oid.repr(),
                        target.repr()
                    )));
                }
                None => return Err(unknown()),
            }
        }
        Ok(())
    }

    /// Return the objects of `subjects` that no path of references from
    /// the root reaches after the plan, or `None` when Loupe cannot tell.
    ///
    /// With an index, a walk up from each subject looks for the root, as
    /// `rooted` does. The answer is `None` when a walk passes its budget,
    /// and when the index holds records whose references zoe-pickle
    /// refuses. Without an index, only the records of the plan count: a
    /// new object that no record of the plan refers to is garbage, and the
    /// answer is `None` for an object of the source that no record of the
    /// plan refers to.
    fn garbage(&self, index: Option<&ReverseIndex>, subjects: &[Oid]) -> Result<Option<Vec<Oid>>> {
        let mut garbage = Vec::new();
        let Some(index) = index else {
            for &subject in subjects {
                if self.deletes.contains(&subject) || self.plan_refers_to(subject)? {
                    continue;
                }
                if !self.is_new(subject) {
                    return Ok(None);
                }
                garbage.push(subject);
            }
            return Ok(Some(garbage));
        };
        if !index.unreadable_sources().is_empty() {
            return Ok(None);
        }
        let plan = self.plan_references()?;
        for &subject in subjects {
            if self.deletes.contains(&subject) {
                continue;
            }
            match self.rooted(index, &plan, subject, None) {
                Some(true) => {}
                Some(false) => garbage.push(subject),
                None => return Ok(None),
            }
        }
        Ok(Some(garbage))
    }

    /// Return the plan.
    fn into_plan(self, garbage: Option<Vec<Oid>>, rooted: bool) -> Plan {
        let serial = |oid: &Oid| self.serials.get(oid).copied().unwrap_or(Tid::ZERO);
        let stores = self
            .records
            .iter()
            .map(|(oid, record)| Stored {
                oid: *oid,
                serial: if self.is_new(*oid) {
                    Tid::ZERO
                } else {
                    serial(oid)
                },
                record: record.clone(),
            })
            .collect();
        let deletes = self.deletes.iter().map(|oid| (*oid, serial(oid))).collect();
        let reads = self
            .marks
            .iter()
            .filter(|oid| {
                !self.records.contains_key(oid)
                    && !self.deletes.contains(oid)
                    && !self.is_new(**oid)
            })
            .map(|oid| (*oid, serial(oid)))
            .collect();
        Plan {
            stores,
            deletes,
            reads,
            created: self.created,
            garbage,
            rooted,
            notes: self.notes,
            provisional: self.oids == NewOids::Provisional,
        }
    }
}

/// Return the oids of the strong references of the record of `oid`.
fn references(oid: Oid, record: &[u8]) -> Result<Vec<Oid>> {
    bounded_references(record).map_err(|reason| refused(format!("oid {}: {reason}", oid.repr())))
}

/// Return a new record of the class `module.name` with the state
/// `state`: the class pickle that ZODB writes for a class without
/// `__getnewargs__`, then the state pickle, both of protocol 3.
pub(crate) fn new_record(module: &str, name: &str, state: &Node) -> Result<Vec<u8>> {
    let class = format!("{module}.{name}");
    if module.is_empty() || name.is_empty() || class.contains(['\n', '\r']) {
        return Err(refused(format!(
            "{class:?} is not the dotted name of a class"
        )));
    }
    let failed = |error: zoe_pickle::Error| refused(format!("{class}: {error}"));
    let stub = [
        &b"\x80\x03c"[..],
        module.as_bytes(),
        b"\n",
        name.as_bytes(),
        b"\nq\x00.\x80\x03N.",
    ]
    .concat();
    let tree = zoe_pickle::decode_record(&stub).map_err(failed)?;
    let record = zoe_pickle::encode_with_state(&tree, state).map_err(failed)?;
    // The new record must decode, so the editor never writes bytes that
    // Loupe cannot read again.
    zoe_pickle::decode_record(&record).map_err(failed)?;
    Ok(record)
}

/// Return the class of a record as `module.name`.
fn class_name(record: &[u8]) -> Option<String> {
    zoe_pickle::decode_class_name(record)
        .ok()
        .flatten()
        .map(|(module, name)| format!("{module}.{name}"))
}

impl dyn Editor + '_ {
    /// Return the plan of `operation`. A delete and a cascade need `index`
    /// at the last tid of the source, and refuse without it with
    /// `IndexNotCurrent`. They refuse with `Unreadable` while the index
    /// holds records whose references zoe-pickle refuses, and they never
    /// delete the root. A move into the object or below it is refused
    /// after a walk down from the object. An unlink, a
    /// create and a copy read the index only to tell the garbage. `oids`
    /// says where the plan takes its new oids.
    pub fn plan(
        &self,
        operation: &Operation,
        index: Option<&ReverseIndex>,
        oids: NewOids,
    ) -> Result<Plan> {
        self.check_expert()?;
        let last = self.last_transaction()?;
        let current = index.filter(|index| index.tid() == last);
        let mut work = Work::new(self, oids)?;
        let subjects = match operation {
            Operation::Create { class, state, link } => {
                let new = create(&mut work, class, state)?;
                if let Some(link) = link {
                    work.link(link, new, None)?;
                }
                vec![new]
            }
            Operation::Delete {
                oid,
                serial,
                link,
                removal,
            } => {
                let index = match removal {
                    Removal::Unlink => None,
                    Removal::Delete | Removal::Cascade => {
                        if *oid == Oid(0) {
                            return Err(refused(
                                "oid 0x00 is the root of the database: Loupe does not delete it",
                            ));
                        }
                        let index = current.ok_or(Error::IndexNotCurrent {
                            index: index.map(ReverseIndex::tid),
                            last,
                        })?;
                        let unreadable = index.unreadable_sources();
                        if !unreadable.is_empty() {
                            return Err(Error::Unreadable { oids: unreadable });
                        }
                        Some(index)
                    }
                };
                work.read_at(*oid, *serial)?;
                match link {
                    Some(link) => {
                        work.unlink(link, *oid)?;
                    }
                    None if *removal == Removal::Unlink => {
                        return Err(refused("an unlink needs the container of the object"));
                    }
                    None => {}
                }
                match index {
                    None => vec![*oid],
                    Some(index) => {
                        work.deletes.insert(*oid);
                        if *removal == Removal::Cascade {
                            work.cascade(index)?;
                        }
                        work.check_deletes(index)?;
                        Vec::new()
                    }
                }
            }
            Operation::Move {
                oid,
                serial,
                from,
                to,
            } => {
                work.read_at(*oid, *serial)?;
                let found = work.unlink(from, *oid)?;
                work.link(to, *oid, found)?;
                work.mark(*oid);
                work.check_move(current, *oid, to.container)?;
                vec![*oid]
            }
            Operation::Copy { oid, serial, to } => {
                let record = work.read_at(*oid, *serial)?;
                if is_blob(&record) {
                    return Err(refused(format!(
                        "oid {}: a copy of a blob needs its file: Loupe does not copy blobs",
                        oid.repr()
                    )));
                }
                work.mark(*oid);
                let class = zoe_pickle::decode_class_name(&record).ok().flatten();
                let copy = work.new_oid(class)?;
                let shared = references(*oid, &record)?;
                work.write(copy, record);
                work.created.push(copy);
                if !shared.is_empty() {
                    work.note(Note::SharedCopy {
                        copy,
                        original: *oid,
                        references: shared.len(),
                    });
                }
                work.link(to, copy, None)?;
                vec![copy]
            }
        };
        let garbage = work.garbage(current, &subjects)?;
        Ok(work.into_plan(garbage, current.is_some()))
    }

    /// Return what a commit of `plan` would change: the diff of each
    /// record that it stores, each deletion and each mark, whether another
    /// transaction changed an object of the plan since the plan read it,
    /// and on a server the locks of other clients that its vote waits for.
    pub fn dry_run_plan(&self, plan: &Plan) -> Result<PlanDryRun> {
        self.check_expert()?;
        let last = self.last_transaction()?;
        let serial_of = |oid: Oid| -> Result<Option<Tid>> {
            Ok(current_record(self, oid, last)?.map(|(_, serial)| serial))
        };
        let decode = |oid: Oid, record: &[u8]| {
            zoe_pickle::decode_record(record).map_err(|source| Error::Refused { oid, source })
        };
        let whole = |tree: &zoe_pickle::Tree| state::state(tree).0;
        let mut objects = Vec::new();
        let mut changed = false;
        for stored in &plan.stores {
            let current = serial_of(stored.oid)?;
            let after = decode(stored.oid, &stored.record)?;
            let (action, serial, changes) = if stored.serial == Tid::ZERO {
                changed |= current.is_some();
                let change = Change {
                    path: String::new(),
                    before: None,
                    after: Some(whole(&after)),
                };
                (Action::Create, None, vec![change])
            } else {
                changed |= current != Some(stored.serial);
                let old = self.load_serial(stored.oid, stored.serial)?;
                let changes = diff::diff(&decode(stored.oid, &old)?, &after);
                (Action::Update, Some(stored.serial), changes)
            };
            objects.push(Planned {
                oid: stored.oid,
                action,
                class: class_name(&stored.record),
                serial,
                current,
                changes,
                size: stored.record.len() as u64,
            });
        }
        for &(oid, serial) in &plan.deletes {
            let current = serial_of(oid)?;
            changed |= current != Some(serial);
            let old = self.load_serial(oid, serial)?;
            let change = Change {
                path: String::new(),
                before: Some(whole(&decode(oid, &old)?)),
                after: None,
            };
            objects.push(Planned {
                oid,
                action: Action::Delete,
                class: class_name(&old),
                serial: Some(serial),
                current,
                changes: vec![change],
                size: 0,
            });
        }
        for &(oid, serial) in &plan.reads {
            let current = serial_of(oid)?;
            changed |= current != Some(serial);
            objects.push(Planned {
                oid,
                action: Action::Read,
                class: class_name(&self.load_serial(oid, serial)?),
                serial: Some(serial),
                current,
                changes: Vec::new(),
                size: 0,
            });
        }
        let (locks, locks_error) = plan_locks(self, plan);
        let (reindex, reindex_error) = read_queue(self);
        Ok(PlanDryRun {
            objects,
            changed,
            created: plan.created.clone(),
            garbage: plan.garbage.clone(),
            rooted: plan.rooted,
            notes: plan.notes.clone(),
            provisional: plan.provisional,
            locks,
            locks_error,
            reindex,
            reindex_error,
        })
    }

    /// Commit `plan` in one transaction with the description
    /// `description`, and return its tid. An empty description fails with
    /// `EmptyDescription`, and a plan with provisional oids with `Edit`,
    /// before the transaction begins. A change of an object of the plan
    /// since the plan read it fails with `Conflict`, and the call writes
    /// nothing.
    pub fn commit_plan(&self, plan: &Plan, description: &str) -> Result<Tid> {
        check_commit(self.expert(), description)?;
        check_provisional(plan)?;
        self.write_plan(plan, description)
    }
}

/// Return the locks of other clients that the vote of `plan` waits for,
/// and the error of the read of the lock table. The call reads the lock
/// table once, for the objects that the plan stores or deletes and the
/// objects that it marks read-current. The vote takes an exclusive lock on
/// each object that it writes, so each lock on it counts. It takes a
/// shared lock on each object that it only marks, so only an exclusive
/// lock on it counts.
fn plan_locks(editor: &dyn Editor, plan: &Plan) -> (Option<Vec<Lock>>, Option<String>) {
    let written: BTreeSet<Oid> = plan.written().collect();
    let marked = plan.reads.iter().map(|&(oid, _)| oid);
    let oids: Vec<Oid> = written.iter().copied().chain(marked).collect();
    let (locks, error) = read_locks(editor, &oids);
    let locks = locks.map(|locks| {
        locks
            .into_iter()
            .filter(|lock| written.contains(&lock.oid) || lock.mode == EXCLUSIVE)
            .collect()
    });
    (locks, error)
}

/// Refuse a plan with provisional oids.
pub(crate) fn check_provisional(plan: &Plan) -> Result<()> {
    if plan.provisional {
        return Err(refused(
            "the plan has provisional oids, for a dry run only: plan the operation again on a source that writes",
        ));
    }
    Ok(())
}

/// Add a new object of the class `class` with the state `state` to the
/// plan, and return its oid.
fn create(work: &mut Work<'_>, class: &str, state: &Typed) -> Result<Oid> {
    let Some((module, name)) = class.rsplit_once('.') else {
        return Err(refused(format!(
            "{class:?} is not the dotted name of a class"
        )));
    };
    if (module, name) == BLOB_CLASS {
        return Err(refused("a blob needs a file: Loupe does not create blobs"));
    }
    let node = value::node(state, &|target| work.class_of(target), 0).map_err(refused)?;
    let record = new_record(module, name, &node)?;
    let oid = work.new_oid(Some((module.to_owned(), name.to_owned())))?;
    work.write(oid, record);
    work.created.push(oid);
    Ok(oid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_operation_reads_its_json_form() {
        let operation: Operation = serde_json::from_value(serde_json::json!({
            "op": "move",
            "oid": "0x0e",
            "serial": "0x03",
            "from": {"container": "0x00", "serial": "0x03", "place": {"kind": "attribute", "at": "/data/d"}},
            "to": {"container": "0x03", "serial": "0x03", "place": {"kind": "item", "id": "x"}},
        }))
        .unwrap();
        assert_eq!(
            operation,
            Operation::Move {
                oid: Oid(14),
                serial: Tid(3),
                from: Link {
                    container: Oid(0),
                    serial: Tid(3),
                    place: Place::Attribute {
                        at: "/data/d".into()
                    },
                },
                to: Link {
                    container: Oid(3),
                    serial: Tid(3),
                    place: Place::Item {
                        id: "x".into(),
                        meta_type: None
                    },
                },
            }
        );
        let json = serde_json::to_value(&operation).unwrap();
        assert_eq!(json["from"]["container"], "0x00");
        let removal: Removal = serde_json::from_value(serde_json::json!("cascade")).unwrap();
        assert_eq!(removal, Removal::Cascade);
    }

    #[test]
    fn a_new_record_has_the_class_pickle_of_zodb() {
        let state = Node::None;
        let record = new_record("m", "Item", &state).unwrap();
        assert_eq!(record, b"\x80\x03cm\nItem\nq\x00.\x80\x03N.");
        assert!(new_record("", "Item", &state).is_err());
        assert!(new_record("m\nx", "Item", &state).is_err());
    }
}
