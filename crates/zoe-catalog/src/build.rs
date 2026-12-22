//! The build of the base of one catalog from its committed trees.
//!
//! The build reads as of one tid: `paths`, `uids`, `data`, and the record
//! of each index with its `_unindex` and its `_length`; a `ZoeSecurityIndex`
//! gives `_inputs` in the place of `_unindex`. It reads no `_index` tree.
//! It decodes each value of a tree straight into the structure of its
//! index: the keys go into arenas, which the build frees whole when the
//! structure is built. The table builds from `data` before the walks of the
//! indexes start, so its collected cells are freed before them. The
//! structure of an index builds in a thread of its own, beside the walk of
//! the next tree.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use zoe_pickle::python::Value;

use crate::base::{
    Base, CatalogTrees, DateRangeIndex, FieldIndex, Index, IndexEntry, KeywordIndex, Kind, Pairs,
    PathIndex, Rows, date_range_of, rid_of,
};
use crate::change::{Owner, Shapes, Slot};
use crate::read::{
    RECORDS, Reads, Record, TreeShape, WalkStats, oid_of, walk_tree, walk_tree_with,
};
use crate::security::SecurityIndex;
use crate::table::{Grid, Table, TablePart};
use crate::value::{StrArena, Val};

/// A thread of the walk of an index hands its values over when it keeps
/// this many or more. It counts them after each bucket.
const HAND_OVER: usize = 1 << 16;

/// The class of the catalog object.
pub const CATALOG: (&str, &str) = ("Products.ZCatalog.Catalog", "Catalog");

/// A base, with what the maintenance of its mirror needs.
pub struct Built {
    /// The base.
    pub base: Base,
    /// The shapes of the mirrored trees.
    pub shapes: Shapes,
    /// The pickles of the catalog object and of each mirrored index
    /// object, by oid: a commit that writes other bytes for one of them
    /// makes the mirror stale.
    pub objects: HashMap<u64, Vec<u8>>,
    /// The records that the build read.
    pub records: usize,
    /// The bytes of these records.
    pub bytes: usize,
    /// The seconds of the build.
    pub seconds: f64,
}

/// The values of an `_unindex` tree as a build collects them.
pub(crate) enum Part {
    /// The keys and their rows: one pair for each key of a row.
    Pairs(Pairs),
    /// The bounds of each row of a DateRangeIndex.
    Ranges(Vec<(u32, i64, i64)>),
    /// The path of each row of an ExtendedPathIndex: the paths, and the row
    /// and the place of each.
    Paths(StrArena, Vec<(u32, u32)>),
    /// The inputs of each row of a `ZoeSecurityIndex`.
    Inputs(Vec<(u32, Val)>),
}

impl Part {
    fn heap_bytes(&self) -> usize {
        match self {
            Part::Pairs(p) => p.heap_bytes(),
            Part::Ranges(v) => v.capacity() * 24,
            Part::Paths(texts, v) => texts.heap_bytes() + v.capacity() * 8,
            Part::Inputs(v) => v.iter().map(|(_, value)| value.heap_bytes() + 8).sum(),
        }
    }

    fn len(&self) -> usize {
        match self {
            Part::Pairs(p) => p.len(),
            Part::Ranges(v) => v.len(),
            Part::Paths(_, v) => v.len(),
            Part::Inputs(v) => v.len(),
        }
    }

    fn append(&mut self, other: Part) {
        match (self, other) {
            (Part::Pairs(a), Part::Pairs(b)) => a.append(b),
            (Part::Ranges(a), Part::Ranges(b)) => a.extend(b),
            (Part::Paths(texts, a), Part::Paths(other, b)) => {
                let offset = texts.len() as u32;
                texts.extend(&other);
                a.extend(b.into_iter().map(|(r, p)| (r, p + offset)));
            }
            (Part::Inputs(a), Part::Inputs(b)) => a.extend(b),
            _ => {}
        }
    }

    /// Adds the value of `_unindex` of `row`, for an index of `kind`.
    fn push(&mut self, kind: Kind, value: Val, row: u32) -> Result<(), String> {
        match (self, kind) {
            (Part::Ranges(v), _) => {
                let (since, until) = date_range_of(&value)
                    .ok_or_else(|| format!("a value of a DateRangeIndex: {value:?}"))?;
                v.push((row, since, until));
            }
            (Part::Inputs(v), _) => v.push((row, value)),
            (Part::Paths(texts, v), _) => match value {
                Val::Str(path) => v.push((row, texts.push(&path))),
                other => return Err(format!("a path that is not a str: {other:?}")),
            },
            (Part::Pairs(p), Kind::Keyword) => match value {
                Val::List(items) | Val::Tuple(items) => {
                    for key in items.into_vec() {
                        p.push(key, row);
                    }
                }
                other => {
                    return Err(format!(
                        "a value of a KeywordIndex that is not a list: {other:?}"
                    ));
                }
            },
            (Part::Pairs(p), _) => p.push(value, row),
        }
        Ok(())
    }
}

/// Why a build gives no base.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BuildError {
    /// The catalog gets no mirror: the reason.
    Refused(String),
    /// The memory bound has no room for the build.
    Dropped,
}

/// What the record of the catalog object gives the mirror.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogMeta {
    /// The oids of `paths`, `uids` and `data`.
    pub trees: CatalogTrees,
    /// The position of each column, as `schema_of` gives it.
    pub schema: HashMap<String, usize>,
    /// The id of each index, in ascending order, with the oid of its
    /// object; `None` for an index that is not a persistent object.
    pub indexes: Vec<(String, Option<u64>)>,
}

/// Reads the record `bytes` of the catalog object `catalog`.
pub fn catalog_meta(catalog: u64, bytes: &[u8]) -> Result<CatalogMeta, BuildError> {
    let refused = |what: &str, e: String| BuildError::Refused(format!("{what}: {e}"));
    let record = Record::decode(bytes).map_err(|e| refused("the catalog", e.0))?;
    if !record.is(CATALOG.0, CATALOG.1) {
        return Err(BuildError::Refused(format!(
            "{catalog:#x} is a {}.{}, not a Catalog",
            record.module, record.name
        )));
    }
    let trees = CatalogTrees {
        paths: record
            .attr_oid("paths")
            .ok_or_else(|| BuildError::Refused("the catalog has no paths".into()))?,
        uids: record
            .attr_oid("uids")
            .ok_or_else(|| BuildError::Refused("the catalog has no uids".into()))?,
        data: record
            .attr_oid("data")
            .ok_or_else(|| BuildError::Refused("the catalog has no data".into()))?,
    };
    let schema = schema_of(&record);
    let indexes = match record.attr("indexes").and_then(|v| record.heap.dict(v)) {
        Some(items) => {
            let mut names = Vec::new();
            for (k, v) in items {
                let name = record
                    .heap
                    .str(*k)
                    .ok_or_else(|| BuildError::Refused("an index without a str id".into()))?;
                names.push((name.to_owned(), oid_of(&record.heap, *v)));
            }
            names.sort_by(|a, b| a.0.cmp(&b.0));
            names
        }
        None => {
            return Err(BuildError::Refused(
                "the catalog has no dict of indexes".into(),
            ));
        }
    };
    Ok(CatalogMeta {
        trees,
        schema,
        indexes,
    })
}

/// One index as a build reads it, before its structure builds.
pub(crate) struct ReadIndex {
    /// The entry, with `Index::Unavailable` until the structure builds.
    pub entry: IndexEntry,
    /// The values of its tree, the shape of the tree and the pickle of the
    /// index object, when the mirror serves the index and its records read.
    pub found: Option<(Part, TreeShape, Vec<u8>)>,
    /// `_depth` and `multi_valued` of an ExtendedPathIndex.
    pub path_record: (i64, bool),
    /// The oids whose new record can make an unavailable index available:
    /// the index object, and the record that the read refused.
    pub watch: Vec<u64>,
    /// The records and the bytes that the read read.
    pub stats: WalkStats,
}

impl ReadIndex {
    /// The transient bytes of the build of its structure.
    pub fn transient(&self) -> usize {
        let Some((part, shape, _)) = &self.found else {
            return 0;
        };
        let mut bytes = part.heap_bytes() + shape.heap_bytes();
        match (self.entry.kind, part) {
            (Some(Kind::Keyword), Part::Pairs(pairs)) => bytes += KeywordIndex::build_bytes(pairs),
            (_, Part::Paths(texts, items)) => bytes += PathIndex::build_bytes(texts, items),
            _ => {}
        }
        bytes
    }
}

/// Reads the index `name`, whose object is at `oid`, as of before
/// `before`, over the rows `rows`.
pub(crate) fn read_index(
    reads: &dyn Reads,
    before: u64,
    name: &str,
    oid: Option<u64>,
    rows: &Rows,
    threads: usize,
) -> ReadIndex {
    let mut read = ReadIndex {
        entry: IndexEntry {
            name: name.to_owned(),
            class: String::new(),
            kind: None,
            oid: oid.unwrap_or(0),
            tree: None,
            length_oid: None,
            length: -1,
            index: Index::Unavailable(String::new()),
        },
        found: None,
        path_record: (0, false),
        watch: Vec::new(),
        stats: WalkStats::default(),
    };
    let Some(oid) = oid else {
        read.entry.index = Index::Unavailable("the index is not a persistent object".into());
        return read;
    };
    let load = |oid: u64| -> Result<Vec<u8>, String> {
        reads
            .load_before(oid, before)?
            .ok_or_else(|| format!("no record {oid:#x}"))
    };
    let mut watch = vec![oid];
    let mut stats = WalkStats::default();
    let entry = &mut read.entry;
    let path_record = &mut read.path_record;
    let result = (|| -> Result<Option<(Part, TreeShape, Vec<u8>)>, String> {
        let bytes = load(oid)?;
        stats.records += 1;
        stats.bytes += bytes.len();
        let index_record = Record::decode(&bytes).map_err(|e| e.0)?;
        entry.class = format!("{}.{}", index_record.module, index_record.name);
        entry.kind = Kind::of(&index_record.module, &index_record.name);
        let Some(kind) = entry.kind else {
            return Ok(None);
        };
        if kind == Kind::Path {
            *path_record = path_meta(&index_record)?;
        }
        let make = || match kind {
            Kind::DateRange => Part::Ranges(Vec::new()),
            Kind::Path => Part::Paths(StrArena::default(), Vec::new()),
            Kind::Security => Part::Inputs(Vec::new()),
            _ => Part::Pairs(Pairs::Empty),
        };
        let tree = index_record
            .attr_oid(kind.tree())
            .ok_or_else(|| format!("no {}", kind.tree()))?;
        let length_oid = index_record.attr_oid("_length").ok_or("no _length")?;
        entry.tree = Some(tree);
        entry.length_oid = Some(length_oid);
        // A `_length` that does not read is the refused record.
        watch.push(length_oid);
        let length = load(length_oid)?;
        stats.records += 1;
        stats.bytes += length.len();
        entry.length = Record::decode(&length)
            .map_err(|e| e.0)?
            .int_state()
            .ok_or("a _length that is not an int")?;
        watch.pop();
        // Each thread hands its values over in small parts, so no thread
        // grows a large buffer of its own.
        let all: Mutex<Option<Part>> = Mutex::new(None);
        let hand = |part: Part| {
            let mut all = all.lock().unwrap_or_else(PoisonError::into_inner);
            match all.as_mut() {
                Some(all) => all.append(part),
                None => *all = Some(part),
            }
        };
        let walked = walk_tree(
            reads,
            before,
            tree,
            threads,
            make,
            |part: &mut Part, items| {
                for (rid, value) in items {
                    let rid = rid_of(&rid)?;
                    let row = rows
                        .row(rid)
                        .ok_or_else(|| format!("the rid {rid} is not in paths"))?;
                    part.push(kind, value, row)?;
                }
                if part.len() >= HAND_OVER {
                    hand(std::mem::replace(part, make()));
                }
                Ok(())
            },
        );
        let (shape, parts, walk_stats) = match walked {
            Ok(found) => found,
            Err(failed) => {
                watch.extend(failed.oid);
                return Err(failed.why);
            }
        };
        stats.records += walk_stats.records;
        stats.bytes += walk_stats.bytes;
        for part in parts {
            hand(part);
        }
        let all = all
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
            .unwrap_or_else(make);
        Ok(Some((all, shape, bytes)))
    })();
    read.stats = stats;
    match result {
        Ok(None) => {
            read.entry.index =
                Index::Unavailable(format!("the class {} is not mirrored", read.entry.class));
        }
        Err(e) => {
            read.entry.index = Index::Unavailable(e);
            watch.sort_unstable();
            watch.dedup();
            read.watch = watch;
        }
        Ok(Some(found)) => read.found = Some(found),
    }
    read
}

/// Builds the structure of an index of `kind` from the values `part` of its
/// tree, over `rows`. `path_record` gives `_depth` and `multi_valued` of an
/// ExtendedPathIndex.
pub(crate) fn build_index(
    kind: Option<Kind>,
    part: Part,
    rows: &Rows,
    (depth, multi_valued): (i64, bool),
) -> Result<Index, String> {
    let count = rows.len();
    match (kind, part) {
        (Some(Kind::Keyword), Part::Pairs(pairs)) => {
            KeywordIndex::build(pairs, count).map(|i| Index::Keyword(Arc::new(i)))
        }
        (_, Part::Ranges(items)) => Ok(Index::DateRange(Arc::new(DateRangeIndex::build(
            items, count,
        )))),
        (_, Part::Paths(texts, items)) => Ok(Index::Path(Arc::new(PathIndex::build(
            texts,
            items,
            count,
            depth,
            multi_valued,
        )))),
        (_, Part::Inputs(items)) => {
            SecurityIndex::build(items, rows).map(|i| Index::Security(Arc::new(i)))
        }
        (_, Part::Pairs(pairs)) => {
            FieldIndex::build(pairs, count).map(|i| Index::Field(Arc::new(i)))
        }
    }
}

/// Lays the index at place `i` into `shapes` and `objects`: its object, its
/// `_length` and the shape of its tree when it is mirrored, else the oids
/// that `watch` gives.
pub(crate) fn add_index_shapes(
    shapes: &mut Shapes,
    objects: &mut HashMap<u64, Vec<u8>>,
    i: usize,
    entry: &IndexEntry,
    found: Option<(TreeShape, Vec<u8>)>,
    watch: &[u64],
) {
    let mirrored = !matches!(entry.index, Index::Unavailable(_));
    match (mirrored, found, entry.tree) {
        (true, Some((shape, bytes)), Some(tree)) => {
            shapes.owners.insert(entry.oid, Owner::IndexObject(i));
            objects.insert(entry.oid, bytes);
            if let Some(length) = entry.length_oid {
                shapes.owners.insert(length, Owner::Length(i));
            }
            shapes.add_tree(Slot::Index(i), tree, &shape);
        }
        _ => {
            for oid in watch {
                shapes.owners.insert(*oid, Owner::Unavailable(i));
            }
        }
    }
}

/// Walks `data` as of before `before` over the rows `rows`, and builds the
/// table of `schema` from its cells. The cells count against the bound as
/// the walk collects them, beside the `held` bytes. The cells that the walk
/// collects are freed before the function returns.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_table(
    reads: &dyn Reads,
    before: u64,
    data: u64,
    schema: HashMap<String, usize>,
    rows: &Rows,
    threads: usize,
    room: &(dyn Fn(usize) -> bool + Sync),
    held: usize,
) -> Result<(Table, TreeShape, WalkStats), BuildError> {
    let width = schema.len();
    let grid = Grid::new(width, rows.len());
    let held = held + grid.heap_bytes();
    if !room(held) {
        return Err(BuildError::Dropped);
    }
    let walked = AtomicUsize::new(0);
    let over = AtomicBool::new(false);
    let next_id = AtomicU32::new(0);
    let grid_ref = &grid;
    let walk = walk_tree_with(
        reads,
        before,
        data,
        threads,
        RECORDS,
        || TablePart::new(next_id.fetch_add(1, AtomicOrdering::Relaxed), width),
        |part: &mut TablePart, items| {
            let start = part.heap_bytes();
            for (rid, value) in items {
                if let Some(row) = rows.row(rid_of(&rid)?) {
                    part.push(grid_ref, row, &value)?;
                }
            }
            let grown = part.heap_bytes().saturating_sub(start);
            let now = walked.fetch_add(grown, AtomicOrdering::Relaxed) + grown;
            if !room(held + now) {
                over.store(true, AtomicOrdering::Relaxed);
                return Err("the memory bound has no room for data".into());
            }
            Ok(())
        },
    );
    if over.load(AtomicOrdering::Relaxed) {
        return Err(BuildError::Dropped);
    }
    let refused = |e: String| BuildError::Refused(format!("data: {e}"));
    let (shape, parts, stats) = walk.map_err(|e| refused(e.why))?;
    let table = grid.build(parts, schema, threads).map_err(refused)?;
    Ok((table, shape, stats))
}

/// The shape of the tree and the pickle of the object of a mirrored
/// index, and the oids that an unavailable index watches.
type IndexFound = (Option<(TreeShape, Vec<u8>)>, Vec<u64>);

/// Builds the base of the catalog at `catalog` as of `tid`, with
/// `threads` threads. The base holds each commit up to `tid`. `room` tells
/// if the bound has room for a build that holds the given bytes; when it
/// has none, the build stops with `Dropped`.
pub fn build(
    reads: &dyn Reads,
    catalog: u64,
    tid: u64,
    threads: usize,
    room: &(dyn Fn(usize) -> bool + Sync),
) -> Result<Built, BuildError> {
    let started = Instant::now();
    let before = tid.saturating_add(1);
    let refused = |what: &str, e: String| BuildError::Refused(format!("{what}: {e}"));
    let mut read_records = 1usize;
    let catalog_bytes = reads
        .load_before(catalog, before)
        .and_then(|found| found.ok_or_else(|| format!("no record {catalog:#x}")))
        .map_err(|e| refused("the catalog", e))?;
    let mut read_bytes = catalog_bytes.len();
    let CatalogMeta {
        trees,
        schema,
        indexes: names,
    } = catalog_meta(catalog, &catalog_bytes)?;
    // The rows: the rids of `paths`, with their paths.
    let (paths_shape, parts, stats) = walk_tree(
        reads,
        before,
        trees.paths,
        threads,
        Vec::new,
        |part: &mut Vec<(i32, String)>, items| {
            for (rid, path) in items {
                let path = path.text().ok_or("a path of paths that is not a str")?;
                part.push((rid_of(&rid)?, path.to_owned()));
            }
            Ok(())
        },
    )
    .map_err(|e| refused("paths", e.why))?;
    read_records += stats.records;
    read_bytes += stats.bytes;
    let mut pairs: Vec<(i32, String)> = parts.into_iter().flatten().collect();
    pairs.sort_unstable_by_key(|(rid, _)| *rid);
    if pairs.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(BuildError::Refused("paths holds a rid twice".into()));
    }
    let rows = Rows::from_sorted(&pairs);
    drop(pairs);
    let held = AtomicUsize::new(rows.heap_bytes() + paths_shape.heap_bytes());
    if !room(held.load(AtomicOrdering::Relaxed)) {
        return Err(BuildError::Dropped);
    }
    // `uids` must be the inverse of `paths`.
    let rows_ref = &rows;
    let (_, counts, stats) = walk_tree(
        reads,
        before,
        trees.uids,
        threads,
        || 0usize,
        |count: &mut usize, items| {
            for (path, rid) in items {
                let rid = rid_of(&rid)?;
                let found = rows_ref
                    .row(rid)
                    .is_some_and(|row| Some(rows_ref.paths.get(row)) == path.text());
                if !found {
                    return Err(format!(
                        "uids maps a path to the rid {rid}, which paths does not give it"
                    ));
                }
                *count += 1;
            }
            Ok(())
        },
    )
    .map_err(|e| refused("uids is not the inverse of paths", e.why))?;
    read_records += stats.records;
    read_bytes += stats.bytes;
    if counts.iter().sum::<usize>() != rows.len() {
        return Err(BuildError::Refused(
            "uids is not the inverse of paths: they differ in length".into(),
        ));
    }
    // The table, from the records of `data`, cell by cell. A record of a
    // rid that `paths` does not hold is in no result: the table does not
    // keep it. The cells that the walk collects are freed before the
    // indexes are read.
    let (table, data_shape, stats) = read_table(
        reads,
        before,
        trees.data,
        schema,
        rows_ref,
        threads,
        room,
        held.load(AtomicOrdering::Relaxed),
    )?;
    read_records += stats.records;
    read_bytes += stats.bytes;
    held.fetch_add(table.heap_bytes(), AtomicOrdering::Relaxed);
    if !room(held.load(AtomicOrdering::Relaxed) + data_shape.heap_bytes()) {
        return Err(BuildError::Dropped);
    }
    let mut shapes = Shapes::default();
    shapes.owners.insert(catalog, Owner::Catalog);
    shapes.add_tree(Slot::Paths, trees.paths, &paths_shape);
    shapes.add_tree(Slot::Data, trees.data, &data_shape);
    drop(data_shape);
    let mut objects = HashMap::from([(catalog, catalog_bytes)]);
    // The indexes. The structure of each index builds in a thread
    // while the next tree is walked.
    let mut entries: Vec<IndexEntry> = Vec::with_capacity(names.len());
    // The shape and the pickle of each mirrored index, and the oids that
    // each unavailable index watches.
    let mut found: Vec<IndexFound> = Vec::with_capacity(names.len());
    let mut stopped = false;
    std::thread::scope(|scope| {
        let mut pending = Vec::new();
        for (name, oid) in &names {
            let mut read = read_index(reads, before, name, *oid, rows_ref, threads);
            read_records += read.stats.records;
            read_bytes += read.stats.bytes;
            let transient = read.transient();
            let Some((part, shape, bytes)) = read.found.take() else {
                pending.push(None);
                found.push((None, read.watch));
                entries.push(read.entry);
                continue;
            };
            if !room(held.load(AtomicOrdering::Relaxed) + transient) {
                stopped = true;
                pending.push(None);
                found.push((None, Vec::new()));
                entries.push(read.entry);
                break;
            }
            found.push((Some((shape, bytes)), vec![read.entry.oid]));
            let held = &held;
            let kind = read.entry.kind;
            let path_record = read.path_record;
            pending.push(Some(scope.spawn(move || {
                let built = build_index(kind, part, rows_ref, path_record);
                if let Ok(index) = &built {
                    held.fetch_add(index.heap_bytes(), AtomicOrdering::Relaxed);
                }
                built
            })));
            entries.push(read.entry);
        }
        for (entry, handle) in entries.iter_mut().zip(pending) {
            if let Some(handle) = handle {
                entry.index = match handle.join() {
                    Ok(Ok(index)) => index,
                    Ok(Err(e)) => Index::Unavailable(e),
                    Err(_) => Index::Unavailable("the build of the index panicked".into()),
                };
            }
        }
    });
    if stopped || !room(held.load(AtomicOrdering::Relaxed)) {
        return Err(BuildError::Dropped);
    }
    for (i, (entry, (shape, watch))) in entries.iter().zip(found).enumerate() {
        add_index_shapes(&mut shapes, &mut objects, i, entry, shape, &watch);
    }
    let by_name = entries
        .iter()
        .enumerate()
        .map(|(i, e)| (e.name.clone(), i))
        .collect();
    Ok(Built {
        base: Base {
            tid,
            catalog,
            rows: Arc::new(rows),
            indexes: entries,
            by_name,
            trees,
            table,
        },
        shapes,
        objects,
        records: read_records,
        bytes: read_bytes,
        seconds: started.elapsed().as_secs_f64(),
    })
}

/// The position of each column of the `schema` of the catalog record. It
/// is empty when the schema is not a dict of strs to ints that gives each
/// position from 0 once: `Catalog.instantiate` then reads the records in a
/// way that the table does not model, and no brain comes from a row.
fn schema_of(record: &Record) -> HashMap<String, usize> {
    let Some(items) = record.attr("schema").and_then(|v| record.heap.dict(v)) else {
        return HashMap::new();
    };
    let mut out = HashMap::with_capacity(items.len());
    for (k, v) in items {
        let (Some(name), Value::Int(place)) = (record.heap.str(*k), *v) else {
            return HashMap::new();
        };
        let Ok(place) = usize::try_from(place) else {
            return HashMap::new();
        };
        out.insert(name.to_owned(), place);
    }
    let mut seen = vec![false; out.len()];
    for place in out.values() {
        match seen.get_mut(*place) {
            Some(slot) if !*slot => *slot = true,
            _ => return HashMap::new(),
        }
    }
    out
}

/// `_depth` and `multi_valued` of the record of an ExtendedPathIndex. A
/// record without `multi_valued` takes the default of the class: false.
fn path_meta(record: &Record) -> Result<(i64, bool), String> {
    let depth = match record.attr("_depth") {
        Some(Value::Int(i)) => i64::try_from(i).map_err(|_| "a _depth beyond 64 bits")?,
        other => return Err(format!("a _depth that is not an int: {other:?}")),
    };
    let multi_valued = match record.attr("multi_valued") {
        None => false,
        Some(Value::Bool(b)) => b,
        Some(Value::Int(i)) => i != 0,
        Some(other) => return Err(format!("a multi_valued that is not a bool: {other:?}")),
    };
    Ok((depth, multi_valued))
}
