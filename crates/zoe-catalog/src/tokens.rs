//! The tokens of `allowedRolesAndUsers` of the rows of a version of a
//! mirror: the labels of the rows in a backend of the vector indexes
//! outside the process (ADR 0073, section 5).
//!
//! The tokens of a row are the keys of its row in a KeywordIndex, or its
//! value resolved from the inputs in a `ZoeSecurityIndex` (ADR 0061). A
//! row with no value, a rid with no row, and a catalog without the index
//! give no token.
//!
//! A version gives the tokens of the base to most rows. Only the rows
//! whose value can differ from the base get tokens of their own: in a
//! KeywordIndex, the rows that the overrides change; in a
//! `ZoeSecurityIndex`, the rows that a security clause resolves again.
//! So two versions over one base give other tokens only to these rows.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Weak};

use crate::base::{Base, Index, Kind};
use crate::change::{Overrides, Slot, base_value, value};
use crate::query::View;
use crate::security::{Intern, Overlay, Resolver, Version};
use crate::value::Val;

/// The index whose values are the tokens of a row.
pub const TOKENS_INDEX: &str = "allowedRolesAndUsers";

/// The tokens of the rows of one version of a mirror.
pub struct Tokens {
    catalog: u64,
    tid: u64,
    /// The base of the version: it gives the tokens of the other rows. The
    /// tokens do not keep it alive.
    base: Weak<Base>,
    /// The place of the index in the base. `None` for a catalog without
    /// the index, or with an index of another class.
    index: Option<usize>,
    /// The tokens of each rid whose value can differ from the base. An
    /// empty list for a rid with no row or no value.
    changed: HashMap<i32, Arc<[String]>>,
}

/// The tokens of a KeywordIndex value, sorted.
fn strs(value: Option<&Val>) -> Vec<String> {
    let mut out: Vec<String> = value
        .map(crate::base::keywords_of)
        .unwrap_or_default()
        .iter()
        .filter_map(Val::text)
        .map(str::to_owned)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// The tokens of `rid` in the index at the place `i` of the base `base`,
/// sorted.
fn base_tokens(base: &Base, i: usize, rid: i32) -> Vec<String> {
    let Some(row) = base.rows.row(rid) else {
        return Vec::new();
    };
    if !base.rows.live.contains(row) {
        return Vec::new();
    }
    match &base.indexes[i].index {
        Index::Keyword(_) => strs(base_value(base, Slot::Index(i), rid).as_ref()),
        Index::Security(s) => s
            .tokens(row)
            .map(|t| t.into_iter().map(str::to_owned).collect())
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

impl Tokens {
    /// The tokens of the version at `tid` of the catalog `catalog`: the
    /// base `base` with the overrides `over`. Refuses an index that the
    /// mirror could not build.
    pub fn new(
        catalog: u64,
        tid: u64,
        base: &Arc<Base>,
        over: &Overrides,
    ) -> Result<Tokens, String> {
        let mut out = Tokens {
            catalog,
            tid,
            base: Arc::downgrade(base),
            index: None,
            changed: HashMap::new(),
        };
        let Some(&i) = base.by_name.get(TOKENS_INDEX) else {
            return Ok(out);
        };
        let entry = &base.indexes[i];
        let paths = over.trees.get(&Slot::Paths);
        let live = |rid: i32| match paths.and_then(|p| p.get(&rid)) {
            Some(path) => path.is_some(),
            None => base
                .rows
                .row(rid)
                .is_some_and(|row| base.rows.live.contains(row)),
        };
        let mut found: BTreeMap<i32, Vec<String>> = BTreeMap::new();
        match (&entry.index, entry.kind) {
            (Index::Keyword(_), Some(Kind::Keyword)) => {
                let rids: BTreeSet<i32> = [Slot::Index(i), Slot::Paths]
                    .iter()
                    .filter_map(|slot| over.trees.get(slot))
                    .flat_map(|rows| rows.keys().copied())
                    .collect();
                for rid in rids {
                    let tokens = if live(rid) {
                        strs(value(base, over, Slot::Index(i), rid).as_ref())
                    } else {
                        Vec::new()
                    };
                    found.insert(rid, tokens);
                }
            }
            (Index::Security(s), Some(Kind::Security)) => {
                let view = View::new(base, over);
                let rows_of = |slot: Slot| {
                    over.trees
                        .get(&slot)
                        .into_iter()
                        .flatten()
                        .map(|(rid, v)| (view.row_of(*rid), v.as_ref()))
                };
                let mut names = Overlay::new(s.names());
                let version = Version::new(
                    s,
                    &base.rows,
                    &mut names,
                    rows_of(Slot::Index(i)),
                    rows_of(Slot::Paths),
                )?;
                if version.changed() {
                    let mut resolver = Resolver::new(&version);
                    for row in version.dirty().iter() {
                        let rid = view.rid_of(row);
                        let ids = if live(rid) {
                            resolver.value(row, &mut names).unwrap_or_default()
                        } else {
                            Vec::new()
                        };
                        let mut tokens: Vec<String> =
                            ids.iter().map(|id| names.name(*id).to_owned()).collect();
                        tokens.sort_unstable();
                        found.insert(rid, tokens);
                    }
                }
                // A row that enters or leaves the catalog with the value of
                // the base.
                let moved: Vec<i32> = paths
                    .into_iter()
                    .flat_map(|p| p.keys().copied())
                    .filter(|rid| !found.contains_key(rid))
                    .collect();
                for rid in moved {
                    let tokens = if live(rid) {
                        base_tokens(base, i, rid)
                    } else {
                        Vec::new()
                    };
                    found.insert(rid, tokens);
                }
            }
            (Index::Unavailable(why), _) => {
                return Err(format!("the index {TOKENS_INDEX}: {why}"));
            }
            _ => return Ok(out),
        }
        // The rows with the same tokens share one list.
        let mut lists: HashMap<Vec<String>, Arc<[String]>> = HashMap::new();
        for (rid, tokens) in found {
            let list = lists
                .entry(tokens)
                .or_insert_with_key(|tokens| tokens.as_slice().into());
            out.changed.insert(rid, Arc::clone(list));
        }
        out.index = Some(i);
        Ok(out)
    }

    /// Tells if these are the tokens of the version at `tid` of the
    /// catalog `catalog` over the base `base`.
    pub fn serves(&self, catalog: u64, tid: u64, base: &Arc<Base>) -> bool {
        self.catalog == catalog && self.tid == tid && Weak::as_ptr(&self.base) == Arc::as_ptr(base)
    }

    /// Tells if the base of these tokens is gone.
    pub fn stale(&self) -> bool {
        self.base.strong_count() == 0
    }

    /// The tokens of `rid`, sorted. `base` is the base of the version.
    pub fn of(&self, base: &Base, rid: i32) -> Vec<String> {
        match (self.changed.get(&rid), self.index) {
            (Some(found), _) => found.to_vec(),
            (None, Some(i)) => base_tokens(base, i, rid),
            (None, None) => Vec::new(),
        }
    }

    /// The rids whose tokens can differ from the base.
    pub fn changed(&self) -> impl Iterator<Item = i32> + '_ {
        self.changed.keys().copied()
    }

    /// Each rid of the version, and the rids that left the base in it, in
    /// ascending order. `base` is the base of the version.
    pub fn rids(&self, base: &Base) -> Vec<i32> {
        let mut out: Vec<i32> = base
            .rows
            .live
            .iter()
            .map(|row| base.rows.rid(row))
            .collect();
        out.extend(self.changed());
        out.sort_unstable();
        out.dedup();
        out
    }
}

/// The rids whose tokens differ between the versions `then` and `now`
/// over the base `base`, in ascending order.
pub fn differ(base: &Base, then: &Tokens, now: &Tokens) -> Vec<i32> {
    let candidates: BTreeSet<i32> = then.changed().chain(now.changed()).collect();
    candidates
        .into_iter()
        .filter(|rid| match (then.changed.get(rid), now.changed.get(rid)) {
            (Some(a), Some(b)) => a != b,
            _ => then.of(base, *rid) != now.of(base, *rid),
        })
        .collect()
}
