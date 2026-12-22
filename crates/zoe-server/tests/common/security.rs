//! The objects of the small sites of the retrieval tests: their pickles,
//! and the inputs of their rows in a `ZoeSecurityIndex`, as
//! `zoe.plone.security` writes them.

// Each test binary uses a part of the helpers.
#![allow(dead_code)]

use zoe_catalog::testing::IndexKind;
use zoe_catalog::value::Val;
use zoe_core::{Oid, Store, Tid, Txn};
use zoe_pickle::testing;

/// The text index of the passages.
pub const TEXT: &str = "SearchableText";

/// The roles of a private object.
pub const PRIVATE: &[&str] = &[
    "Contributor",
    "Editor",
    "Manager",
    "Owner",
    "Reader",
    "Site Administrator",
];

/// The tokens that CMFPlone gives a private object: its roles without
/// `Owner`.
pub const PRIVATE_TOKENS: &[&str] = &[
    "Contributor",
    "Editor",
    "Manager",
    "Reader",
    "Site Administrator",
];

/// The tokens of a private object with the local role of `member`.
pub const LENT_TOKENS: &[&str] = &[
    "Contributor",
    "Editor",
    "Manager",
    "Reader",
    "Site Administrator",
    "user:member",
];

/// The indexes of the content tools.
pub const INDEXES: [(&str, IndexKind); 8] = [
    ("allowedRolesAndUsers", IndexKind::Security),
    (
        "effectiveRange",
        IndexKind::DateRange("effective", "expires"),
    ),
    ("path", IndexKind::Path),
    ("getId", IndexKind::Field),
    ("portal_type", IndexKind::Field),
    ("review_state", IndexKind::Field),
    ("UID", IndexKind::Uuid),
    ("Subject", IndexKind::Keyword),
];

/// The columns of the content tools.
pub const COLUMNS: [&str; 9] = [
    "Title",
    "Description",
    "portal_type",
    "review_state",
    "modified",
    "effective",
    "Subject",
    "Language",
    "UID",
];

/// The setting of the permission "Access contents information" of an
/// object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Perm {
    /// No setting: the object acquires it.
    Missing,
    /// A tuple of roles: no acquisition.
    Tuple(&'static [&'static str]),
    /// A list of roles: with acquisition.
    List(&'static [&'static str]),
    /// The role Anonymous.
    Anonymous,
}

/// Return a persistent reference to `oid`, of the class `m.C`.
pub fn reference(oid: u64) -> Vec<u8> {
    testing::reference(oid, "m", "C")
}

/// Return a record of the class `module.name` whose state is a dict of
/// `items`.
pub fn record(module: &str, name: &str, items: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut state = b"}".to_vec();
    for (key, value) in items {
        state.extend(testing::text(key));
        state.extend(value);
        state.push(b's');
    }
    testing::record(module, name, &state)
}

/// Store the root and the application in `txn`. `root["Application"]` has
/// the oid 1, and its attribute `site` refers to `site`.
pub fn store_application(txn: &mut Txn<&Store>, site: u64) {
    let state = [
        &b"}"[..],
        &testing::text("data"),
        b"}",
        &testing::text("Application"),
        &reference(1),
        b"ss",
    ]
    .concat();
    let root = testing::record("persistent.mapping", "PersistentMapping", &state);
    txn.store(Oid(0), Tid(0), &root).unwrap();
    let application = record("m", "App", &[("site", reference(site))]);
    txn.store(Oid(1), Tid(0), &application).unwrap();
}

/// Return the str `text`.
pub fn s(text: &str) -> Val {
    Val::Str(text.into())
}

/// Return the tuple of `items`.
pub fn tuple(items: Vec<Val>) -> Val {
    Val::Tuple(items.into())
}

/// Return the tuple of `items` in ascending order.
pub fn strs(items: &[&str]) -> Val {
    let mut items: Vec<&str> = items.to_vec();
    items.sort_unstable();
    tuple(items.into_iter().map(s).collect())
}

/// Return the permission, the local roles and the block of an object, as
/// `ZoeSecurityIndex` writes the inputs of one node.
pub fn node(perm: Perm, local: &[(&str, &[&str])], block: bool) -> Vec<Val> {
    let (kind, roles): (&str, &[&str]) = match perm {
        Perm::Missing => ("", &[]),
        Perm::Tuple(roles) => ("t", roles),
        Perm::List(roles) => ("l", roles),
        Perm::Anonymous => ("a", &[]),
    };
    vec![
        s(kind),
        strs(roles),
        tuple(
            local
                .iter()
                .map(|(principal, roles)| tuple(vec![s(principal), strs(roles)]))
                .collect(),
        ),
        Val::Bool(block),
    ]
}

/// Return the node of a container that no catalog of these sites holds:
/// the Zope root, with the default of its class, the site root, or the
/// pile of the corpus.
fn container(path: &str) -> Vec<Val> {
    let perm = match path {
        "" => Perm::Tuple(&["Anonymous", "Manager"]),
        "/site" => Perm::List(&["Contributor", "Editor", "Reader", "Site Administrator"]),
        "/site/pile" => Perm::Missing,
        other => panic!("no container {other}"),
    };
    node(perm, &[], false)
}

/// Return the inputs of an opaque object: the value `tokens` of its
/// indexer.
pub fn opaque_inputs(tokens: &[&str]) -> Val {
    tuple(vec![
        s("v"),
        strs(tokens),
        tuple(vec![]),
        Val::Bool(false),
        tuple(vec![]),
    ])
}

/// Return the inputs of an object with the node `node` in `parent`: its
/// node and the chain of its containers up to one that the catalog holds,
/// as `catalogued` tells.
pub fn inputs(node: Vec<Val>, parent: &str, catalogued: impl Fn(&str) -> bool) -> Val {
    let mut items = node;
    let mut chain = Vec::new();
    let mut at = Some(parent);
    while let Some(path) = at {
        if catalogued(path) {
            break;
        }
        let mut item = vec![s(path)];
        item.extend(container(path));
        chain.push(tuple(item));
        at = (!path.is_empty()).then(|| parent_of(path));
    }
    items.push(tuple(chain));
    tuple(items)
}

/// Return the path of the parent of `path`.
pub fn parent_of(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(parent, _)| parent)
}
