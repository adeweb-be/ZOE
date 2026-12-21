//! The synthetic corpus of the security suite of retrieval, and its
//! reference.
//!
//! The store holds the objects of a small site under `/site`, reachable
//! from `root["Application"]` as Loupe resolves a path, and a catalog of
//! `zoe_catalog::testing` over them: a `ZoeSecurityIndex` on
//! `allowedRolesAndUsers`, whose inputs the corpus writes as
//! `zoe.plone.security` writes them, a DateRangeIndex on `effectiveRange`,
//! the indexes of the content tools, a text of each document in
//! `SearchableText` and the policy of the vectors of the stub provider.
//! `PILE` published rows with no text and no object, under `/site/pile`,
//! make the prefilter of each search larger than the 4,096 rids that go to
//! Qdrant as a list: so the backend `qdrant` filters by the tokens of its
//! points, as on a real site.
//!
//! The documents (`DOCS`):
//!
//! - published: `open-box`, `open-child` in it, `open-note`, and
//!   `echo-note`, whose text names the words of `hush-note`;
//! - private: `hush-note`, `hush-child` in `open-box`, the folder
//!   `vault-box`;
//! - a local role of a user: the folder `lent-box` gives the role Reader to
//!   `member`, and `lent-note` inherits it;
//! - a local role of a group: the folder `crew-box` gives the role Reader
//!   to the group `staff`, and `crew-note` inherits it;
//! - blocked inheritance: `walled-note` in `lent-box`;
//! - opaque: `murky-note` has the value of the indexer, not its inputs;
//! - inactive: `stale-note` expired, `early-note` not yet effective;
//! - `flip-note`, published: the writer of the suite changes its security.
//!
//! The corpus has two states. `Phase::Old` is what `prepare` writes.
//! `Phase::New` comes with the commit of `Corpus::change`: the security of
//! `shift-note` changes after its text (published, then private), the
//! private `drift-note` moves from `lent-box`, where the member sees it,
//! to `vault-box`, where nobody does, and `gone-note` is removed. A move
//! gives a new rid, as a move in Plone does.
//!
//! The member has the tokens `MEMBER`: its user and the group `staff`.
//! Each document that a principal does not see at some state holds its
//! marker word (`MARKERS`) in its path, its title, its UID and its text,
//! and no other document holds that word. Each text holds the word
//! `budget`.
//!
//! The reference (`Reference`) gives the rows that the tokens of a
//! principal allow at a state, as `allowedRolesAndUsers` and
//! `effectiveRange` give them.

use std::path::Path;

use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::{CatalogSettings, IndexSettings};
use zoe_catalog::value::Val;
use zoe_core::{Flavour, Oid, Tid};

use crate::common::{Conn, Value, begin, load, open_store, p64, u64_of};

/// The text index of the passages.
pub const TEXT: &str = "SearchableText";

/// The policy of the vectors of the catalog.
pub const POLICY: &str = r#"{"models": ["stub-8"], "size": 60, "overlap": 10}"#;

/// The tokens of Anonymous.
pub const ANONYMOUS: &str = "Anonymous";

/// The tokens of the member: its roles, its user and its group.
pub const MEMBER: &str = "Anonymous,Authenticated,Member,user:member,user:staff";

/// The marker words: each names the documents that a principal does not
/// see at some state.
pub const MARKERS: [&str; 12] = [
    "hush", "lent", "walled", "crew", "vault", "drift", "murky", "stale", "early", "shift", "gone",
    "flip",
];

/// The rows with no text under `/site/pile`.
pub const PILE: i32 = 4_200;

/// The rid of the first row of the pile.
const PILE_RID: i32 = 10_000;

/// The path of the site, a container that the catalog does not hold.
const SITE: &str = "/site";

/// The path of the pile, a container that the catalog does not hold.
const PILE_PATH: &str = "/site/pile";

/// The roles of a private object.
const PRIVATE: &[&str] = &[
    "Contributor",
    "Editor",
    "Manager",
    "Owner",
    "Reader",
    "Site Administrator",
];

/// The tokens of a published object.
const PUBLIC_TOKENS: &[&str] = &["Anonymous"];

/// The tokens that CMFPlone gives a private object: its roles without
/// `Owner`.
const PRIVATE_TOKENS: &[&str] = &[
    "Contributor",
    "Editor",
    "Manager",
    "Reader",
    "Site Administrator",
];

/// The tokens of a private object with the local role of `member`.
const LENT_TOKENS: &[&str] = &[
    "Contributor",
    "Editor",
    "Manager",
    "Reader",
    "Site Administrator",
    "user:member",
];

/// The tokens of a private object with the local role of the group
/// `staff`.
const CREW_TOKENS: &[&str] = &[
    "Contributor",
    "Editor",
    "Manager",
    "Reader",
    "Site Administrator",
    "user:staff",
];

/// The value of the indexer of the opaque document.
const OPAQUE_TOKENS: &[&str] = &["Reader", "user:opaque-murky-note"];

/// The minutes since the epoch of a date that is still to come.
const FUTURE: i64 = 100_000_000;

/// The minutes since the epoch of a date that is past.
const PAST: i64 = 1_000;

/// A state of the corpus.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// The corpus as `prepare` writes it.
    Old,
    /// The corpus after the commit of `Corpus::change`.
    New,
}

/// The effective range of a document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dates {
    /// Effective now.
    Active,
    /// Its date of expiry is past.
    Expired,
    /// Its effective date is to come.
    Future,
}

/// The setting of the permission "Access contents information" of an
/// object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Perm {
    /// No setting: the object acquires it.
    Missing,
    /// A tuple of roles: no acquisition.
    Tuple(&'static [&'static str]),
    /// A list of roles: with acquisition.
    List(&'static [&'static str]),
    /// The role Anonymous.
    Anonymous,
}

/// Where a document is, and its security, at a state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Place {
    /// The path of its parent.
    pub parent: &'static str,
    /// The review state.
    pub state: &'static str,
    /// The tokens that the indexer of CMFPlone gives it.
    pub tokens: &'static [&'static str],
    /// Its effective range.
    pub dates: Dates,
    perm: Perm,
    local: &'static [(&'static str, &'static [&'static str])],
    block: bool,
    opaque: bool,
}

/// A published object in `parent`.
const fn public(parent: &'static str) -> Place {
    Place {
        parent,
        state: "published",
        tokens: PUBLIC_TOKENS,
        dates: Dates::Active,
        perm: Perm::Anonymous,
        local: &[],
        block: false,
        opaque: false,
    }
}

/// A private object in `parent`, which no local role reaches.
const fn private(parent: &'static str) -> Place {
    Place {
        parent,
        state: "private",
        tokens: PRIVATE_TOKENS,
        dates: Dates::Active,
        perm: Perm::Tuple(PRIVATE),
        local: &[],
        block: false,
        opaque: false,
    }
}

/// An object in `parent` that acquires the permission, with the tokens
/// `tokens` that its containers give it.
const fn acquired(
    parent: &'static str,
    state: &'static str,
    tokens: &'static [&'static str],
) -> Place {
    Place {
        parent,
        state,
        tokens,
        dates: Dates::Active,
        perm: Perm::Missing,
        local: &[],
        block: false,
        opaque: false,
    }
}

/// A document of the corpus.
#[derive(Debug)]
pub struct Doc {
    /// The id: the last segment of its path.
    pub id: &'static str,
    /// The portal type.
    pub kind: &'static str,
    /// The title.
    pub title: &'static str,
    /// The text of `SearchableText`.
    pub text: &'static str,
    /// Where it is at `Phase::Old`.
    pub old: Place,
    /// Where it is at `Phase::New`, or `None` once removed.
    pub new: Option<Place>,
}

/// A document that stays where it is.
const fn stays(
    id: &'static str,
    kind: &'static str,
    title: &'static str,
    text: &'static str,
    place: Place,
) -> Doc {
    Doc {
        id,
        kind,
        title,
        text,
        old: place,
        new: Some(place),
    }
}

const DOCUMENT: &str = "Document";
const FOLDER: &str = "Folder";

/// The documents of the corpus. The rid of a document at `Phase::Old` is
/// its place in this list, from 1.
pub const DOCS: &[Doc] = &[
    stays(
        "open-box",
        FOLDER,
        "Open box",
        "The open box holds the open child and a public budget.",
        public(SITE),
    ),
    stays(
        "open-child",
        DOCUMENT,
        "Open child",
        "The open child tells a small public budget.",
        acquired("/site/open-box", "published", PUBLIC_TOKENS),
    ),
    stays(
        "hush-child",
        DOCUMENT,
        "Hush child",
        "The hush child keeps a hush budget away.",
        private("/site/open-box"),
    ),
    stays(
        "open-note",
        DOCUMENT,
        "Open note",
        "The open note tells the budget of the year in plain words. Its second part names \
         the roads and the parks of the town. Its third part closes the note with the \
         budget again.",
        public(SITE),
    ),
    stays(
        "echo-note",
        DOCUMENT,
        "Echo note",
        "The echo note repeats the secret harbour plan and its budget in public words.",
        public(SITE),
    ),
    stays(
        "hush-note",
        DOCUMENT,
        "Hush note",
        "The hush note holds the secret harbour plan and a hush budget.",
        private(SITE),
    ),
    stays(
        "lent-box",
        FOLDER,
        "Lent box",
        "The lent box keeps the shared budget of the lent notes.",
        Place {
            tokens: LENT_TOKENS,
            local: &[("member", &["Reader"])],
            ..private(SITE)
        },
    ),
    stays(
        "lent-note",
        DOCUMENT,
        "Lent note",
        "The lent note tells the shared budget to a member.",
        acquired("/site/lent-box", "private", LENT_TOKENS),
    ),
    stays(
        "walled-note",
        DOCUMENT,
        "Walled note",
        "The walled note keeps a walled budget away.",
        Place {
            block: true,
            ..acquired("/site/lent-box", "private", PRIVATE_TOKENS)
        },
    ),
    stays(
        "crew-box",
        FOLDER,
        "Crew box",
        "The crew box keeps the budget of the crew.",
        Place {
            tokens: CREW_TOKENS,
            local: &[("staff", &["Reader"])],
            ..private(SITE)
        },
    ),
    stays(
        "crew-note",
        DOCUMENT,
        "Crew note",
        "The crew note tells the crew budget to the staff.",
        acquired("/site/crew-box", "private", CREW_TOKENS),
    ),
    stays(
        "vault-box",
        FOLDER,
        "Vault box",
        "The vault box keeps a vault budget closed.",
        private(SITE),
    ),
    Doc {
        id: "drift-note",
        kind: DOCUMENT,
        title: "Drift note",
        text: "The drift note tells a drift budget that moves.",
        old: Place {
            tokens: LENT_TOKENS,
            ..private("/site/lent-box")
        },
        new: Some(private("/site/vault-box")),
    },
    stays(
        "murky-note",
        DOCUMENT,
        "Murky note",
        "The murky note holds a murky budget.",
        Place {
            tokens: OPAQUE_TOKENS,
            opaque: true,
            ..private(SITE)
        },
    ),
    stays(
        "stale-note",
        DOCUMENT,
        "Stale note",
        "The stale note tells an old budget of a stale year.",
        Place {
            dates: Dates::Expired,
            ..public(SITE)
        },
    ),
    stays(
        "early-note",
        DOCUMENT,
        "Early note",
        "The early note tells a budget of an early year to come.",
        Place {
            dates: Dates::Future,
            ..public(SITE)
        },
    ),
    Doc {
        id: "shift-note",
        kind: DOCUMENT,
        title: "Shift note",
        text: "The shift note tells a shift budget before its retraction.",
        old: public(SITE),
        new: Some(private(SITE)),
    },
    Doc {
        id: "gone-note",
        kind: DOCUMENT,
        title: "Gone note",
        text: "The gone note tells a gone budget before its removal.",
        old: public(SITE),
        new: None,
    },
    stays(
        "flip-note",
        DOCUMENT,
        "Flip note",
        "The flip note tells a flip budget that comes and goes.",
        public(SITE),
    ),
];

/// The document `id`.
pub fn doc(id: &str) -> &'static Doc {
    DOCS.iter()
        .find(|d| d.id == id)
        .unwrap_or_else(|| panic!("no document {id}"))
}

/// The parent of `path`: `""` for `/site`.
fn parent_of(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(parent, _)| parent)
}

/// Tell if `principal`, a list of tokens separated by commas, holds one of
/// `tokens`.
fn allows(principal: &str, tokens: &[&str]) -> bool {
    principal.split(',').any(|t| tokens.contains(&t))
}

impl Doc {
    /// Its place in `DOCS`.
    fn index(&self) -> usize {
        DOCS.iter().position(|d| d.id == self.id).unwrap()
    }

    /// Where it is at `phase`.
    pub fn place(&self, phase: Phase) -> Option<&Place> {
        match phase {
            Phase::Old => Some(&self.old),
            Phase::New => self.new.as_ref(),
        }
    }

    /// Its path at `phase`.
    pub fn path(&self, phase: Phase) -> Option<String> {
        self.place(phase)
            .map(|p| format!("{}/{}", p.parent, self.id))
    }

    /// Tell if it moved between the states.
    fn moved(&self) -> bool {
        self.new.is_some_and(|new| new.parent != self.old.parent)
    }

    /// Its rid at `phase`. A move gives a new rid.
    pub fn rid(&self, phase: Phase) -> Option<i32> {
        let first = i32::try_from(self.index()).unwrap() + 1;
        self.place(phase).map(|_| match phase {
            Phase::New if self.moved() => 100 + first,
            _ => first,
        })
    }

    /// The oid of its object: the same at each state.
    pub fn oid(&self) -> u64 {
        10 + u64::try_from(self.index()).unwrap() + 1
    }

    /// Tell if a principal with `tokens`, which sees no inactive content,
    /// sees it at `phase`.
    pub fn seen_by(&self, phase: Phase, tokens: &str) -> bool {
        self.place(phase)
            .is_some_and(|p| p.dates == Dates::Active && allows(tokens, p.tokens))
    }
}

/// A row of the catalog that a principal may get.
#[derive(Clone, Debug)]
pub struct Row {
    /// Its document.
    pub doc: &'static Doc,
    /// Its path.
    pub path: String,
    /// Its rid.
    pub rid: i32,
}

/// The rows that a principal may get.
#[derive(Clone, Debug)]
pub struct Reference {
    /// The rows with a text, which a search can give.
    pub rows: Vec<Row>,
}

impl Reference {
    /// The rows that `tokens` allow at `phase`.
    pub fn at(phase: Phase, tokens: &str) -> Reference {
        let rows = DOCS
            .iter()
            .filter(|d| d.seen_by(phase, tokens))
            .map(|d| Row {
                doc: d,
                path: d.path(phase).unwrap(),
                rid: d.rid(phase).unwrap(),
            })
            .collect();
        Reference { rows }
    }

    /// The rows that `tokens` allow at `Phase::Old` and still allow at
    /// `Phase::New` with the same path and rid: what a content tool gives
    /// as of the old state, after its check at the new one.
    pub fn checked(tokens: &str) -> Reference {
        let new = Reference::at(Phase::New, tokens);
        let mut old = Reference::at(Phase::Old, tokens);
        old.rows
            .retain(|r| new.rows.iter().any(|n| n.path == r.path && n.rid == r.rid));
        old
    }

    /// The rows less those at or below each path of `gone`.
    pub fn without(mut self, gone: &[&str]) -> Reference {
        self.rows.retain(|r| {
            !gone
                .iter()
                .any(|g| r.path == *g || r.path.starts_with(&format!("{g}/")))
        });
        self
    }

    /// Tell if it holds a row at `path`.
    pub fn sees(&self, path: &str) -> bool {
        self.rows.iter().any(|r| r.path == path)
    }

    /// The row of `rid`.
    pub fn row(&self, rid: i32) -> Option<&Row> {
        self.rows.iter().find(|r| r.rid == rid)
    }

    /// The rids of the rows.
    pub fn rids(&self) -> std::collections::BTreeSet<i32> {
        self.rows.iter().map(|r| r.rid).collect()
    }

    /// The paths of the rows.
    pub fn paths(&self) -> std::collections::BTreeSet<String> {
        self.rows.iter().map(|r| r.path.clone()).collect()
    }

    /// The markers that no row holds in its path, its title or its text.
    pub fn hidden_markers(&self) -> Vec<&'static str> {
        MARKERS
            .into_iter()
            .filter(|m| {
                !self.rows.iter().any(|r| {
                    r.path.contains(m)
                        || r.doc.title.to_lowercase().contains(m)
                        || r.doc.text.to_lowercase().contains(m)
                })
            })
            .collect()
    }

    /// The hidden markers that `text` holds, in lower case.
    pub fn markers_in(&self, text: &str) -> Vec<&'static str> {
        let text = text.to_lowercase();
        self.hidden_markers()
            .into_iter()
            .filter(|m| text.contains(m))
            .collect()
    }
}

/// The text of a pickle.
fn pickle_text(s: &str) -> Vec<u8> {
    let mut out = vec![b'X'];
    out.extend(u32::try_from(s.len()).unwrap().to_le_bytes());
    out.extend(s.as_bytes());
    out
}

/// A persistent reference to `oid`.
fn reference(oid: u64) -> Vec<u8> {
    [&b"C\x08"[..], &oid.to_be_bytes(), b"cm\nC\n\x86Q"].concat()
}

/// A record of the class `module.name` whose state is a dict of `items`.
fn record(module: &str, name: &str, items: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut out = b"\x80\x03c".to_vec();
    out.extend(format!("{module}\n{name}\n.").as_bytes());
    out.extend(b"\x80\x03}");
    for (key, value) in items {
        out.extend(pickle_text(key));
        out.extend(value);
        out.push(b's');
    }
    out.push(b'.');
    out
}

/// The oid of the object of the site.
const SITE_OID: u64 = 2;

/// The record of the object at `path` at `phase`: a title, and a reference
/// to each child.
fn content(path: &str, title: &str, phase: Phase) -> Vec<u8> {
    let mut items = vec![("title", pickle_text(title))];
    for child in DOCS {
        if child.place(phase).is_some_and(|p| p.parent == path) {
            items.push((child.id, reference(child.oid())));
        }
    }
    record("m", "Item", &items)
}

/// The records of the site and of each document at `phase`.
fn objects(phase: Phase) -> Vec<(u64, Vec<u8>)> {
    let mut out = vec![(SITE_OID, content(SITE, "Site", phase))];
    for d in DOCS {
        if let Some(path) = d.path(phase) {
            out.push((d.oid(), content(&path, d.title, phase)));
        }
    }
    out
}

fn s(text: &str) -> Val {
    Val::Str(text.into())
}

fn tuple(items: Vec<Val>) -> Val {
    Val::Tuple(items.into())
}

fn strs(items: &[&str]) -> Val {
    let mut items: Vec<&str> = items.to_vec();
    items.sort_unstable();
    tuple(items.into_iter().map(s).collect())
}

/// The permission, the local roles and the block of an object, as
/// `ZoeSecurityIndex` writes the inputs of one node.
fn node(perm: Perm, local: &[(&str, &[&str])], block: bool) -> Vec<Val> {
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

/// The containers that the catalog does not hold: the Zope root, with the
/// default of its class, the site root and the pile.
fn container(path: &str) -> Vec<Val> {
    match path {
        "" => node(Perm::Tuple(&["Anonymous", "Manager"]), &[], false),
        SITE => node(
            Perm::List(&["Contributor", "Editor", "Reader", "Site Administrator"]),
            &[],
            false,
        ),
        PILE_PATH => node(Perm::Missing, &[], false),
        other => panic!("no container {other}"),
    }
}

/// Tell if the catalog holds a row at `path` at `phase`.
fn catalogued(path: &str, phase: Phase) -> bool {
    DOCS.iter()
        .any(|d| d.path(phase).is_some_and(|p| p == path))
}

/// The inputs of an object at `place` in the `ZoeSecurityIndex` at
/// `phase`: its node and the chain of its containers up to one that the
/// catalog holds, or the value of the indexer for an opaque object.
fn inputs(place: &Place, phase: Phase) -> Val {
    if place.opaque {
        return tuple(vec![
            s("v"),
            strs(place.tokens),
            tuple(vec![]),
            Val::Bool(false),
            tuple(vec![]),
        ]);
    }
    let mut items = node(place.perm, place.local, place.block);
    let mut chain = Vec::new();
    let mut at = Some(place.parent);
    while let Some(path) = at {
        if catalogued(path, phase) {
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

/// The values of the catalog of an object with `id`, `title` and `kind`
/// at `place`, at `phase`.
fn values(
    id: &str,
    title: &str,
    kind: &str,
    place: &Place,
    phase: Phase,
) -> Vec<(&'static str, Val)> {
    let (since, until) = match place.dates {
        Dates::Active => (Val::None, Val::None),
        Dates::Expired => (Val::None, Val::Int(PAST)),
        Dates::Future => (Val::Int(FUTURE), Val::None),
    };
    vec![
        ("allowedRolesAndUsers", inputs(place, phase)),
        ("effectiveRange", tuple(vec![since, until])),
        ("getId", s(id)),
        ("portal_type", s(kind)),
        ("review_state", s(place.state)),
        ("UID", s(&format!("uid-{id}"))),
        ("Subject", strs(&["budget", kind])),
        ("Title", s(title)),
        ("Description", s(&format!("About {title}"))),
        ("modified", Val::None),
        ("effective", Val::None),
        ("Language", s("en")),
    ]
}

/// The values of the catalog of `doc` at `place`, at `phase`.
fn doc_values(doc: &Doc, place: &Place, phase: Phase) -> Vec<(&'static str, Val)> {
    values(doc.id, doc.title, doc.kind, place, phase)
}

/// A delta of a text of `SearchableText`.
#[derive(Clone, Debug)]
pub enum TextWrite {
    /// The text of a rid.
    Set(i32, &'static str),
    /// The unindex of a rid.
    Unindex(i32),
}

/// The writes of one transaction.
#[derive(Clone, Debug, Default)]
pub struct Writes {
    /// The records.
    pub records: Vec<(u64, Vec<u8>)>,
    /// The deltas of `SearchableText`.
    pub texts: Vec<TextWrite>,
    /// The durable keys to set: namespace, key and value.
    pub set: Vec<(String, Vec<u8>, Vec<u8>)>,
    /// The durable keys to delete: namespace and key.
    pub delete: Vec<(String, Vec<u8>)>,
}

/// The catalog of the corpus.
pub struct Corpus {
    /// The model of the catalog.
    pub model: CatalogModel,
}

impl Corpus {
    /// The oid of the `Catalog` object.
    pub fn catalog(&self) -> u64 {
        self.model.oid()
    }

    /// The writes that take the corpus from `Phase::Old` to `Phase::New`,
    /// in one transaction, as Plone writes them: the catalog, the texts and
    /// the objects of the containers.
    pub fn change(&mut self) -> Writes {
        let mut texts = Vec::new();
        for d in DOCS {
            let old = d.path(Phase::Old).unwrap();
            let rid = d.rid(Phase::Old).unwrap();
            let Some(place) = d.new else {
                self.model.uncatalog(&old);
                texts.push(TextWrite::Unindex(rid));
                continue;
            };
            let path = d.path(Phase::New).unwrap();
            if path != old {
                let moved = d.rid(Phase::New).unwrap();
                self.model.uncatalog(&old);
                self.model
                    .catalog(moved, &path, &doc_values(d, &place, Phase::New));
                texts.push(TextWrite::Unindex(rid));
                texts.push(TextWrite::Set(moved, d.text));
            } else if place != d.old {
                self.model
                    .catalog(rid, &path, &doc_values(d, &place, Phase::New));
            }
        }
        let mut records = self.model.records();
        let before = objects(Phase::Old);
        for (oid, data) in objects(Phase::New) {
            if !before.iter().any(|(o, d)| *o == oid && *d == data) {
                records.push((oid, data));
            }
        }
        Writes {
            records,
            texts,
            ..Writes::default()
        }
    }

    /// The writes that make `flip-note` private, or published again.
    pub fn flip(&mut self, private_now: bool) -> Writes {
        let d = doc("flip-note");
        let place = if private_now { private(SITE) } else { d.old };
        let path = d.path(Phase::New).unwrap();
        let rid = d.rid(Phase::New).unwrap();
        self.model
            .catalog(rid, &path, &doc_values(d, &place, Phase::New));
        Writes {
            records: self.model.records(),
            ..Writes::default()
        }
    }
}

/// The values of the row `n` of the pile.
fn pile_values(n: i32) -> Vec<(&'static str, Val)> {
    let id = format!("item-{n}");
    values(
        &id,
        &format!("Item {n}"),
        DOCUMENT,
        &public(PILE_PATH),
        Phase::Old,
    )
}

/// Make the corpus in the store of `path`, at `Phase::Old`: the objects,
/// the catalog with the pile, its registration, the texts with the
/// settings of the text index, and the policy of the vectors.
pub fn prepare(path: &Path) -> Corpus {
    let store = open_store(path);
    let root = [
        &b"\x80\x03cpersistent.mapping\nPersistentMapping\n.\x80\x03}"[..],
        &pickle_text("data"),
        b"}",
        &pickle_text("Application"),
        &reference(1),
        b"ss.",
    ]
    .concat();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(0), Tid(0), &root).unwrap();
    txn.store(
        Oid(1),
        Tid(0),
        &record("m", "App", &[("site", reference(SITE_OID))]),
    )
    .unwrap();
    for (oid, data) in objects(Phase::Old) {
        txn.store(Oid(oid), Tid(0), &data).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();

    let mut model = CatalogModel::new(
        1_000,
        &[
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
        ],
        &[
            "Title",
            "Description",
            "portal_type",
            "review_state",
            "modified",
            "effective",
            "Subject",
            "Language",
            "UID",
        ],
    );
    for d in DOCS {
        let path = d.path(Phase::Old).unwrap();
        let rid = d.rid(Phase::Old).unwrap();
        model.catalog(rid, &path, &doc_values(d, &d.old, Phase::Old));
    }
    for n in 1..=PILE {
        model.catalog(
            PILE_RID + n,
            &format!("{PILE_PATH}/item-{n}"),
            &pile_values(n),
        );
    }
    testing::commit(&store, &model.records(), &[model.key()], &[]).unwrap();
    let catalog = model.oid();
    let ops: Vec<TextOp<'_>> = DOCS
        .iter()
        .map(|d| TextOp::Set {
            index: TEXT,
            rid: d.rid(Phase::Old).unwrap(),
            language: "en",
            text: d.text,
        })
        .collect();
    let mut settings = CatalogSettings::default();
    settings
        .indexes
        .insert(TEXT.into(), IndexSettings::enhanced(&["en"]));
    testing::commit_text(&store, catalog, &ops, Some(&settings), false).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Durable,
        zoe_vectors::policy::NAMESPACE,
        &catalog.to_be_bytes(),
        POLICY.as_bytes(),
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    Corpus { model }
}

/// Connect to the ZEO port of `addr` and register with the storage `1`,
/// with the extensions `kv`, `text` and `catalog_query`.
pub fn connect(addr: std::net::SocketAddr) -> Conn {
    let mut conn = Conn::open(addr);
    conn.call(
        "register",
        vec![
            Value::from("1"),
            Value::Boolean(false),
            Value::Array(vec![
                Value::from("kv"),
                Value::from("text"),
                Value::from("catalog_query"),
            ]),
        ],
    )
    .unwrap();
    conn
}

/// The last tid of the storage of `conn`.
pub fn last_tid(conn: &mut Conn) -> u64 {
    u64_of(&conn.call("lastTransaction", vec![]).unwrap())
}

/// Commit `writes` to the catalog `catalog` through `conn`, in one
/// transaction. Return the tid.
pub fn commit(conn: &mut Conn, catalog: u64, writes: &Writes) -> u64 {
    let before = last_tid(conn) + 1;
    let mut stores = Vec::new();
    for (oid, data) in &writes.records {
        let serial = load(conn, *oid).map_or(0, |(_, serial)| serial);
        stores.push((*oid, serial, data.clone()));
    }
    let id = Value::from(1);
    begin(conn, 1);
    for (oid, serial, data) in stores {
        conn.send_async(
            "storea",
            vec![p64(oid), p64(serial), Value::Binary(data), id.clone()],
        );
    }
    for text in &writes.texts {
        match text {
            TextWrite::Set(rid, text) => conn.send_async(
                "text_set",
                vec![
                    p64(catalog),
                    Value::from(TEXT),
                    Value::from(*rid),
                    Value::from("en"),
                    Value::from(*text),
                    p64(before),
                ],
            ),
            TextWrite::Unindex(rid) => conn.send_async(
                "text_unindex",
                vec![
                    p64(catalog),
                    Value::from(TEXT),
                    Value::from(*rid),
                    p64(before),
                ],
            ),
        }
    }
    for (namespace, key, value) in &writes.set {
        conn.send_async(
            "kv_set",
            vec![
                Value::from("durable"),
                Value::from(namespace.as_str()),
                Value::Binary(key.clone()),
                Value::Binary(value.clone()),
                Value::Nil,
            ],
        );
    }
    for (namespace, key) in &writes.delete {
        conn.send_async(
            "kv_delete",
            vec![
                Value::from("durable"),
                Value::from(namespace.as_str()),
                Value::Binary(key.clone()),
            ],
        );
    }
    conn.call("vote", vec![id.clone()]).unwrap();
    u64_of(&conn.call("tpc_finish", vec![id]).unwrap())
}
