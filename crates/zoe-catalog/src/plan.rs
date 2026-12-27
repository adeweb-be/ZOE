//! The codec of a plan and of a reply, in the form of ADR 0059, section 8.
//!
//! The form is a tree of msgpack values: `Wire`. The extension module
//! makes it from a Python dict; the server and the native client convert
//! it from and to msgpack (`Wire::from_value`, `Wire::into_value`). This
//! version reads the clauses of keys (`"k": "v"`), of a BooleanIndex
//! (`"k": "b"`), of a DateRangeIndex (`"k": "d"`) and of an
//! ExtendedPathIndex (`"k": "p"`).
//!
//! ```text
//! plan   = {"c": [clause...], "s": [[index, reverse]...], "l": sort_limit | nil,
//!           "bs": b_start, "bz": b_size | nil, "cols": [column...] | nil,
//!           "rn": count}
//! clause = {"k": "v", "i": index, "q": [value...], "and": bool,
//!           "r": [min | nil, max | nil] | nil, "not": [value...]}
//!        | {"k": "b", "i": index, "q": bool | nil}
//!        | {"k": "d", "i": index, "t": minutes | nil}
//!        | {"k": "p", "i": index, "q": [[path, level | nil]...], "lv": level,
//!           "and": bool, "d": depth, "nt": bool, "ns": navtree_start,
//!           "ip": [component...]}
//! value  = nil | bool | int | float | str | [value...] (a tuple)
//! order  = {"i": index, "oid": oid, "p": path}  (the key "o" of a plan)
//! reply  = {"tid": tid, "r": rids, "sc": scores | nil, "n": len,
//!           "a": actual_result_count,
//!           "rows": [[cell...] | nil...] | nil, "paths": [path | nil...] | nil}
//!        | {"tid": tid, "f": reason, "why": text}
//!        | {"tid": tid, "e": error, "why": text}
//! ```
//!
//! `split` takes the text clause of ADR 0060, section 12 (`"k": "t"`,
//! `text::clause`) out of a plan: at most one, kept apart from the other
//! clauses. The reply then gets `sc`, the score of each rid as a signed
//! 32-bit big-endian int, when the plan has no sort, and the error form `e`
//! when the text clause fails.
//!
//! `rows` and `paths` come when the plan names `cols`: one item for each of
//! the first `rn` rids of `r`. A cell is a msgpack value of `cell`. A row
//! is nil when a cell of the row has another type, when the record of the
//! rid does not have one value for each column of the schema, or when the
//! schema of the catalog has no column of `cols`.
//!
//! A plan that does not have this form is `Malformed`: the caller raises
//! `ValueError`. A key or a kind of clause that this version does not know
//! is `Unknown`: the reply is the reason `plan`.
//!
//! `decode_typed` also gives the kind of each clause. The mirror checks it
//! against the class of the index of the clause: a clause of another kind
//! gives the reason `plan`.
//!
//! `split` also takes the vector clause of ADR 0073, section 6 (`"k": "e"`,
//! `vector`) out of a plan: at most one. A vector clause of a bad form
//! gives the reason `plan`. The reply then gets `ps`, the passages of each
//! of its first `rn` rids when the clause asks for them, `pd`, the pending
//! count in the modes `vector` and `hybrid`, and `vx`, the reason of a
//! failure of the vector side in the mode `hybrid`.
//!
//! `decode_ordered` also reads the order clause of the amendment of
//! ADR 0059 (`order`): the key `o`, whose sort `s` is `[[i, reverse]]` with
//! a bool. `decode_typed`, `decode_request` and `decode_plan` give
//! `Unknown` for a plan with the key `o`, whatever its form, so a caller
//! that cannot serve it gives the reason `plan`.

use crate::base::Kind;
use crate::cell;
use crate::order::Order;
use crate::overlay::Records;
use crate::query::{Clause, Columns, Plan, Query, Reply};
use crate::reason::{Fallback, Reason};
use crate::value::Val;
use zoe_wire::msgpack::{array_len, map_len, value_len};

/// A msgpack value.
#[derive(Clone, Debug, PartialEq)]
pub enum Wire {
    /// nil.
    Nil,
    /// A bool.
    Bool(bool),
    /// An int.
    Int(i64),
    /// A float.
    Float(f64),
    /// A str.
    Str(String),
    /// A bin.
    Bin(Vec<u8>),
    /// An array.
    Array(Vec<Wire>),
    /// A map, in the order of its items.
    Map(Vec<(Wire, Wire)>),
    /// An ext: its type and its data.
    Ext(i8, Vec<u8>),
}

impl Wire {
    /// The tree of the msgpack value `value`. An int past 64 signed bits,
    /// and a str that is not UTF-8, are errors: their text. The caller
    /// bounds the depth of `value`.
    pub fn from_value(value: &rmpv::Value) -> Result<Wire, String> {
        use rmpv::Value;
        Ok(match value {
            Value::Nil => Wire::Nil,
            Value::Boolean(b) => Wire::Bool(*b),
            Value::Integer(n) => Wire::Int(
                n.as_i64()
                    .ok_or_else(|| "an int of the plan beyond 64 bits".to_owned())?,
            ),
            Value::F32(f) => Wire::Float(f64::from(*f)),
            Value::F64(f) => Wire::Float(*f),
            Value::String(s) => Wire::Str(
                s.as_str()
                    .ok_or_else(|| "a str of the plan that is not UTF-8".to_owned())?
                    .to_owned(),
            ),
            Value::Binary(b) => Wire::Bin(b.clone()),
            Value::Array(items) => Wire::Array(
                items
                    .iter()
                    .map(Wire::from_value)
                    .collect::<Result<_, _>>()?,
            ),
            Value::Map(items) => Wire::Map(
                items
                    .iter()
                    .map(|(k, v)| Ok((Wire::from_value(k)?, Wire::from_value(v)?)))
                    .collect::<Result<_, String>>()?,
            ),
            Value::Ext(kind, data) => Wire::Ext(*kind, data.clone()),
        })
    }

    /// The msgpack value of the tree.
    pub fn into_value(self) -> rmpv::Value {
        use rmpv::Value;
        match self {
            Wire::Nil => Value::Nil,
            Wire::Bool(b) => Value::Boolean(b),
            Wire::Int(i) => Value::from(i),
            Wire::Float(f) => Value::F64(f),
            Wire::Str(s) => Value::from(s),
            Wire::Bin(b) => Value::Binary(b),
            Wire::Array(items) => Value::Array(items.into_iter().map(Wire::into_value).collect()),
            Wire::Map(items) => Value::Map(
                items
                    .into_iter()
                    .map(|(k, v)| (k.into_value(), v.into_value()))
                    .collect(),
            ),
            Wire::Ext(kind, data) => Value::Ext(kind, data),
        }
    }
}

/// The kind of a clause on the wire (`"k"`): the classes of index that it
/// reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClauseKind {
    /// `"v"`: a FieldIndex, a KeywordIndex, a DateIndex, a UUIDIndex or a
    /// `ZoeSecurityIndex`.
    Value,
    /// `"b"`: a BooleanIndex.
    Boolean,
    /// `"d"`: a DateRangeIndex.
    DateRange,
    /// `"p"`: an ExtendedPathIndex.
    Path,
}

impl ClauseKind {
    /// The name of the kind on the wire.
    pub fn name(self) -> &'static str {
        match self {
            ClauseKind::Value => "v",
            ClauseKind::Boolean => "b",
            ClauseKind::DateRange => "d",
            ClauseKind::Path => "p",
        }
    }

    /// Tells if a clause of this kind reads an index of the class `class`.
    pub fn reads(self, class: Kind) -> bool {
        match self {
            ClauseKind::Value => {
                matches!(
                    class,
                    Kind::Field | Kind::Keyword | Kind::Date | Kind::Uuid | Kind::Security
                )
            }
            ClauseKind::Boolean => class == Kind::Boolean,
            ClauseKind::DateRange => class == Kind::DateRange,
            ClauseKind::Path => class == Kind::Path,
        }
    }
}

/// Why a plan does not read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanError {
    /// The plan does not have the form of section 8.
    Malformed(String),
    /// The plan has a key or a kind of clause that this version does not
    /// know.
    Unknown(String),
}

fn malformed<T>(why: impl Into<String>) -> Result<T, PlanError> {
    Err(PlanError::Malformed(why.into()))
}

/// The items of a map with str keys.
fn items<'a>(wire: &'a Wire, what: &str) -> Result<Vec<(&'a str, &'a Wire)>, PlanError> {
    let Wire::Map(items) = wire else {
        return malformed(format!("{what} is not a map"));
    };
    items
        .iter()
        .map(|(k, v)| match k {
            Wire::Str(k) => Ok((k.as_str(), v)),
            _ => malformed(format!("{what} has a key that is not a str")),
        })
        .collect()
}

fn int(wire: &Wire, what: &str) -> Result<i64, PlanError> {
    match wire {
        Wire::Int(i) => Ok(*i),
        _ => malformed(format!("{what} is not an int")),
    }
}

fn opt_int(wire: &Wire, what: &str) -> Result<Option<i64>, PlanError> {
    match wire {
        Wire::Nil => Ok(None),
        other => int(other, what).map(Some),
    }
}

fn array<'a>(wire: &'a Wire, what: &str) -> Result<&'a [Wire], PlanError> {
    match wire {
        Wire::Array(items) => Ok(items),
        _ => malformed(format!("{what} is not an array")),
    }
}

/// Reads a value of a clause.
fn value(wire: &Wire) -> Result<Val, PlanError> {
    let mut depth = 0;
    value_at(wire, &mut depth)
}

fn value_at(wire: &Wire, depth: &mut usize) -> Result<Val, PlanError> {
    *depth += 1;
    if *depth > 32 {
        return malformed("a value nested too deep");
    }
    let out = match wire {
        Wire::Nil => Val::None,
        Wire::Bool(b) => Val::Bool(*b),
        Wire::Int(i) => Val::Int(*i),
        Wire::Float(f) => Val::Float(*f),
        Wire::Str(s) => Val::Str(s.as_str().into()),
        Wire::Array(items) => Val::Tuple(
            items
                .iter()
                .map(|item| value_at(item, depth))
                .collect::<Result<_, _>>()?,
        ),
        Wire::Bin(_) | Wire::Map(_) | Wire::Ext(..) => {
            return malformed("a value that is a bin, a map or an ext");
        }
    };
    *depth -= 1;
    Ok(out)
}

fn values(wire: &Wire, what: &str) -> Result<Vec<Val>, PlanError> {
    array(wire, what)?.iter().map(value).collect()
}

fn clause(wire: &Wire) -> Result<(Clause, ClauseKind), PlanError> {
    let items = items(wire, "a clause")?;
    let kind = items.iter().find(|(k, _)| *k == "k").map(|(_, v)| *v);
    let kind = match kind {
        Some(Wire::Str(k)) => match k.as_str() {
            "v" => ClauseKind::Value,
            "b" => ClauseKind::Boolean,
            "d" => ClauseKind::DateRange,
            "p" => ClauseKind::Path,
            _ => return Err(PlanError::Unknown(format!("a clause of the kind {k:?}"))),
        },
        _ => return malformed("a clause without a kind"),
    };
    match kind {
        ClauseKind::Path => path_clause(&items).map(|c| (c, kind)),
        ClauseKind::Boolean | ClauseKind::DateRange => {
            one_key_clause(kind.name(), &items).map(|c| (c, kind))
        }
        ClauseKind::Value => value_clause(&items).map(|c| (c, kind)),
    }
}

/// Reads a clause of keys (`"v"`).
fn value_clause(items: &[(&str, &Wire)]) -> Result<Clause, PlanError> {
    let mut clause = Clause {
        index: String::new(),
        keys: Vec::new(),
        and: false,
        range: None,
        not: Vec::new(),
    };
    let mut named = false;
    for &(key, v) in items {
        match key {
            "k" => {}
            "i" => match v {
                Wire::Str(name) => {
                    clause.index = name.clone();
                    named = true;
                }
                _ => return malformed("the index of a clause is not a str"),
            },
            "q" => clause.keys = values(v, "q")?,
            "and" => match v {
                Wire::Bool(b) => clause.and = *b,
                _ => return malformed("and is not a bool"),
            },
            "r" => {
                clause.range = match v {
                    Wire::Nil => None,
                    Wire::Array(bounds) if bounds.len() == 2 => {
                        let bound = |w: &Wire| -> Result<Option<Val>, PlanError> {
                            match w {
                                Wire::Nil => Ok(None),
                                other => value(other).map(Some),
                            }
                        };
                        Some((bound(&bounds[0])?, bound(&bounds[1])?))
                    }
                    _ => return malformed("r is not nil or an array of two bounds"),
                }
            }
            "not" => clause.not = values(v, "not")?,
            other => return Err(PlanError::Unknown(format!("a clause key {other:?}"))),
        }
    }
    if !named {
        return malformed("a clause without an index");
    }
    Ok(clause)
}

/// Reads a clause on a BooleanIndex (`"b"`, the truth `q`) or on a
/// DateRangeIndex (`"d"`, the term `t`) as a clause of one key: `q` and
/// `t` give it; a nil `q` gives no key, and a nil `t` the key `None`.
fn one_key_clause(kind: &str, items: &[(&str, &Wire)]) -> Result<Clause, PlanError> {
    let mut clause = Clause {
        index: String::new(),
        keys: Vec::new(),
        and: false,
        range: None,
        not: Vec::new(),
    };
    let (mut named, mut keyed) = (false, false);
    let what = if kind == "b" { "q" } else { "t" };
    for (key, v) in items {
        match *key {
            "k" => {}
            "i" => match v {
                Wire::Str(name) => {
                    clause.index = name.clone();
                    named = true;
                }
                _ => return malformed("the index of a clause is not a str"),
            },
            k if k == what => {
                keyed = true;
                clause.keys = match (kind, v) {
                    ("b", Wire::Bool(b)) => vec![Val::Bool(*b)],
                    ("b", Wire::Nil) => Vec::new(),
                    ("d", Wire::Int(t)) => vec![Val::Int(*t)],
                    ("d", Wire::Nil) => vec![Val::None],
                    ("b", _) => return malformed("q of a clause b is not a bool or nil"),
                    _ => return malformed("t of a clause d is not an int or nil"),
                };
            }
            other => return Err(PlanError::Unknown(format!("a clause key {other:?}"))),
        }
    }
    if !named {
        return malformed("a clause without an index");
    }
    if !keyed {
        return malformed(format!("a clause {kind} without {what}"));
    }
    Ok(clause)
}

/// Reads a clause on an ExtendedPathIndex (`"p"`). Its options go into
/// its first key, the tuple `(lv, d, nt, ns, (component...))`, and each
/// path of `q` into a key of its own, the tuple `(path, level or None)`.
/// Each key of the clause is required.
fn path_clause(items: &[(&str, &Wire)]) -> Result<Clause, PlanError> {
    let mut clause = Clause {
        index: String::new(),
        keys: Vec::new(),
        and: false,
        range: None,
        not: Vec::new(),
    };
    let mut paths = None;
    let (mut level, mut depth, mut navtree, mut start, mut ip) = (None, None, None, None, None);
    let mut named = false;
    let mut joined = false;
    for (key, v) in items {
        match *key {
            "k" => {}
            "i" => match v {
                Wire::Str(name) => {
                    clause.index = name.clone();
                    named = true;
                }
                _ => return malformed("the index of a clause is not a str"),
            },
            "q" => {
                let mut out = Vec::new();
                for item in array(v, "q")? {
                    match array(item, "a path of q")? {
                        [Wire::Str(path), Wire::Nil] => out.push(Val::Tuple(
                            vec![Val::Str(path.as_str().into()), Val::None].into(),
                        )),
                        [Wire::Str(path), Wire::Int(level)] => out.push(Val::Tuple(
                            vec![Val::Str(path.as_str().into()), Val::Int(*level)].into(),
                        )),
                        _ => return malformed("a path of q is not [str, int | nil]"),
                    }
                }
                paths = Some(out);
            }
            "lv" => level = Some(int(v, "lv")?),
            "d" => depth = Some(int(v, "d")?),
            "ns" => start = Some(int(v, "ns")?),
            "nt" => match v {
                Wire::Bool(b) => navtree = Some(*b),
                _ => return malformed("nt is not a bool"),
            },
            "and" => match v {
                Wire::Bool(b) => {
                    clause.and = *b;
                    joined = true;
                }
                _ => return malformed("and is not a bool"),
            },
            "ip" => {
                let mut out = Vec::new();
                for c in array(v, "ip")? {
                    match c {
                        Wire::Str(c) => out.push(Val::Str(c.as_str().into())),
                        _ => return malformed("a component of ip is not a str"),
                    }
                }
                ip = Some(out);
            }
            other => return Err(PlanError::Unknown(format!("a clause key {other:?}"))),
        }
    }
    if !named {
        return malformed("a clause without an index");
    }
    let (Some(paths), Some(level), Some(depth), Some(navtree), Some(start), Some(ip), true) =
        (paths, level, depth, navtree, start, ip, joined)
    else {
        return malformed("a clause p without each of q, lv, and, d, nt, ns and ip");
    };
    clause.keys.push(Val::Tuple(
        vec![
            Val::Int(level),
            Val::Int(depth),
            Val::Bool(navtree),
            Val::Int(start),
            Val::Tuple(ip.into()),
        ]
        .into(),
    ));
    clause.keys.extend(paths);
    Ok(clause)
}

/// Reads a plan, without its rows. A plan with the key `o` is `Unknown`.
pub fn decode_plan(wire: &Wire) -> Result<Plan, PlanError> {
    decode_request(wire).map(|(plan, _)| plan)
}

/// Reads a plan and the rows that its reply gives: `cols` and `rn`. A
/// negative `rn` gives no row. A plan with the key `o` is `Unknown`.
pub fn decode_request(wire: &Wire) -> Result<(Plan, Columns), PlanError> {
    decode_typed(wire).map(|(plan, columns, _)| (plan, columns))
}

/// Reads a plan as `decode_request` does, and gives the kind of each of
/// its clauses, in their order. A plan with the key `o` is `Unknown`.
pub fn decode_typed(wire: &Wire) -> Result<(Plan, Columns, Vec<ClauseKind>), PlanError> {
    decode(wire, false).map(|(plan, columns, kinds, _)| (plan, columns, kinds))
}

/// Reads the order clause `o` of a plan whose sort is `sort`. An `o` that
/// is not a map is a form that this version does not know: `Unknown`.
fn order(wire: &Wire, sort: &[(String, Option<bool>)]) -> Result<Option<Order>, PlanError> {
    match wire {
        Wire::Nil => return Ok(None),
        Wire::Map(_) => {}
        _ => return Err(PlanError::Unknown("o of another form".into())),
    }
    let (mut index, mut oid, mut path) = (None, None, None);
    for (key, v) in items(wire, "o")? {
        match (key, v) {
            ("i", Wire::Str(name)) => index = Some(name.clone()),
            ("oid", Wire::Bin(bytes)) => {
                let bytes: [u8; 8] = bytes
                    .as_slice()
                    .try_into()
                    .or_else(|_| malformed("the oid of o is not 8 bytes"))?;
                oid = Some(u64::from_be_bytes(bytes));
            }
            ("p", Wire::Str(p)) => path = Some(p.clone()),
            ("i" | "oid" | "p", _) => return malformed(format!("{key} of o has another type")),
            (other, _) => return Err(PlanError::Unknown(format!("a key {other:?} of o"))),
        }
    }
    let (Some(index), Some(oid), Some(path)) = (index, oid, path) else {
        return malformed("o without i, oid or p");
    };
    match sort {
        [(name, Some(_))] if *name == index => Ok(Some(Order { index, oid, path })),
        _ => malformed("a plan with o whose sort is not [[i, reverse]]"),
    }
}

/// Reads a plan as `decode_typed` does, with its order clause.
pub fn decode_ordered(
    wire: &Wire,
) -> Result<(Plan, Columns, Vec<ClauseKind>, Option<Order>), PlanError> {
    decode(wire, true)
}

/// Reads a plan with its order clause when `with_order` is true. Else the key
/// `o` is a key that this version does not know.
fn decode(
    wire: &Wire,
    with_order: bool,
) -> Result<(Plan, Columns, Vec<ClauseKind>, Option<Order>), PlanError> {
    let mut plan = Plan::default();
    let mut columns = Columns::default();
    let mut kinds = Vec::new();
    let mut clauses = None;
    let mut ordered = None;
    let mut unknown = None;
    for (key, v) in items(wire, "the plan")? {
        match key {
            "c" => {
                let mut out = Vec::new();
                for c in array(v, "c")? {
                    match clause(c) {
                        Ok((c, kind)) => {
                            out.push(c);
                            kinds.push(kind);
                        }
                        Err(PlanError::Unknown(why)) => {
                            unknown.get_or_insert(why);
                        }
                        Err(e) => return Err(e),
                    }
                }
                clauses = Some(out);
            }
            "s" => {
                for s in array(v, "s")? {
                    match array(s, "a sort")? {
                        [Wire::Str(name), reverse] => plan.sort.push((
                            name.clone(),
                            match reverse {
                                Wire::Nil => None,
                                Wire::Bool(b) => Some(*b),
                                _ => return malformed("the order of a sort is not a bool"),
                            },
                        )),
                        _ => return malformed("a sort is not [index, reverse]"),
                    }
                }
            }
            "l" => plan.limit = opt_int(v, "l")?,
            "bs" => plan.b_start = int(v, "bs")?,
            "bz" => plan.b_size = opt_int(v, "bz")?,
            "rn" => columns.rn = usize::try_from(int(v, "rn")?).unwrap_or(0),
            "cols" => {
                columns.cols = match v {
                    Wire::Nil => None,
                    other => Some(
                        array(other, "cols")?
                            .iter()
                            .map(|c| match c {
                                Wire::Str(name) => Ok(name.clone()),
                                _ => malformed("a column of cols is not a str"),
                            })
                            .collect::<Result<_, _>>()?,
                    ),
                }
            }
            "o" if with_order => ordered = Some(v),
            other => {
                unknown.get_or_insert_with(|| format!("a plan key {other:?}"));
            }
        }
    }
    let Some(clauses) = clauses else {
        return malformed("a plan without c");
    };
    let order = match ordered {
        Some(v) => match order(v, &plan.sort) {
            Err(PlanError::Unknown(why)) => {
                unknown.get_or_insert(why);
                None
            }
            other => other?,
        },
        None => None,
    };
    if let Some(why) = unknown {
        return Err(PlanError::Unknown(why));
    }
    plan.clauses = clauses;
    Ok((plan, columns, kinds, order))
}

/// Tells if `wire` is a clause of the kind `kind`: a map whose `k` is
/// `kind`.
fn is_kind(wire: &Wire, kind: &str) -> bool {
    matches!(wire, Wire::Map(items) if items.iter().any(|(k, v)| {
        matches!(k, Wire::Str(k) if k == "k") && matches!(v, Wire::Str(v) if v == kind)
    }))
}

/// A plan off the wire, with its text clause and its vector clause apart
/// from the rest, which `query` reads.
pub struct Split {
    rest: Wire,
    /// The text clause (ADR 0060, section 12).
    pub text: Option<crate::text::TextClause>,
    /// The vector clause (ADR 0073, section 6), or the reason of its bad
    /// form.
    pub vector: Option<Result<crate::vector::VectorClause, String>>,
}

/// Takes the clauses of the kind `kind` out of `plan`.
fn take(plan: &mut Wire, kind: &str) -> Vec<Wire> {
    let mut out = Vec::new();
    if let Wire::Map(items) = plan {
        for (key, v) in items {
            if let (Wire::Str(key), Wire::Array(clauses)) = (key, v)
                && key == "c"
            {
                out.extend(clauses.extract_if(.., |c| is_kind(c, kind)));
            }
        }
    }
    out
}

/// Takes the text clause and the vector clause out of `plan`. A text clause
/// of another form and a second text clause are errors: their text. A
/// second vector clause is a bad form. A plan of another form stays as it
/// is, for `Split::query` to refuse.
pub fn split(mut plan: Wire) -> Result<Split, String> {
    let mut text = None;
    for clause in take(&mut plan, "t") {
        if text.is_some() {
            return Err("a plan with two text clauses".to_owned());
        }
        text = Some(crate::text::clause::decode_clause(&clause, true)?);
    }
    let vector = match take(&mut plan, "e").as_slice() {
        [] => None,
        [clause] => Some(crate::vector::decode_clause(clause, text.is_some())),
        _ => Some(Err("a plan with two vector clauses".to_owned())),
    };
    Ok(Split {
        rest: plan,
        text,
        vector,
    })
}

impl Split {
    /// Reads the rest of the plan, and gives the query of the catalog
    /// `catalog` at the exclusive tid `tid` over `overlay`. A malformed plan
    /// is an error: its text. A key or a kind of clause that this version
    /// does not know gives the reason `plan`, and so does a vector clause of
    /// a bad form.
    pub fn query(
        self,
        catalog: u64,
        tid: u64,
        overlay: Option<Records>,
    ) -> Result<Result<Query, Fallback>, String> {
        let refused = |why| Ok(Err(Fallback::new(Reason::Plan, why)));
        let (plan, columns, kinds, order) = match decode_ordered(&self.rest) {
            Ok(decoded) => decoded,
            Err(PlanError::Malformed(why)) => return Err(why),
            Err(PlanError::Unknown(why)) => return refused(why),
        };
        let vector = match self.vector.transpose() {
            Ok(vector) => vector,
            Err(why) => return refused(why),
        };
        Ok(Ok(Query {
            catalog,
            tid,
            plan,
            kinds,
            columns,
            order,
            text: self.text,
            vector,
            overlay,
        }))
    }
}

/// The reply to a query at `tid`, as section 8 gives it on the wire, with
/// the scores `sc` and the error form `e` of ADR 0060, section 12, and the
/// passages `ps`, the pending count `pd` and the reason `vx` of a vector
/// clause (ADR 0073, section 6).
pub fn encode_reply(tid: u64, answer: &Result<Reply, Fallback>) -> Wire {
    Wire::Map(reply_items(tid, answer, |row| {
        cell::decode(row).unwrap_or(Wire::Nil)
    }))
}

/// The msgpack bytes of the reply that `encode_reply` gives. The bytes of
/// each row go into them as they are, so a reply of many rows costs no
/// decode of its cells.
pub fn encode_reply_bytes(tid: u64, answer: &Result<Reply, Fallback>) -> Vec<u8> {
    let rows = answer.as_ref().ok().and_then(|reply| reply.rows.as_ref());
    let held = rows.map_or(0, |rows| {
        rows.iter().flatten().map(|row| 64 + row.len()).sum()
    });
    let items = reply_items(tid, answer, |_| Wire::Nil);
    let mut out = Vec::with_capacity(256 + held);
    cell::map_head(items.len(), &mut out);
    for (key, value) in items {
        let is_rows = matches!(&key, Wire::Str(key) if key == ROWS);
        write_wire(key, &mut out);
        match rows {
            Some(rows) if is_rows => {
                cell::array_head(rows.len(), &mut out);
                for row in rows {
                    // A row that is not one whole value would break the
                    // frame of the reply.
                    match row {
                        Some(row) if value_len(row) == Some(row.len()) => out.extend(row),
                        _ => out.push(0xc0),
                    }
                }
            }
            _ => write_wire(value, &mut out),
        }
    }
    out
}

/// The key of the rows of a reply.
const ROWS: &str = "rows";

/// Writes the msgpack bytes of `wire`.
fn write_wire(wire: Wire, out: &mut Vec<u8>) {
    rmpv::encode::write_value(out, &wire.into_value()).expect("a write to memory does not fail");
}

/// The items of the map of a reply. `row` gives the value of the bytes of a
/// row.
fn reply_items(
    tid: u64,
    answer: &Result<Reply, Fallback>,
    row: impl Fn(&[u8]) -> Wire,
) -> Vec<(Wire, Wire)> {
    let tid_item = (
        Wire::Str("tid".into()),
        Wire::Bin(tid.to_be_bytes().to_vec()),
    );
    match answer {
        Ok(Reply {
            error: Some(error), ..
        }) => crate::text::clause::error_items(tid, error),
        Ok(reply) => {
            let mut items = vec![
                tid_item,
                (
                    Wire::Str("r".into()),
                    Wire::Bin(reply.rids.iter().flat_map(|r| r.to_be_bytes()).collect()),
                ),
            ];
            if let Some(scores) = &reply.scores {
                items.push((
                    Wire::Str("sc".into()),
                    Wire::Bin(scores.iter().flat_map(|s| s.to_be_bytes()).collect()),
                ));
            }
            items.push((Wire::Str("n".into()), Wire::Int(reply.len)));
            items.push((Wire::Str("a".into()), Wire::Int(reply.actual)));
            if let (Some(rows), Some(paths)) = (&reply.rows, &reply.paths) {
                let rows = rows
                    .iter()
                    .map(|bytes| bytes.as_deref().map_or(Wire::Nil, &row))
                    .collect();
                let paths = paths
                    .iter()
                    .map(|p| p.clone().map_or(Wire::Nil, Wire::Str))
                    .collect();
                items.push((Wire::Str(ROWS.into()), Wire::Array(rows)));
                items.push((Wire::Str("paths".into()), Wire::Array(paths)));
            }
            if let Some(passages) = &reply.passages {
                items.push((
                    Wire::Str("ps".into()),
                    crate::vector::encode_passages(passages),
                ));
            }
            if let Some(pending) = reply.pending {
                items.push((
                    Wire::Str("pd".into()),
                    Wire::Int(i64::try_from(pending).unwrap_or(i64::MAX)),
                ));
            }
            if let Some(vx) = &reply.vx {
                items.push((Wire::Str("vx".into()), Wire::Str(vx.clone())));
            }
            items
        }
        Err(fallback) => vec![
            tid_item,
            (
                Wire::Str("f".into()),
                Wire::Str(fallback.reason.name().into()),
            ),
            (Wire::Str("why".into()), Wire::Str(fallback.why.clone())),
        ],
    }
}

/// An answer off the wire: the reply, or the name of the reason of a
/// fallback and its text. A newer server can give a name that `Reason` does
/// not have.
pub type Answer = Result<Reply, (String, String)>;

/// Reads the msgpack bytes of a reply, as `decode_reply` reads its value.
/// The bytes of each row go into the answer as they are.
pub fn decode_reply_bytes(bytes: &[u8]) -> Result<(u64, Answer), String> {
    if value_len(bytes) != Some(bytes.len()) {
        return Err("a catalog reply that is not one msgpack value".to_owned());
    }
    let mut rest = bytes;
    let next = |rest: &mut &[u8]| {
        rmpv::decode::read_value(rest).map_err(|e| format!("a catalog reply: {e}"))
    };
    let Some(len) = map_len(&mut rest) else {
        return decode_reply(&next(&mut rest)?);
    };
    let mut items = Vec::new();
    let mut rows = None;
    for _ in 0..len {
        let key = next(&mut rest)?;
        let is_rows = rows.is_none() && key.as_str() == Some(ROWS);
        // Rows of another form than an array go to `decode_reply`.
        if is_rows && let Some(len) = array_len(&mut rest) {
            rows = Some(rows_of(&mut rest, len)?);
        } else {
            items.push((key, next(&mut rest)?));
        }
    }
    let (tid, mut answer) = decode_reply(&rmpv::Value::Map(items))?;
    if let Ok(reply) = &mut answer
        && reply.error.is_none()
    {
        reply.rows = rows;
    }
    Ok((tid, answer))
}

/// Reads `len` rows at the start of `bytes`, and moves `bytes` past them.
/// Each row is nil or the bytes of an array.
fn rows_of(bytes: &mut &[u8], len: usize) -> Result<Vec<Option<Vec<u8>>>, String> {
    let bad = || format!("a catalog reply with the key {ROWS:?} of another form");
    let mut rows = Vec::with_capacity(len.min(bytes.len()));
    for _ in 0..len {
        let end = value_len(bytes).ok_or_else(bad)?;
        let (row, rest) = bytes.split_at(end);
        rows.push(match row[0] {
            0xc0 => None,
            0x90..=0x9f | 0xdc | 0xdd => Some(row.to_vec()),
            _ => return Err(bad()),
        });
        *bytes = rest;
    }
    Ok(rows)
}

/// Reads the reply `value`, in the form that `encode_reply` gives: its tid
/// and its answer. A key that this version does not know is left out. A
/// reply of another form is an error: its text.
pub fn decode_reply(value: &rmpv::Value) -> Result<(u64, Answer), String> {
    use crate::text::clause::{TextError, TextErrorKind, rids_of_bin};
    use rmpv::Value;
    /// The value of the key `name`, as `read` gives it. A nil is no value.
    fn item<T>(
        items: &[(Value, Value)],
        name: &str,
        read: impl FnOnce(&Value) -> Option<T>,
    ) -> Result<Option<T>, String> {
        let bad = || format!("a catalog reply with the key {name:?} of another form");
        items
            .iter()
            .find(|(k, v)| k.as_str() == Some(name) && !v.is_nil())
            .map(|(_, v)| read(v).ok_or_else(bad))
            .transpose()
    }
    let Value::Map(items) = value else {
        return Err("a catalog reply of another form".to_owned());
    };
    let without = |name: &str| format!("a catalog reply without {name}");
    let text = |v: &Value| v.as_str().map(str::to_owned);
    let ints = |v: &Value| rids_of_bin(v.as_slice()?);
    let row = |v: &Value| match v {
        Value::Nil => Some(None),
        Value::Array(_) => {
            let mut bytes = Vec::new();
            rmpv::encode::write_value(&mut bytes, v).ok()?;
            Some(Some(bytes))
        }
        _ => None,
    };
    let path = |v: &Value| match v {
        Value::Nil => Some(None),
        v => text(v).map(Some),
    };
    let tid = item(items, "tid", |v| v.as_slice()?.try_into().ok())?;
    let tid = u64::from_be_bytes(tid.ok_or_else(|| without("tid"))?);
    let why = item(items, "why", text)?.unwrap_or_default();
    if let Some(reason) = item(items, "f", text)? {
        return Ok((tid, Err((reason, why))));
    }
    let kind = item(items, "e", |v| TextErrorKind::from_name(v.as_str()?))?;
    let reply = if let Some(kind) = kind {
        Reply {
            error: Some(TextError::new(kind, why)),
            ..Reply::default()
        }
    } else {
        Reply {
            rids: item(items, "r", ints)?.ok_or_else(|| without("r"))?,
            scores: item(items, "sc", ints)?,
            len: item(items, "n", Value::as_i64)?.ok_or_else(|| without("n"))?,
            actual: item(items, "a", Value::as_i64)?.ok_or_else(|| without("a"))?,
            rows: item(items, "rows", |v| v.as_array()?.iter().map(row).collect())?,
            paths: item(items, "paths", |v| v.as_array()?.iter().map(path).collect())?,
            passages: item(items, "ps", crate::vector::decode_passages)?,
            pending: item(items, "pd", Value::as_u64)?,
            vx: item(items, "vx", text)?,
            ..Reply::default()
        }
    };
    Ok((tid, Ok(reply)))
}
