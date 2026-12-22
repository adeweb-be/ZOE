//! The values and the plans of a test on a `CatalogModel`, and the check
//! against a fresh build.

use zoe_catalog::build::build;
use zoe_catalog::query::View;
use zoe_catalog::value::Val;
use zoe_catalog::{Clause, Fallback, Mirrors, Plan, Reason, Reply};
use zoe_core::Store;

/// The metadata columns of a model.
pub const COLUMNS: [&str; 2] = ["getId", "Title"];

/// The values of the index `portal_type` of a model.
pub const TYPES: [&str; 3] = ["Document", "Folder", "News Item"];

/// The str `text` as a value of an index.
pub fn s(text: &str) -> Val {
    Val::Str(text.into())
}

/// A clause on `index` for the rows of any key of `keys`.
pub fn clause(index: &str, keys: Vec<Val>) -> Clause {
    Clause {
        index: index.into(),
        keys,
        and: false,
        range: None,
        not: Vec::new(),
    }
}

/// A plan with no batch. Each sort is an index, and true for a reverse
/// sort.
pub fn plan_of(clauses: Vec<Clause>, sort: &[(&str, bool)], limit: Option<i64>) -> Plan {
    Plan {
        clauses,
        sort: sort
            .iter()
            .map(|(i, r)| ((*i).to_owned(), Some(*r)))
            .collect(),
        limit,
        b_start: 0,
        b_size: None,
    }
}

/// An answer without its trace, or the reason of the fallback.
pub fn strip(answer: Result<Reply, Fallback>) -> Result<Reply, Reason> {
    answer
        .map(|mut reply| {
            reply.trace = Default::default();
            reply
        })
        .map_err(|f| f.reason)
}

/// Checks each plan of `plans` at `tid` against a mirror built from scratch
/// at `tid`. The mirror refuses no plan.
pub fn check_like_fresh(
    store: &Store,
    mirrors: &Mirrors,
    catalog: u64,
    tid: u64,
    plans: &[Plan],
    what: &str,
) {
    let built = build(store, catalog, tid, 2, &|_| true).expect("a build");
    let over = Default::default();
    let view = View::new(&built.base, &over);
    for (i, plan) in plans.iter().enumerate() {
        let expected = strip(view.query(plan));
        let got = strip(mirrors.query(catalog, tid + 1, plan));
        assert_eq!(got, expected, "{what}: plan {i}");
        assert!(expected.is_ok(), "{what}: plan {i}: {expected:?}");
    }
}
