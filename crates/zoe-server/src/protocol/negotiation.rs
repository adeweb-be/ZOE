//! The negotiation of the ZOE extensions (F13).
//!
//! A ZOE client declares the extensions that it wants in the third
//! argument of `register`: a list of names. The server accepts the names
//! that it serves, once each, in the order of the declaration. It leaves
//! out the other names, and that is not an error. `get_info` gives the
//! accepted names back under the key `extensions`.
//!
//! A stock client calls `register` with two arguments. It declares
//! nothing, and its `get_info` has no `extensions` key, so it never sees an
//! extension. A declaration holds for its connection only. A call to a
//! method of an extension that the connection did not declare fails with
//! `ValueError`, and the connection stays open. Such a call without a
//! reply closes the connection.

use rmpv::Value;
use zoe_wire::extension::{
    CATALOG_QUERY, DERIVATIONS, KV, LOCK_INTENT, MARKS, OUTBOX, SEQUENCES, SERVER_WRITES, TEXT,
    TRACE_CONTEXT,
};

use super::method::Method;

/// The extensions that the server serves. The table of the methods
/// (`method::METHODS`) gives the methods that each one adds. `sequences`
/// adds `sequence_next(name)`, the next value of a sequence of the store
/// (F29). `lock_intent` adds `lock_intent(oids)` and `unlock_intent()`, the
/// early write-intent locks of the session (F7, ADR 0045). `kv` adds the
/// calls of the KV namespaces (F31, ADR 0043): three reads, and two writes
/// in the transaction of the connection. `trace_context` adds the trace
/// context of a call (N17): a call of the connection can have a fifth
/// element, a map with the W3C `traceparent` of the client.
/// `server_writes` lets the split merge write the new bucket of the other
/// side in the vote of the connection (ADR 0049): the client promises
/// that, when the reply of its `vote` lists an oid that its transaction
/// did not store, it ends the current entry of that oid in its cache, and
/// gives every Connection of its process one invalidation with every oid
/// of the commit before it publishes the tid. Neither adds a method.
/// `catalog_query` adds `catalog_query(catalog, tid, plan, overlay)`, a
/// query of the catalog mirror of the store (ADR 0059). `text` adds the
/// calls of the native text index (ADR 0060): `text_set`, `text_unindex`
/// and `text_clear` in the transaction, `text_query` and `text_info` on the
/// read pool. `derivations` adds the calls of the derivations of the
/// records (ADR 0064): `derivation_get` and `derivation_list` on the read
/// pool, `derivation_put`, `derivation_delete` and `derivation_drop` in the
/// lane `method::Lane::Write`, all outside the transaction of the
/// connection. `outbox` adds the calls of the transactional outbox (ADR
/// 0064): `outbox_put` in the transaction, `outbox_read` on the read pool,
/// and `outbox_subscribe`, `outbox_acknowledge` and `outbox_unsubscribe` in
/// the lane `method::Lane::Write`, outside the transaction. `marks` adds the
/// marks of the revisions that a pack keeps (ADR 0066, section 7):
/// `keepRevision` and `releaseRevision` in the transaction.
pub(crate) const SERVED: &[&str] = &[
    SEQUENCES,
    LOCK_INTENT,
    KV,
    TRACE_CONTEXT,
    SERVER_WRITES,
    CATALOG_QUERY,
    TEXT,
    DERIVATIONS,
    OUTBOX,
    MARKS,
];

/// Return the names of the declaration `value`, the third argument of
/// `register`. A value that is not a list of strings is an error.
pub(crate) fn declared(value: &Value) -> Result<Vec<&str>, String> {
    let Value::Array(items) = value else {
        return Err("the extensions of register are not a list".into());
    };
    items
        .iter()
        .map(|item| {
            item.as_str()
                .ok_or_else(|| format!("the extension {item} is not a str"))
        })
        .collect()
}

/// Return the names of `declared` that `served` holds, once each, in the
/// order of the declaration.
pub(crate) fn accept(declared: &[&str], served: &[&'static str]) -> Vec<&'static str> {
    let mut accepted = Vec::new();
    for name in declared {
        if let Some(&extension) = served.iter().find(|served| *served == name)
            && !accepted.contains(&extension)
        {
            accepted.push(extension);
        }
    }
    accepted
}

/// Return the error text of a call to `method` when the row of `method` in
/// `methods` names an extension that is not in `accepted`. A connection
/// that declared nothing has `accepted` none.
pub(crate) fn refused(
    method: &str,
    accepted: Option<&[&'static str]>,
    methods: &[Method],
) -> Option<String> {
    let extension = methods.iter().find(|m| m.name == method)?.extension?;
    let accepted = accepted.unwrap_or_default();
    (!accepted.contains(&extension)).then(|| {
        format!(
            "{method} needs the extension {extension}, and the connection did not declare it in register"
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::method::{Lane, METHODS, Op};

    const TEST_SERVED: &[&str] = &["first", "second"];

    /// The methods of the extensions of `TEST_SERVED`. The op and the lane
    /// do not matter here.
    const TEST_METHODS: &[Method] = &[
        Method::new("first_call", Op::Ping, Lane::Read).of("first"),
        Method::new("second_call", Op::Ping, Lane::Read).of("second"),
        Method::new("second_other_call", Op::Ping, Lane::Read).of("second"),
    ];

    fn names(items: &[&str]) -> Value {
        Value::Array(items.iter().map(|name| Value::from(*name)).collect())
    }

    #[test]
    fn a_declaration_is_a_list_of_strings() {
        assert_eq!(declared(&names(&[])).unwrap(), Vec::<&str>::new());
        assert_eq!(declared(&names(&["a", "b"])).unwrap(), ["a", "b"]);
        for bad in [
            Value::from("a"),
            Value::Nil,
            Value::Map(vec![]),
            Value::Array(vec![Value::from(7)]),
            Value::Array(vec![Value::from("a"), Value::Binary(b"b".to_vec())]),
        ] {
            assert!(declared(&bad).is_err(), "{bad:?} is a declaration");
        }
    }

    #[test]
    fn accept_keeps_the_served_names_once_in_the_order_of_the_declaration() {
        assert_eq!(
            accept(&["second", "unknown", "first", "second"], TEST_SERVED),
            ["second", "first"]
        );
        assert!(accept(&["unknown"], TEST_SERVED).is_empty());
        assert!(accept(&["first"], SERVED).is_empty());
        assert_eq!(accept(&["unknown", "sequences"], SERVED), ["sequences"]);
        assert_eq!(
            accept(&["trace_context", "sequences"], SERVED),
            ["trace_context", "sequences"]
        );
    }

    #[test]
    fn a_method_of_an_extension_needs_its_declaration() {
        assert!(refused("first_call", None, TEST_METHODS).is_some());
        assert!(refused("first_call", Some(&[]), TEST_METHODS).is_some());
        assert!(refused("first_call", Some(&["second"]), TEST_METHODS).is_some());
        assert!(refused("first_call", Some(&["first"]), TEST_METHODS).is_none());
        assert!(refused("second_other_call", Some(&["second"]), TEST_METHODS).is_none());
    }

    #[test]
    fn the_calls_of_the_namespaces_need_the_declaration_of_kv() {
        for method in ["kv_get", "kv_scan", "kv_generation", "kv_set", "kv_delete"] {
            assert!(refused(method, None, METHODS).is_some());
            assert!(refused(method, Some(&["sequences"]), METHODS).is_some());
            assert!(refused(method, Some(&["kv"]), METHODS).is_none());
        }
    }

    #[test]
    fn sequence_next_needs_the_declaration_of_sequences() {
        assert!(refused("sequence_next", None, METHODS).is_some());
        assert!(refused("sequence_next", Some(&[]), METHODS).is_some());
        assert!(refused("sequence_next", Some(&["sequences"]), METHODS).is_none());
    }

    #[test]
    fn a_method_of_no_extension_is_never_refused() {
        assert!(refused("loadBefore", None, TEST_METHODS).is_none());
        assert!(refused("first_call", None, METHODS).is_none());
    }
}
