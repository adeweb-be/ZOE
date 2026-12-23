//! The calls of the extension `derivations` (ADR 0064, section 9).
//!
//! Each call runs outside the transaction of the connection, also while a
//! transaction is open. `derivation_get` and `derivation_list` run on the
//! read pool. `derivation_put`, `derivation_delete` and `derivation_drop`
//! run on a thread of their own, one at a time for each storage
//! (`method::Lane::Write`): each is one backend write of the store, which
//! waits for the writer of the store. A write sends no invalidation.
//!
//! Oids and tids are 8 bytes, `kind` is a str, `name` and `value` are bin.
//! A name that is not UTF-8 fails with `ValueError`. A read-only
//! connection or store refuses the writes with `ReadOnlyError`.

use std::time::Duration;

use rmpv::Value;
use zoe_core::{Oid, Tid};
use zoe_wire::p64;

use super::Fault;
use super::args::{Args, bin_of, str_of, u64_of};
use super::session::Session;

impl Session {
    /// Return the value under `(oid, tid, kind, name)`, or nil:
    /// `derivation_get(oid, tid, kind, name)`.
    pub(super) fn derivation_get(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [oid, tid, kind, name] = args.exactly::<4>()?;
        let (oid, tid, kind, name) = (oid_of(oid)?, tid_of(tid)?, kind_of(kind)?, name_of(name)?);
        let value = match self.shows(tid) {
            true => self.store.derivation_get(oid, tid, kind, name)?,
            false => None,
        };
        let op = if value.is_some() { "hit" } else { "miss" };
        self.storage.metrics.count_derivation(kind, op);
        Ok(value.map_or(Value::Nil, Value::Binary))
    }

    /// Return the values of one oid and one kind, of all its records:
    /// `derivation_list(oid, kind)` gives `[[tid, name, length], ...]`,
    /// newest tid first, at most 1,000.
    pub(super) fn derivation_list(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [oid, kind] = args.exactly::<2>()?;
        let (oid, kind) = (oid_of(oid)?, kind_of(kind)?);
        let values = self.store.derivation_list(oid, kind)?;
        Ok(Value::Array(
            values
                .into_iter()
                .filter(|value| self.shows(value.tid))
                .map(|value| {
                    Value::Array(vec![
                        p64(value.tid.0),
                        Value::Binary(value.name.into_bytes()),
                        Value::from(value.length),
                    ])
                })
                .collect(),
        ))
    }

    /// Put a value: `derivation_put(oid, tid, kind, name, value, keep)`.
    /// `keep` is the retention of the kind in seconds, or nil. A record
    /// that the store does not hold, or holds as a deletion, fails with
    /// `ValueError`.
    pub(super) fn derivation_put(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [oid, tid, kind, name, value, keep] = args.exactly::<6>()?;
        let (oid, tid, kind, name) = (oid_of(oid)?, tid_of(tid)?, kind_of(kind)?, name_of(name)?);
        let (value, keep) = (bin_of(value, "value")?, keep_of(keep)?);
        if self.read_only() {
            return Err(Fault::read_only());
        }
        self.store
            .derivation_put(oid, tid, kind, name, value, keep)?;
        self.storage.metrics.count_derivation(kind, "put");
        Ok(Value::Nil)
    }

    /// Remove a value: `derivation_delete(oid, tid, kind, name)`.
    pub(super) fn derivation_delete(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [oid, tid, kind, name] = args.exactly::<4>()?;
        let (oid, tid, kind, name) = (oid_of(oid)?, tid_of(tid)?, kind_of(kind)?, name_of(name)?);
        if self.read_only() {
            return Err(Fault::read_only());
        }
        self.store.derivation_delete(oid, tid, kind, name)?;
        Ok(Value::Nil)
    }

    /// Remove at most `limit` values of a kind in the whole store:
    /// `derivation_drop(kind, limit)` gives the number that it removed.
    pub(super) fn derivation_drop(&self, args: Args<'_>) -> Result<Value, Fault> {
        let [kind, limit] = args.exactly::<2>()?;
        let (kind, limit) = (kind_of(kind)?, limit_of(limit)?);
        if self.read_only() {
            return Err(Fault::read_only());
        }
        Ok(Value::from(self.store.derivation_drop(kind, limit)?))
    }
}

/// An oid: 8 bytes.
fn oid_of(value: &Value) -> Result<Oid, Fault> {
    u64_of(value).map(Oid)
}

/// A tid: 8 bytes.
fn tid_of(value: &Value) -> Result<Tid, Fault> {
    u64_of(value).map(Tid)
}

/// A kind: a str.
fn kind_of(value: &Value) -> Result<&str, Fault> {
    str_of(value, "kind of a derivation")
}

/// A name: bin, the UTF-8 bytes of the text.
fn name_of(value: &Value) -> Result<&str, Fault> {
    std::str::from_utf8(bin_of(value, "name of a derivation")?)
        .map_err(|_| Fault::value_error("the name of a derivation is not UTF-8"))
}

/// The retention of a put: an int of seconds, 0 or more, or nil for none.
fn keep_of(value: &Value) -> Result<Option<Duration>, Fault> {
    match value {
        Value::Nil => Ok(None),
        Value::Integer(n) => n
            .as_u64()
            .map(|seconds| Some(Duration::from_secs(seconds)))
            .ok_or_else(|| Fault::value_error("the retention of a derivation is negative")),
        _ => Err(Fault::type_error(
            "the retention of a derivation is not an int or None",
        )),
    }
}

/// The limit of a drop: an int, 0 or more.
fn limit_of(value: &Value) -> Result<usize, Fault> {
    match value {
        Value::Integer(n) => n
            .as_u64()
            .map(|limit| usize::try_from(limit).unwrap_or(usize::MAX))
            .ok_or_else(|| Fault::value_error("the limit of a drop is negative")),
        _ => Err(Fault::type_error("the limit of a drop is not an int")),
    }
}
