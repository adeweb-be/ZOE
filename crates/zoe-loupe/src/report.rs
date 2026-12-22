//! The writes-on-GET report (F32): the records that the transactions of
//! GET and HEAD requests wrote, by class.
//!
//! `zoe.plone` marks the transaction of each request with the key
//! `zoe.request_method` of its extension. The report counts the records of
//! each transaction whose mark is the str `GET` or `HEAD`, in any case, by
//! the class of the class pickle of the record. So it counts what the
//! metric `zoe_writes_on_get_total` of `zoe serve` counts. A deletion and a
//! record whose class pickle does not decode, or names no class, count
//! nothing. A transaction that writes only namespaces or text deltas has
//! no record, so it counts as a transaction with no record.
//!
//! The report of a range reads the transactions with the iterator of the
//! source, through [`Requests`]: a store folder and a server give the same
//! report for the same range. The live tail counts the same from the
//! messages of the feed ([`Tail::report`](crate::Tail::report)), and a mark
//! that is bytes too: the feed gives bytes as a JSON string.
//!
//! A transaction whose extension the source cannot read counts as a
//! transaction without the mark, in [`WritesOnGet::unread`]. The two
//! sources do not read the same extensions. `zoe serve` cannot give an
//! extension that msgpack cannot carry, such as an int of more than 64
//! bits: `iterator_next` fails with `ValueError` for it, and the feed gives
//! the extension as `null`. A folder decodes such an extension with
//! zoe-pickle, and counts its mark. So for a store with such extensions,
//! the report of a server can count fewer transactions than the report of
//! the folder. The metric counts the commits through the server only,
//! whose extensions come as msgpack maps, so it never meets one.
//!
//! The report holds no pickle bytes: the class, the oid, the tid, the
//! user, the description and the method only.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use serde::Serialize;
use zoe_core::{Oid, Tid};
use zoe_pickle::{Node, decode_class_key};

use crate::ids::{serialize_oids, serialize_tid};
use crate::model::note;
use crate::source::{Commit, Source};
use crate::space::{Progress, Walk};
use crate::state::dict_entries;
use crate::text::text;
use crate::{Error, Folder, Result};

/// The key of the transaction extension that names the method of the
/// request of the transaction. `zoe.plone` sets it.
pub const REQUEST_METHOD: &str = "zoe.request_method";

/// The most transactions that each class of a report lists, newest first.
pub const NEWEST: usize = 20;

/// The most oids of one class that each transaction of a report lists.
pub const OID_LIMIT: usize = 100;

/// Tell if `method`, the mark of a transaction, is a GET or a HEAD
/// request, in any case, as the metric of `zoe serve` reads it.
pub fn is_get(method: &str) -> bool {
    method.eq_ignore_ascii_case("GET") || method.eq_ignore_ascii_case("HEAD")
}

/// The report of the writes on GET over a range of tids.
///
/// In JSON, the tids and the oids are ZODB-form strings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WritesOnGet {
    /// The first tid of the range.
    #[serde(serialize_with = "serialize_tid")]
    pub from: Tid,
    /// The last tid of the range, included.
    #[serde(serialize_with = "serialize_tid")]
    pub to: Tid,
    /// The transactions of GET and HEAD requests in the range, also those
    /// that wrote no record.
    pub transactions: u64,
    /// The records that the report counts.
    pub records: u64,
    /// The transactions in the range whose extension the source could not
    /// read. They count as transactions without the mark.
    pub unread: u64,
    /// The records of each class.
    pub by_class: BTreeMap<String, ClassWrites>,
}

/// The records of one class that the transactions of GET and HEAD
/// requests wrote.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ClassWrites {
    /// The records of the class.
    pub count: u64,
    /// The newest transactions that wrote records of the class, newest
    /// first: at most [`NEWEST`].
    pub newest: Vec<Write>,
}

/// One transaction of a GET or a HEAD request, and the records of one
/// class that it wrote.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Write {
    /// The tid of the transaction.
    #[serde(serialize_with = "serialize_tid")]
    pub tid: Tid,
    /// The user of the transaction, as [`note`] gives it.
    pub user: String,
    /// The description of the transaction, as [`note`] gives it.
    pub description: String,
    /// The method of the request, as the mark gives it.
    pub method: String,
    /// The records of the class that the transaction wrote.
    pub count: u64,
    /// The oids of these records, in oid order: at most [`OID_LIMIT`].
    #[serde(serialize_with = "serialize_oids")]
    pub oids: Vec<Oid>,
}

impl WritesOnGet {
    /// Return an empty report of the range from `from` to `to`.
    pub(crate) fn new(from: Tid, to: Tid) -> Self {
        WritesOnGet {
            from,
            to,
            transactions: 0,
            records: 0,
            unread: 0,
            by_class: BTreeMap::new(),
        }
    }

    /// Add the transaction `tid` of a GET or a HEAD request, after each
    /// transaction that the report holds. `records` gives the oid of each
    /// record in oid order, with its class, or `None` for a record that
    /// counts nothing.
    pub(crate) fn add(
        &mut self,
        tid: Tid,
        user: &str,
        description: &str,
        method: &str,
        records: impl IntoIterator<Item = (Oid, Option<String>)>,
    ) {
        self.transactions += 1;
        let mut classes: BTreeMap<String, (u64, Vec<Oid>)> = BTreeMap::new();
        for (oid, class) in records {
            let Some(class) = class else {
                continue;
            };
            let (count, oids) = classes.entry(class).or_default();
            *count += 1;
            if oids.len() < OID_LIMIT {
                oids.push(oid);
            }
        }
        for (class, (count, oids)) in classes {
            self.records += count;
            let writes = self.by_class.entry(class).or_default();
            writes.count += count;
            writes.newest.insert(
                0,
                Write {
                    tid,
                    user: user.to_owned(),
                    description: description.to_owned(),
                    method: method.to_owned(),
                    count,
                    oids,
                },
            );
            writes.newest.truncate(NEWEST);
        }
    }
}

/// One transaction of a range, as [`Requests::requests`] gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestRow {
    /// The tid of the transaction.
    pub tid: Tid,
    /// The method of the request: the str value of the key
    /// [`REQUEST_METHOD`] of the extension. `None` without the key, or
    /// with a value that is not a str.
    pub method: Option<String>,
    /// The transaction with its records, when the method is a GET or a
    /// HEAD request. `None` otherwise: the source does not read the
    /// records then.
    pub commit: Option<Commit>,
    /// True when the source could not read the extension of the
    /// transaction. The row then has no method.
    pub unread: bool,
}

/// The transactions of a source, each with the method of its request.
pub type RequestRows<'a> = Box<dyn Iterator<Item = Result<RequestRow>> + 'a>;

/// A source whose transactions give the method of their request: a store
/// folder and a server. The report of the writes on GET reads through it.
pub trait Requests: Source {
    /// Return the transactions from `start` to `stop`, both included, in
    /// tid order. Each gives the method of its request, and its records
    /// when the method is a GET or a HEAD request. This is `iterator` of
    /// ZODB.
    fn requests(&self, start: Tid, stop: Tid) -> Result<RequestRows<'_>>;
}

impl dyn Requests + '_ {
    /// Return the report of the writes on GET of the transactions from
    /// `from` to `to`, both included.
    pub fn writes_on_get(&self, from: Tid, to: Tid) -> Result<WritesOnGet> {
        self.writes_on_get_with(from, to, |_| ControlFlow::Continue(()))
    }

    /// Return the report as [`writes_on_get`](Self::writes_on_get) does.
    /// Call `progress` after each transaction that the call reads. When it
    /// gives `Break`, the call stops with `Stopped`.
    pub fn writes_on_get_with(
        &self,
        from: Tid,
        to: Tid,
        mut progress: impl FnMut(Progress) -> ControlFlow<()>,
    ) -> Result<WritesOnGet> {
        let mut report = WritesOnGet::new(from, to);
        if from > to {
            return Ok(report);
        }
        for (at, row) in self.requests(from, to)?.enumerate() {
            let row = row?;
            if row.unread {
                report.unread += 1;
            }
            if let (Some(method), Some(commit)) = (row.method, row.commit) {
                let classes = commit.records.iter().map(|record| {
                    let class = record
                        .data
                        .as_deref()
                        .and_then(|data| decode_class_key(data).ok().flatten());
                    (record.oid, class)
                });
                report.add(
                    commit.tid,
                    &note(&commit.user),
                    &note(&commit.description),
                    &method,
                    classes,
                );
            }
            if progress(Progress {
                walk: Walk::Transactions,
                done: at as u64 + 1,
            })
            .is_break()
            {
                return Err(Error::Stopped);
            }
        }
        Ok(report)
    }
}

impl Requests for Folder {
    fn requests(&self, start: Tid, stop: Tid) -> Result<RequestRows<'_>> {
        let transactions = self.store().iterator(Some(start), Some(stop))?;
        Ok(Box::new(transactions.map(|txn| {
            let txn = txn?;
            let (method, unread) = match request_method(&txn.extension) {
                Ok(method) => (method, false),
                Err(_) => (None, true),
            };
            let commit = method.as_deref().is_some_and(is_get).then_some(Commit {
                tid: txn.tid,
                user: txn.user,
                description: txn.description,
                records: txn.records,
            });
            Ok(RequestRow {
                tid: txn.tid,
                method,
                commit,
                unread,
            })
        })))
    }
}

/// The class pickle that [`request_method`] puts before an extension, so
/// that the decoder of records reads the extension as a state.
const NO_CLASS: &[u8] = b"\x80\x03N.";

/// Return the method of the request of the extension pickle `extension`:
/// the value of its key [`REQUEST_METHOD`] when it is a str. A Python 2
/// `str` of ASCII bytes counts as a str, as the server reads it. Empty
/// bytes and a value of another type give `None`. Fail when the pickle
/// does not decode.
pub(crate) fn request_method(
    extension: &[u8],
) -> std::result::Result<Option<String>, zoe_pickle::Error> {
    if extension.is_empty() {
        return Ok(None);
    }
    let tree = zoe_pickle::decode_record(&[NO_CLASS, extension].concat())?;
    let resolver = tree.resolver();
    let Some(state) = resolver.resolve(tree.state()) else {
        return Ok(None);
    };
    let found = dict_entries(state)
        .into_iter()
        .rev()
        .find(|(key, _)| text(&resolver, key).as_deref() == Some(REQUEST_METHOD));
    let Some((_, value)) = found else {
        return Ok(None);
    };
    let Some(method) = text(&resolver, value) else {
        return Ok(None);
    };
    Ok(match resolver.resolve(value) {
        Some(Node::ByteString(_)) if !method.is_ascii() => None,
        Some(_) => Some(method),
        None => None,
    })
}

#[cfg(test)]
mod tests {
    use zoe_core::Store;

    use super::*;
    use crate::fresh_dir;

    /// The extension pickle of `{"zoe.request_method": method}`, in
    /// protocol 3, with the method as a str.
    fn marked(method: &str) -> Vec<u8> {
        let mut pickle = b"\x80\x03}q\x00X\x12\x00\x00\x00zoe.request_methodq\x01X".to_vec();
        pickle.extend_from_slice(&(method.len() as u32).to_le_bytes());
        pickle.extend_from_slice(method.as_bytes());
        pickle.extend_from_slice(b"q\x02s.");
        pickle
    }

    #[test]
    fn the_method_comes_from_the_str_of_the_mark() {
        let method = |extension: &[u8]| request_method(extension).unwrap();
        assert_eq!(method(&marked("GET")).as_deref(), Some("GET"));
        assert_eq!(method(&marked("head")).as_deref(), Some("head"));
        assert_eq!(method(b""), None);
        assert!(request_method(b"not a pickle").is_err());
        // The bytes `b"GET"` are not a str.
        let bytes = b"\x80\x03}q\x00X\x12\x00\x00\x00zoe.request_methodq\x01C\x03GETq\x02s.";
        assert_eq!(method(bytes), None);
        // A Python 2 `str` of ASCII bytes is a str.
        let ascii = b"\x80\x02}q\x00U\x12zoe.request_methodq\x01U\x03GETq\x02s.";
        assert_eq!(method(ascii).as_deref(), Some("GET"));
        // Another key gives no method.
        let other = b"\x80\x03}q\x00X\x04\x00\x00\x00toolq\x01X\x03\x00\x00\x00GETq\x02s.";
        assert_eq!(method(other), None);
    }

    #[test]
    fn a_get_or_a_head_in_any_case_is_a_get() {
        for method in ["GET", "get", "HEAD", "Head"] {
            assert!(is_get(method), "{method}");
        }
        for method in ["POST", "PUT", "", "GETS"] {
            assert!(!is_get(method), "{method}");
        }
    }

    #[test]
    fn a_report_lists_the_newest_transactions_of_each_class_first() {
        let mut report = WritesOnGet::new(Tid(1), Tid(9));
        let mapping = || Some("persistent.mapping.PersistentMapping".to_owned());
        report.add(
            Tid(2),
            "u",
            "d",
            "GET",
            [(Oid(1), mapping()), (Oid(2), None)],
        );
        report.add(Tid(3), "u", "d", "HEAD", [(Oid(3), mapping())]);
        report.add(Tid(4), "u", "d", "GET", []);
        assert_eq!((report.transactions, report.records), (3, 2));
        let writes = &report.by_class["persistent.mapping.PersistentMapping"];
        assert_eq!(writes.count, 2);
        let tids: Vec<Tid> = writes.newest.iter().map(|write| write.tid).collect();
        assert_eq!(tids, [Tid(3), Tid(2)]);
        assert_eq!(writes.newest[1].oids, [Oid(1)]);
        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(json["from"], "0x01");
        assert_eq!(
            json["by_class"]["persistent.mapping.PersistentMapping"]["newest"][0]["oids"],
            serde_json::json!(["0x03"])
        );
    }

    #[test]
    fn a_class_lists_at_most_its_newest_transactions_and_oids() {
        let mut report = WritesOnGet::new(Tid(1), Tid(u64::MAX));
        let class = || Some("m.C".to_owned());
        for tid in 0..(NEWEST as u64 + 5) {
            let records = (0..(OID_LIMIT as u64 + 1)).map(|oid| (Oid(oid), class()));
            report.add(Tid(tid + 10), "", "", "GET", records);
        }
        let writes = &report.by_class["m.C"];
        assert_eq!(writes.count, (NEWEST as u64 + 5) * (OID_LIMIT as u64 + 1));
        assert_eq!(writes.newest.len(), NEWEST);
        assert_eq!(writes.newest[0].tid, Tid(NEWEST as u64 + 14));
        assert_eq!(writes.newest[0].count, OID_LIMIT as u64 + 1);
        assert_eq!(writes.newest[0].oids.len(), OID_LIMIT);
    }

    #[test]
    fn the_report_of_a_folder_counts_the_records_of_get_and_head_transactions() {
        let dir = fresh_dir("report");
        let record = b"\x80\x03cm\nC\nq\x00.\x80\x03K\x07.";
        {
            let store = Store::open(&dir).unwrap();
            // Each commit: its tid, its extension and its record.
            type Row<'a> = (u64, Vec<u8>, Option<&'a [u8]>);
            let commits: [Row<'_>; 5] = [
                (0x10, marked("GET"), Some(record)),
                (0x20, marked("POST"), Some(record)),
                (0x30, Vec::new(), Some(record)),
                (0x40, marked("HEAD"), None),
                (0x50, b"not a pickle".to_vec(), Some(record)),
            ];
            for (tid, extension, data) in commits {
                let mut txn = store
                    .tpc_begin_restore(Tid(tid), b"user", b"description", &extension)
                    .unwrap();
                txn.restore(Oid(1), data).unwrap();
                txn.vote().unwrap();
                txn.finish().unwrap();
            }
        }
        let folder = Folder::open(&dir).unwrap();
        let source: &dyn Requests = &folder;
        let report = source.writes_on_get(Tid(0x10), Tid(0x40)).unwrap();
        assert_eq!((report.transactions, report.records), (2, 1));
        assert_eq!(report.unread, 0);
        let unread = source.writes_on_get(Tid(0x10), Tid(0x50)).unwrap();
        assert_eq!((unread.transactions, unread.unread), (2, 1));
        assert_eq!(report.by_class["m.C"].newest[0].tid, Tid(0x10));
        assert_eq!(report.by_class["m.C"].newest[0].user, "user");

        let rows: Vec<RequestRow> = source
            .requests(Tid(0x10), Tid(0x40))
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        let methods: Vec<Option<&str>> = rows.iter().map(|row| row.method.as_deref()).collect();
        assert_eq!(methods, [Some("GET"), Some("POST"), None, Some("HEAD")]);
        assert!(rows[1].commit.is_none() && rows[2].commit.is_none());

        let mut steps = 0;
        let stopped = source.writes_on_get_with(Tid(0), Tid(0x40), |_| {
            steps += 1;
            if steps == 2 {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        assert!(matches!(stopped, Err(Error::Stopped)));
        assert_eq!(
            source
                .writes_on_get(Tid(0x40), Tid(0x10))
                .unwrap()
                .transactions,
            0
        );
    }
}
