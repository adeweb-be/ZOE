//! `verify`: check a store without Python.
//!
//! The check walks every record key of the store in key order. It reads
//! each record, deletions too, and the blob record of each key, so each
//! frame passes its checksum or gives a finding. It reads and hashes each
//! blob file. It reads each transaction row, each sequence row, each row
//! of the KV namespaces (`Store::verify_kv`), each text delta
//! (`Store::verify_text`), each row of the vectors
//! (`Store::verify_vectors`), each part of each derivation
//! (`Store::verify_derivations`), each message and each consumer of the
//! outbox (`Store::verify_outbox`), each mark and each kept revision
//! (`Store::verify_marks`), and each row of the retention windows
//! (`Store::verify_windows`). Of each oid, the newest record is the
//! current record. A current record gives
//! its class, from the class pickle alone, and its persistent references,
//! from `zoe_pickle::persistent_ids`. No unpickler runs.
//!
//! A reference is dangling when it names an oid without a current record.
//! A store error is a finding, never a failure of the call.
//!
//! The walk counts the oids that have at least one record, deletions
//! included. The store keeps this count in `object_count`, and a count
//! that differs is a finding. A store without a count gives no finding.
//!
//! On a fork (ADR 0063), the store reads the base as of the fork tid
//! through the overlay. So the walk checks the frames of the overlay and
//! the frames of the base that the fork reads, and a reference of the
//! overlay to an object of the base does not dangle. The report gives the
//! fork rows: the base, the fork tid and the branch id of the overlay.
//!
//! A damaged write-ahead log fails the open of the tools with `CorruptTxn`
//! (ADR 0056). `zoe verify` then reports the damage as the finding `log`
//! ([`LogProblem`]), opens the tables alone with
//! `Store::open_read_only_tables`, and checks them.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::path::Path;

use serde_json::{Value, json};
use zoe_core::{
    Consumer, ForkInfo, Held, KindTotals, Oid, PackReport, PackWindow, Store, StoredFormat, Tid,
    VectorTotals, ZoeError,
};
use zoe_pickle::{decode_class_key, persistent_ids};

use crate::walk::OidVersions;

/// A frame or a row that does not read: a record, a blob record, or a row
/// of another key space of the store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameProblem {
    /// The oid of the record, of the blob record, of the derivation, of the
    /// mark or of the kept revision. A row of another key space has none.
    pub oid: Option<Oid>,
    /// The tid of the frame, when the store gives it. For a retention
    /// window, it is the tid of the pack. A sequence row and a row of a
    /// namespace have none.
    pub tid: Option<Tid>,
    /// What is wrong. For a sequence row, the text names the sequence. For
    /// a row of a namespace, it names the flavour, the namespace and the
    /// xxh3-64 hash of the key, never the key. For a text delta, it names
    /// the catalog, the index, the rid and the tid, never the text.
    pub error: String,
}

/// A blob file that does not match its blob record, or that is missing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobProblem {
    /// The oid of the blob.
    pub oid: Oid,
    /// The tid of the blob.
    pub tid: Tid,
    /// What is wrong.
    pub error: String,
}

/// A persistent reference of a current record to an oid without a current
/// record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Dangling {
    /// The oid of the record that holds the reference.
    pub oid: Oid,
    /// The tid of that record.
    pub tid: Tid,
    /// The oid that the reference names.
    pub missing: Oid,
}

/// A current record whose references zoe-pickle cannot read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PickleProblem {
    /// The oid of the record.
    pub oid: Oid,
    /// The tid of the record.
    pub tid: Tid,
    /// What is wrong.
    pub error: String,
}

/// An object count that differs from the oids of the records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CountProblem {
    /// The `object_count` that the store keeps.
    pub stored: u64,
    /// The oids that have at least one record, a deletion included.
    pub counted: u64,
}

/// A write-ahead log that the open of the tools refused: the log hides a
/// commit, or its chain of entries breaks (ADR 0056).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogProblem {
    /// The tid that the error names: a commit that the log cannot give.
    pub tid: Tid,
    /// The text of the error.
    pub error: String,
}

impl LogProblem {
    /// Return the finding of `error`, the error of a read-only open of a
    /// store, when it tells of a damaged log: `CorruptTxn`. An open reads
    /// no transaction row, so only the log gives this error there. Return
    /// `None` for another error.
    pub fn of(error: &ZoeError) -> Option<Self> {
        match error {
            ZoeError::CorruptTxn { tid } => Some(Self {
                tid: *tid,
                error: error.to_string(),
            }),
            _ => None,
        }
    }
}

/// The findings and the counts of `verify`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Verification {
    /// The transaction rows that read.
    pub transactions: u64,
    /// The sequence rows that read.
    pub sequences: u64,
    /// The keys of the ephemeral namespaces, expired keys included.
    pub ephemeral_keys: u64,
    /// The keys of the durable namespaces, without the generation rows.
    pub durable_keys: u64,
    /// The expired ephemeral keys that wait for a sweep step.
    pub expired_keys: u64,
    /// The text deltas, unindexes included.
    pub text_deltas: u64,
    /// The clear deltas.
    pub clear_deltas: u64,
    /// The vectors that read whole and have their delta, by catalog and
    /// model: the texts, the passages, the bytes, the dimension and the
    /// encodings (ADR 0071, section 9).
    pub vectors: BTreeMap<(Oid, String), VectorTotals>,
    /// The derivations that read whole and have their record, by kind:
    /// their number and their bytes.
    pub derivations: BTreeMap<String, KindTotals>,
    /// The messages of the outbox that read whole, by topic.
    pub messages: BTreeMap<String, u64>,
    /// The consumers of the outbox whose rows read whole, in key order.
    pub consumers: Vec<Consumer>,
    /// The messages that a live consumer of their topic did not pass.
    pub pending: u64,
    /// The marks that read whole.
    pub marks: u64,
    /// The kept revisions that read whole.
    pub kept: u64,
    /// The bytes of the rows of these kept revisions.
    pub kept_bytes: u64,
    /// The retention windows of the store, in the order of their pack
    /// tids (ADR 0066). No read of the walk sees their rows.
    pub windows: Vec<PackWindow>,
    /// The record keys, deletions too.
    pub records: u64,
    /// The oids with a current record.
    pub objects: u64,
    /// The blob records.
    pub blobs: u64,
    /// The `object_count` that the store keeps. A store without a count
    /// gives `None`: that is no finding.
    pub object_count: Option<u64>,
    /// The object count when it differs from the oids of the records. The
    /// check runs only when the walk read every record key.
    pub count: Option<CountProblem>,
    /// The frames that do not read.
    pub checksums: Vec<FrameProblem>,
    /// The blob files that do not match their blob records.
    pub blob_files: Vec<BlobProblem>,
    /// The dangling references, in the order of the oid, then of the
    /// missing oid. A pair comes once.
    pub references: Vec<Dangling>,
    /// The current records that zoe-pickle cannot read.
    pub pickles: Vec<PickleProblem>,
    /// The class of each current record, `module.name`, with its count.
    /// A class pickle that names no class gives
    /// [`PackReport::UNKNOWN_CLASS`].
    pub classes: BTreeMap<String, u64>,
    /// The classes of `classes` that the list of known classes does not
    /// name. It is empty when `verify` gets no list.
    pub unknown_classes: Vec<String>,
    /// The damage of the write-ahead log, when the open of the tools
    /// refused the store and the check read the tables alone. `verify`
    /// does not set it: the caller that opened the store does.
    pub log: Option<LogProblem>,
    /// The format of the store: its name, and the declarations of `ZOE
    /// format 5` and `ZOE format 6` that it holds (ADR 0067, ADR 0071). An
    /// open refuses a store with a declaration whose mechanism the build
    /// does not have, so the list holds only declarations of mechanisms
    /// that the build has. A store whose format does not read gives
    /// `None`: that is no finding, because the open read it.
    pub format: Option<StoredFormat>,
    /// The fork rows of a store that is a fork (ADR 0063): the base, the
    /// fork tid and the branch id of the overlay. A store that is not a
    /// fork gives `None`.
    pub fork: Option<ForkInfo>,
}

/// The form of the oids and the tids in the JSON of a report.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdForm {
    /// A number, as `zoe verify --format json` gives it.
    Number,
    /// A string in ZODB form, such as `0x01`, as `zoe mcp` gives it.
    Zodb,
}

impl Verification {
    /// Return the number of findings.
    pub fn problems(&self) -> usize {
        self.checksums.len()
            + self.blob_files.len()
            + self.references.len()
            + self.pickles.len()
            + self.unknown_classes.len()
            + usize::from(self.count.is_some())
            + usize::from(self.log.is_some())
    }

    /// Return the findings as one JSON object: the lists `checksums`,
    /// `blobs`, `references` and `pickles`, each with its first `limit`
    /// findings, then `classes`, `unknown_classes`, `log`, the damage of
    /// the write-ahead log or null, and `format`, the format of the store
    /// or null: `{"name", "held": [{"name", "kind", "mechanism"}]}`, where
    /// `kind` is `row`, `marker` or `table`, and `fork`, the fork rows or
    /// null: `{"base", "tid", "branch", "base_blob_dir"}`. The oids and the
    /// tids have the form `ids`. The caller adds its other keys.
    pub fn to_json(&self, ids: IdForm, limit: usize) -> Value {
        let oid = |oid: Oid| match ids {
            IdForm::Number => json!(oid.0),
            IdForm::Zodb => json!(oid.repr()),
        };
        let tid = |tid: Tid| match ids {
            IdForm::Number => json!(tid.0),
            IdForm::Zodb => json!(tid.repr()),
        };
        fn first<T>(items: &[T], limit: usize, json: impl Fn(&T) -> Value) -> Vec<Value> {
            items.iter().take(limit).map(json).collect()
        }
        let checksums = first(
            &self.checksums,
            limit,
            |p| json!({"oid": p.oid.map(oid), "tid": p.tid.map(tid), "error": p.error}),
        );
        let blobs = first(
            &self.blob_files,
            limit,
            |p| json!({"oid": oid(p.oid), "tid": tid(p.tid), "error": p.error}),
        );
        let references = first(
            &self.references,
            limit,
            |d| json!({"oid": oid(d.oid), "tid": tid(d.tid), "missing": oid(d.missing)}),
        );
        let pickles = first(
            &self.pickles,
            limit,
            |p| json!({"oid": oid(p.oid), "tid": tid(p.tid), "error": p.error}),
        );
        let log = self
            .log
            .as_ref()
            .map(|p| json!({"tid": tid(p.tid), "error": p.error}));
        let format = self.format.as_ref().map(|format| {
            let held: Vec<Value> = format
                .held
                .iter()
                .map(|declared| {
                    let kind = match declared.held {
                        Held::Row => "row",
                        Held::Marker => "marker",
                        Held::Table => "table",
                    };
                    json!({
                        "name": declared.name,
                        "kind": kind,
                        "mechanism": declared.mechanism.name(),
                    })
                })
                .collect();
            json!({"name": format.name, "held": held})
        });
        let fork = self.fork.as_ref().map(|fork| {
            json!({
                "base": fork.base.to_string_lossy(),
                "tid": tid(fork.tid),
                "branch": fork.branch,
                "base_blob_dir": fork.base_blob_dir.as_ref().map(|dir| dir.to_string_lossy()),
            })
        });
        json!({
            "checksums": checksums,
            "blobs": blobs,
            "references": references,
            "pickles": pickles,
            "classes": self.classes,
            "unknown_classes": self.unknown_classes,
            "log": log,
            "format": format,
            "fork": fork,
        })
    }
}

/// Return the message of a store with blob records whose blob directory
/// `blobs` has no layout file, for a tool that takes `--blob-dir`. The
/// blob directory of the store is elsewhere.
pub fn missing_blob_dir(blobs: &Path) -> String {
    format!(
        "the store has blobs, but the blob directory {} has no layout file: \
         give the blob directory of the store with --blob-dir (ZOE_BLOB_DIR)",
        blobs.display()
    )
}

/// Return the message of a store whose blob directory `blobs` is the one of
/// another store, for a tool that takes `--blob-dir`.
pub fn foreign_blob_dir(blobs: &Path) -> String {
    format!(
        "the blob directory {} is the one of another store: \
         give the blob directory of the store with --blob-dir (ZOE_BLOB_DIR). \
         When this directory is the one of the store, remove the file .identity in it: \
         the next open for writes writes it again",
        blobs.display()
    )
}

/// Check `store`. `known` lists the classes that the application provides,
/// as `module.name`. A class of the store that it does not name is a
/// finding.
///
/// For an exact report, no writer changes the store during the call. A
/// read-only open makes sure of this.
pub fn verify(store: &Store, known: Option<&BTreeSet<String>>) -> Verification {
    let mut go_on = |_: &Verification| ControlFlow::Continue(());
    match verify_with(store, known, &mut go_on) {
        Some(report) => report,
        None => unreachable!("the progress function never stops the check"),
    }
}

/// Check `store` as `verify` does, and call `progress` with the report so
/// far after each transaction row and after the records of each oid. When
/// `progress` gives `Break`, the check stops there and gives `None`.
pub fn verify_with(
    store: &Store,
    known: Option<&BTreeSet<String>>,
    progress: &mut dyn FnMut(&Verification) -> ControlFlow<()>,
) -> Option<Verification> {
    let mut report = Verification {
        format: store.stored_format().ok().flatten(),
        fork: store.fork_info().cloned(),
        ..Verification::default()
    };
    if rows(store, &mut report, progress).is_break() {
        return None;
    }
    sequences(store, &mut report);
    namespaces(store, &mut report);
    text_deltas(store, &mut report);
    vectors(store, &mut report);
    derivations(store, &mut report);
    outbox(store, &mut report);
    marks(store, &mut report);
    windows(store, &mut report);
    let mut walk = Walk::default();
    if records(store, &mut report, &mut walk, progress).is_break() {
        return None;
    }
    report.object_count = store.object_count();
    if let (Some(stored), Some(counted)) = (report.object_count, walk.oids)
        && stored != counted
    {
        report.count = Some(CountProblem { stored, counted });
    }
    dangling(store, &mut report, walk);
    if let Some(known) = known {
        report.unknown_classes = report
            .classes
            .keys()
            .filter(|class| !known.contains(*class))
            .cloned()
            .collect();
    }
    Some(report)
}

/// Read every transaction row. Call `progress` after each row, and stop
/// when it gives `Break`.
fn rows(
    store: &Store,
    report: &mut Verification,
    progress: &mut dyn FnMut(&Verification) -> ControlFlow<()>,
) -> ControlFlow<()> {
    for row in store.txn_rows() {
        match row {
            Ok(_) => report.transactions += 1,
            Err(error) => {
                let tid = match error {
                    ZoeError::CorruptTxn { tid } => Some(tid),
                    _ => None,
                };
                report.checksums.push(FrameProblem {
                    oid: None,
                    tid,
                    error: error.to_string(),
                });
            }
        }
        progress(report)?;
    }
    ControlFlow::Continue(())
}

/// Read every sequence row.
fn sequences(store: &Store, report: &mut Verification) {
    let names = match store.sequence_names() {
        Ok(names) => names,
        Err(error) => {
            report.checksums.push(frame_problem(None, error));
            return;
        }
    };
    for name in names {
        let error = match store.sequence_end(&name) {
            Ok(Some(_)) => {
                report.sequences += 1;
                continue;
            }
            // The list names the row, so a read that does not find it
            // shows a damaged store.
            Ok(None) => format!("sequence row {name:?}: listed, but the read finds no row"),
            Err(error) => error.to_string(),
        };
        report.checksums.push(FrameProblem {
            oid: None,
            tid: None,
            error,
        });
    }
}

/// Read every row of the KV namespaces. Each problem is a finding in the
/// checksums, as for a sequence row.
fn namespaces(store: &Store, report: &mut Verification) {
    let check = match store.verify_kv() {
        Ok(check) => check,
        Err(error) => {
            report.checksums.push(frame_problem(None, error));
            return;
        }
    };
    report.ephemeral_keys = check.ephemeral_keys;
    report.durable_keys = check.durable_keys;
    report.expired_keys = check.expired_keys;
    for finding in check.findings {
        let namespace = finding
            .namespace
            .map_or_else(|| "a namespace".to_owned(), |name| format!("{name:?}"));
        let key = finding
            .key_hash
            .map(|hash| format!(", the key of xxh3-64 {hash:#018x}"))
            .unwrap_or_default();
        report.checksums.push(FrameProblem {
            oid: None,
            tid: None,
            error: format!(
                "{} namespace {namespace}{key}: {}",
                finding.flavour.name(),
                finding.problem
            ),
        });
    }
}

/// Read every row of `text_deltas` and `text_txn`. Each problem is a
/// finding in the checksums, with the tid of the delta. Its text names the
/// catalog, the index and the rid, never the text.
fn text_deltas(store: &Store, report: &mut Verification) {
    let check = match store.verify_text() {
        Ok(check) => check,
        Err(error) => {
            report.checksums.push(frame_problem(None, error));
            return;
        }
    };
    report.text_deltas = check.text_deltas;
    report.clear_deltas = check.clear_deltas;
    for finding in check.findings {
        let mut what = match finding.rid {
            Some(rid) => format!("text delta of rid {rid}"),
            None if finding.index.is_some() => "clear delta".to_owned(),
            None => "text delta".to_owned(),
        };
        if let Some(index) = &finding.index {
            what = format!("{what} in index {index:?}");
        }
        if let Some(catalog) = finding.catalog {
            what = format!("{what} of catalog {}", catalog.repr());
        }
        if let Some(tid) = finding.tid {
            what = format!("{what} at tid {}", tid.repr());
        }
        report.checksums.push(FrameProblem {
            oid: None,
            tid: finding.tid,
            error: format!("{what}: {}", finding.problem),
        });
    }
}

/// Read every row of `vectors`. Each problem is a finding in the
/// checksums, with the tid of the delta. Its text names the catalog, the
/// index, the rid, the model and the number of the passage, never the text
/// or a component.
fn vectors(store: &Store, report: &mut Verification) {
    let check = match store.verify_vectors() {
        Ok(check) => check,
        Err(error) => {
            report.checksums.push(frame_problem(None, error));
            return;
        }
    };
    report.vectors = check.totals;
    for finding in check.findings {
        let mut what = match finding.rid {
            Some(rid) => format!("vector of rid {rid}"),
            None => "row of the vectors".to_owned(),
        };
        if let Some(index) = &finding.index {
            what = format!("{what} in index {index:?}");
        }
        if let Some(catalog) = finding.catalog {
            what = format!("{what} of catalog {}", catalog.repr());
        }
        if let Some(tid) = finding.tid {
            what = format!("{what} at tid {}", tid.repr());
        }
        if let Some(model) = &finding.model {
            what = format!("{what}, model {model:?}");
        }
        if let Some(number) = finding.number {
            what = format!("{what}, passage {number}");
        }
        report.checksums.push(FrameProblem {
            oid: None,
            tid: finding.tid,
            error: format!("{what}: {}", finding.problem),
        });
    }
}

/// Read every part of every derivation. Each problem is a finding in the
/// checksums, with the oid and the tid of the value. Its text names the
/// kind and the name, never the bytes of the value.
fn derivations(store: &Store, report: &mut Verification) {
    let check = match store.verify_derivations() {
        Ok(check) => check,
        Err(error) => {
            report.checksums.push(frame_problem(None, error));
            return;
        }
    };
    report.derivations = check.kinds;
    for finding in check.findings {
        let what = match (&finding.kind, &finding.name) {
            (Some(kind), Some(name)) => format!("derivation of kind {kind:?} named {name:?}"),
            _ => "derivation".to_owned(),
        };
        report.checksums.push(FrameProblem {
            oid: finding.oid,
            tid: finding.tid,
            error: format!("{what}: {}", finding.problem),
        });
    }
}

/// Read every message and every consumer row of the outbox. Each problem
/// is a finding in the checksums, with the tid of a message. Its text
/// names the topic, and the index of a message or the name of a consumer,
/// never a payload.
fn outbox(store: &Store, report: &mut Verification) {
    let check = match store.verify_outbox() {
        Ok(check) => check,
        Err(error) => {
            report.checksums.push(frame_problem(None, error));
            return;
        }
    };
    report.messages = check.topics;
    report.consumers = check.consumers;
    report.pending = check.pending;
    for finding in check.findings {
        let mut what = match (&finding.consumer, finding.index) {
            (Some(consumer), _) => format!("consumer {consumer:?}"),
            (None, Some(index)) => format!("message {index}"),
            (None, None) => "row of the outbox".to_owned(),
        };
        if let Some(topic) = &finding.topic {
            what = format!("{what} of topic {topic:?}");
        }
        if let Some(tid) = finding.tid {
            what = format!("{what} at tid {}", tid.repr());
        }
        report.checksums.push(FrameProblem {
            oid: None,
            tid: finding.tid,
            error: format!("{what}: {}", finding.problem),
        });
    }
}

/// Read every mark and every kept revision, and each frame inside a kept
/// revision. Each problem is a finding in the checksums, with the oid and
/// the tid of the revision. Its text never names an owner.
fn marks(store: &Store, report: &mut Verification) {
    let check = match store.verify_marks() {
        Ok(check) => check,
        Err(error) => {
            report.checksums.push(frame_problem(None, error));
            return;
        }
    };
    report.marks = check.marks;
    report.kept = check.kept;
    report.kept_bytes = check.kept_bytes;
    for finding in check.findings {
        report.checksums.push(FrameProblem {
            oid: finding.oid,
            tid: finding.tid,
            error: finding.problem,
        });
    }
}

/// Read every row of the retention windows, and each frame inside a row.
/// Each problem is a finding in the checksums, with the pack tid of its
/// window as its tid. A window without a header is no finding: a close
/// that a crash stopped leaves it.
fn windows(store: &Store, report: &mut Verification) {
    let check = match store.verify_windows() {
        Ok(check) => check,
        Err(error) => {
            report.checksums.push(frame_problem(None, error));
            return;
        }
    };
    report.windows = check.windows;
    for finding in check.findings {
        report.checksums.push(FrameProblem {
            oid: None,
            tid: finding.pack,
            error: format!("the retention window: {}", finding.problem),
        });
    }
}

/// What the walk of the records keeps for the check of the references.
#[derive(Default)]
struct Walk {
    /// The oids with a current record, in ascending order, 8 bytes each. An
    /// oid whose newest record does not read is here too: it exists.
    current: Vec<Oid>,
    /// The references to an oid after the oid of the record, which the
    /// walk did not reach yet: the oid that the reference names, then the
    /// record. ZODB gives a new object its oid when it pickles the parent,
    /// so nearly every reference comes here: 24 bytes each.
    ahead: Vec<(Oid, Oid, Tid)>,
    /// The references that the walk found without a current record.
    missing: Vec<Dangling>,
    /// The oids that have at least one record, a deletion included. It is
    /// `None` when the walk stopped before the last record key.
    oids: Option<u64>,
}

impl Walk {
    fn has(&self, oid: Oid) -> bool {
        self.current.binary_search(&oid).is_ok()
    }
}

/// Walk every record key: check each record frame, each blob record and
/// each blob file, and read the current record of each oid. Call
/// `progress` after the records of each oid, and stop when it gives
/// `Break`.
fn records(
    store: &Store,
    report: &mut Verification,
    walk: &mut Walk,
    progress: &mut dyn FnMut(&Verification) -> ControlFlow<()>,
) -> ControlFlow<()> {
    let mut keys = OidVersions::new(store);
    let mut oids = 0;
    loop {
        match keys.next() {
            Ok(Some(versions)) => {
                oids += 1;
                oid_versions(store, versions, report, walk);
                progress(report)?;
            }
            Ok(None) => {
                walk.oids = Some(oids);
                return ControlFlow::Continue(());
            }
            Err(error) => {
                // The walk cannot go on. `dangling` asks the store about
                // each reference that it did not see.
                report.checksums.push(frame_problem(None, error));
                return ControlFlow::Continue(());
            }
        }
    }
}

/// Check the records of one oid, oldest first, and read its current
/// record.
fn oid_versions(
    store: &Store,
    versions: &[(Oid, Tid)],
    report: &mut Verification,
    walk: &mut Walk,
) {
    let mut newest = None;
    for &(oid, tid) in versions {
        report.records += 1;
        newest = match store.load_serial(oid, tid) {
            Ok(data) => Some((tid, Some(data))),
            // The key exists, so this is a deletion.
            Err(ZoeError::NotFound { .. }) => None,
            Err(error) => {
                report
                    .checksums
                    .push(frame_problem(Some((oid, tid)), error));
                Some((tid, None))
            }
        };
        blob(store, oid, tid, report);
    }
    let Some(&(oid, _)) = versions.first() else {
        return;
    };
    let Some((tid, data)) = newest else {
        return;
    };
    walk.current.push(oid);
    report.objects += 1;
    if let Some(data) = data {
        current(oid, tid, &data, report, walk);
    }
}

/// Check the blob record of `oid` at `tid` and its blob file, if the
/// record has a blob.
fn blob(store: &Store, oid: Oid, tid: Tid, report: &mut Verification) {
    match store.load_blob(oid, tid) {
        Ok(None) => {}
        Ok(Some(_)) => {
            report.blobs += 1;
            if let Err(error) = store.verify_blob(oid, tid) {
                report.blob_files.push(BlobProblem {
                    oid,
                    tid,
                    error: blob_error(store, oid, tid, error),
                });
            }
        }
        Err(error) => report
            .checksums
            .push(frame_problem(Some((oid, tid)), error)),
    }
}

/// Return the text of `error`, the failed check of the blob file of `oid`
/// at `tid`. The text of a missing file says "missing". The text of a file
/// that does not match its blob record does not. The finding gives the oid
/// and the tid, so the text names no path: a path can hold any word.
fn blob_error(store: &Store, oid: Oid, tid: Tid, error: ZoeError) -> String {
    match (store.has_blob_file(oid, tid), error) {
        (Ok(false), _) => MISSING_BLOB_FILE.to_owned(),
        (Ok(true), ZoeError::CorruptBlob { .. }) => DAMAGED_BLOB_FILE.to_owned(),
        (_, error) => error.to_string(),
    }
}

/// The text of a blob file that is missing.
const MISSING_BLOB_FILE: &str = "the blob file is missing";

/// The text of a blob file that does not match its blob record.
const DAMAGED_BLOB_FILE: &str =
    "the blob file does not match the size and the BLAKE3 hash of its blob record";

/// Count the class of the current record `data` of `oid` at `tid`, and
/// check its references.
fn current(oid: Oid, tid: Tid, data: &[u8], report: &mut Verification, walk: &mut Walk) {
    let class = decode_class_key(data)
        .ok()
        .flatten()
        .unwrap_or_else(|| PackReport::UNKNOWN_CLASS.to_owned());
    *report.classes.entry(class).or_default() += 1;

    let ids = match persistent_ids(data) {
        Ok(ids) => ids,
        Err(error) => {
            let error = format!("the references do not read: {error}");
            report.pickles.push(PickleProblem { oid, tid, error });
            return;
        }
    };
    for id in ids {
        let target = match id.oid_u64() {
            None => continue,
            Some(Ok(target)) => Oid(target),
            Some(Err(len)) => {
                let error = format!("a reference has an oid of {len} bytes, not 8");
                report.pickles.push(PickleProblem { oid, tid, error });
                continue;
            }
        };
        if target > oid {
            walk.ahead.push((target, oid, tid));
        } else if !walk.has(target) {
            walk.missing.push(Dangling {
                oid,
                tid,
                missing: target,
            });
        }
    }
}

/// Find the dangling references. A reference that the walk cannot match
/// to a current record is dangling only when the store has no current
/// record for it either.
fn dangling(store: &Store, report: &mut Verification, mut walk: Walk) {
    let mut found = std::mem::take(&mut walk.missing);
    for &(target, oid, tid) in &walk.ahead {
        if !walk.has(target) {
            found.push(Dangling {
                oid,
                tid,
                missing: target,
            });
        }
    }
    found.sort_unstable();
    found.dedup_by(|a, b| (a.oid, a.missing) == (b.oid, b.missing));
    // A walk that stopped early did not see every oid. A load of the oid
    // tells.
    found.retain(|d| matches!(store.load(d.missing), Err(ZoeError::NotFound { .. })));
    report.references = found;
}

/// Return the finding for a frame that does not read.
fn frame_problem(key: Option<(Oid, Tid)>, error: ZoeError) -> FrameProblem {
    let (oid, tid) = match (key, &error) {
        (Some((oid, tid)), _) => (Some(oid), Some(tid)),
        (None, ZoeError::CorruptRecord { oid, tid } | ZoeError::CorruptBlob { oid, tid }) => {
            (Some(*oid), Some(*tid))
        }
        (None, ZoeError::CorruptTxn { tid }) => (None, Some(*tid)),
        (None, _) => (None, None),
    };
    FrameProblem {
        oid,
        tid,
        error: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use zoe_core::vfs::MemVfs;

    use super::*;
    use crate::testing::commit;

    /// A `PersistentMapping` record that refers to `refs`.
    fn mapping(refs: &[u64]) -> Vec<u8> {
        let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.".to_vec();
        pickle.extend_from_slice(b"\x80\x03}X\x04\x00\x00\x00refs]");
        for oid in refs {
            pickle.extend_from_slice(b"(C\x08");
            pickle.extend_from_slice(&oid.to_be_bytes());
            pickle.extend_from_slice(b"cpersistent.mapping\nPersistentMapping\ntQa");
        }
        pickle.extend_from_slice(b"s.");
        pickle
    }

    #[test]
    fn a_sound_store_has_no_finding() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        commit(
            &store,
            &[(0, Some(mapping(&[1]))), (1, Some(mapping(&[0])))],
        );
        commit(&store, &[(1, Some(mapping(&[])))]);
        let report = verify(&store, None);
        assert_eq!(report.problems(), 0, "{report:?}");
        assert_eq!(
            (report.transactions, report.records, report.objects),
            (2, 3, 2)
        );
        let class = "persistent.mapping.PersistentMapping";
        assert_eq!(report.classes, BTreeMap::from([(class.to_owned(), 2)]));
    }

    #[test]
    fn a_reference_to_a_deleted_or_absent_oid_dangles() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        // Oid 5 refers to 1, which comes before it, and to 9, after it.
        commit(
            &store,
            &[(1, Some(mapping(&[]))), (5, Some(mapping(&[1, 9, 9, 7])))],
        );
        let deleted = commit(&store, &[(1, None)]);
        let report = verify(&store, None);
        let missing: Vec<_> = report
            .references
            .iter()
            .map(|d| (d.oid, d.missing))
            .collect();
        assert_eq!(
            missing,
            [(Oid(5), Oid(1)), (Oid(5), Oid(7)), (Oid(5), Oid(9))]
        );
        assert!(report.references.iter().all(|d| d.tid != deleted));
        assert_eq!(report.objects, 1);
    }

    #[test]
    fn a_record_that_does_not_decode_is_a_finding() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let mut broken = mapping(&[]);
        broken.truncate(broken.len() - 1);
        commit(&store, &[(0, Some(broken))]);
        let report = verify(&store, None);
        assert_eq!(report.pickles.len(), 1, "{report:?}");
        assert_eq!(report.pickles[0].oid, Oid(0));
        // The class pickle reads, so the class counts.
        let class = "persistent.mapping.PersistentMapping";
        assert_eq!(report.classes.get(class), Some(&1));
    }

    #[test]
    fn a_class_pickle_without_a_class_counts_as_unknown() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        commit(&store, &[(0, Some(b"\x80\x03K\x01.\x80\x03N.".to_vec()))]);
        let known = BTreeSet::from(["app.Thing".to_owned()]);
        let report = verify(&store, Some(&known));
        let unknown = PackReport::UNKNOWN_CLASS.to_owned();
        assert_eq!(report.classes, BTreeMap::from([(unknown.clone(), 1)]));
        assert_eq!(report.unknown_classes, [unknown]);
    }

    #[test]
    fn a_blob_is_counted_and_checked() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let mut file = store.new_blob_file().unwrap();
        file.write_all(b"bytes").unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        let pickle = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";
        txn.store_blob(Oid(0), Tid::ZERO, pickle, file).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        let report = verify(&store, None);
        assert_eq!(report.blobs, 1);
        assert_eq!(report.problems(), 0, "{report:?}");
    }

    #[test]
    fn a_missing_blob_file_and_a_damaged_one_have_two_texts() {
        let dir =
            std::env::temp_dir().join(format!("zoe-verify-blob-files-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Store::open(&dir).unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        let pickle = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";
        for oid in [Oid(0), Oid(1)] {
            let mut file = store.new_blob_file().unwrap();
            file.write_all(b"bytes").unwrap();
            txn.store_blob(oid, Tid::ZERO, pickle, file).unwrap();
        }
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        let (missing, damaged) = (
            store.blob_path(Oid(0), tid).unwrap(),
            store.blob_path(Oid(1), tid).unwrap(),
        );
        std::fs::remove_file(&missing).unwrap();
        let mut permissions = std::fs::metadata(&damaged).unwrap().permissions();
        #[allow(clippy::permissions_set_readonly_false)]
        permissions.set_readonly(false);
        std::fs::set_permissions(&damaged, permissions).unwrap();
        std::fs::write(&damaged, b"bytez").unwrap();

        let report = verify(&store, None);
        let texts: Vec<_> = report
            .blob_files
            .iter()
            .map(|p| (p.oid, p.error.as_str()))
            .collect();
        assert_eq!(
            texts,
            [(Oid(0), MISSING_BLOB_FILE), (Oid(1), DAMAGED_BLOB_FILE)]
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_rows_of_the_namespaces_are_read_and_counted() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        let ttl = Some(std::time::Duration::from_secs(60));
        txn.kv_set(zoe_core::Flavour::Ephemeral, "sessions", b"s", b"v", ttl)
            .unwrap();
        txn.kv_set(zoe_core::Flavour::Durable, "registry", b"a", b"1", None)
            .unwrap();
        txn.kv_set(zoe_core::Flavour::Durable, "registry", b"b", b"2", None)
            .unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        let report = verify(&store, None);
        assert_eq!(
            (
                report.ephemeral_keys,
                report.durable_keys,
                report.expired_keys
            ),
            (1, 2, 0)
        );
        assert_eq!(report.problems(), 0, "{report:?}");
    }

    #[test]
    fn the_sequence_rows_are_read_and_counted() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        store.sequence("intids").next().unwrap();
        store.sequence("lexicon").next().unwrap();
        let report = verify(&store, None);
        assert_eq!(report.sequences, 2);
        assert_eq!(report.problems(), 0, "{report:?}");
    }

    /// Verify a store with two sequence rows, after a flip of `bit` in the
    /// last byte of the name of one of them in the database file.
    fn verify_with_a_flipped_name(bit: u8) -> Verification {
        let dir = std::env::temp_dir().join(format!(
            "zoe-verify-sequence-{bit:#04x}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let name = "verify-marker-sequence";
        {
            let store = Store::open(&dir).unwrap();
            store.sequence(name).next().unwrap();
            store.sequence("intids").next().unwrap();
        }
        let db = dir.join("zoe.redb");
        let mut bytes = std::fs::read(&db).unwrap();
        let mut flipped = 0;
        for at in 0..bytes.len().saturating_sub(name.len()) {
            if bytes[at..].starts_with(name.as_bytes()) {
                bytes[at + name.len() - 1] ^= bit;
                flipped += 1;
            }
        }
        assert!(flipped > 0, "the name is not in the database file");
        std::fs::write(&db, bytes).unwrap();

        let store = Store::open_read_only(&dir).unwrap();
        let report = verify(&store, None);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
        report
    }

    #[test]
    fn a_damaged_sequence_row_is_a_finding() {
        // The name stays UTF-8. The frame then reads under another name,
        // so it fails its checksum.
        let report = verify_with_a_flipped_name(0x01);
        assert_eq!(report.sequences, 1, "{report:?}");
        assert_eq!(report.checksums.len(), 1, "{report:?}");
        let problem = &report.checksums[0];
        assert_eq!((problem.oid, problem.tid), (None, None));
        assert!(
            problem.error.contains("verify-marker-sequencd"),
            "{problem:?}"
        );
    }

    #[test]
    fn a_sequence_name_that_is_not_utf8_is_a_finding() {
        // Bit 0x80 makes the last byte a lead byte without its continuation
        // bytes. redb panics on such a key, and the backend catches it. The
        // list of the names fails, so no sequence row counts.
        let report = verify_with_a_flipped_name(0x80);
        assert_eq!(report.sequences, 0, "{report:?}");
        assert_eq!(report.checksums.len(), 1, "{report:?}");
        let problem = &report.checksums[0];
        assert_eq!((problem.oid, problem.tid), (None, None));
        assert!(
            problem
                .error
                .contains("sequence row after \"intids\" does not decode"),
            "{problem:?}"
        );
    }

    #[test]
    fn the_object_count_matches_the_oids_of_the_records() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        commit(&store, &[(0, Some(mapping(&[]))), (1, Some(mapping(&[])))]);
        commit(&store, &[(1, None)]);
        let report = verify(&store, None);
        // The deletion is a record, so its oid counts.
        assert_eq!(report.object_count, Some(2));
        assert_eq!(report.count, None);
        assert_eq!(report.problems(), 0, "{report:?}");
    }

    #[test]
    fn an_object_count_that_differs_is_a_finding() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        commit(&store, &[(0, Some(mapping(&[]))), (1, Some(mapping(&[])))]);
        let tid = commit(&store, &[(2, Some(mapping(&[])))]);
        // The only record of oid 2 goes, and the count stays.
        store.remove_record_for_test(Oid(2), tid).unwrap();
        let report = verify(&store, None);
        assert_eq!(
            report.count,
            Some(CountProblem {
                stored: 3,
                counted: 2
            })
        );
        assert_eq!(report.problems(), 1, "{report:?}");
    }

    #[test]
    fn a_store_of_format_1_does_not_open_for_a_check() {
        let dir = std::env::temp_dir().join(format!("zoe-verify-format-1-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = Store::open(&dir).unwrap();
            commit(&store, &[(0, Some(mapping(&[])))]);
        }
        // Make the store a store of format 1: no count, the older name.
        {
            let meta: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("meta");
            let db = redb::Database::open(dir.join("zoe.redb")).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(meta).unwrap();
                table.remove("object_count").unwrap();
                table.insert("format", &b"ZOE format 1"[..]).unwrap();
            }
            txn.commit().unwrap();
        }
        let error = Store::open_read_only(&dir).err();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            matches!(&error, Some(ZoeError::Format(text)) if text == "ZOE format 1"),
            "{error:?}"
        );
    }
}
