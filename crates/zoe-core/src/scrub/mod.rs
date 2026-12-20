//! The scrub: a walk of the whole store that checks every checksum and
//! reports every mismatch (N13).
//!
//! The walk reads each table in key order, a chunk at a time: `records`,
//! `blobs` with the file of each blob record, `txns`, `txn_oids`,
//! `sequences`, `kv_ephemeral`, `kv_durable`, `text_deltas`, `text_txn`,
//! `vectors`, `outbox`, `outbox_consumers`, `derivations`, `pack_window`
//! with the payload of each header and the frames inside each row of a
//! window, `pack_marks` and `pack_kept`, with the frames inside each kept
//! revision and its blob file. Then it reads
//! the entries of the write-ahead log after the folded tid, from the
//! disk. It checks the checksum of each frame and the size
//! and the BLAKE3 hash of each blob file. It checks that each record
//! has its key in the transaction index, that each key of the index has
//! its record and its transaction row, that each delta has its key in
//! `text_txn` and each key of `text_txn` its delta, and that each row of
//! `vectors` has its delta in `text_deltas`. One snapshot of the tables
//! gives each chunk and these checks, so a commit or a pack beside the
//! walk makes no fault.
//!
//! The walk stops at no fault. It lists each fault once, with its key
//! space and its key, never with a payload, a text or the key of a
//! namespace row: a namespace row gives its namespace and the xxh3-64 hash
//! of its key. A frame that fails its checksum stops no other check, but a
//! blob record that fails gives no check of its blob file.
//!
//! The walk writes nothing and holds no lock of the store: it never takes
//! the commit sequencer. It needs no key: the checksum covers the stored
//! bytes. After each chunk, each piece of a blob file and each entry of
//! the log, it calls the progress function of the caller. That function
//! can stop the walk, and it paces the walk: [`Pace`] gives the wait that
//! keeps the walk at a number of bytes per second.

use std::fmt;
use std::io::{self, Read};
use std::num::NonZeroU64;
use std::ops::Bound::Included;
use std::ops::ControlFlow;
use std::time::Duration;

use xxhash_rust::xxh3::xxh3_64;

use crate::backend::Bytes;
use crate::crypt::StreamCheck;
use crate::error::ZoeError;
use crate::format::seal::{BLOB_HEAD_LEN, BLOB_MAGIC};
use crate::format::{self, FrameError, KeySpace, outbox, text, vectors, window};
use crate::kv::Flavour;
use crate::store::Store;
use crate::types::{Oid, Tid};

#[cfg(test)]
mod tests;

/// The most rows of one chunk of a table.
const CHUNK_ROWS: usize = 1024;

/// The bytes after which a chunk of a table ends. A chunk holds at least
/// one row.
const CHUNK_BYTES: usize = 1 << 20;

/// The bytes of one read of a blob file.
const BLOB_PIECE: usize = 1 << 20;

/// A key space that the scrub walks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Space {
    /// The records, `records`.
    Records,
    /// The blob records, `blobs`.
    Blobs,
    /// The blob files of the blob records.
    BlobFiles,
    /// The transaction rows, `txns`.
    Txns,
    /// The transaction index, `txn_oids`: a key without its record or its
    /// row, or a record without its key.
    TxnIndex,
    /// The sequence rows, `sequences`.
    Sequences,
    /// The rows of the ephemeral namespaces, `kv_ephemeral`.
    KvEphemeral,
    /// The rows of the durable namespaces, `kv_durable`.
    KvDurable,
    /// The text deltas and the clear deltas, `text_deltas`.
    TextDeltas,
    /// The index of the deltas by tid, `text_txn`: a key without its
    /// delta, or a delta without its key.
    TextIndex,
    /// The vectors of the passages of the text deltas, `vectors`.
    Vectors,
    /// The messages of the outbox, `outbox`.
    Outbox,
    /// The consumers of the outbox, `outbox_consumers`.
    OutboxConsumers,
    /// The parts of the derivations, `derivations`.
    Derivations,
    /// The headers and the rows of the retention windows, `pack_window`,
    /// with the frames inside the rows.
    PackWindow,
    /// The marks, `pack_marks`.
    PackMarks,
    /// The kept revisions, `pack_kept`, with the frames inside them.
    PackKept,
    /// The entries of the write-ahead log after the folded tid.
    Log,
}

impl Space {
    /// Return the name of the key space in a report.
    pub fn name(self) -> &'static str {
        match self {
            Space::Records => "records",
            Space::Blobs => "blobs",
            Space::BlobFiles => "blob_files",
            Space::Txns => "txns",
            Space::TxnIndex => "txn_oids",
            Space::Sequences => "sequences",
            Space::KvEphemeral => "kv_ephemeral",
            Space::KvDurable => "kv_durable",
            Space::TextDeltas => "text_deltas",
            Space::TextIndex => "text_txn",
            Space::Vectors => "vectors",
            Space::Outbox => "outbox",
            Space::OutboxConsumers => "outbox_consumers",
            Space::Derivations => "derivations",
            Space::PackWindow => "pack_window",
            Space::PackMarks => "pack_marks",
            Space::PackKept => "pack_kept",
            Space::Log => "log",
        }
    }

    /// Return the key space of the rows of the namespaces of `flavour`.
    fn kv(flavour: Flavour) -> Self {
        match flavour {
            Flavour::Ephemeral => Space::KvEphemeral,
            Flavour::Durable => Space::KvDurable,
        }
    }
}

impl fmt::Display for Space {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The key of the row of a fault. It holds no payload, no text and no key
/// of a namespace row.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Row {
    /// A record, a blob record or a blob file.
    Record {
        /// The oid.
        oid: Oid,
        /// The tid.
        tid: Tid,
    },
    /// A transaction row, or an entry of the log.
    Txn {
        /// The tid of the row, or the tid that the fault of the log names.
        tid: Tid,
    },
    /// A key of the transaction index.
    Index {
        /// The tid of the key.
        tid: Tid,
        /// The oid of the key.
        oid: Oid,
    },
    /// A sequence row.
    Sequence {
        /// The name of the sequence.
        name: String,
    },
    /// A namespace row.
    Kv {
        /// The name of the namespace. A row whose key gives no name has
        /// none.
        namespace: Option<String>,
        /// The xxh3-64 hash of the key in the namespace, or of the whole
        /// key of a row without a name.
        key_hash: u64,
    },
    /// A text delta or a clear delta.
    Text {
        /// The oid of the catalog.
        catalog: Oid,
        /// The index id.
        index: String,
        /// The rid of a text delta. A clear delta has none.
        rid: Option<i32>,
        /// The tid of the delta.
        tid: Tid,
    },
    /// A vector of a passage of a text delta.
    Vector {
        /// The oid of the catalog.
        catalog: Oid,
        /// The index id.
        index: String,
        /// The rid.
        rid: i32,
        /// The tid of the delta.
        tid: Tid,
        /// The model id.
        model: String,
        /// The number of the passage.
        number: u32,
    },
    /// A message of the outbox.
    Message {
        /// The topic of the message.
        topic: String,
        /// The tid of its commit.
        tid: Tid,
        /// The index of the message in its commit.
        index: u32,
    },
    /// A consumer of the outbox.
    Consumer {
        /// The topic. The empty topic is the topic of the feed.
        topic: String,
        /// The name of the consumer.
        consumer: String,
    },
    /// A part of a derivation.
    Derivation {
        /// The oid of the record.
        oid: Oid,
        /// The tid of the record.
        tid: Tid,
        /// The kind of the derivation.
        kind: String,
        /// The name of the derivation.
        name: String,
        /// The number of the part.
        part: u32,
    },
    /// A mark.
    Mark {
        /// The oid of the revision.
        oid: Oid,
        /// The tid of the revision.
        tid: Tid,
        /// The owner of the mark.
        owner: String,
    },
    /// The header of a retention window.
    Header {
        /// The pack tid of the window.
        pack: Tid,
    },
    /// A row of a retention window.
    Window {
        /// The pack tid of the window.
        pack: Tid,
        /// The key space that the row comes from.
        space: Space,
        /// The key of the row in that key space.
        row: Box<Row>,
    },
    /// A key that does not decode.
    Key {
        /// The xxh3-64 hash of the key.
        hash: u64,
    },
    /// No row: the scan of the key space failed, and the walk of the key
    /// space stopped there.
    Scan,
}

impl fmt::Display for Row {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Row::Record { oid, tid } => write!(f, "oid {}, tid {}", oid.hex(), tid.hex()),
            Row::Txn { tid } => write!(f, "tid {}", tid.hex()),
            Row::Index { tid, oid } => write!(f, "tid {}, oid {}", tid.hex(), oid.hex()),
            Row::Sequence { name } => write!(f, "sequence {name:?}"),
            Row::Kv {
                namespace,
                key_hash,
            } => match namespace {
                Some(name) => write!(f, "namespace {name:?}, key xxh3-64 {key_hash:#018x}"),
                None => write!(f, "a row without a namespace, key xxh3-64 {key_hash:#018x}"),
            },
            Row::Text {
                catalog,
                index,
                rid,
                tid,
            } => {
                match rid {
                    Some(rid) => write!(f, "text delta of rid {rid}")?,
                    None => f.write_str("clear delta")?,
                }
                write!(
                    f,
                    " in index {index:?} of catalog {}, tid {}",
                    catalog.hex(),
                    tid.hex()
                )
            }
            Row::Vector {
                catalog,
                index,
                rid,
                tid,
                model,
                number,
            } => write!(
                f,
                "vector of rid {rid} in index {index:?} of catalog {}, tid {}, model {model:?}, \
                 passage {number}",
                catalog.hex(),
                tid.hex()
            ),
            Row::Message { topic, tid, index } => {
                write!(f, "topic {topic:?}, tid {}, index {index}", tid.hex())
            }
            Row::Consumer { topic, consumer } => {
                write!(f, "topic {topic:?}, consumer {consumer:?}")
            }
            Row::Derivation {
                oid,
                tid,
                kind,
                name,
                part,
            } => write!(
                f,
                "oid {}, tid {}, kind {kind:?}, name {name:?}, part {part}",
                oid.hex(),
                tid.hex()
            ),
            Row::Mark { oid, tid, owner } => {
                write!(f, "oid {}, tid {}, owner {owner:?}", oid.hex(), tid.hex())
            }
            Row::Header { pack } => write!(f, "the header of the window of {}", pack.hex()),
            Row::Window { pack, space, row } => {
                write!(f, "the window of {}, {space}: {row}", pack.hex())
            }
            Row::Key { hash } => write!(f, "a key of xxh3-64 {hash:#018x}"),
            Row::Scan => f.write_str("the scan"),
        }
    }
}

/// A fault that the scrub found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fault {
    /// The key space of the row.
    pub space: Space,
    /// The key of the row.
    pub row: Row,
    /// What is wrong. The text holds no payload and no path.
    pub problem: String,
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.space, self.row, self.problem)
    }
}

/// The progress of a walk, which the walk gives to its progress function.
#[derive(Debug)]
pub struct Progress<'a> {
    /// The frames that the walk checked: the rows of the tables with a
    /// frame, and the frames of the entries of the log.
    pub frames: u64,
    /// The bytes that the walk read: the keys and the values of the rows,
    /// the blob files and the entries of the log.
    pub bytes: u64,
    /// The faults that the walk found since the last call.
    pub found: &'a [Fault],
}

/// What a walk found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScrubReport {
    /// The faults, in the order of the walk, each once.
    pub faults: Vec<Fault>,
    /// The frames that the walk checked.
    pub frames: u64,
    /// The bytes that the walk read.
    pub bytes: u64,
    /// The blob files that the walk read.
    pub blob_files: u64,
    /// The entries of the log that the walk read.
    pub log_entries: u64,
}

/// The end of a walk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scrubbed {
    /// The walk read the whole store.
    Done(ScrubReport),
    /// The progress function stopped the walk. The report holds what the
    /// walk found before the stop.
    Stopped(ScrubReport),
}

impl Scrubbed {
    /// Return the report of the walk.
    pub fn report(&self) -> &ScrubReport {
        match self {
            Scrubbed::Done(report) | Scrubbed::Stopped(report) => report,
        }
    }

    /// Return the report of the walk, and drop the rest.
    pub fn into_report(self) -> ScrubReport {
        match self {
            Scrubbed::Done(report) | Scrubbed::Stopped(report) => report,
        }
    }
}

/// The pace of a walk: at most a number of bytes per second, counted from
/// the start of the walk. This is `scrub-rate`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pace {
    rate: NonZeroU64,
}

impl Pace {
    /// Return the pace of `rate` bytes per second.
    pub fn new(rate: NonZeroU64) -> Self {
        Self { rate }
    }

    /// Return the bytes per second of the pace.
    pub fn rate(self) -> NonZeroU64 {
        self.rate
    }

    /// Return the time that a walk waits before it reads on, after it read
    /// `bytes` bytes in `elapsed` since its start: the time at which the
    /// pace allows these bytes, less `elapsed`.
    pub fn delay(self, bytes: u64, elapsed: Duration) -> Duration {
        let rate = u128::from(self.rate.get());
        let nanos = u128::from(bytes) * 1_000_000_000 / rate;
        let due = Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX));
        due.saturating_sub(elapsed)
    }
}

/// A table that the scrub reads with `Backend::scrub_rows`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Table {
    /// `records`. The link is the key of the record in `txn_oids`.
    Records,
    /// `blobs`.
    Blobs,
    /// `txns`.
    Txns,
    /// `txn_oids`. The links are the record and the transaction row of the
    /// key.
    TxnOids,
    /// `sequences`.
    Sequences,
    /// `kv_ephemeral` or `kv_durable`.
    Kv(Flavour),
    /// `text_deltas`. The link is the key of the delta in `text_txn`.
    TextDeltas,
    /// `text_txn`. The link is the delta of the key.
    TextTxn,
    /// `vectors`. The link is the delta of the row in `text_deltas`.
    Vectors,
    /// `outbox`.
    Outbox,
    /// `outbox_consumers`.
    OutboxConsumers,
    /// `derivations`.
    Derivations,
    /// `pack_window`.
    PackWindow,
    /// `pack_marks`.
    PackMarks,
    /// `pack_kept`.
    PackKept,
}

/// A row that the scan of a link does not find.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Missing {
    /// A record without its key in `txn_oids`.
    IndexKey,
    /// A key of `txn_oids` without its record.
    Record,
    /// A key of `txn_oids` without the transaction row of its tid.
    TxnRow,
    /// A delta without its key in `text_txn`.
    TextKey,
    /// A key of `text_txn` without its delta.
    Delta,
    /// A row of `vectors` without its delta in `text_deltas`.
    VectorDelta,
}

/// One row of a chunk of `Backend::scrub_rows`: the key and the value as
/// they are stored, and the row of a link that is missing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScanRow {
    pub(crate) key: Bytes,
    pub(crate) value: Bytes,
    pub(crate) missing: Option<Missing>,
}

/// What the check of the log gives to the walk (`Backend::scrub_log`).
#[derive(Clone, Debug)]
pub(crate) enum LogItem {
    /// An entry after the folded tid that passes: its bytes and its frames.
    Entry { bytes: u64, frames: u64 },
    /// A damaged entry: the tid that the fault names, and what is wrong.
    Fault { tid: Tid, problem: String },
}

/// Walk `store`, as `Store::scrub` tells.
pub(crate) fn walk(
    store: &Store,
    progress: &mut dyn FnMut(&Progress<'_>) -> ControlFlow<()>,
) -> Scrubbed {
    let mut walk = Walk {
        store,
        progress,
        report: ScrubReport::default(),
        told: 0,
    };
    match walk.all() {
        ControlFlow::Continue(()) => Scrubbed::Done(walk.report),
        ControlFlow::Break(()) => Scrubbed::Stopped(walk.report),
    }
}

/// A walk that runs.
struct Walk<'s, 'p> {
    store: &'s Store,
    progress: &'p mut dyn FnMut(&Progress<'_>) -> ControlFlow<()>,
    report: ScrubReport,
    /// The faults that the progress function got.
    told: usize,
}

impl Walk<'_, '_> {
    /// Walk every key space, then the log.
    fn all(&mut self) -> ControlFlow<()> {
        self.table(Table::Records, Self::record)?;
        self.table(Table::Blobs, Self::blob)?;
        self.table(Table::Txns, Self::txn)?;
        self.table(Table::TxnOids, Self::index_key)?;
        self.table(Table::Sequences, Self::sequence)?;
        self.table(Table::Kv(Flavour::Ephemeral), Self::kv_row)?;
        self.table(Table::Kv(Flavour::Durable), Self::kv_row)?;
        self.table(Table::TextDeltas, Self::delta)?;
        self.table(Table::TextTxn, Self::text_key)?;
        self.table(Table::Vectors, Self::vector)?;
        self.table(Table::Outbox, Self::message)?;
        self.table(Table::OutboxConsumers, Self::consumer)?;
        self.table(Table::Derivations, Self::derivation)?;
        self.table(Table::PackWindow, Self::window_row)?;
        self.table(Table::PackMarks, Self::mark)?;
        self.table(Table::PackKept, Self::kept)?;
        self.log()
    }

    /// Give the progress to the progress function, with the faults that
    /// it did not get yet.
    fn tell(&mut self) -> ControlFlow<()> {
        let progress = Progress {
            frames: self.report.frames,
            bytes: self.report.bytes,
            found: &self.report.faults[self.told..],
        };
        let flow = (self.progress)(&progress);
        self.told = self.report.faults.len();
        flow
    }

    /// Add a fault.
    fn fault(&mut self, space: Space, row: Row, problem: impl Into<String>) {
        self.report.faults.push(Fault {
            space,
            row,
            problem: problem.into(),
        });
    }

    /// Walk `table` a chunk at a time, in key order, and check each row
    /// with `check`. A scan that fails is one fault, and the walk of the
    /// table stops there.
    fn table(
        &mut self,
        table: Table,
        check: fn(&mut Self, Table, ScanRow) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        let mut after: Option<Bytes> = None;
        loop {
            let chunk = match self.store.backend.scrub_rows(
                table,
                after.as_deref(),
                CHUNK_ROWS,
                CHUNK_BYTES,
            ) {
                Ok(chunk) => chunk,
                Err(error) => {
                    let space = space_of(table);
                    self.fault(
                        space,
                        Row::Scan,
                        format!("the scan of {} stopped: {error}", space.name()),
                    );
                    return self.tell();
                }
            };
            let Some(last) = chunk.last() else {
                return ControlFlow::Continue(());
            };
            after = Some(last.key.clone());
            for row in chunk {
                self.report.bytes += (row.key.len() + row.value.len()) as u64;
                check(self, table, row)?;
            }
            self.tell()?;
        }
    }

    /// Check the frame of a row of `space` under `key`. Count it. Return
    /// the frame error, if any, as a fault text.
    fn frame(&mut self, space: KeySpace, key: &[u8], value: &[u8]) -> Option<&'static str> {
        self.report.frames += 1;
        self.store
            .backend
            .frames()
            .verify(space, key, value)
            .err()
            .map(frame_problem)
    }

    /// Check a row of `records`, and its key in the transaction index.
    fn record(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        let Ok(key) = <&[u8; 16]>::try_from(row.key.as_slice()) else {
            self.fault(Space::Records, key_row(&row.key), "the key is not 16 bytes");
            return ControlFlow::Continue(());
        };
        let (oid, tid) = format::split_record_key(key);
        if let Some(problem) = self.frame(KeySpace::Records, key, &row.value) {
            self.fault(Space::Records, Row::Record { oid, tid }, problem);
        }
        if row.missing == Some(Missing::IndexKey) {
            self.fault(
                Space::TxnIndex,
                Row::Index { tid, oid },
                "the record has no key in the transaction index",
            );
        }
        ControlFlow::Continue(())
    }

    /// Check a row of `blobs`, then its blob file.
    fn blob(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        let Ok(key) = <&[u8; 16]>::try_from(row.key.as_slice()) else {
            self.fault(Space::Blobs, key_row(&row.key), "the key is not 16 bytes");
            return ControlFlow::Continue(());
        };
        let (oid, tid) = format::split_record_key(key);
        self.report.frames += 1;
        let frames = self.store.backend.frames();
        if frames.is_sealed() {
            // The blob record is in a sealed frame: the scrub checks the
            // frame and the stored bytes of the file, and opens no seal.
            if let Err(error) = frames.verify(KeySpace::Blobs, key, &row.value) {
                self.fault(Space::Blobs, Row::Record { oid, tid }, frame_problem(error));
                return ControlFlow::Continue(());
            }
            return self.sealed_blob_file(oid, tid);
        }
        let record = match frames.decode(KeySpace::Blobs, key, &row.value) {
            Ok(frame) => format::blob::decode_blob(&frame.data)
                .map_err(|_| "the blob record is not 40 bytes"),
            Err(error) => Err(frame_problem(error)),
        };
        match record {
            Ok(record) => self.blob_file(oid, tid, record),
            Err(problem) => {
                self.fault(Space::Blobs, Row::Record { oid, tid }, problem);
                ControlFlow::Continue(())
            }
        }
    }

    /// Read the blob file of `oid` at `tid`, a piece at a time, and check
    /// it against `record`. A file whose blob record a pack removed
    /// meanwhile is no fault.
    fn blob_file(&mut self, oid: Oid, tid: Tid, record: crate::BlobRecord) -> ControlFlow<()> {
        self.report.blob_files += 1;
        let mut reader = match self.store.blobs().reader(oid, tid, record) {
            Ok(reader) => reader,
            // The open of a missing file gives `CorruptBlob`.
            Err(ZoeError::CorruptBlob { .. }) => {
                return self.blob_failed(oid, tid, BlobFault::Missing);
            }
            Err(error) => return self.blob_failed(oid, tid, BlobFault::Unread(error.to_string())),
        };
        let mut piece = vec![0; BLOB_PIECE];
        loop {
            match reader.read(&mut piece) {
                Ok(0) => return ControlFlow::Continue(()),
                Ok(n) => {
                    self.report.bytes += n as u64;
                    if n == piece.len() {
                        self.tell()?;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                // The reader gives `InvalidData` when the size or the hash
                // does not match.
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                    return self.blob_failed(oid, tid, BlobFault::Damaged);
                }
                Err(error) => {
                    return self.blob_failed(oid, tid, BlobFault::Unread(error.to_string()));
                }
            }
        }
    }

    /// Read the sealed blob file of `oid` at `tid`, a piece at a time, and
    /// check its stored bytes without the key (ADR 0065, section 8): the
    /// magic, a length that a sealed blob file can have, and the trailer.
    /// This check takes the place of the check of the size and the hash of
    /// the blob record, which are in a sealed frame. A file whose blob
    /// record a pack removed meanwhile is no fault.
    fn sealed_blob_file(&mut self, oid: Oid, tid: Tid) -> ControlFlow<()> {
        self.report.blob_files += 1;
        let mut file = match self.store.blobs().stored(oid, tid) {
            Ok(file) => file,
            // The open of a missing file gives `CorruptBlob`.
            Err(ZoeError::CorruptBlob { .. }) => {
                return self.blob_failed(oid, tid, BlobFault::Missing);
            }
            Err(error) => return self.blob_failed(oid, tid, BlobFault::Unread(error.to_string())),
        };
        let mut check = StreamCheck::new(&BLOB_MAGIC, BLOB_HEAD_LEN);
        let mut piece = vec![0; BLOB_PIECE];
        loop {
            match file.read(&mut piece) {
                Ok(0) if check.finish().sound => return ControlFlow::Continue(()),
                Ok(0) => return self.blob_failed(oid, tid, BlobFault::Sealed),
                Ok(n) => {
                    check.update(&piece[..n]);
                    self.report.bytes += n as u64;
                    if n == piece.len() {
                        self.tell()?;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => {
                    return self.blob_failed(oid, tid, BlobFault::Unread(error.to_string()));
                }
            }
        }
    }

    /// Add the fault `fault` of the blob file of `oid` at `tid`, unless a
    /// pack removed its blob record meanwhile.
    fn blob_failed(&mut self, oid: Oid, tid: Tid, fault: BlobFault) -> ControlFlow<()> {
        // A pack removes the blob record before the file. A blob record
        // that is gone now makes no fault.
        if let Ok(None) = self.store.backend.load_blob(oid, tid) {
            return ControlFlow::Continue(());
        }
        let problem = match fault {
            BlobFault::Missing => "the blob file is missing".to_owned(),
            BlobFault::Damaged => {
                "the blob file does not match the size and the BLAKE3 hash of its blob record"
                    .to_owned()
            }
            BlobFault::Sealed => {
                "the sealed blob file does not have its magic, the length of a sealed blob \
                file or its trailer"
                    .to_owned()
            }
            BlobFault::Unread(error) => format!("the blob file does not read: {error}"),
        };
        self.fault(Space::BlobFiles, Row::Record { oid, tid }, problem);
        ControlFlow::Continue(())
    }

    /// Check a row of `txns`.
    fn txn(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        let Ok(key) = <&[u8; 8]>::try_from(row.key.as_slice()) else {
            self.fault(Space::Txns, key_row(&row.key), "the key is not 8 bytes");
            return ControlFlow::Continue(());
        };
        let tid = Tid(u64::from_be_bytes(*key));
        if let Some(problem) = self.frame(KeySpace::Txns, key, &row.value) {
            self.fault(Space::Txns, Row::Txn { tid }, problem);
        }
        ControlFlow::Continue(())
    }

    /// Check that a key of `txn_oids` has its record and its row.
    fn index_key(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        let Ok(key) = <&[u8; 16]>::try_from(row.key.as_slice()) else {
            self.fault(
                Space::TxnIndex,
                key_row(&row.key),
                "the key is not 16 bytes",
            );
            return ControlFlow::Continue(());
        };
        let (tid, oid) = format::split_txn_oid_key(key);
        let problem = match row.missing {
            Some(Missing::Record) => "the key has no record",
            Some(Missing::TxnRow) => "the key has no transaction row",
            _ => return ControlFlow::Continue(()),
        };
        self.fault(Space::TxnIndex, Row::Index { tid, oid }, problem);
        ControlFlow::Continue(())
    }

    /// Check a row of `sequences`.
    fn sequence(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        if let Some(problem) = self.frame(KeySpace::Sequences, &row.key, &row.value) {
            let at = match std::str::from_utf8(&row.key) {
                Ok(name) => Row::Sequence {
                    name: name.to_owned(),
                },
                Err(_) => key_row(&row.key),
            };
            self.fault(Space::Sequences, at, problem);
        }
        ControlFlow::Continue(())
    }

    /// Check a row of `kv_ephemeral` or `kv_durable`.
    fn kv_row(&mut self, table: Table, row: ScanRow) -> ControlFlow<()> {
        let Table::Kv(flavour) = table else {
            unreachable!("a row of a namespace comes from a table of the namespaces");
        };
        if let Some(problem) = self.frame(flavour.space(), &row.key, &row.value) {
            self.fault(Space::kv(flavour), kv_row(&row.key), problem);
        }
        ControlFlow::Continue(())
    }

    /// Check a row of `text_deltas`, and its key in `text_txn`.
    fn delta(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        let at = delta_row(&row.key);
        if let Some(problem) = self.frame(KeySpace::TextDeltas, &row.key, &row.value) {
            self.fault(Space::TextDeltas, at.clone(), problem);
        }
        if row.missing == Some(Missing::TextKey) {
            self.fault(Space::TextIndex, at, "the delta has no key in text_txn");
        }
        ControlFlow::Continue(())
    }

    /// Check that a key of `text_txn` has its delta.
    fn text_key(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        if row.missing != Some(Missing::Delta) {
            return ControlFlow::Continue(());
        }
        let at = match text::split_txn_key(&row.key) {
            Some((tid, prefix)) => delta_row(&text::delta_key(prefix, tid)),
            None => key_row(&row.key),
        };
        self.fault(Space::TextIndex, at, "the key has no delta");
        ControlFlow::Continue(())
    }

    /// Check a row of `vectors`: its frame under the tag 6, and its delta
    /// in `text_deltas`. The tables of a store with the log can lack a
    /// delta that the log holds, and a pack can remove a delta with its
    /// rows after the read of the chunk: the walk reads the delta and the
    /// row again through the store before it reports a missing delta. A
    /// fork holds no delta at or before its fork tid: the walk checks the
    /// frame of such a row and skips its link.
    fn vector(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        let at = vector_row(&row.key);
        if let Some(problem) = self.frame(KeySpace::Vectors, &row.key, &row.value) {
            self.fault(Space::Vectors, at.clone(), problem);
        }
        if row.missing != Some(Missing::VectorDelta) {
            return ControlFlow::Continue(());
        }
        let Some(parsed) = vectors::split_key(&row.key) else {
            return ControlFlow::Continue(());
        };
        if self
            .store
            .fork_info()
            .is_some_and(|fork| parsed.tid <= fork.tid)
        {
            return ControlFlow::Continue(());
        }
        let backend = &self.store.backend;
        let delta = parsed.delta;
        let found = backend
            .text_rows(Included(delta), Included(delta), 1)
            .map(|rows| !rows.is_empty());
        let kept = backend
            .vector_rows(Included(&row.key), Included(&row.key), 1)
            .map(|rows| !rows.is_empty());
        match (found, kept) {
            (Ok(true), _) | (_, Ok(false)) => {}
            _ => self.fault(Space::Vectors, at, "the vector has no delta in text_deltas"),
        }
        ControlFlow::Continue(())
    }

    /// Check a message in `outbox`.
    fn message(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        if let Some(problem) = self.frame(KeySpace::Outbox, &row.key, &row.value) {
            self.fault(Space::Outbox, message_row(&row.key), problem);
        }
        ControlFlow::Continue(())
    }

    /// Check a consumer in `outbox_consumers`: its frame, and its payload
    /// when the store opened with its key. A scrub without the key checks
    /// the stored bytes only.
    fn consumer(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        let space = KeySpace::OutboxConsumers;
        let problem = self.frame(space, &row.key, &row.value).or_else(|| {
            let frames = self.store.backend.frames();
            let frame = frames.decode(space, &row.key, &row.value).ok()?;
            outbox::decode_consumer(&frame.data)
                .is_none()
                .then_some("the payload of the consumer does not decode")
        });
        if let Some(problem) = problem {
            self.fault(Space::OutboxConsumers, consumer_row(&row.key), problem);
        }
        ControlFlow::Continue(())
    }

    /// Check a part of a derivation in `derivations`.
    fn derivation(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        if let Some(problem) = self.frame(KeySpace::Derivations, &row.key, &row.value) {
            self.fault(Space::Derivations, derivation_row(&row.key), problem);
        }
        ControlFlow::Continue(())
    }

    /// Check a row of `pack_window`: its frame, then in a plain store the
    /// payload of a header and the frames inside the row of a window. The
    /// scrub opens no seal, so on an encrypted store it checks the frame
    /// of the row alone (ADR 0066, section 10). It checks no blob file of
    /// a window: the window keeps no blob record.
    fn window_row(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        let (at, inner) = match window_fault_row(&row.key) {
            Some(found) => found,
            None => {
                self.fault(
                    Space::PackWindow,
                    key_row(&row.key),
                    "the key does not parse",
                );
                return ControlFlow::Continue(());
            }
        };
        if let Some(problem) = self.frame(KeySpace::PackWindow, &row.key, &row.value) {
            self.fault(Space::PackWindow, at, problem);
            return ControlFlow::Continue(());
        }
        let store = self.store;
        let frames = store.backend.frames();
        if frames.is_sealed() {
            return ControlFlow::Continue(());
        }
        let Ok(outer) = frames.decode(KeySpace::PackWindow, &row.key, &row.value) else {
            return ControlFlow::Continue(());
        };
        let Some((space, key)) = inner else {
            // A header: its payload decodes, with the state 0 or 1.
            if window::WindowHeader::decode(&outer.data).is_none() {
                self.fault(
                    Space::PackWindow,
                    at,
                    "the payload of the header does not decode",
                );
            }
            return ControlFlow::Continue(());
        };
        let mut problems = Vec::new();
        match space {
            KeySpace::Records => match window::decode_record(&outer.data) {
                Some((record, blob)) => {
                    problems.extend(self.frame(KeySpace::Records, &key, record));
                    if let Some(blob) = blob {
                        problems.extend(self.frame(KeySpace::Blobs, &key, blob));
                    }
                }
                None => problems.push("the payload of the record does not decode"),
            },
            KeySpace::PackKept => {
                problems.extend(self.frame(KeySpace::PackKept, &key, &outer.data));
                if let Ok(kept) = frames.decode(KeySpace::PackKept, &key, &outer.data) {
                    match window::decode_kept(&kept.data) {
                        Some((_, record, blob)) => {
                            problems.extend(self.frame(KeySpace::Records, &key, record));
                            if let Some(blob) = blob {
                                problems.extend(self.frame(KeySpace::Blobs, &key, blob));
                            }
                        }
                        None => problems.push("the payload of the kept revision does not decode"),
                    }
                }
            }
            _ => problems.extend(self.frame(space, &key, &outer.data)),
        }
        for problem in problems {
            self.fault(Space::PackWindow, at.clone(), problem);
        }
        ControlFlow::Continue(())
    }

    /// Check a mark in `pack_marks`.
    fn mark(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        if let Some(problem) = self.frame(KeySpace::PackMarks, &row.key, &row.value) {
            self.fault(Space::PackMarks, mark_row(&row.key), problem);
        }
        ControlFlow::Continue(())
    }

    /// Check a kept revision in `pack_kept`: its frame, the frame of its
    /// record and of its blob record inside it, then its blob file. The
    /// scrub opens no seal, so on an encrypted store it checks the frame
    /// of the kept revision alone (ADR 0065, section 15).
    fn kept(&mut self, _: Table, row: ScanRow) -> ControlFlow<()> {
        let Ok(key) = <&[u8; 16]>::try_from(row.key.as_slice()) else {
            self.fault(
                Space::PackKept,
                key_row(&row.key),
                "the key is not 16 bytes",
            );
            return ControlFlow::Continue(());
        };
        let (oid, tid) = format::split_record_key(key);
        let at = Row::Record { oid, tid };
        let frames = self.store.backend.frames();
        if frames.is_sealed() {
            if let Some(problem) = self.frame(KeySpace::PackKept, key, &row.value) {
                self.fault(Space::PackKept, at, problem);
            }
            return ControlFlow::Continue(());
        }
        self.report.frames += 1;
        let outer = match frames.decode(KeySpace::PackKept, key, &row.value) {
            Ok(outer) => outer,
            Err(error) => {
                self.fault(Space::PackKept, at, frame_problem(error));
                return ControlFlow::Continue(());
            }
        };
        let Some((_, record, blob)) = window::decode_kept(&outer.data) else {
            self.fault(
                Space::PackKept,
                at,
                "the payload of the kept revision does not decode",
            );
            return ControlFlow::Continue(());
        };
        if let Some(problem) = self.frame(KeySpace::Records, key, record) {
            self.fault(Space::PackKept, at.clone(), problem);
        }
        let Some(blob) = blob else {
            return ControlFlow::Continue(());
        };
        self.report.frames += 1;
        let blob = match self
            .store
            .backend
            .frames()
            .decode(KeySpace::Blobs, key, blob)
        {
            Ok(frame) => format::blob::decode_blob(&frame.data)
                .map_err(|_| "the blob record is not 40 bytes"),
            Err(error) => Err(frame_problem(error)),
        };
        match blob {
            Ok(blob) => self.blob_file(oid, tid, blob),
            Err(problem) => {
                self.fault(Space::PackKept, at, problem);
                ControlFlow::Continue(())
            }
        }
    }

    /// Check the entries of the write-ahead log after the folded tid.
    fn log(&mut self) -> ControlFlow<()> {
        let store = self.store;
        store.backend.scrub_log(&mut |item| {
            match item {
                LogItem::Entry { bytes, frames } => {
                    self.report.log_entries += 1;
                    self.report.bytes += bytes;
                    self.report.frames += frames;
                }
                LogItem::Fault { tid, problem } => {
                    self.fault(Space::Log, Row::Txn { tid }, problem);
                }
            }
            self.tell()
        })
    }
}

/// Why the check of a blob file failed.
enum BlobFault {
    /// The file is missing.
    Missing,
    /// The size or the BLAKE3 hash of the file does not match.
    Damaged,
    /// The stored bytes of a sealed file do not pass their check.
    Sealed,
    /// The file does not read: the text of the error, which names no path.
    Unread(String),
}

/// Return the key space of the rows of `table`.
fn space_of(table: Table) -> Space {
    match table {
        Table::Records => Space::Records,
        Table::Blobs => Space::Blobs,
        Table::Txns => Space::Txns,
        Table::TxnOids => Space::TxnIndex,
        Table::Sequences => Space::Sequences,
        Table::Kv(flavour) => Space::kv(flavour),
        Table::TextDeltas => Space::TextDeltas,
        Table::TextTxn => Space::TextIndex,
        Table::Vectors => Space::Vectors,
        Table::Outbox => Space::Outbox,
        Table::OutboxConsumers => Space::OutboxConsumers,
        Table::Derivations => Space::Derivations,
        Table::PackWindow => Space::PackWindow,
        Table::PackMarks => Space::PackMarks,
        Table::PackKept => Space::PackKept,
    }
}

/// Return the text of the fault of a frame that `error` refused.
fn frame_problem(error: FrameError) -> &'static str {
    match error {
        FrameError::Unsupported { .. } => "the frame has a header byte that this build cannot read",
        FrameError::Version(_) => "the frame has a version byte that this build does not read",
        FrameError::Branch(_) => "the frame has a branch id other than the branch id of the store",
        FrameError::Unsealed => "the frame of an encrypted store has no seal",
        _ => "the frame fails its checksum",
    }
}

/// The key space and the key that a row of a window comes from.
type WindowSource = (KeySpace, Vec<u8>);

/// Return the row of the fault of the row `key` of `pack_window`, and for
/// a row of a window the key space and the key that the row comes from.
/// A key that does not parse gives `None`.
fn window_fault_row(key: &[u8]) -> Option<(Row, Option<WindowSource>)> {
    if key.first() == Some(&0) {
        let pack = Tid(u64::from_be_bytes(key.get(1..)?.try_into().ok()?));
        return Some((Row::Header { pack }, None));
    }
    let (space, pack, inner) = window::split_row_key(key)?;
    let (of, row) = match space {
        KeySpace::Records | KeySpace::PackKept => {
            let (oid, tid) = format::split_record_key(inner.try_into().ok()?);
            let of = match space {
                KeySpace::Records => Space::Records,
                _ => Space::PackKept,
            };
            (of, Row::Record { oid, tid })
        }
        KeySpace::Txns => {
            let tid = Tid(u64::from_be_bytes(inner.try_into().ok()?));
            (Space::Txns, Row::Txn { tid })
        }
        KeySpace::TextDeltas => (Space::TextDeltas, delta_row(inner)),
        _ => (Space::PackMarks, mark_row(inner)),
    };
    let row = Row::Window {
        pack,
        space: of,
        row: Box::new(row),
    };
    Some((row, Some((space, inner.to_vec()))))
}

/// Return the row of a key that does not decode: the hash of the key.
fn key_row(key: &[u8]) -> Row {
    Row::Key { hash: xxh3_64(key) }
}

/// Return the row of a namespace row under `key`: its namespace and the
/// hash of its key in the namespace.
fn kv_row(key: &[u8]) -> Row {
    match format::split_kv_key(key) {
        Some((name, in_namespace)) => Row::Kv {
            namespace: std::str::from_utf8(name).ok().map(str::to_owned),
            key_hash: xxh3_64(in_namespace),
        },
        None => Row::Kv {
            namespace: None,
            key_hash: xxh3_64(key),
        },
    }
}

/// Return the row of the delta under `key`, a key of `text_deltas`.
fn delta_row(key: &[u8]) -> Row {
    match text::split_key(key) {
        Some((parts, _, tid)) => Row::Text {
            catalog: parts.catalog,
            index: parts.index.to_owned(),
            rid: parts.rid,
            tid,
        },
        None => key_row(key),
    }
}

/// Return the row of the vector under `key`, a key of `vectors`.
fn vector_row(key: &[u8]) -> Row {
    match vectors::split_key(key) {
        Some(parts) => Row::Vector {
            catalog: parts.catalog,
            index: parts.index.to_owned(),
            rid: parts.rid,
            tid: parts.tid,
            model: parts.model.to_owned(),
            number: parts.number,
        },
        None => key_row(key),
    }
}

/// Return the row of the message under `key`, a key of `outbox`.
fn message_row(key: &[u8]) -> Row {
    match outbox::split_message_key(key) {
        Some(parts) => Row::Message {
            topic: parts.topic.to_owned(),
            tid: parts.tid,
            index: parts.index,
        },
        None => key_row(key),
    }
}

/// Return the row of the consumer under `key`, a key of
/// `outbox_consumers`.
fn consumer_row(key: &[u8]) -> Row {
    match outbox::split_consumer_key(key) {
        Some((topic, consumer)) => Row::Consumer {
            topic: topic.to_owned(),
            consumer: consumer.to_owned(),
        },
        None => key_row(key),
    }
}

/// Return the row of the mark under `key`, a key of `pack_marks`.
fn mark_row(key: &[u8]) -> Row {
    match window::split_mark_key(key) {
        Some((oid, tid, owner)) => Row::Mark {
            oid,
            tid,
            owner: owner.to_owned(),
        },
        None => key_row(key),
    }
}

/// Return the row of the part of a derivation under `key`, a key of
/// `derivations`.
fn derivation_row(key: &[u8]) -> Row {
    match outbox::split_derivation_key(key) {
        Some(parts) => Row::Derivation {
            oid: parts.oid,
            tid: parts.tid,
            kind: parts.kind.to_owned(),
            name: parts.name.to_owned(),
            part: parts.part,
        },
        None => key_row(key),
    }
}
