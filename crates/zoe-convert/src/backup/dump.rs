//! The layout of a dump file (ADR 0030): its writer and its reader.
//!
//! The dump of an encrypted store is a sealed dump (ADR 0065, section 11):
//! its content is the plain dump, which never reaches a file in plain
//! bytes. The writer seals each chunk before it writes it, and the reader
//! opens each chunk before it reads the plain dump in it.

use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use zoe_core::crypt::{
    SEALED_DUMP_HEAD_LEN, SEALED_DUMP_MAGIC, SealedDumpHead, SealedDumpReader, SealedDumpWriter,
    WrappingKey, check_sealed_dump,
};
use zoe_core::{
    BlobRecord, DurableRow, LiveText, MAX_OWNER_LEN, Mark, Oid, Store, TextDelta, Tid, ZoeError,
};

use super::Backup;
use super::chain::{DumpFile, Kind};
use super::damaged;
use crate::Error;
use crate::fsutil::{CHUNK, io_error};
use crate::walk::{each_durable_row, each_kept, each_mark};

/// The first 8 bytes of a dump file: the name of the format, then its
/// version, 6. A restore refuses a file with other bytes there.
pub(super) const MAGIC: &[u8; 8] = b"ZOEDUMP\x06";

/// The versions before 6 that a reader names when it refuses them: 2, 3,
/// 4 and 5. A dump of version 1 is a file that is not a dump.
const OLD_VERSIONS: [u8; 4] = [2, 3, 4, 5];

/// The length of the header: the magic, then two tids.
pub(super) const HEADER: usize = 24;

/// The length of a BLAKE3 hash.
pub(super) const HASH: usize = 32;

/// The tag of the pack watermark, the first entry of the file.
const WATERMARK: u8 = b'W';
/// The tag of the end of a sequence.
const SEQUENCE: u8 = b'S';
/// The tag of a durable row of a KV namespace.
const DURABLE: u8 = b'K';
/// The tag of a mark.
const MARK: u8 = b'M';
/// The tag of a kept revision.
const KEPT: u8 = b'P';
/// The tag of a kept revision with its blob.
const KEPT_BLOB: u8 = b'Q';
/// The tag of a transaction.
const TRANSACTION: u8 = b'T';
/// The tag of a record that holds a pickle.
const RECORD: u8 = b'R';
/// The tag of a deletion.
const DELETION: u8 = b'D';
/// The tag of a record with its blob.
const BLOB: u8 = b'B';
/// The tag of a text delta.
const TEXT: u8 = b'X';
/// The tag of an unindex.
const UNINDEX: u8 = b'Y';
/// The tag of a clear delta.
const CLEAR: u8 = b'C';
/// The tag of a vector of a passage of a text delta.
const VECTOR: u8 = b'V';
/// The tag of the end of the file. The hash follows it.
const END: u8 = b'E';

/// The reason of a dump whose hash does not match.
const NO_MATCH: &str = "the checksum does not match: the file is damaged";

/// Check the hash at the end of the dump file `dump` against every byte
/// before it. The pass reads the file as a stream and reads no length of
/// the file, so a damaged length allocates nothing. It needs no key: the
/// trailer of a sealed dump covers its stored bytes.
pub(super) fn check_hash(dump: &DumpFile) -> Result<(), Error> {
    let path = &dump.path;
    let io = |source| io_error(path, source);
    let file = File::open(path).map_err(io)?;
    if let Kind::Sealed(_) = dump.kind {
        let sound = check_sealed_dump(BufReader::with_capacity(CHUNK, file)).map_err(io)?;
        return match sound {
            true => Ok(()),
            false => Err(damaged(path, NO_MATCH.to_owned())),
        };
    }
    let len = file.metadata().map_err(io)?.len();
    let Some(body) = len
        .checked_sub(HASH as u64)
        .filter(|&body| body > HEADER as u64)
    else {
        return Err(damaged(path, "the file is too short for a dump".to_owned()));
    };
    let mut reader = BufReader::with_capacity(CHUNK, file);
    let mut hasher = blake3::Hasher::new();
    let read = io::copy(&mut (&mut reader).take(body), &mut hasher).map_err(io)?;
    let mut hash = [0; HASH];
    let complete = read == body && reader.read_exact(&mut hash).is_ok();
    if !complete || hash != *hasher.finalize().as_bytes() {
        return Err(damaged(path, NO_MATCH.to_owned()));
    }
    Ok(())
}

/// Read the header of the dump file `path`: its two tids and its kind. A
/// sealed dump gives them without the key.
pub(super) fn read_header(path: &Path) -> Result<(Tid, Tid, Kind), Error> {
    let mut file = File::open(path).map_err(|source| io_error(path, source))?;
    let mut header = [0; HEADER];
    read_head(&mut file, path, &mut header)?;
    if header[..7] != SEALED_DUMP_MAGIC[..7] {
        let (after, last) = parse_header(path, &header)?;
        return Ok((after, last, Kind::Plain));
    }
    if header[..8] != SEALED_DUMP_MAGIC[..] {
        let reason = format!(
            "a sealed dump of version {}, which this build does not read",
            header[7]
        );
        return Err(damaged(path, reason));
    }
    let mut head = [0; SEALED_DUMP_HEAD_LEN];
    head[..HEADER].copy_from_slice(&header);
    read_head(&mut file, path, &mut head[HEADER..])?;
    let head = SealedDumpHead::read(&head).map_err(|error| sealed_error(path, error))?;
    Ok((head.after, head.last, Kind::Sealed(head.key_id)))
}

/// Fill `head` from `file`, the dump file `path`.
fn read_head(file: &mut File, path: &Path, head: &mut [u8]) -> Result<(), Error> {
    match file.read_exact(head) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
            Err(damaged(path, "the file ends inside the header".to_owned()))
        }
        Err(error) => Err(io_error(path, error)),
    }
}

/// Return the error of the sealed dump `path` for the error `error` of
/// the store: `Dump` for a head that does not read, and `WrongKey` with
/// the path of the dump.
fn sealed_error(path: &Path, error: ZoeError) -> Error {
    match error {
        ZoeError::Format(reason) => damaged(path, reason),
        ZoeError::WrongKey { store, given, .. } => Error::Store(ZoeError::WrongKey {
            store,
            given,
            folder: Some(path.to_owned()),
        }),
        error => Error::Store(error),
    }
}

/// Check the magic of `header` and return its two tids.
fn parse_header(path: &Path, header: &[u8; HEADER]) -> Result<(Tid, Tid), Error> {
    if header[..7] == MAGIC[..7] && OLD_VERSIONS.contains(&header[7]) {
        let reason = format!(
            "a dump of version {}, which this build does not read: \
             write a new full dump into a new directory",
            header[7]
        );
        return Err(damaged(path, reason));
    }
    if header[..8] != MAGIC[..] {
        return Err(damaged(path, "not a dump file of ZOE".to_owned()));
    }
    let tid = |at: usize| Tid(u64::from_be_bytes(header[at..at + 8].try_into().unwrap()));
    Ok((tid(8), tid(16)))
}

/// Write the dump of the transactions of `store` after `after` up to
/// `last` into the new file `path`, and sync it. The dump of an encrypted
/// store is a sealed dump under the wrapping key that opened the store:
/// without that key, the call fails with `KeyRequired` and writes nothing.
pub(super) fn write_dump(
    store: &Store,
    path: &Path,
    after: Tid,
    last: Tid,
    report: &mut Backup,
) -> Result<(), Error> {
    let key = match store.is_encrypted() {
        true => Some(store.wrapping_key().ok_or(ZoeError::KeyRequired)?),
        false => None,
    };
    let mut out = DumpWriter::create(path, key, after, last, store.pack_watermark()?)?;

    for name in store.sequence_names()? {
        let Some(end) = store.sequence_end(&name)? else {
            continue;
        };
        out.sequence(&name, end)?;
        report.sequences += 1;
    }

    // Every durable row, as the store holds it after its last tid. For an
    // exact dump, no writer changes the store during the call.
    each_durable_row(store, |row| {
        out.durable(&row)?;
        report.durable_rows += 1;
        Ok(())
    })?;

    // Every mark and every kept revision, as the store holds them after its
    // last tid (ADR 0066, section 10).
    each_mark(store, |mark| {
        out.mark(&mark)?;
        report.marks += 1;
        Ok(())
    })?;
    each_kept(store, |kept| {
        let (oid, tid) = (kept.oid, kept.tid);
        let data = store.load_serial(oid, tid)?;
        let blob = store.load_blob(oid, tid)?;
        out.kept(oid, tid, kept.pack, &data, blob)?;
        if let Some(blob) = blob {
            out.blob(store.open_blob(oid, tid)?, blob.size, oid, tid)?;
            report.blobs += 1;
            report.blob_bytes += blob.size;
        }
        report.kept += 1;
        Ok(())
    })?;

    // `after` is below `last`, so the next tid exists.
    for txn in store.iterator(Some(Tid(after.0 + 1)), Some(last))? {
        let txn = txn?;
        let row = [&txn.user[..], &txn.description, &txn.extension];
        out.transaction(txn.tid, row, txn.records.len())?;
        for record in &txn.records {
            let data = record.data.as_deref();
            let blob = match data {
                Some(_) => store.load_blob(record.oid, txn.tid)?,
                None => None,
            };
            out.record(record.oid, data, blob)?;
            if let Some(blob) = blob {
                let reader = store.open_blob(record.oid, txn.tid)?;
                out.blob(reader, blob.size, record.oid, txn.tid)?;
                report.blobs += 1;
                report.blob_bytes += blob.size;
            }
            report.records += 1;
        }
        let deltas = store.text_deltas_at(txn.tid)?;
        for delta in &deltas {
            out.delta(delta)?;
            report.deltas += 1;
        }
        // The vectors of the text deltas come after the deltas, in the key
        // order of `vectors`: the deltas are in the key order of
        // `text_deltas`, and the rows of each delta in their key order.
        for delta in &deltas {
            let (Some(rid), Some(_)) = (delta.rid, &delta.text) else {
                continue;
            };
            for model in store.delta_vectors(delta.catalog, &delta.index, rid, txn.tid)? {
                let payloads = model.rows.iter().map(|row| &row.payload[..]);
                report.vectors +=
                    out.vectors(delta.catalog, &delta.index, rid, &model.model, payloads)?;
            }
        }
        report.transactions += 1;
    }
    out.finish()
}

/// The layout of the entries of a dump. `DumpWriter` writes them into a
/// dump file, and `Scratch` into a scratch file, which goes into a dump
/// file later.
pub(super) trait Entries {
    /// Write `bytes`.
    fn put(&mut self, bytes: &[u8]) -> Result<(), Error>;

    /// Return the path that an error names.
    fn path(&self) -> &Path;

    /// Write the length of `bytes` in 4 bytes, then `bytes`.
    fn bytes(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let Ok(len) = u32::try_from(bytes.len()) else {
            let error = io::Error::new(ErrorKind::InvalidInput, "a field of 4 GiB or more");
            return Err(io_error(self.path(), error));
        };
        self.put(&len.to_be_bytes())?;
        self.put(bytes)
    }

    /// Write the end `end` of the sequence `name`.
    fn sequence(&mut self, name: &str, end: u64) -> Result<(), Error> {
        self.put(&[SEQUENCE])?;
        self.bytes(name.as_bytes())?;
        self.put(&end.to_be_bytes())
    }

    fn durable(&mut self, row: &DurableRow) -> Result<(), Error> {
        self.put(&[DURABLE])?;
        self.bytes(row.name.as_bytes())?;
        self.bytes(&row.key)?;
        self.bytes(&row.payload)
    }

    fn mark(&mut self, mark: &Mark) -> Result<(), Error> {
        self.put(&[MARK])?;
        self.put(&mark.oid.0.to_be_bytes())?;
        self.put(&mark.tid.0.to_be_bytes())?;
        self.bytes(mark.owner.as_bytes())?;
        self.put(&mark.set.0.to_be_bytes())
    }

    /// Write a kept revision. The bytes of its blob follow.
    fn kept(
        &mut self,
        oid: Oid,
        tid: Tid,
        pack: Tid,
        data: &[u8],
        blob: Option<BlobRecord>,
    ) -> Result<(), Error> {
        self.put(&[if blob.is_some() { KEPT_BLOB } else { KEPT }])?;
        self.put(&oid.0.to_be_bytes())?;
        self.put(&tid.0.to_be_bytes())?;
        self.put(&pack.0.to_be_bytes())?;
        self.bytes(data)?;
        self.blob_record(blob)
    }

    /// Write the header of a transaction with `records` records. `row`
    /// holds its user, its description and its extension.
    fn transaction(&mut self, tid: Tid, row: [&[u8]; 3], records: usize) -> Result<(), Error> {
        self.put(&[TRANSACTION])?;
        self.put(&tid.0.to_be_bytes())?;
        for field in row {
            self.bytes(field)?;
        }
        self.put(&(records as u64).to_be_bytes())
    }

    /// Write a record, or a deletion for no data. The bytes of its blob
    /// follow.
    fn record(
        &mut self,
        oid: Oid,
        data: Option<&[u8]>,
        blob: Option<BlobRecord>,
    ) -> Result<(), Error> {
        let tag = match (data, blob) {
            (None, _) => DELETION,
            (Some(_), None) => RECORD,
            (Some(_), Some(_)) => BLOB,
        };
        self.put(&[tag])?;
        self.put(&oid.0.to_be_bytes())?;
        match data {
            Some(data) => {
                self.bytes(data)?;
                self.blob_record(blob)
            }
            None => Ok(()),
        }
    }

    fn blob_record(&mut self, blob: Option<BlobRecord>) -> Result<(), Error> {
        let Some(blob) = blob else {
            return Ok(());
        };
        self.put(&blob.size.to_be_bytes())?;
        self.put(&blob.hash)
    }

    /// Write the entry of `delta`: `X` for a text delta, `Y` for an
    /// unindex, `C` for a clear delta. The rid is a signed 32-bit
    /// big-endian int.
    fn delta(&mut self, delta: &TextDelta) -> Result<(), Error> {
        let tag = match (delta.rid, &delta.text) {
            (None, _) => CLEAR,
            (Some(_), None) => UNINDEX,
            (Some(_), Some(_)) => TEXT,
        };
        self.put(&[tag])?;
        self.put(&delta.catalog.0.to_be_bytes())?;
        self.bytes(delta.index.as_bytes())?;
        if let Some(text) = &delta.text {
            self.bytes(text.language.as_bytes())?;
            self.bytes(text.text.as_bytes())?;
        }
        if let Some(rid) = delta.rid {
            self.put(&rid.to_be_bytes())?;
        }
        Ok(())
    }

    /// Write the vectors of one text delta and one model, with the numbers
    /// 0 to n − 1, and return n.
    fn vectors<'p>(
        &mut self,
        catalog: Oid,
        index: &str,
        rid: i32,
        model: &str,
        payloads: impl Iterator<Item = &'p [u8]>,
    ) -> Result<u64, Error> {
        let mut written = 0;
        for (number, payload) in (0u32..).zip(payloads) {
            self.put(&[VECTOR])?;
            self.put(&catalog.0.to_be_bytes())?;
            self.bytes(index.as_bytes())?;
            self.put(&rid.to_be_bytes())?;
            self.bytes(model.as_bytes())?;
            self.put(&number.to_be_bytes())?;
            self.bytes(payload)?;
            written += 1;
        }
        Ok(written)
    }
}

/// A file that a backup writes: plain, or sealed.
pub(super) enum Out {
    Plain(BufWriter<File>),
    /// The writer seals each chunk of the plain dump, and keeps at most
    /// one chunk of plain bytes in memory. Its key and its hasher make it
    /// large, so it lives on the heap.
    Sealed(Box<SealedDumpWriter<File>>),
}

impl Out {
    /// Write into `file`, a new file of the tids after `after` up to
    /// `last`: plain, or sealed under `key`.
    pub(super) fn new(
        file: File,
        key: Option<&WrappingKey>,
        after: Tid,
        last: Tid,
    ) -> io::Result<Self> {
        Ok(match key {
            None => Out::Plain(BufWriter::new(file)),
            Some(key) => Out::Sealed(Box::new(SealedDumpWriter::new(file, key, after, last)?)),
        })
    }

    /// Write the bytes that the writer holds, the last chunk and the
    /// trailer of a sealed dump included, and return the file.
    pub(super) fn finish(self) -> io::Result<File> {
        match self {
            Out::Plain(out) => out.into_inner().map_err(|e| e.into_error()),
            Out::Sealed(out) => out.finish(),
        }
    }
}

impl Write for Out {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Out::Plain(out) => out.write(buf),
            Out::Sealed(out) => out.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Out::Plain(out) => out.flush(),
            Out::Sealed(out) => out.flush(),
        }
    }
}

/// The writer of a dump file. It hashes each byte of the plain dump that
/// it writes.
pub(super) struct DumpWriter<'a> {
    path: &'a Path,
    out: Out,
    hasher: blake3::Hasher,
}

impl Entries for DumpWriter<'_> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.hasher.update(bytes);
        self.out
            .write_all(bytes)
            .map_err(|source| io_error(self.path, source))
    }

    fn path(&self) -> &Path {
        self.path
    }
}

impl<'a> DumpWriter<'a> {
    /// Create the dump file `path` of the tids after `after` up to `last`,
    /// sealed under `key` when there is one. Write its header and the pack
    /// watermark.
    pub(super) fn create(
        path: &'a Path,
        key: Option<&WrappingKey>,
        after: Tid,
        last: Tid,
        watermark: Tid,
    ) -> Result<Self, Error> {
        let io = |source| io_error(path, source);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(io)?;
        let mut out = Self {
            path,
            out: Out::new(file, key, after, last).map_err(io)?,
            hasher: blake3::Hasher::new(),
        };
        out.put(MAGIC)?;
        out.put(&after.0.to_be_bytes())?;
        out.put(&last.0.to_be_bytes())?;
        // The pack watermark comes first, also when it is 0. So a reader
        // has it without a read of the rest of the file.
        out.put(&[WATERMARK])?;
        out.put(&watermark.0.to_be_bytes())?;
        Ok(out)
    }

    /// Copy the `size` bytes of the blob of `oid` at `tid` from `blob`.
    /// The reader of the store checks the size and the hash at the end.
    pub(super) fn blob(
        &mut self,
        mut blob: impl Read,
        size: u64,
        oid: Oid,
        tid: Tid,
    ) -> Result<(), Error> {
        let mut buf = vec![0; CHUNK];
        let mut copied = 0u64;
        loop {
            let n = match blob.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(store_error(error)),
            };
            self.put(&buf[..n])?;
            copied += n as u64;
        }
        if copied != size {
            return Err(Error::Store(ZoeError::CorruptBlob { oid, tid }));
        }
        Ok(())
    }

    /// Write the end tag and the hash of every byte before it, and sync
    /// the file.
    pub(super) fn finish(mut self) -> Result<(), Error> {
        self.put(&[END])?;
        let hash = self.hasher.finalize();
        let path = self.path;
        let io = |source| io_error(path, source);
        self.out.write_all(hash.as_bytes()).map_err(io)?;
        let file = self.out.finish().map_err(io)?;
        file.sync_all().map_err(io)
    }
}

/// Return the error of a read or a write of a file of the store: the error
/// of the store that `error` holds, or `error` itself.
fn store_error(error: io::Error) -> Error {
    if !error.get_ref().is_some_and(|inner| inner.is::<ZoeError>()) {
        return Error::Store(error.into());
    }
    let kind = error.kind();
    match error.into_inner().map(|inner| inner.downcast::<ZoeError>()) {
        Some(Ok(inner)) => Error::Store(*inner),
        Some(Err(inner)) => Error::Store(io::Error::new(kind, inner).into()),
        None => Error::Store(io::Error::from(kind).into()),
    }
}

/// One entry of a dump file.
pub(super) enum Entry {
    /// The end of a sequence.
    Sequence { name: String, end: u64 },
    /// A durable row of a KV namespace.
    Durable(DurableRow),
    /// A mark.
    Mark(Mark),
    /// A kept revision. When it has a blob, `DumpReader::blob` reads the
    /// bytes.
    Kept {
        oid: Oid,
        tid: Tid,
        /// The tid of the pack that moved it.
        pack: Tid,
        /// The pickle. It is never empty.
        data: Vec<u8>,
        /// The size and the hash of the blob.
        blob: Option<BlobRecord>,
    },
    /// The header of a transaction. Its records follow.
    Transaction(Head),
    /// A record. When it has a blob, `DumpReader::blob` reads the bytes.
    Record {
        oid: Oid,
        /// The pickle. It is `None` for a deletion.
        data: Option<Vec<u8>>,
        /// The size and the hash of the blob.
        blob: Option<BlobRecord>,
    },
    /// A delta of the transaction before it.
    Delta(TextDelta),
    /// A vector of a text delta of the transaction before it.
    Vector(DumpedVector),
    /// The end of the file. The hash matches.
    End,
}

/// The header of a transaction in a dump file.
pub(super) struct Head {
    pub(super) tid: Tid,
    pub(super) user: Vec<u8>,
    pub(super) description: Vec<u8>,
    pub(super) extension: Vec<u8>,
    pub(super) records: u64,
}

/// The entry of one vector in a dump file: one row of `vectors` of a text
/// delta of its transaction.
pub(super) struct DumpedVector {
    pub(super) catalog: Oid,
    pub(super) index: String,
    pub(super) rid: i32,
    pub(super) model: String,
    /// The payload of the row, byte for byte. The reader checks that the
    /// rows of one delta and one model follow each other with the
    /// numbers 0 to n − 1.
    pub(super) payload: Vec<u8>,
}

/// Where a reader is in a dump file.
#[derive(Clone, Copy)]
enum State {
    /// Before the first transaction: sequences, durable rows, marks and
    /// kept revisions come here.
    Sequences,
    /// Inside a transaction: `left` records follow, after the oid `oid`.
    Records { left: u64, oid: Option<Oid> },
    /// After the records of a transaction: its deltas, its vectors, or
    /// the next transaction.
    Transactions,
    /// After the end.
    Ended,
}

/// A reader that feeds each byte that it gives to a BLAKE3 hasher.
struct Hashed<R> {
    inner: R,
    hasher: blake3::Hasher,
    /// The number of bytes read.
    pos: u64,
}

impl<R: Read> Read for Hashed<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        self.pos += n as u64;
        Ok(n)
    }
}

/// The reader of a dump file. It checks the grammar of the file, the hash
/// of each blob and the hash of the file. For a sealed dump, it reads the
/// plain dump in it, and checks the hash of that plain dump.
pub(super) struct DumpReader {
    path: PathBuf,
    input: Hashed<Box<dyn Read>>,
    last: Tid,
    /// The pack watermark of the store when the backup wrote the dump, or
    /// `Tid::ZERO` for a store that was never packed.
    pub(super) watermark: Tid,
    state: State,
    /// The tid of the last transaction read, or the last tid of the dump
    /// before.
    tid: Tid,
    /// The blob of the last record or kept revision, with its oid and its
    /// tid, which the caller did not read yet.
    blob: Option<(Oid, Tid, BlobRecord)>,
    /// The key of the last mark: the oid, the tid and the owner.
    mark: Option<(Oid, Tid, String)>,
    /// The oid and the tid of the last kept revision.
    kept: Option<(Oid, Tid)>,
    /// The key without its tid of the last delta of the transaction, in
    /// `text_deltas`.
    delta_key: Option<Vec<u8>>,
    /// The keys without their tid of the text deltas of the transaction,
    /// in their order: the delta of each vector is one of them.
    texts: Vec<Vec<u8>>,
    /// The place in `texts` of the delta of the last vector.
    text_at: usize,
    /// The key without its tid and its number of the last vector of the
    /// transaction, and its number. After the first vector, no delta
    /// comes.
    vector_key: Option<(Vec<u8>, u32)>,
}

impl DumpReader {
    /// Open the dump file `dump`, and read its header and its pack
    /// watermark. A sealed dump opens with the wrapping key `key` only:
    /// without a key, the call fails with `KeyRequired`, and with another
    /// key with `WrongKey`, which names the dump file.
    pub(super) fn open(dump: &DumpFile, key: Option<&WrappingKey>) -> Result<Self, Error> {
        let path = &dump.path;
        let io = |source| io_error(path, source);
        let file = File::open(path).map_err(io)?;
        let inner: Box<dyn Read> = match dump.kind {
            Kind::Plain => Box::new(BufReader::with_capacity(CHUNK, file)),
            Kind::Sealed(_) => {
                let len = file.metadata().map_err(io)?.len();
                let sealed = SealedDumpReader::open(file, len, key)
                    .map_err(|error| sealed_error(path, error))?;
                let head = sealed.head();
                if (head.after, head.last) != (dump.after, dump.last) {
                    let reason = "the head names other tids than the file name";
                    return Err(damaged(path, reason.to_owned()));
                }
                Box::new(sealed)
            }
        };
        let mut reader = Self {
            path: path.clone(),
            input: Hashed {
                inner,
                hasher: blake3::Hasher::new(),
                pos: 0,
            },
            last: dump.last,
            watermark: Tid::ZERO,
            state: State::Sequences,
            tid: dump.after,
            blob: None,
            mark: None,
            kept: None,
            delta_key: None,
            texts: Vec::new(),
            text_at: 0,
            vector_key: None,
        };
        let mut header = [0; HEADER];
        reader.exact(&mut header, "the header")?;
        if parse_header(path, &header)? != (dump.after, dump.last) {
            let reason = "the header names other tids than the file name";
            return Err(reader.damaged(reason.to_owned()));
        }
        reader.watermark = reader.watermark_entry()?;
        Ok(reader)
    }

    /// Read the pack watermark, the first entry of the file. A pack never
    /// goes past the last tid of its store, so the watermark is at or
    /// before the last tid of the dump.
    fn watermark_entry(&mut self) -> Result<Tid, Error> {
        let tag = self.u8("the pack watermark")?;
        if tag != WATERMARK {
            let reason = format!("an unexpected tag {tag:#04x}, not the pack watermark");
            return Err(self.damaged(reason));
        }
        let watermark = Tid(self.u64("the pack watermark")?);
        if watermark > self.last {
            let reason = format!(
                "the pack watermark {} is after tid {}",
                watermark.hex(),
                self.last.hex()
            );
            return Err(self.damaged(reason));
        }
        Ok(watermark)
    }

    /// Return the next entry. A blob that the caller did not read is read
    /// and checked first.
    pub(super) fn next(&mut self) -> Result<Entry, Error> {
        if self.blob.is_some() {
            self.blob(&mut io::sink())?;
        }
        match self.state {
            State::Records { left, oid } => return self.record(left, oid),
            State::Ended => return Err(self.damaged("a read after the end".to_owned())),
            State::Sequences | State::Transactions => {}
        }
        let at = self.input.pos;
        let tag = self.u8("an entry")?;
        match (tag, self.state) {
            (SEQUENCE, State::Sequences) => {
                let name = self.field("the name of a sequence")?;
                let end = self.u64("the end of a sequence")?;
                let Ok(name) = String::from_utf8(name) else {
                    let reason = format!("the name of the sequence at offset {at} is not UTF-8");
                    return Err(self.damaged(reason));
                };
                Ok(Entry::Sequence { name, end })
            }
            (DURABLE, State::Sequences) => {
                let name = self.field("the name of a namespace")?;
                let key = self.field("a key of a namespace")?;
                let payload = self.field("a value of a namespace")?;
                let Ok(name) = String::from_utf8(name) else {
                    let reason = format!("the name of the namespace at offset {at} is not UTF-8");
                    return Err(self.damaged(reason));
                };
                Ok(Entry::Durable(DurableRow { name, key, payload }))
            }
            (MARK, State::Sequences) => self.mark(at),
            (KEPT | KEPT_BLOB, State::Sequences) => self.kept(tag, at),
            (TRANSACTION, State::Sequences | State::Transactions) => self.transaction(at),
            (TEXT | UNINDEX | CLEAR, State::Transactions) if self.vector_key.is_none() => {
                self.delta(tag, at)
            }
            (VECTOR, State::Transactions) => self.vector(at),
            (END, State::Sequences | State::Transactions) => self.end(),
            _ => Err(self.damaged(format!("an unexpected tag {tag:#04x} at offset {at}"))),
        }
    }

    /// Read the header of a transaction, after its tag at offset `at`.
    fn transaction(&mut self, at: u64) -> Result<Entry, Error> {
        let tid = Tid(self.u64("a transaction")?);
        if tid <= self.tid || tid > self.last {
            let reason = format!(
                "transaction {} at offset {at} is not after tid {} and at or before tid {}",
                tid.hex(),
                self.tid.hex(),
                self.last.hex()
            );
            return Err(self.damaged(reason));
        }
        self.tid = tid;
        self.delta_key = None;
        self.texts.clear();
        self.text_at = 0;
        self.vector_key = None;
        let user = self.field("a user")?;
        let description = self.field("a description")?;
        let extension = self.field("an extension")?;
        let records = self.u64("a transaction")?;
        self.state = if records == 0 {
            State::Transactions
        } else {
            State::Records {
                left: records,
                oid: None,
            }
        };
        Ok(Entry::Transaction(Head {
            tid,
            user,
            description,
            extension,
            records,
        }))
    }

    /// Read a record of a transaction that has `left` records to read, the
    /// last one of `before`.
    fn record(&mut self, left: u64, before: Option<Oid>) -> Result<Entry, Error> {
        let at = self.input.pos;
        let tag = self.u8("a record")?;
        if !matches!(tag, RECORD | DELETION | BLOB) {
            let reason = format!("an unexpected tag {tag:#04x} at offset {at}, not a record");
            return Err(self.damaged(reason));
        }
        let oid = Oid(self.u64("a record")?);
        if before.is_some_and(|before| oid <= before) {
            let reason = format!("the records are not in oid order at offset {at}");
            return Err(self.damaged(reason));
        }
        self.state = match left - 1 {
            0 => State::Transactions,
            left => State::Records {
                left,
                oid: Some(oid),
            },
        };
        if tag == DELETION {
            return Ok(Entry::Record {
                oid,
                data: None,
                blob: None,
            });
        }
        let data = self.field("a pickle")?;
        if data.is_empty() {
            let reason = format!("the record at offset {at} has an empty pickle");
            return Err(self.damaged(reason));
        }
        if tag == RECORD {
            return Ok(Entry::Record {
                oid,
                data: Some(data),
                blob: None,
            });
        }
        let size = self.u64("a blob")?;
        let mut hash = [0; HASH];
        self.exact(&mut hash, "a blob")?;
        let blob = BlobRecord { hash, size };
        self.blob = Some((oid, self.tid, blob));
        Ok(Entry::Record {
            oid,
            data: Some(data),
            blob: Some(blob),
        })
    }

    /// Read a mark, after its tag at offset `at`. The marks come in key
    /// order: by oid, then tid, then the length of the owner, then its
    /// bytes, each mark after the mark before it.
    fn mark(&mut self, at: u64) -> Result<Entry, Error> {
        let oid = Oid(self.u64("a mark")?);
        let tid = Tid(self.u64("a mark")?);
        let owner = self.text_field("the owner of a mark", at)?;
        let set = Tid(self.u64("a mark")?);
        if owner.is_empty() || owner.len() > MAX_OWNER_LEN {
            let reason = format!("the mark at offset {at} has an owner of a bad length");
            return Err(self.damaged(reason));
        }
        if tid > set || set > self.last {
            let reason = format!(
                "the mark at offset {at} is not set at or after its revision and at or before tid {}",
                self.last.hex()
            );
            return Err(self.damaged(reason));
        }
        // The key of the mark in `pack_marks` orders the owners by their
        // length, then by their bytes.
        let key = |(oid, tid, owner): &(Oid, Tid, String)| (*oid, *tid, owner.len(), owner.clone());
        let this = (oid, tid, owner);
        if self
            .mark
            .as_ref()
            .is_some_and(|last| key(&this) <= key(last))
        {
            let reason = format!("the marks are not in key order at offset {at}");
            return Err(self.damaged(reason));
        }
        let owner = this.2.clone();
        self.mark = Some(this);
        Ok(Entry::Mark(Mark {
            oid,
            tid,
            owner,
            set,
        }))
    }

    /// Read a kept revision, after its tag `tag` at offset `at`. The kept
    /// revisions come in the order of their oids, then of their tids.
    fn kept(&mut self, tag: u8, at: u64) -> Result<Entry, Error> {
        let oid = Oid(self.u64("a kept revision")?);
        let tid = Tid(self.u64("a kept revision")?);
        let pack = Tid(self.u64("a kept revision")?);
        let data = self.field("the pickle of a kept revision")?;
        if data.is_empty() {
            let reason = format!("the kept revision at offset {at} has an empty pickle");
            return Err(self.damaged(reason));
        }
        if tid > pack || pack > self.last {
            let reason = format!(
                "the kept revision at offset {at} is not packed at or after its tid and at or before tid {}",
                self.last.hex()
            );
            return Err(self.damaged(reason));
        }
        if self.kept.is_some_and(|last| (oid, tid) <= last) {
            let reason = format!("the kept revisions are not in key order at offset {at}");
            return Err(self.damaged(reason));
        }
        self.kept = Some((oid, tid));
        let blob = match tag {
            KEPT_BLOB => {
                let size = self.u64("a blob")?;
                let mut hash = [0; HASH];
                self.exact(&mut hash, "a blob")?;
                let blob = BlobRecord { hash, size };
                self.blob = Some((oid, tid, blob));
                Some(blob)
            }
            _ => None,
        };
        Ok(Entry::Kept {
            oid,
            tid,
            pack,
            data,
            blob,
        })
    }

    /// Read a delta, after its tag `tag` at offset `at`. The deltas of a
    /// transaction come in the key order of `text_deltas`.
    fn delta(&mut self, tag: u8, at: u64) -> Result<Entry, Error> {
        let catalog = Oid(self.u64("a delta")?);
        let index = self.text_field("the index id of a delta", at)?;
        let text = match tag {
            TEXT => {
                let language = self.text_field("the language of a delta", at)?;
                let text = self.text_field("the text of a delta", at)?;
                Some(LiveText { language, text })
            }
            _ => None,
        };
        let rid = match tag {
            CLEAR => None,
            _ => {
                let mut rid = [0; 4];
                self.exact(&mut rid, "a delta")?;
                Some(i32::from_be_bytes(rid))
            }
        };
        if index.is_empty() || index.len() > 255 {
            let reason = format!("the delta at offset {at} has an index id of a bad length");
            return Err(self.damaged(reason));
        }
        // The key of the delta in `text_deltas`, without its tid: the
        // catalog, the byte 0 for a clear delta, the length of the index
        // id, the index id, then the rid with its sign bit flipped.
        let mut key = catalog.0.to_be_bytes().to_vec();
        if rid.is_none() {
            key.push(0);
        }
        key.push(index.len() as u8);
        key.extend_from_slice(index.as_bytes());
        if let Some(rid) = rid {
            key.extend_from_slice(&((rid as u32) ^ 0x8000_0000).to_be_bytes());
        }
        if self.delta_key.as_ref().is_some_and(|last| key <= *last) {
            let reason = format!("the deltas are not in key order at offset {at}");
            return Err(self.damaged(reason));
        }
        if tag == TEXT {
            self.texts.push(key.clone());
        }
        self.delta_key = Some(key);
        Ok(Entry::Delta(TextDelta {
            catalog,
            index,
            rid,
            text,
        }))
    }

    /// Read a vector, after its tag at offset `at`. The vectors of a
    /// transaction come after its deltas, in the key order of `vectors`.
    /// The delta of each vector is a text delta of the transaction, and
    /// the rows of one delta and one model have the numbers 0 to n − 1.
    fn vector(&mut self, at: u64) -> Result<Entry, Error> {
        let catalog = Oid(self.u64("a vector")?);
        let index = self.text_field("the index id of a vector", at)?;
        let mut rid = [0; 4];
        self.exact(&mut rid, "a vector")?;
        let rid = i32::from_be_bytes(rid);
        let model = self.text_field("the model id of a vector", at)?;
        let number = self.u32("a vector")?;
        let payload = self.field("the payload of a vector")?;
        if index.is_empty() || index.len() > 255 || model.is_empty() || model.len() > 255 {
            let reason = format!("the vector at offset {at} has an id of a bad length");
            return Err(self.damaged(reason));
        }
        // The key of the delta in `text_deltas`, without its tid, as for a
        // delta. All the vectors of a transaction have its tid, so the key
        // order of `vectors` is the order of this key, then of the model.
        let mut delta = catalog.0.to_be_bytes().to_vec();
        delta.push(index.len() as u8);
        delta.extend_from_slice(index.as_bytes());
        delta.extend_from_slice(&((rid as u32) ^ 0x8000_0000).to_be_bytes());
        while self
            .texts
            .get(self.text_at)
            .is_some_and(|text| *text < delta)
        {
            self.text_at += 1;
        }
        if self.texts.get(self.text_at) != Some(&delta) {
            let reason = format!(
                "the vector at offset {at} is not of a text delta of its transaction, \
                 or not in key order"
            );
            return Err(self.damaged(reason));
        }
        let mut key = delta;
        key.push(model.len() as u8);
        key.extend_from_slice(model.as_bytes());
        let next = match &self.vector_key {
            Some((last, n)) if *last == key => n.checked_add(1),
            Some((last, _)) if *last > key => None,
            _ => Some(0),
        };
        if next != Some(number) {
            let reason = format!("the vectors are not in key order at offset {at}");
            return Err(self.damaged(reason));
        }
        self.vector_key = Some((key, number));
        Ok(Entry::Vector(DumpedVector {
            catalog,
            index,
            rid,
            model,
            payload,
        }))
    }

    /// Read a field that holds UTF-8 text, for an entry at offset `at`.
    fn text_field(&mut self, what: &str, at: u64) -> Result<String, Error> {
        let bytes = self.field(what)?;
        String::from_utf8(bytes).map_err(|_| {
            let reason = format!("{what} at offset {at} is not UTF-8");
            self.damaged(reason)
        })
    }

    /// Copy the blob of the last record or kept revision into `out`, and
    /// check its hash.
    pub(super) fn blob(&mut self, out: &mut dyn Write) -> Result<(), Error> {
        let Some((oid, tid, blob)) = self.blob.take() else {
            return Err(self.damaged("no blob to read".to_owned()));
        };
        let mut hasher = blake3::Hasher::new();
        let mut buf = vec![0; CHUNK];
        let mut left = blob.size;
        while left > 0 {
            let n = usize::try_from(left).map_or(CHUNK, |left| left.min(CHUNK));
            self.exact(&mut buf[..n], "a blob")?;
            hasher.update(&buf[..n]);
            out.write_all(&buf[..n]).map_err(store_error)?;
            left -= n as u64;
        }
        if *hasher.finalize().as_bytes() != blob.hash {
            let reason = format!(
                "the blob of oid {} at tid {} does not match its hash",
                oid.hex(),
                tid.hex()
            );
            return Err(self.damaged(reason));
        }
        Ok(())
    }

    /// Check the hash at the end of the file, after the end tag.
    fn end(&mut self) -> Result<Entry, Error> {
        let expected = self.input.hasher.finalize();
        // The hash is not part of the bytes that it covers.
        let mut hash = [0; HASH];
        match self.input.inner.read_exact(&mut hash) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
                return Err(self.damaged("the file ends inside the checksum".to_owned()));
            }
            Err(error) => return Err(self.read_error(error)),
        }
        if hash != *expected.as_bytes() {
            let reason = "the checksum does not match: the file is damaged";
            return Err(self.damaged(reason.to_owned()));
        }
        let mut byte = [0; 1];
        match self.input.inner.read(&mut byte) {
            Ok(0) => {}
            Ok(_) => return Err(self.damaged("bytes after the checksum".to_owned())),
            Err(error) => return Err(self.read_error(error)),
        }
        self.state = State::Ended;
        Ok(Entry::End)
    }

    fn exact(&mut self, buf: &mut [u8], what: &str) -> Result<(), Error> {
        match self.input.read_exact(buf) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
                Err(self.damaged(format!("the file ends inside {what}")))
            }
            Err(error) => Err(self.read_error(error)),
        }
    }

    fn u8(&mut self, what: &str) -> Result<u8, Error> {
        let mut buf = [0; 1];
        self.exact(&mut buf, what)?;
        Ok(buf[0])
    }

    fn u32(&mut self, what: &str) -> Result<u32, Error> {
        let mut buf = [0; 4];
        self.exact(&mut buf, what)?;
        Ok(u32::from_be_bytes(buf))
    }

    fn u64(&mut self, what: &str) -> Result<u64, Error> {
        let mut buf = [0; 8];
        self.exact(&mut buf, what)?;
        Ok(u64::from_be_bytes(buf))
    }

    /// Read a length in 4 bytes, then that many bytes. The buffer grows as
    /// the bytes come, so a damaged length allocates no more than the
    /// file holds.
    fn field(&mut self, what: &str) -> Result<Vec<u8>, Error> {
        let mut len = [0; 4];
        self.exact(&mut len, what)?;
        let len = u64::from(u32::from_be_bytes(len));
        let mut bytes = Vec::new();
        (&mut self.input)
            .take(len)
            .read_to_end(&mut bytes)
            .map_err(|error| self.read_error(error))?;
        if bytes.len() as u64 != len {
            return Err(self.damaged(format!("the file ends inside {what}")));
        }
        Ok(bytes)
    }

    pub(super) fn damaged(&self, reason: String) -> Error {
        damaged(&self.path, reason)
    }

    /// Return the error of a failed read: `Dump` for a chunk of a sealed
    /// dump that does not open, else `Io`.
    fn read_error(&self, error: io::Error) -> Error {
        match error.kind() {
            ErrorKind::InvalidData => {
                self.damaged("a sealed chunk does not open: the file is damaged".to_owned())
            }
            _ => io_error(&self.path, error),
        }
    }
}
