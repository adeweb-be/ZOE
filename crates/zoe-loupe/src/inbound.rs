//! The reverse-reference index: the inbound references of each object.
//!
//! The index maps the oid of a target to the oids of its sources: the
//! objects whose current record holds a strong reference to it. The
//! references of a record are the ones that [`Object`](crate::Object)
//! gives, as pack reads them with `persistent_ids`: none for a record
//! that zoe-pickle refuses, or whose references it refuses. So the
//! inbound references of an object are the objects whose pane lists it
//! among their outbound references. A reference to an oid without a
//! record counts: that oid has sources too.
//!
//! Such a refused record can refer to any object. The index keeps it as a
//! source of the oid `u64::MAX`, which the store gives to no object, and
//! [`ReverseIndex::unreadable_sources`] lists these sources. A delete reads the
//! list and refuses while it is not empty. Loupe does not read these
//! references with a budget equal to the length of the record, as pack
//! does: Loupe is an online reader, and a crafted record must not exhaust
//! its memory. A record that refers to the oid `u64::MAX` also shows in
//! the list.
//!
//! The index is of one tid, the last tid of the store when the index was
//! made. It holds oids and tids, no pickle bytes. [`ReverseIndex::open`]
//! keeps it in a file in a directory of its own: [`INDEX_DIR`] in a store
//! folder. Only the window of Loupe calls it. [`Folder::open`] and the
//! tools never make or change the index.
//!
//! An encrypted store gets no file (ADR 0065, D8): its pairs give the
//! reference graph that the sealed records hold. For it,
//! [`ReverseIndex::open`] reads no file, builds the index in memory at
//! each call and writes nothing.
//!
//! [`ReverseIndex::open`] reads the file, then:
//!
//! - a file at the last tid of the store is the index, as it is;
//! - a file at an earlier tid catches up: the transaction index gives the
//!   oids that a transaction wrote after its tid, and the index reads the
//!   references of the current record of each again;
//! - no file, a file that does not read, and a file at a tid after the
//!   last tid give a new build, a walk of every current record;
//! - a pack after the index can remove sources, so it gives a new build
//!   too. The file holds the pack watermark and the object count of the
//!   store. A pack that removes a record writes the watermark, and a pack
//!   that removes the last record of an oid lowers the count. A commit
//!   raises the count only by the oids that had no record. So a pack
//!   watermark that differs, or a count that is not the count of the file
//!   plus the new oids, gives a new build. The count also catches a pack
//!   that a stop ended and that a later pack at the same tid finished.
//!
//! A build or a catch-up calls a progress function after each record that
//! it reads. When the function gives `Break`, the call stops with
//! `Stopped` and writes nothing: the file stays as it was. A list of
//! inbound references is whole or absent, never partial.
//!
//! The index holds 16 bytes for each pair of a target and a source, in
//! memory and in the file. A build holds every pair before it sorts them,
//! and a catch-up holds the oids that changed.
//!
//! The file `references` holds little-endian 64-bit words: the magic, the
//! tid, the pack watermark, the object count (`u64::MAX` for a store
//! without a count), the number of pairs, then each pair, the oid of the
//! target and the oid of a source, in ascending order, each pair once.
//! The last word is the FNV-1a 64-bit hash of every byte before it. A file
//! with another length, another magic, pairs out of order or another hash
//! does not read. The call writes the file under a temporary name, syncs
//! it and renames it, so the name holds a whole file.

use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::ops::ControlFlow;
use std::path::Path;

use zoe_core::{Oid, Tid, ZoeError};

use crate::folder::Folder;
use crate::snapshot::strong_references;
use crate::space::{Progress, Walk};
use crate::{Error, Result};

/// The directory of the reverse-reference index in a store folder.
pub const INDEX_DIR: &str = "loupe-index";

/// The file of the index in its directory.
const FILE: &str = "references";

/// The name under which the call writes the file before the rename.
const TEMPORARY: &str = "references.tmp";

/// The first word of the file. The last byte is the version of the
/// layout. Version 2 holds the pairs of [`UNREADABLE`], so a file of
/// version 1 does not read and gives a new build.
const MAGIC: [u8; 8] = *b"LOUPEIX\x02";

/// The target of the pair of a source whose references zoe-pickle
/// refuses. The store gives no object this oid: it refuses `u64::MAX`.
const UNREADABLE: Oid = Oid(u64::MAX);

/// The bytes of the words before the pairs: the magic, the tid, the pack
/// watermark, the object count and the number of pairs.
const HEADER: u64 = 5 * 8;

/// The count of a store without an object count.
const NO_COUNT: u64 = u64::MAX;

/// How [`ReverseIndex::open`] got the index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    /// The file held the index at the last tid.
    Read,
    /// The file held the index at an earlier tid. The call read the
    /// objects that changed after it.
    CaughtUp,
    /// The directory held no index. The call built it.
    Built,
    /// The file did not read, or it was of a tid after the last tid. The
    /// call built the index again.
    Unreadable,
    /// A pack ran after the index was made. The call built the index
    /// again.
    Packed,
}

/// The inbound references of every object of a store, as of one tid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReverseIndex {
    /// The tid of the index.
    tid: Tid,
    /// The pack watermark of the store at that tid.
    watermark: Tid,
    /// The object count of the store at that tid.
    count: Option<u64>,
    /// The references: the oid of the target and the oid of the source,
    /// in ascending order, each pair once.
    pairs: Vec<(Oid, Oid)>,
}

/// What the file of the index holds.
enum Found {
    /// No file.
    Missing,
    /// A file that does not read.
    Unreadable,
    /// The index of the file.
    Index(ReverseIndex),
}

impl ReverseIndex {
    /// Return the index of the store of `folder` as of its last tid, and
    /// how the call got it. Read the file of the index in the directory
    /// `dir`, bring it to the last tid or build it again, and write it
    /// there. The module documentation gives the rules.
    ///
    /// Call `progress` after each record that a build or a catch-up reads.
    /// When it gives `Break`, the call stops with `Stopped` and writes
    /// nothing. A failed write of the file is `Index`. On an encrypted
    /// store, the call builds the index and touches no file in `dir`.
    pub fn open(
        folder: &Folder,
        dir: &Path,
        mut progress: impl FnMut(Progress) -> ControlFlow<()>,
    ) -> Result<(Self, Origin)> {
        if folder.store().is_encrypted() {
            return Ok((Self::build(folder, &mut progress)?, Origin::Built));
        }
        let (index, origin) = match read(&dir.join(FILE)) {
            Found::Missing => (Self::build(folder, &mut progress)?, Origin::Built),
            Found::Unreadable => (Self::build(folder, &mut progress)?, Origin::Unreadable),
            Found::Index(mut index) => match index.catch_up(folder, &mut progress)? {
                origin @ (Origin::Read | Origin::CaughtUp) => (index, origin),
                origin => (Self::build(folder, &mut progress)?, origin),
            },
        };
        if origin != Origin::Read {
            index.write(dir).map_err(|source| Error::Index {
                path: dir.display().to_string(),
                source,
            })?;
        }
        Ok((index, origin))
    }

    /// Return the tid of the index. The inbound references are those of
    /// the store as of this tid.
    pub fn tid(&self) -> Tid {
        self.tid
    }

    /// Return the oids of the objects whose current record has references
    /// that zoe-pickle refuses, in ascending order. Such an object can
    /// refer to any object, and no list of inbound references shows it.
    pub fn unreadable_sources(&self) -> Vec<Oid> {
        self.inbound(UNREADABLE)
    }

    /// Return the oids of the objects whose current record refers to
    /// `oid`, in ascending order, each once.
    pub fn inbound(&self, oid: Oid) -> Vec<Oid> {
        let start = self.pairs.partition_point(|(target, _)| *target < oid);
        self.pairs[start..]
            .iter()
            .take_while(|(target, _)| *target == oid)
            .map(|(_, source)| *source)
            .collect()
    }

    /// Build the index of the store of `folder` from every current
    /// record.
    fn build(
        folder: &Folder,
        progress: &mut impl FnMut(Progress) -> ControlFlow<()>,
    ) -> Result<Self> {
        // The folder holds the lock of the store, and the store is
        // read-only. So no commit and no pack runs during the build, and
        // the current records are those of the last tid.
        let store = folder.store();
        let tid = folder.last_tid();
        let watermark = store.pack_watermark()?;
        let count = store.object_count();
        let mut pairs = Vec::new();
        let mut next = None;
        let mut done = 0;
        while let Some(record) = store.record_iternext(next)? {
            for target in references(&record.data) {
                pairs.push((target, record.oid));
            }
            done += 1;
            report(progress, done)?;
            match record.next {
                Some(oid) => next = Some(oid),
                None => break,
            }
        }
        pairs.sort_unstable();
        pairs.dedup();
        Ok(ReverseIndex {
            tid,
            watermark,
            count,
            pairs,
        })
    }

    /// Bring the index to the last tid of the store of `folder`. Return
    /// `Read` when the index is at the last tid, and `CaughtUp` when the
    /// call read the objects that changed after it. Return `Unreadable` or
    /// `Packed` when the index must be built again; then the index is
    /// not of the store.
    fn catch_up(
        &mut self,
        folder: &Folder,
        progress: &mut impl FnMut(Progress) -> ControlFlow<()>,
    ) -> Result<Origin> {
        let store = folder.store();
        let last = folder.last_tid();
        if self.tid > last {
            return Ok(Origin::Unreadable);
        }
        if store.pack_watermark()? != self.watermark {
            return Ok(Origin::Packed);
        }
        if self.tid == last {
            return Ok(if self.count == store.object_count() {
                Origin::Read
            } else {
                Origin::Packed
            });
        }
        let after = Tid(self.tid.0 + 1);
        let Some(changed) = store.written_oids(after, last, usize::MAX)? else {
            // The call gives `None` only past its limit, and it has none.
            return Ok(Origin::Unreadable);
        };
        let view = folder.as_of(last);
        let mut count = self.count;
        let mut added = Vec::new();
        let mut done = 0;
        for &oid in &changed {
            // An oid without a record at or before the tid of the index is
            // new, and the object count of the store counts it.
            match store.load_before(oid, after) {
                Ok(Some(_)) | Err(ZoeError::NotFound { .. }) => {}
                Ok(None) => count = count.map(|count| count + 1),
                Err(error) => return Err(error.into()),
            }
            if let Some((data, _)) = view.record(oid)? {
                for target in references(&data) {
                    added.push((target, oid));
                }
            }
            done += 1;
            report(progress, done)?;
        }
        if count != store.object_count() {
            return Ok(Origin::Packed);
        }
        // `written_oids` gives the oids in ascending order.
        self.pairs
            .retain(|(_, source)| changed.binary_search(source).is_err());
        self.pairs.extend(added);
        self.pairs.sort_unstable();
        self.pairs.dedup();
        self.tid = last;
        self.count = count;
        Ok(Origin::CaughtUp)
    }

    /// Write the index into the directory `dir`, under a temporary name
    /// first. Create the directory when it does not exist.
    fn write(&self, dir: &Path) -> std::io::Result<()> {
        std::fs::create_dir_all(dir)?;
        let temporary = dir.join(TEMPORARY);
        let mut out = Hashed::new(BufWriter::new(File::create(&temporary)?));
        out.put(&MAGIC)?;
        out.put_word(self.tid.0)?;
        out.put_word(self.watermark.0)?;
        out.put_word(self.count.unwrap_or(NO_COUNT))?;
        out.put_word(self.pairs.len() as u64)?;
        for (target, source) in &self.pairs {
            out.put_word(target.0)?;
            out.put_word(source.0)?;
        }
        let hash = out.hash;
        let mut writer = out.inner;
        writer.write_all(&hash.to_le_bytes())?;
        let file = writer.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temporary, dir.join(FILE))
    }
}

/// Read the index in the file `path`.
fn read(path: &Path) -> Found {
    match File::open(path) {
        Ok(file) => parse(file).map_or(Found::Unreadable, Found::Index),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Found::Missing,
        Err(_) => Found::Unreadable,
    }
}

/// Read the index in `file`, or `None` when the file does not hold one.
fn parse(file: File) -> Option<ReverseIndex> {
    let length = file.metadata().ok()?.len();
    let mut input = Hashed::new(BufReader::new(file));
    let mut magic = [0; 8];
    input.take(&mut magic)?;
    if magic != MAGIC {
        return None;
    }
    let tid = Tid(input.take_word()?);
    let watermark = Tid(input.take_word()?);
    let count = Some(input.take_word()?).filter(|count| *count != NO_COUNT);
    let pairs = input.take_word()?;
    // The length bounds the number of pairs before any allocation.
    let expected = pairs.checked_mul(16)?.checked_add(HEADER + 8)?;
    if length != expected {
        return None;
    }
    let mut found = Vec::with_capacity(usize::try_from(pairs).ok()?);
    for _ in 0..pairs {
        let pair = (Oid(input.take_word()?), Oid(input.take_word()?));
        if found.last().is_some_and(|last| *last >= pair) {
            return None;
        }
        found.push(pair);
    }
    let hash = input.hash;
    let mut stored = [0; 8];
    input.inner.read_exact(&mut stored).ok()?;
    (u64::from_le_bytes(stored) == hash).then_some(ReverseIndex {
        tid,
        watermark,
        count,
        pairs: found,
    })
}

/// Return the oids of the strong references of `record`, as
/// [`Object`](crate::Object) gives them. When zoe-pickle refuses the
/// record or its references, return [`UNREADABLE`] alone: the index then
/// holds the pair of `UNREADABLE` and the source.
fn references(record: &[u8]) -> Vec<Oid> {
    // `persistent_ids` runs only after `decode_record` accepts the record,
    // so its own decode stays inside the default node budget. The tree of
    // the first decode is dropped at once.
    if zoe_pickle::decode_record(record).is_err() {
        return vec![UNREADABLE];
    }
    strong_references(record).unwrap_or_else(|_| vec![UNREADABLE])
}

/// Call `progress` and turn a stop into the error `Stopped`.
fn report(progress: &mut impl FnMut(Progress) -> ControlFlow<()>, done: u64) -> Result<()> {
    let walk = Walk::Records;
    match progress(Progress { walk, done }) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(()) => Err(Error::Stopped),
    }
}

/// The FNV-1a 64-bit offset basis.
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// The FNV-1a 64-bit prime.
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// A reader or a writer that hashes each byte that goes through it with
/// FNV-1a. Each step of FNV-1a is a bijection of the hash, so two inputs
/// of one length that differ in one byte never give one hash.
struct Hashed<T> {
    inner: T,
    hash: u64,
}

impl<T> Hashed<T> {
    fn new(inner: T) -> Self {
        Hashed {
            inner,
            hash: FNV_OFFSET,
        }
    }

    fn add(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.hash = (self.hash ^ u64::from(*byte)).wrapping_mul(FNV_PRIME);
        }
    }
}

impl<R: Read> Hashed<R> {
    /// Read exactly `bytes.len()` bytes, or `None`.
    fn take(&mut self, bytes: &mut [u8]) -> Option<()> {
        self.inner.read_exact(bytes).ok()?;
        self.add(bytes);
        Some(())
    }

    /// Read one little-endian word, or `None`.
    fn take_word(&mut self) -> Option<u64> {
        let mut bytes = [0; 8];
        self.take(&mut bytes)?;
        Some(u64::from_le_bytes(bytes))
    }
}

impl<W: Write> Hashed<W> {
    /// Write `bytes`.
    fn put(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.add(bytes);
        self.inner.write_all(bytes)
    }

    /// Write one little-endian word.
    fn put_word(&mut self, word: u64) -> std::io::Result<()> {
        self.put(&word.to_le_bytes())
    }
}

#[cfg(test)]
mod tests {
    use zoe_core::Store;

    use super::*;
    use crate::fresh_dir;

    /// A record of the class `m.C` whose state is a tuple of strong
    /// references to `targets`.
    fn record(targets: &[u64]) -> Vec<u8> {
        let mut state = b"(".to_vec();
        for target in targets {
            state.extend(zoe_pickle::testing::reference(*target, "m", "C"));
        }
        state.extend(b"t");
        zoe_pickle::testing::record("m", "C", &state)
    }

    #[test]
    fn the_file_holds_the_index_and_its_hash() {
        let dir = fresh_dir("inbound-file");
        {
            let store = Store::open(&dir).unwrap();
            let mut txn = store.tpc_begin_restore(Tid(0x10), b"", b"", b"").unwrap();
            txn.restore(Oid(0), Some(&record(&[1, 2, 1]))).unwrap();
            txn.restore(Oid(1), Some(&record(&[2]))).unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
        let folder = Folder::open(&dir).unwrap();
        let index_dir = dir.join(INDEX_DIR);
        let (index, origin) =
            ReverseIndex::open(&folder, &index_dir, |_| ControlFlow::Continue(())).unwrap();
        assert_eq!(origin, Origin::Built);
        assert_eq!(index.inbound(Oid(1)), [Oid(0)]);
        assert_eq!(index.inbound(Oid(2)), [Oid(0), Oid(1)]);
        assert_eq!(index.inbound(Oid(0)), Vec::<Oid>::new());

        let bytes = std::fs::read(index_dir.join(FILE)).unwrap();
        let words: Vec<u64> = bytes
            .chunks(8)
            .map(|word| u64::from_le_bytes(word.try_into().unwrap()))
            .collect();
        assert_eq!(&bytes[..8], &MAGIC);
        // The tid, the watermark, the count of two oids, three pairs.
        assert_eq!(words[1..5], [0x10, 0, 2, 3]);
        assert_eq!(words[5..11], [1, 0, 2, 0, 2, 1]);
        let mut hash = Hashed::new(());
        hash.add(&bytes[..bytes.len() - 8]);
        assert_eq!(words[11], hash.hash);
        assert_eq!(words.len(), 12);
        assert!(!index_dir.join(TEMPORARY).exists());
        assert_eq!(read(&index_dir.join(FILE)).index(), Some(index));
    }

    #[test]
    fn a_record_whose_references_zoe_pickle_refuses_is_an_unreadable_source() {
        let dir = fresh_dir("inbound-unreadable");
        // A state of more nodes than the node budget: a list of 2^20 ints.
        let mut big = b"](".to_vec();
        big.extend(b"K\x01".repeat(zoe_pickle::NODE_BUDGET));
        big.extend(b"e");
        big.extend(zoe_pickle::testing::reference(1, "m", "C"));
        big.extend(b"\x86");
        {
            let store = Store::open(&dir).unwrap();
            let mut txn = store.tpc_begin_restore(Tid(0x10), b"", b"", b"").unwrap();
            txn.restore(Oid(0), Some(&record(&[1]))).unwrap();
            txn.restore(Oid(1), Some(&record(&[]))).unwrap();
            txn.restore(Oid(2), Some(&zoe_pickle::testing::record("m", "C", &big)))
                .unwrap();
            txn.restore(Oid(3), Some(b"not a pickle")).unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
        let folder = Folder::open(&dir).unwrap();
        let index_dir = dir.join(INDEX_DIR);
        let (index, origin) =
            ReverseIndex::open(&folder, &index_dir, |_| ControlFlow::Continue(())).unwrap();
        assert_eq!(origin, Origin::Built);
        assert_eq!(index.unreadable_sources(), [Oid(2), Oid(3)]);
        assert_eq!(index.inbound(Oid(1)), [Oid(0)]);

        // A file of the first layout, without the unreadable sources, does
        // not read, so the next open builds the index again.
        let file = index_dir.join(FILE);
        let mut bytes = std::fs::read(&file).unwrap();
        bytes[7] = 1;
        std::fs::write(&file, &bytes).unwrap();
        let (again, origin) =
            ReverseIndex::open(&folder, &index_dir, |_| ControlFlow::Continue(())).unwrap();
        assert_eq!(origin, Origin::Unreadable);
        assert_eq!(again, index);
    }

    #[test]
    fn an_encrypted_store_gets_the_index_in_memory_and_no_file() {
        let dir = fresh_dir("inbound-encrypted");
        let key = zoe_core::crypt::WrappingKey::parse("cd".repeat(32).as_bytes()).unwrap();
        let options = || zoe_core::Options {
            encryption_key: Some(key.clone()),
            ..zoe_core::Options::default()
        };
        {
            let store = Store::open_with(&dir, options()).unwrap();
            let mut txn = store.tpc_begin_restore(Tid(0x10), b"", b"", b"").unwrap();
            txn.restore(Oid(0), Some(&record(&[1]))).unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
        let folder = Folder::open_with(&dir, options()).unwrap();
        let index_dir = dir.join(INDEX_DIR);
        for _ in 0..2 {
            let (index, origin) =
                ReverseIndex::open(&folder, &index_dir, |_| ControlFlow::Continue(())).unwrap();
            assert_eq!(origin, Origin::Built);
            assert_eq!(index.inbound(Oid(1)), [Oid(0)]);
            assert!(!index_dir.exists());
        }
    }

    #[test]
    fn fnv_1a_gives_the_hashes_of_its_reference() {
        // The test vectors of the reference implementation of FNV-1a.
        for (input, expected) in [
            (&b""[..], 0xcbf2_9ce4_8422_2325),
            (b"a", 0xaf63_dc4c_8601_ec8c),
            (b"foobar", 0x8594_4171_f739_67e8),
        ] {
            let mut hash = Hashed::new(());
            hash.add(input);
            assert_eq!(hash.hash, expected, "{input:?}");
        }
    }

    impl Found {
        fn index(self) -> Option<ReverseIndex> {
            match self {
                Found::Index(index) => Some(index),
                _ => None,
            }
        }
    }
}
