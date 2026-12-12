//! Acceptance test of the sealed blob files of an encrypted store (ADR
//! 0065, section 8).
//!
//! - A blob of several chunks reads back whole, after a reopen too, and
//!   from each offset of a range read. Its file has the length that the
//!   format gives, and no file of the store holds a plain piece of it:
//!   not the committed file, and not the temporary file while the blob is
//!   written. An undo and a pack keep the reads.
//! - A flipped bit at each part of the file, a file cut after a chunk, and
//!   the sealed file of another blob in its place give `CorruptBlob`.
//! - `check_blob` and `open_checked_blob`, the two calls of `sendBlob`,
//!   read a sealed file twice: the check once, and the stream once.
//!   `verify_blob` reads it once.
//! - No state that a crash of a blob commit leaves holds a plain piece of
//!   the blob, and each opens with the key and leaves no temporary file.
//! - `Store::scrub` checks a sealed blob file without the key: a sound
//!   store has no fault, and a damaged or cut file is one fault each.
//! - An encrypted store refuses a plain file that another program wrote:
//!   `store_blob_at`, `restore_blob_at`, `store_blob_shared` and
//!   `blob_temp_dir` fail with `Protocol`, and the text names encryption at
//!   rest. `max-blob-size` counts the plain size of a blob.
//! - A fork of an encrypted store reads the blobs of its base, and the
//!   undo of a blob of the base seals a new file in the overlay.
//! - A pack that moves a marked revision with a blob into `pack_kept`
//!   leaves its sealed file as it is, and the blob of the kept revision
//!   reads from it.
//! - The scan for plain pieces finds each window of a blob at each offset
//!   of a file, and finds no other file: the same files as a comparison of
//!   each window at each offset.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use redb::StorageBackend;
use zoe_core::crypt::WrappingKey;
use zoe_core::testing::{self, new_oid};
use zoe_core::vfs::MemVfs;
use zoe_core::{
    Oid, Options, Row, ScrubReport, Scrubbed, Space, Store, SystemClock, Tid, ZoeError,
};

/// The pickle of each blob record.
const PICKLE: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// The plain bytes of one chunk of a sealed blob file.
const CHUNK: usize = 65_536;

/// The length of the header of a sealed blob file: the magic and the salt.
const HEAD: usize = 40;

/// The length of the tag of a chunk.
const TAG: usize = 16;

/// The length of the trailer of a sealed blob file.
const TRAILER: usize = 32;

/// The length of a window of the scans for plain bytes.
const WINDOW: usize = 32;

/// The length of a key of the scans for plain bytes.
const KEY: usize = 8;

/// The step between two keys that a scan reads in a file. A window at any
/// offset holds the whole key at the next multiple of `STEP`, because
/// `STEP - 1 + KEY` is `WINDOW`.
const STEP: usize = WINDOW - KEY + 1;

/// The number of bits of a hash in the filter of the keys.
const FILTER_BITS: u32 = 20;

/// Return the key of the test number `n`.
fn key(n: u8) -> WrappingKey {
    WrappingKey::from_bytes(std::array::from_fn(|i| {
        n.wrapping_mul(29).wrapping_add(i as u8)
    }))
}

/// Return the options of an encrypted store with the key `key`.
fn options(key: &WrappingKey) -> Options {
    Options {
        encryption_key: Some(key.clone()),
        ..Options::default()
    }
}

/// Return the options of an open of an encrypted store without its key.
fn without_key() -> Options {
    Options {
        without_key: true,
        ..Options::default()
    }
}

/// Return `len` bytes that no other blob of the test holds: a xorshift
/// sequence from `seed`.
fn content(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

/// Return the length of the sealed file of a blob of `size` bytes, as the
/// format declares it.
fn sealed_len(size: usize) -> usize {
    let chunks = size.div_ceil(CHUNK).max(1);
    HEAD + size + TAG * chunks + TRAILER
}

/// Return the windows of `blob` that the scans look for: one at each 4 KiB
/// of the blob, and the last one.
fn windows(blob: &[u8]) -> Vec<&[u8]> {
    if blob.len() < WINDOW {
        return Vec::new();
    }
    let mut out: Vec<&[u8]> = (0..=blob.len() - WINDOW)
        .step_by(4_096)
        .map(|at| &blob[at..at + WINDOW])
        .collect();
    out.push(&blob[blob.len() - WINDOW..]);
    out
}

/// Return the files of `files` that hold a window of `blob` at any offset.
fn holders(files: &BTreeMap<PathBuf, Vec<u8>>, blob: &[u8]) -> Vec<PathBuf> {
    let index = Index::new(blob);
    files
        .iter()
        .filter(|(_, bytes)| index.found_in(bytes))
        .map(|(path, _)| path.clone())
        .collect()
}

/// The windows of a blob by their keys, for the scans for plain bytes.
///
/// A scan reads only the key at each multiple of `STEP` of a file. A window
/// at the offset `start` holds the key at the next multiple `at` of `STEP`,
/// at its own offset `at - start`, which is below `STEP`. So the index
/// holds the key of each window at each offset below `STEP`. A key that
/// the index holds gives the offset where its window can start. The scan
/// then compares the whole window there. So the scan finds each window at
/// each offset, as a comparison at each offset does.
struct Index<'a> {
    /// One bit for the hash of each key of the index. Most keys of a file
    /// have no bit, and the scan skips them.
    filter: Vec<u64>,
    /// The windows that hold each key, each with the offset of the key.
    keys: BTreeMap<u64, Vec<(&'a [u8], usize)>>,
}

impl<'a> Index<'a> {
    /// Return the index of the windows of `blob`.
    fn new(blob: &'a [u8]) -> Self {
        let mut index = Index {
            filter: vec![0; 1 << (FILTER_BITS - 6)],
            keys: BTreeMap::new(),
        };
        for window in windows(blob) {
            for offset in 0..STEP {
                let key = key_at(window, offset);
                let bit = filter_bit(key);
                index.filter[bit / 64] |= 1 << (bit % 64);
                index.keys.entry(key).or_default().push((window, offset));
            }
        }
        index
    }

    /// Tell if `bytes` hold a window of the index at any offset.
    fn found_in(&self, bytes: &[u8]) -> bool {
        let mut at = 0;
        while at + KEY <= bytes.len() {
            let key = key_at(bytes, at);
            let bit = filter_bit(key);
            if self.filter[bit / 64] >> (bit % 64) & 1 == 1 {
                for &(window, offset) in self.keys.get(&key).into_iter().flatten() {
                    let Some(start) = at.checked_sub(offset) else {
                        continue;
                    };
                    if bytes.get(start..start + WINDOW) == Some(window) {
                        return true;
                    }
                }
            }
            at += STEP;
        }
        false
    }
}

/// Return the key of `bytes` at the offset `at`.
fn key_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + KEY].try_into().unwrap())
}

/// Return the bit of `key` in the filter of an index.
fn filter_bit(key: u64) -> usize {
    (key.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (64 - FILTER_BITS)) as usize
}

/// Return the bytes of every file under `dir`, by path.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, &mut out);
    out
}

/// Return the bytes of every file of `vfs`, by name.
fn mem_files(vfs: &MemVfs) -> BTreeMap<PathBuf, Vec<u8>> {
    vfs.names()
        .into_iter()
        .map(|name| {
            let file = vfs.file(&name);
            let mut bytes = vec![0; usize::try_from(file.len().unwrap()).unwrap()];
            file.read(0, &mut bytes).unwrap();
            (PathBuf::from(name), bytes)
        })
        .collect()
}

/// Write `bytes` into a new blob file of `store`, in pieces of 10,000
/// bytes, and commit it for `oid` over `serial`. Return the tid.
fn commit_blob(store: &Store, oid: Oid, serial: Tid, bytes: &[u8]) -> Tid {
    let mut file = store.new_blob_file().unwrap();
    for piece in bytes.chunks(10_000) {
        file.write_all(piece).unwrap();
    }
    let mut txn = store.tpc_begin(b"", b"blob", b"").unwrap();
    txn.store_blob(oid, serial, PICKLE, file).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Read the blob of `oid` at `tid` from `offset` to its end.
fn read_from(store: &Store, oid: Oid, tid: Tid, offset: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    store
        .open_blob_from(oid, tid, offset)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

/// Read the whole blob of `oid` at `tid`.
fn read_blob(store: &Store, oid: Oid, tid: Tid) -> Vec<u8> {
    let mut bytes = Vec::new();
    store
        .open_blob(oid, tid)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

/// Tell if the read of the blob of `oid` at `tid` fails with `CorruptBlob`
/// of that blob: at the open, or at a read.
fn read_is_corrupt(store: &Store, oid: Oid, tid: Tid) -> bool {
    let is_this = |error: &ZoeError| matches!(error, ZoeError::CorruptBlob { oid: o, tid: t } if *o == oid && *t == tid);
    match store.open_blob(oid, tid) {
        Err(error) => is_this(&error),
        Ok(mut reader) => {
            let mut bytes = Vec::new();
            match reader.read_to_end(&mut bytes) {
                Ok(_) => false,
                Err(error) => {
                    error.kind() == std::io::ErrorKind::InvalidData
                        && error
                            .get_ref()
                            .and_then(|inner| inner.downcast_ref::<ZoeError>())
                            .is_some_and(is_this)
                }
            }
        }
    }
}

/// Make the file at `path` writable.
fn writable(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
}

/// Scrub `store` to the end and return the report.
fn scrub(store: &Store) -> ScrubReport {
    match store.scrub(&mut |_| ControlFlow::Continue(())) {
        Scrubbed::Done(report) => report,
        Scrubbed::Stopped(_) => panic!("nothing stopped the walk"),
    }
}

#[test]
fn a_blob_of_several_chunks_reads_back_whole_and_by_ranges_and_holds_no_plain_piece() {
    let root = testing::fresh_dir("encryption-blobs-read");
    let dir = root.join("store");
    let key = key(1);
    let first = content(1, 3 * CHUNK + 1_234);
    let second = content(2, CHUNK);
    // No root refers to the oid: a pack without garbage collection keeps
    // its newest record.
    let options = Options {
        pack_gc: false,
        ..options(&key)
    };
    let store = Store::open_with(&dir, options.clone()).unwrap();
    let oid = new_oid(&store);

    // While the blob is written, its temporary file holds no plain piece.
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&first[..2 * CHUNK + 100]).unwrap();
    file.flush().unwrap();
    let found = holders(&files(&dir), &first);
    assert!(found.is_empty(), "plain bytes while written: {found:?}");
    file.write_all(&first[2 * CHUNK + 100..]).unwrap();
    let mut txn = store.tpc_begin(b"", b"blob", b"").unwrap();
    txn.store_blob(oid, Tid::ZERO, PICKLE, file).unwrap();
    txn.vote().unwrap();
    let tid1 = txn.finish().unwrap();
    let tid2 = commit_blob(&store, oid, tid1, &second);

    for (tid, blob) in [(tid1, &first), (tid2, &second)] {
        assert_eq!(read_blob(&store, oid, tid), *blob);
        store.verify_blob(oid, tid).unwrap();
        let path = store.blob_path(oid, tid).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            sealed_len(blob.len()) as u64,
            "the length of the sealed file of {tid:?}"
        );
    }
    let len = first.len() as u64;
    let chunk = CHUNK as u64;
    for offset in [
        0,
        1,
        chunk - 1,
        chunk,
        chunk + 1,
        2 * chunk + 5,
        3 * chunk,
        len - 1,
        len,
    ] {
        let got = read_from(&store, oid, tid1, offset);
        assert!(
            got == first[offset as usize..],
            "the range from {offset} gives {} bytes",
            got.len()
        );
    }
    for blob in [&first, &second] {
        let found = holders(&files(&dir), blob);
        assert!(found.is_empty(), "plain bytes after the commit: {found:?}");
    }

    // An undo links the sealed file of the first revision, and a pack
    // removes the file of the second.
    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    txn.undo(tid2).unwrap();
    txn.vote().unwrap();
    let tid3 = txn.finish().unwrap();
    assert_eq!(read_blob(&store, oid, tid3), first);
    store.pack(tid3).unwrap();
    assert!(store.open_blob(oid, tid2).is_err());
    drop(store);

    let store = Store::open_with(&dir, options).unwrap();
    assert_eq!(read_blob(&store, oid, tid3), first);
    assert_eq!(read_from(&store, oid, tid3, chunk + 7), first[CHUNK + 7..]);
    drop(store);
    for blob in [&first, &second] {
        let found = holders(&files(&dir), blob);
        assert!(found.is_empty(), "plain bytes after the close: {found:?}");
    }
}

#[test]
fn a_flipped_bit_a_cut_file_or_the_file_of_another_blob_gives_corrupt_blob() {
    let root = testing::fresh_dir("encryption-blobs-flip");
    let dir = root.join("store");
    let key = key(2);
    let blob = content(3, 2 * CHUNK + 999);
    let other = content(4, 2 * CHUNK + 999);
    let store = Store::open_with(&dir, options(&key)).unwrap();
    let oid = new_oid(&store);
    let tid = commit_blob(&store, oid, Tid::ZERO, &blob);
    let other_oid = new_oid(&store);
    let other_tid = commit_blob(&store, other_oid, Tid::ZERO, &other);
    let path = store.blob_path(oid, tid).unwrap();
    let sound = std::fs::read(&path).unwrap();
    writable(&path);

    let last_chunk = HEAD + 2 * (CHUNK + TAG) + 10;
    for (part, at) in [
        ("the magic", 3),
        ("the salt", 20),
        ("the first chunk", HEAD + 10),
        ("the tag of the first chunk", HEAD + CHUNK + 5),
        ("the second chunk", HEAD + CHUNK + TAG + 77),
        ("the last chunk", last_chunk),
        ("the trailer", sound.len() - 1),
    ] {
        let mut bytes = sound.clone();
        bytes[at] ^= 0x10;
        std::fs::write(&path, &bytes).unwrap();
        assert!(
            matches!(
                store.verify_blob(oid, tid),
                Err(ZoeError::CorruptBlob { oid: o, tid: t }) if o == oid && t == tid
            ),
            "a flip in {part}"
        );
        assert!(read_is_corrupt(&store, oid, tid), "a flip in {part}");
    }

    // A file cut after its first chunk has no last chunk.
    std::fs::write(&path, &sound[..HEAD + CHUNK + TAG]).unwrap();
    assert!(read_is_corrupt(&store, oid, tid), "a cut file");
    // A cut file with a new trailer still has no last chunk.
    let mut cut = sound[..HEAD + CHUNK + TAG].to_vec();
    let trailer = *blake3::hash(&cut).as_bytes();
    cut.extend_from_slice(&trailer);
    std::fs::write(&path, &cut).unwrap();
    assert!(
        read_is_corrupt(&store, oid, tid),
        "a cut file with a trailer"
    );

    // The sealed file of another blob of the store opens under its own
    // salt, and fails the size and the hash of the blob record.
    let other_bytes = std::fs::read(store.blob_path(other_oid, other_tid).unwrap()).unwrap();
    std::fs::write(&path, &other_bytes).unwrap();
    assert!(
        read_is_corrupt(&store, oid, tid),
        "the file of another blob"
    );

    std::fs::write(&path, &sound).unwrap();
    assert_eq!(read_blob(&store, oid, tid), blob);
}

#[test]
fn a_check_and_a_stream_of_a_sealed_blob_read_its_file_twice() {
    let key = key(9);
    let blob = content(11, 3 * CHUNK + 1_234);
    let vfs = MemVfs::new();
    let store = Store::open_full(vfs.clone(), SystemClock, options(&key)).unwrap();
    let oid = new_oid(&store);
    let tid = commit_blob(&store, oid, Tid::ZERO, &blob);
    let len = sealed_len(blob.len()) as u64;
    // The first check reads the pages of the blob record into the cache
    // of the database, so the counts below hold only the blob file.
    store.check_blob(oid, tid).unwrap();
    let cost = |read: &dyn Fn()| {
        let before = vfs.bytes_read();
        read();
        vfs.bytes_read() - before
    };
    let stream = |mut reader: zoe_core::BlobReader| {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).unwrap();
        assert!(bytes == blob, "the stream is not the blob");
    };
    // A check reads the whole file. A stream reads the head and the
    // chunks: the check read the trailer.
    let check = len;
    let streamed = len - TRAILER as u64;

    // The calls of `sendBlob`: one pass checks, one pass streams.
    let send_blob = || {
        let checked = store.check_blob(oid, tid).unwrap();
        stream(store.open_checked_blob(&checked).unwrap());
    };
    assert_eq!(cost(&send_blob), check + streamed);
    let checked = store.check_blob(oid, tid).unwrap();
    assert_eq!(
        cost(&|| {
            store.check_blob(oid, tid).unwrap();
        }),
        check
    );
    assert_eq!(
        cost(&|| stream(store.open_checked_blob(&checked).unwrap())),
        streamed
    );

    // `verify_blob` reads once. `open_blob` checks the stored bytes, then
    // streams.
    assert_eq!(cost(&|| store.verify_blob(oid, tid).unwrap()), check);
    assert_eq!(
        cost(&|| stream(store.open_blob(oid, tid).unwrap())),
        check + streamed
    );
}

#[test]
fn no_state_that_a_crash_of_a_blob_commit_leaves_holds_a_plain_piece() {
    let key = key(3);
    let blob = content(5, 2 * CHUNK + 4_321);
    let vfs = MemVfs::new();
    let store = Store::open_full(vfs.clone(), SystemClock, options(&key)).unwrap();
    let oid = new_oid(&store);
    vfs.mark("started");
    let tid = commit_blob(&store, oid, Tid::ZERO, &blob);
    vfs.mark("acknowledged");
    let images = vfs.crash_images();
    drop(store);
    assert!(images.iter().any(|image| image.is_after("acknowledged")));
    assert!(images.iter().any(|image| !image.is_after("acknowledged")));
    for image in &images {
        let found = holders(&mem_files(&image.vfs()), &blob);
        assert!(found.is_empty(), "{image:?}: plain bytes in {found:?}");
        let image_vfs = image.vfs();
        let store = Store::open_full(image_vfs.clone(), SystemClock, options(&key))
            .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
        match store.load(oid) {
            Ok(found) => {
                assert_eq!(found, (PICKLE.to_vec(), tid), "{image:?}");
                assert_eq!(read_blob(&store, oid, tid), blob, "{image:?}");
            }
            Err(ZoeError::NotFound { .. }) => {
                assert!(!image.is_after("acknowledged"), "{image:?} lost the blob");
            }
            Err(e) => panic!("{image:?}: {e}"),
        }
        // The open removes each temporary file of an upload: `<digits>.tmp`.
        // `layout.tmp` holds no content, and stays until the first blob.
        let temps: Vec<String> = image_vfs
            .names()
            .into_iter()
            .filter(|name| {
                name.strip_prefix("blobs/tmp/")
                    .and_then(|file| file.strip_suffix(".tmp"))
                    .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            })
            .collect();
        assert!(temps.is_empty(), "{image:?}: {temps:?}");
    }
}

#[test]
fn scrub_checks_a_sealed_blob_file_without_the_key() {
    let root = testing::fresh_dir("encryption-blobs-scrub");
    let dir = root.join("store");
    let key = key(4);
    let store = Store::open_with(&dir, options(&key)).unwrap();
    let big = new_oid(&store);
    let big_tid = commit_blob(&store, big, Tid::ZERO, &content(6, CHUNK + 5));
    let empty = new_oid(&store);
    let empty_tid = commit_blob(&store, empty, Tid::ZERO, b"");
    let big_path = store.blob_path(big, big_tid).unwrap();
    let empty_path = store.blob_path(empty, empty_tid).unwrap();
    assert_eq!(
        std::fs::metadata(&empty_path).unwrap().len(),
        sealed_len(0) as u64
    );
    drop(store);

    let store = Store::open_read_only_with(&dir, without_key()).unwrap();
    let report = scrub(&store);
    assert!(report.faults.is_empty(), "{:?}", report.faults);
    assert_eq!(report.blob_files, 2);
    drop(store);

    // A flipped bit in a chunk and a cut file are one fault each.
    writable(&big_path);
    let mut bytes = std::fs::read(&big_path).unwrap();
    bytes[HEAD + 1_000] ^= 0x01;
    std::fs::write(&big_path, &bytes).unwrap();
    writable(&empty_path);
    let bytes = std::fs::read(&empty_path).unwrap();
    std::fs::write(&empty_path, &bytes[..50]).unwrap();
    let expected = vec![
        (
            Space::BlobFiles,
            Row::Record {
                oid: big,
                tid: big_tid,
            },
        ),
        (
            Space::BlobFiles,
            Row::Record {
                oid: empty,
                tid: empty_tid,
            },
        ),
    ];
    for options in [without_key(), options(&key)] {
        let store = Store::open_read_only_with(&dir, options).unwrap();
        let report = scrub(&store);
        let mut got: Vec<(Space, Row)> = report
            .faults
            .iter()
            .map(|fault| (fault.space, fault.row.clone()))
            .collect();
        got.sort();
        let mut want = expected.clone();
        want.sort();
        assert_eq!(got, want, "{:?}", report.faults);
    }
}

#[test]
fn an_encrypted_store_refuses_a_plain_file_by_its_path() {
    let root = testing::fresh_dir("encryption-blobs-refuse");
    let dir = root.join("store");
    let key = key(5);
    let limited = Options {
        max_blob_size: Some(1_000),
        ..options(&key)
    };
    let store = Store::open_with(&dir, limited).unwrap();
    let is_refusal = |result: zoe_core::Result<_>| match result {
        Err(ZoeError::Protocol(text)) => text.contains("encryption at rest"),
        _ => false,
    };
    assert!(is_refusal(store.blob_temp_dir().map(drop)));
    let oid = new_oid(&store);
    let path = root.join("client.tmp");
    std::fs::write(&path, b"a plain blob").unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    assert!(is_refusal(txn.store_blob_at(oid, Tid::ZERO, PICKLE, &path)));
    assert!(is_refusal(txn.store_blob_shared(
        oid,
        Tid::ZERO,
        PICKLE,
        "client.tmp"
    )));
    drop(txn);
    let restore_tid = Tid(store.last_transaction().0 + 1_000);
    let mut txn = store.tpc_begin_restore(restore_tid, b"", b"", b"").unwrap();
    assert!(is_refusal(txn.restore_blob_at(oid, PICKLE, &path)));
    drop(txn);
    assert!(path.exists(), "a refused call leaves the file in its place");

    // `max-blob-size` counts the plain bytes: a blob at the limit commits,
    // although its sealed file is longer, and one byte more is refused.
    let tid = commit_blob(&store, oid, Tid::ZERO, &content(7, 1_000));
    assert_eq!(read_blob(&store, oid, tid).len(), 1_000);
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&content(8, 1_001)).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    assert!(matches!(
        txn.store_blob(oid, tid, PICKLE, file),
        Err(ZoeError::TooLarge { .. })
    ));
}

#[test]
fn a_fork_reads_the_blobs_of_its_base_and_seals_the_undo_of_one_in_the_overlay() {
    let root = testing::fresh_dir("encryption-blobs-fork");
    let base_dir = root.join("base");
    let fork_dir = root.join("fork");
    let key = key(6);
    let first = content(9, CHUNK + 300);
    let second = content(10, 700);
    let (oid, tid1, tid2) = {
        let store = Store::open_with(&base_dir, options(&key)).unwrap();
        let oid = new_oid(&store);
        let tid1 = commit_blob(&store, oid, Tid::ZERO, &first);
        let tid2 = commit_blob(&store, oid, tid1, &second);
        (oid, tid1, tid2)
    };
    let base_files = files(&base_dir);
    Store::create_fork_with(&base_dir, &fork_dir, None, None, Some(&key)).unwrap();
    let store = Store::open_with(&fork_dir, options(&key)).unwrap();
    assert_eq!(read_blob(&store, oid, tid1), first);
    assert_eq!(read_blob(&store, oid, tid2), second);
    assert_eq!(read_from(&store, oid, tid1, 10), first[10..]);

    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    txn.undo(tid2).unwrap();
    txn.vote().unwrap();
    let tid3 = txn.finish().unwrap();
    assert_eq!(read_blob(&store, oid, tid3), first);
    let path = store.blob_path(oid, tid3).unwrap();
    assert!(path.starts_with(&fork_dir), "{path:?}");
    drop(store);

    let store = Store::open_with(&fork_dir, options(&key)).unwrap();
    assert_eq!(read_blob(&store, oid, tid3), first);
    drop(store);
    let found = holders(&files(&fork_dir), &first);
    assert!(found.is_empty(), "plain bytes in the overlay: {found:?}");
    assert!(files(&base_dir) == base_files, "the fork changed its base");
}

#[test]
fn a_pack_keeps_the_sealed_file_of_a_marked_revision_and_its_blob_reads() {
    let root = testing::fresh_dir("encryption-blobs-kept");
    let dir = root.join("store");
    let key = key(7);
    let first = content(11, 2 * CHUNK + 33);
    let second = content(12, 900);
    // No root refers to the oid: a pack without garbage collection keeps
    // its newest record.
    let options = Options {
        pack_gc: false,
        ..options(&key)
    };
    let store = Store::open_with(&dir, options.clone()).unwrap();
    let oid = new_oid(&store);
    let tid1 = commit_blob(&store, oid, Tid::ZERO, &first);
    let sealed = std::fs::read(store.blob_path(oid, tid1).unwrap()).unwrap();
    assert_eq!(&sealed[..8], b"ZOEBLOB\x01");
    assert_eq!(sealed.len(), sealed_len(first.len()));
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&second).unwrap();
    let mut txn = store.tpc_begin(b"", b"keep", b"").unwrap();
    txn.store_blob(oid, tid1, PICKLE, file).unwrap();
    txn.keep(oid, Some(tid1), "versions").unwrap();
    txn.vote().unwrap();
    let tid2 = txn.finish().unwrap();

    let report = store.pack(tid2).unwrap();
    assert_eq!(report.kept, 1, "{report:?}");
    let kept = store.kept_revisions(None, 10).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(
        (kept[0].oid, kept[0].tid, kept[0].blob),
        (oid, tid1, Some(first.len() as u64))
    );
    // The pack moves the blob record, not the file: the file keeps its
    // sealed bytes, and the blob of the kept revision reads from it.
    let path = store.blob_path(oid, tid1).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), sealed);
    assert_eq!(read_blob(&store, oid, tid1), first);
    assert_eq!(
        read_from(&store, oid, tid1, CHUNK as u64 + 3),
        first[CHUNK + 3..]
    );
    store.verify_blob(oid, tid1).unwrap();
    // A flipped bit in the file gives `CorruptBlob`, as for a blob of
    // `blobs`.
    writable(&path);
    let mut bytes = sealed.clone();
    bytes[HEAD + 10] ^= 0x10;
    std::fs::write(&path, &bytes).unwrap();
    assert!(read_is_corrupt(&store, oid, tid1));
    std::fs::write(&path, &sealed).unwrap();
    drop(store);

    let store = Store::open_with(&dir, options).unwrap();
    assert_eq!(read_blob(&store, oid, tid1), first);
    assert_eq!(read_blob(&store, oid, tid2), second);
    drop(store);
    for blob in [&first, &second] {
        let found = holders(&files(&dir), blob);
        assert!(found.is_empty(), "plain bytes after the pack: {found:?}");
    }
}

#[test]
fn the_scan_for_plain_bytes_finds_each_window_at_each_offset_and_nothing_else() {
    let blob = content(9, 2 * CHUNK + 4_321);
    let windows = windows(&blob);
    let mut files = BTreeMap::new();
    let mut held = Vec::new();
    for (n, window) in windows.iter().enumerate() {
        // A window starts at each offset below `2 * STEP`. So the scan
        // reads a key of the window at each offset below `STEP`.
        for start in 0..2 * STEP {
            let seed = (n * 1_000 + start) as u64;
            let head = content(100 + seed, start);
            let tail = content(200_000 + seed, STEP);
            let mut changed = window.to_vec();
            changed[start % WINDOW] ^= 0x01;
            for (name, bytes, holds) in [
                ("held", [&head[..], window, &tail].concat(), true),
                ("end", [&head[..], window].concat(), true),
                ("changed", [&head[..], &changed, &tail].concat(), false),
                ("cut", [&head[..], &window[..WINDOW - 1]].concat(), false),
            ] {
                let path = PathBuf::from(format!("{n}/{start}/{name}"));
                if holds {
                    held.push(path.clone());
                }
                files.insert(path, bytes);
            }
        }
    }
    files.insert(PathBuf::from("empty"), Vec::new());
    files.insert(PathBuf::from("short"), windows[0][..KEY - 1].to_vec());
    files.insert(PathBuf::from("zeros"), vec![0; 4 * CHUNK]);
    held.sort();

    // A comparison of each window at each offset of each file gives the
    // same files.
    let compared: Vec<PathBuf> = files
        .iter()
        .filter(|(_, bytes)| {
            windows
                .iter()
                .any(|window| bytes.windows(WINDOW).any(|w| w == *window))
        })
        .map(|(path, _)| path.clone())
        .collect();
    assert_eq!(compared, held);
    assert_eq!(holders(&files, &blob), held);
}
