//! The seal of an encrypted store. This module is a spike: it is not for
//! merge.
//!
//! A store has one data key. The `meta` row `encryption` holds it, sealed
//! with AES-256-GCM under the wrapping key that the operator keeps. Two
//! keys come from the data key with `blake3::derive_key`: the frame key
//! and the blob key.
//!
//! A sealed frame has the flag `FLAG_SEALED`. Its payload is the nonce
//! (12 bytes), the payload of the codec sealed with AES-256-GCM under the
//! frame key, then the tag (16 bytes). The associated data is the tag of
//! the key space, the key, then header bytes 0 to 23.
//!
//! The nonce is a prefix of 9 bytes, then a counter of 3 bytes
//! big-endian. Each open of a store draws a random seed. The prefix of the
//! generation `g` is the first 9 bytes of the BLAKE3 keyed hash of `g`
//! under the seed. A generation holds 2^24 nonces. So no nonce depends on
//! the key of a frame.
//!
//! A sealed blob file is a header of 40 bytes (magic, then a random salt),
//! the chunks, then the BLAKE3 hash of every byte before it. Each chunk
//! seals at most 64 KiB under the file key, the BLAKE3 keyed hash of the
//! salt under the blob key. The nonce of a chunk is 7 zero bytes, its
//! index as 4 bytes big-endian, then 1 for the last chunk and 0 for the
//! others. The associated data is the header.
//!
//! The spike keeps one data key for each process: the first store that
//! opens with a key sets it, a store created later in the process takes
//! it, and a store with another data key fails its open.

use std::io::{self, Read};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};

use crate::error::{Result, ZoeError};

/// The flag of a sealed frame, in header byte 1.
pub(crate) const FLAG_SEALED: u8 = 0x01;

/// The length of the tag of AES-256-GCM.
pub(crate) const TAG_LEN: usize = 16;

/// The bytes that a seal adds to a payload: the nonce and the tag.
pub(crate) const SEAL_OVERHEAD: usize = NONCE_LEN + TAG_LEN;

/// The name of the `meta` row of the wrapped data key.
pub(crate) const META_ENCRYPTION: &str = "encryption";

/// The length of the `meta` row of the wrapped data key.
pub(crate) const KEY_ROW_LEN: usize = 70;

/// The length of the random part of a nonce.
const PREFIX_LEN: usize = 9;

/// The number of bits of the counter of a nonce.
const COUNTER_BITS: u32 = 24;

/// The magic of a sealed blob file: its first 8 bytes.
pub(crate) const BLOB_MAGIC: [u8; 8] = *b"ZOEBLOB\x01";

/// The length of the header of a sealed blob file: the magic and the salt.
pub(crate) const BLOB_HEADER_LEN: usize = 40;

/// The most plain bytes of one chunk of a sealed blob file.
pub(crate) const BLOB_CHUNK: usize = 65_536;

/// The length of the trailer of a sealed blob file.
pub(crate) const BLOB_TRAILER_LEN: usize = 32;

const CONTEXT_KEY_ID: &str = "ZOE format 5 wrapping key id";
const CONTEXT_FRAME_KEY: &str = "ZOE format 5 frame key";
const CONTEXT_BLOB_KEY: &str = "ZOE format 5 blob key";
const WRAP_AAD: &[u8] = b"ZOE format 5 data key";

/// A wrapping key: 32 bytes that the operator keeps outside the store.
#[derive(Clone)]
pub struct WrappingKey([u8; 32]);

impl WrappingKey {
    /// Read a key from its text: 64 hexadecimal digits, then at most white
    /// space. Any other text is refused. The error never holds the text.
    pub fn parse(text: &[u8]) -> std::result::Result<Self, String> {
        let text = text.trim_ascii();
        if text.len() != 64 {
            return Err(format!(
                "a wrapping key is 64 hexadecimal digits, not {} bytes",
                text.len()
            ));
        }
        let mut key = [0; 32];
        for (i, pair) in text.chunks(2).enumerate() {
            let digits = std::str::from_utf8(pair).map_err(|_| "not hexadecimal".to_owned())?;
            key[i] = u8::from_str_radix(digits, 16).map_err(|_| "not hexadecimal".to_owned())?;
        }
        Ok(Self(key))
    }

    /// Return the id of the key: 8 bytes that name it in an error message
    /// and in the `meta` row.
    pub fn id(&self) -> [u8; 8] {
        blake3::derive_key(CONTEXT_KEY_ID, &self.0)[..8]
            .try_into()
            .unwrap()
    }

    fn aead(&self) -> LessSafeKey {
        LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &self.0).expect("a key of 32 bytes"))
    }
}

/// The key that a test sets in place of `SPIKE_ENCRYPTION_KEY_FILE`.
static TEST_KEY: Mutex<Option<Option<WrappingKey>>> = Mutex::new(None);

/// Set the key of the next opens, in place of `SPIKE_ENCRYPTION_KEY_FILE`.
pub fn set_spike_key(key: Option<WrappingKey>) {
    *TEST_KEY.lock().unwrap() = Some(key);
}

/// Return the wrapping key of the opens: the key that a test set, else the
/// key in the file `SPIKE_ENCRYPTION_KEY_FILE`. The name does not start
/// with `ZOE_`, so the test harness gives it to `zoe serve`.
pub(crate) fn spike_key() -> Result<Option<WrappingKey>> {
    if let Some(key) = TEST_KEY.lock().unwrap().clone() {
        return Ok(key);
    }
    let Some(path) = std::env::var_os("SPIKE_ENCRYPTION_KEY_FILE") else {
        return Ok(None);
    };
    let text = std::fs::read(&path)?;
    WrappingKey::parse(&text)
        .map(Some)
        .map_err(|e| ZoeError::Format(format!("encryption: the key file: {e}")))
}

/// The data key of the process (spike).
static ACTIVE: OnceLock<Crypt> = OnceLock::new();

/// Return the seal of the process, when a store with a key is open.
pub(crate) fn active() -> Option<&'static Crypt> {
    ACTIVE.get()
}

/// Tell if the stores of the process are encrypted.
pub fn encrypted() -> bool {
    ACTIVE.get().is_some()
}

/// Return the number of seals of frames and of blob chunks since the
/// process started.
pub fn seal_count() -> u64 {
    ACTIVE.get().map_or(0, |c| c.seals.load(Ordering::Relaxed))
}

/// The random source of the keys, the salts and the seeds.
fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0; N];
    SystemRandom::new()
        .fill(&mut bytes)
        .expect("the system gives random bytes");
    bytes
}

/// Return the `meta` row of a new store: a new data key, or the data key
/// of the process, sealed under `kek`.
pub(crate) fn new_key_row(kek: &WrappingKey) -> Vec<u8> {
    let data_key = ACTIVE.get().map_or_else(random::<32>, |c| c.data_key);
    wrap(kek, &data_key)
}

/// Seal `data_key` under `kek`: the `meta` row `encryption`.
///
/// | Bytes | Field |
/// | --- | --- |
/// | 0 | version of the row: 1 |
/// | 1 | algorithm: 1, AES-256-GCM |
/// | 2 to 9 | id of the wrapping key |
/// | 10 to 21 | nonce, random |
/// | 22 to 53 | the data key, sealed |
/// | 54 to 69 | tag |
///
/// The associated data is `WRAP_AAD`, then bytes 0 to 9.
fn wrap(kek: &WrappingKey, data_key: &[u8; 32]) -> Vec<u8> {
    let mut row = Vec::with_capacity(KEY_ROW_LEN);
    row.push(1);
    row.push(1);
    row.extend_from_slice(&kek.id());
    let nonce = random::<12>();
    row.extend_from_slice(&nonce);
    let aad = [WRAP_AAD, &row[..10]].concat();
    let mut sealed = data_key.to_vec();
    let tag = kek
        .aead()
        .seal_in_place_separate_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(&aad),
            &mut sealed,
        )
        .expect("a seal of 32 bytes");
    row.extend_from_slice(&sealed);
    row.extend_from_slice(tag.as_ref());
    row
}

/// Open the `meta` row `encryption` with `kek`, and make its data key the
/// key of the process.
pub(crate) fn install(kek: &WrappingKey, row: &[u8]) -> Result<()> {
    if row.len() != KEY_ROW_LEN || row[0] != 1 || row[1] != 1 {
        return Err(ZoeError::Format(
            "encryption: the key row has another version".to_owned(),
        ));
    }
    let aad = [WRAP_AAD, &row[..10]].concat();
    let mut sealed = row[22..].to_vec();
    let nonce: [u8; 12] = row[10..22].try_into().unwrap();
    let data_key: [u8; 32] = match kek.aead().open_in_place(
        Nonce::assume_unique_for_key(nonce),
        Aad::from(&aad),
        &mut sealed,
    ) {
        Ok(plain) => plain.try_into().unwrap(),
        Err(_) => {
            return Err(ZoeError::Format(format!(
                "encryption: wrong key: the store needs the key {}, the key given is {}",
                hex(&row[2..10]),
                hex(&kek.id())
            )));
        }
    };
    let crypt = ACTIVE.get_or_init(|| Crypt::new(data_key));
    if crypt.data_key != data_key {
        return Err(ZoeError::Format(
            "encryption (spike): one data key per process".to_owned(),
        ));
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The keys of an open encrypted store, and its nonces.
pub(crate) struct Crypt {
    data_key: [u8; 32],
    frame_key: LessSafeKey,
    blob_key: [u8; 32],
    nonces: Nonces,
    seals: AtomicU64,
}

impl Crypt {
    fn new(data_key: [u8; 32]) -> Self {
        let frame_key = blake3::derive_key(CONTEXT_FRAME_KEY, &data_key);
        Self {
            data_key,
            frame_key: LessSafeKey::new(
                UnboundKey::new(&AES_256_GCM, &frame_key).expect("a key of 32 bytes"),
            ),
            blob_key: blake3::derive_key(CONTEXT_BLOB_KEY, &data_key),
            nonces: Nonces::new(),
            seals: AtomicU64::new(0),
        }
    }

    /// Append to `out` the sealed form of `plain`: the nonce, the cipher
    /// text and the tag.
    pub(crate) fn seal_into(&self, aad: &[u8], plain: &[u8], out: &mut Vec<u8>) {
        let nonce = self.nonces.next();
        out.extend_from_slice(&nonce);
        let start = out.len();
        out.extend_from_slice(plain);
        let tag = self
            .frame_key
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad),
                &mut out[start..],
            )
            .expect("a payload fits in 4 GiB");
        out.extend_from_slice(tag.as_ref());
        self.seals.fetch_add(1, Ordering::Relaxed);
        if let Some(seen) = &self.nonces.seen {
            assert!(
                seen.lock().unwrap().insert(nonce),
                "a nonce came twice: {}",
                hex(&nonce)
            );
        }
    }

    /// Open the sealed form `sealed` with the associated data `aad`. Return
    /// `None` when the tag fails.
    pub(crate) fn open(&self, aad: &[u8], sealed: &[u8]) -> Option<Vec<u8>> {
        if sealed.len() < SEAL_OVERHEAD {
            return None;
        }
        let nonce: [u8; 12] = sealed[..NONCE_LEN].try_into().unwrap();
        let mut buffer = sealed[NONCE_LEN..].to_vec();
        let len = self
            .frame_key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad),
                &mut buffer,
            )
            .ok()?
            .len();
        buffer.truncate(len);
        Some(buffer)
    }

    fn file_key(&self, salt: &[u8]) -> LessSafeKey {
        let key = blake3::keyed_hash(&self.blob_key, salt);
        LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key.as_bytes()).expect("a key of 32 bytes"))
    }
}

/// The nonces of one open: a random seed, and a counter.
struct Nonces {
    seed: [u8; 32],
    next: AtomicU64,
    prefix: Mutex<(u64, [u8; PREFIX_LEN])>,
    /// Every nonce given, when `SPIKE_ENCRYPTION_NONCE_CHECK` is set: a second
    /// one panics.
    seen: Option<Mutex<std::collections::HashSet<[u8; 12]>>>,
}

impl Nonces {
    fn new() -> Self {
        let seed = random::<32>();
        Self {
            seed,
            next: AtomicU64::new(0),
            prefix: Mutex::new((0, Self::prefix_of(&seed, 0))),
            seen: std::env::var_os("SPIKE_ENCRYPTION_NONCE_CHECK").map(|_| Mutex::default()),
        }
    }

    fn prefix_of(seed: &[u8; 32], generation: u64) -> [u8; PREFIX_LEN] {
        blake3::keyed_hash(seed, &generation.to_le_bytes()).as_bytes()[..PREFIX_LEN]
            .try_into()
            .unwrap()
    }

    fn next(&self) -> [u8; 12] {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let generation = n >> COUNTER_BITS;
        let index = (n & ((1 << COUNTER_BITS) - 1)) as u32;
        let prefix = {
            let mut cached = self.prefix.lock().unwrap();
            if cached.0 != generation {
                *cached = (generation, Self::prefix_of(&self.seed, generation));
            }
            cached.1
        };
        let mut nonce = [0; 12];
        nonce[..PREFIX_LEN].copy_from_slice(&prefix);
        nonce[PREFIX_LEN..].copy_from_slice(&index.to_be_bytes()[1..]);
        nonce
    }
}

/// The nonce of the chunk `index` of a sealed blob file.
fn chunk_nonce(index: u32, last: bool) -> Nonce {
    let mut nonce = [0; 12];
    nonce[7..11].copy_from_slice(&index.to_be_bytes());
    nonce[11] = u8::from(last);
    Nonce::assume_unique_for_key(nonce)
}

/// The seal of a blob file as its bytes come.
pub(crate) struct BlobSealer {
    key: LessSafeKey,
    header: [u8; BLOB_HEADER_LEN],
    started: bool,
    plain: Vec<u8>,
    index: u32,
    hasher: blake3::Hasher,
}

impl BlobSealer {
    /// Start the seal of a new blob file with a new salt.
    pub(crate) fn new(crypt: &Crypt) -> Self {
        let salt = random::<32>();
        let mut header = [0; BLOB_HEADER_LEN];
        header[..8].copy_from_slice(&BLOB_MAGIC);
        header[8..].copy_from_slice(&salt);
        Self {
            key: crypt.file_key(&salt),
            header,
            started: false,
            plain: Vec::with_capacity(BLOB_CHUNK),
            index: 0,
            hasher: blake3::Hasher::new(),
        }
    }

    /// Take the plain bytes `bytes`, and append to `out` the stored bytes
    /// that are ready.
    pub(crate) fn update(&mut self, bytes: &[u8], out: &mut Vec<u8>) {
        if !self.started {
            self.started = true;
            self.emit(out, &self.header.clone());
        }
        let mut rest = bytes;
        while !rest.is_empty() {
            if self.plain.len() == BLOB_CHUNK {
                self.seal_chunk(false, out);
            }
            let take = rest.len().min(BLOB_CHUNK - self.plain.len());
            self.plain.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
        }
    }

    /// Append to `out` the last chunk and the trailer.
    pub(crate) fn finish(&mut self, out: &mut Vec<u8>) {
        if !self.started {
            self.started = true;
            self.emit(out, &self.header.clone());
        }
        self.seal_chunk(true, out);
        let trailer = *self.hasher.finalize().as_bytes();
        out.extend_from_slice(&trailer);
    }

    fn seal_chunk(&mut self, last: bool, out: &mut Vec<u8>) {
        let mut chunk = std::mem::take(&mut self.plain);
        let tag = self
            .key
            .seal_in_place_separate_tag(
                chunk_nonce(self.index, last),
                Aad::from(&self.header),
                &mut chunk,
            )
            .expect("a chunk of 64 KiB");
        chunk.extend_from_slice(tag.as_ref());
        self.emit(out, &chunk);
        if let Some(c) = ACTIVE.get() {
            c.seals.fetch_add(1, Ordering::Relaxed);
        }
        self.index += 1;
        chunk.clear();
        self.plain = chunk;
    }

    fn emit(&mut self, out: &mut Vec<u8>, bytes: &[u8]) {
        self.hasher.update(bytes);
        out.extend_from_slice(bytes);
    }
}

/// A reader of the plain bytes of a sealed blob file.
pub(crate) struct BlobOpener<R> {
    inner: R,
    key: Option<LessSafeKey>,
    header: [u8; BLOB_HEADER_LEN],
    pending: Vec<u8>,
    plain: Vec<u8>,
    pos: usize,
    index: u32,
    done: bool,
}

impl<R: Read> BlobOpener<R> {
    /// Read the sealed blob file `inner` with the keys of `crypt`.
    pub(crate) fn new(inner: R, crypt: &Crypt) -> io::Result<Self> {
        let mut opener = Self {
            inner,
            key: None,
            header: [0; BLOB_HEADER_LEN],
            pending: Vec::new(),
            plain: Vec::new(),
            pos: 0,
            index: 0,
            done: false,
        };
        opener
            .inner
            .read_exact(&mut opener.header)
            .map_err(|_| corrupt())?;
        if opener.header[..8] != BLOB_MAGIC {
            return Err(corrupt());
        }
        opener.key = Some(crypt.file_key(&opener.header[8..]));
        Ok(opener)
    }

    /// Read the next chunk into `plain`.
    fn next_chunk(&mut self) -> io::Result<()> {
        let window = BLOB_CHUNK + TAG_LEN + BLOB_TRAILER_LEN;
        while self.pending.len() < window + 1 {
            let start = self.pending.len();
            self.pending.resize(window + 1, 0);
            let n = self.inner.read(&mut self.pending[start..])?;
            self.pending.truncate(start + n);
            if n == 0 {
                break;
            }
        }
        let last = self.pending.len() <= window;
        let end = if last {
            self.pending
                .len()
                .checked_sub(BLOB_TRAILER_LEN)
                .filter(|&n| n >= TAG_LEN)
                .ok_or_else(corrupt)?
        } else {
            BLOB_CHUNK + TAG_LEN
        };
        let mut chunk: Vec<u8> = self.pending.drain(..end).collect();
        let key = self.key.as_ref().unwrap();
        let len = key
            .open_in_place(
                chunk_nonce(self.index, last),
                Aad::from(&self.header),
                &mut chunk,
            )
            .map_err(|_| corrupt())?
            .len();
        chunk.truncate(len);
        self.index += 1;
        self.plain = chunk;
        self.pos = 0;
        self.done = last;
        Ok(())
    }
}

impl<R: Read> Read for BlobOpener<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.pos == self.plain.len() {
            if self.done || buf.is_empty() {
                return Ok(0);
            }
            self.next_chunk()?;
        }
        let n = buf.len().min(self.plain.len() - self.pos);
        buf[..n].copy_from_slice(&self.plain[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

fn corrupt() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "a sealed blob chunk does not open",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_blob_round_trips_at_every_size_near_a_chunk() {
        let crypt = Crypt::new(random::<32>());
        for size in [
            0,
            1,
            BLOB_CHUNK - 1,
            BLOB_CHUNK,
            BLOB_CHUNK + 1,
            3 * BLOB_CHUNK,
        ] {
            let plain: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            let mut sealer = BlobSealer::new(&crypt);
            let mut stored = Vec::new();
            for part in plain.chunks(7_000) {
                sealer.update(part, &mut stored);
            }
            sealer.finish(&mut stored);
            let chunks = size.div_ceil(BLOB_CHUNK).max(1);
            assert_eq!(
                stored.len(),
                BLOB_HEADER_LEN + size + chunks * TAG_LEN + BLOB_TRAILER_LEN
            );
            let mut back = Vec::new();
            BlobOpener::new(&stored[..], &crypt)
                .unwrap()
                .read_to_end(&mut back)
                .unwrap();
            assert_eq!(back, plain, "{size}");
            // A cut file fails.
            if size > 0 {
                let cut = &stored[..stored.len() - BLOB_TRAILER_LEN - TAG_LEN - 1];
                let mut sink = Vec::new();
                let read = BlobOpener::new(cut, &crypt).and_then(|mut r| r.read_to_end(&mut sink));
                assert!(read.is_err(), "{size}");
            }
        }
    }

    #[test]
    fn nonces_do_not_repeat_across_generations() {
        let nonces = Nonces::new();
        nonces
            .next
            .store((1 << COUNTER_BITS) - 2, Ordering::Relaxed);
        let a = nonces.next();
        let b = nonces.next();
        let c = nonces.next();
        assert_ne!(a[..PREFIX_LEN], c[..PREFIX_LEN]);
        assert_eq!(a[..PREFIX_LEN], b[..PREFIX_LEN]);
        assert_eq!(c[PREFIX_LEN..], [0, 0, 0]);
    }

    #[test]
    fn a_wrong_wrapping_key_fails() {
        let kek = WrappingKey(random::<32>());
        let other = WrappingKey(random::<32>());
        let row = wrap(&kek, &random::<32>());
        assert_eq!(row.len(), KEY_ROW_LEN);
        assert!(install(&other, &row).is_err());
    }
}

/// Measure the encode and the decode of a frame of `size` bytes of data,
/// `rounds` times each, in the key space `records` (spike). Return the
/// mean time of one encode and of one decode, in nanoseconds. The frames
/// are sealed when a store with a key is open in the process.
pub fn spike_measure_frames(size: usize, rounds: u32) -> (f64, f64) {
    use crate::format::{KeySpace, decode_frame, encode_frame};
    use crate::types::Tid;
    let data: Vec<u8> = (0..size).map(|i| (i * 31 % 251) as u8).collect();
    let key = [7u8; 16];
    let start = std::time::Instant::now();
    let mut frame = Vec::new();
    for _ in 0..rounds {
        frame = std::hint::black_box(encode_frame(KeySpace::Records, &key, 0, Tid(1), &data));
    }
    let encode = start.elapsed().as_nanos() as f64 / f64::from(rounds);
    let start = std::time::Instant::now();
    for _ in 0..rounds {
        let decoded = decode_frame(KeySpace::Records, &key, &frame).unwrap();
        std::hint::black_box(decoded.data.len());
    }
    let decode = start.elapsed().as_nanos() as f64 / f64::from(rounds);
    (encode, decode)
}

/// Measure the cost of a key of its own for each frame (spike): a BLAKE3
/// derivation and the set-up of an AES-256-GCM key. Return nanoseconds.
pub fn spike_measure_key_setup(rounds: u32) -> f64 {
    let base = random::<32>();
    let start = std::time::Instant::now();
    for i in 0..rounds {
        let key = blake3::keyed_hash(&base, &u64::from(i).to_le_bytes());
        let aead = LessSafeKey::new(
            UnboundKey::new(&AES_256_GCM, key.as_bytes()).expect("a key of 32 bytes"),
        );
        std::hint::black_box(&aead);
    }
    start.elapsed().as_nanos() as f64 / f64::from(rounds)
}
