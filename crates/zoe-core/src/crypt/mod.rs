//! Encryption at rest (ADR 0065): the keys of a store, the seal of its
//! frames, of its blob files and of its spill files, and the sources of
//! its wrapping key.
//!
//! The wrapping key is 32 bytes that the operator keeps outside the store
//! (`WrappingKey`). The data key is 32 random bytes that the store makes at
//! its creation (`DataKey`). The row `encryption` of `meta` holds the data
//! key, sealed under the wrapping key (`wrap`, `unwrap`). The frame key
//! derives from the data key, and seals each frame (`FrameKey`). The blob
//! key derives from the data key too, and the key of each blob file from
//! the blob key and the salt of the file (`FrameKey::blob_file_key`). The
//! data key itself seals nothing.
//!
//! Each `FrameKey` has the nonce generator of one open (section 4): a seed
//! of 32 random bytes and a counter. The nonce of a seal never comes from
//! the key of its frame or from a frame that the store read.
//!
//! A key never goes into a log line, an error message or a `Debug` output:
//! the `Debug` of each key type gives its key id at most.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use zeroize::Zeroizing;

use crate::error::{Result, ZoeError};
use crate::format::Frames;
use crate::format::seal::{
    self, AES_256_GCM as ALGORITHM, BLOB_KEY_CONTEXT, EncryptionRow, FRAME_KEY_CONTEXT, NONCE_LEN,
    ROW_LEN, ROW_VERSION, SALT_LEN, TAG_LEN, WRAPPING_KEY_ID_CONTEXT,
};

mod chunk;
mod dump;
mod source;

#[cfg(test)]
pub(crate) use chunk::body_len;
pub(crate) use chunk::{
    CheckReader, ChunkKey, OpenReader, SealWriter, StreamCheck, check_stream, chunk_count,
};
pub use dump::{
    SEALED_DUMP_HEAD_LEN, SEALED_DUMP_MAGIC, SealedDumpHead, SealedDumpReader, SealedDumpWriter,
    check_sealed_dump,
};
pub use source::{CURRENT, EnvNames, KeySource, NEW, resolve};

/// The length of the sealed blob file of a blob of a size (ADR 0065,
/// section 8).
pub use crate::format::seal::sealed_blob_len;

/// The length of a key: AES-256 takes 32 bytes.
pub const KEY_LEN: usize = 32;

/// The key that an open of a store gives (ADR 0065, section 2).
#[derive(Clone, Copy, Debug)]
pub(crate) enum Given<'a> {
    /// No key: the store must be plain.
    Nothing,
    /// The wrapping key of the store.
    Key(&'a WrappingKey),
    /// No key, for `zoe scrub`: an encrypted store opens, and no seal of it
    /// opens.
    Locked,
}

impl<'a> Given<'a> {
    /// Return the key that `options` give: `Options::encryption_key`, else
    /// `Locked` with `Options::without_key`.
    pub(crate) fn of(options: &'a crate::Options) -> Self {
        match (&options.encryption_key, options.without_key) {
            (Some(key), _) => Given::Key(key),
            (None, true) => Given::Locked,
            (None, false) => Given::Nothing,
        }
    }
}

/// Return the frames of a store whose row `encryption` is `row`, with the
/// key `given` and the branch id `branch` (ADR 0065, section 2).
///
/// A store without the row is plain: a key fails with `NotEncrypted`. A
/// store with the row needs the key: no key fails with `KeyRequired`, and
/// `Locked` gives frames that open no seal. A key opens the row, or fails
/// as `unwrap` tells. The frames of a key take a new seed of nonces.
pub(crate) fn frames(row: Option<&[u8]>, given: Given<'_>, branch: u32) -> Result<Frames> {
    match (row, given) {
        (None, Given::Key(_)) => Err(ZoeError::NotEncrypted),
        (None, _) => Ok(Frames::plain(branch)),
        (Some(_), Given::Nothing) => Err(ZoeError::KeyRequired),
        (Some(_), Given::Locked) => Ok(Frames::locked(branch)),
        (Some(row), Given::Key(key)) => {
            let data = unwrap(key, row)?;
            Ok(Frames::sealed(branch, Arc::new(FrameKey::new(&data)?)))
        }
    }
}

/// Fill `bytes` from the random source of the system. A failure of the
/// source is an I/O error.
pub(crate) fn random(bytes: &mut [u8]) -> Result<()> {
    SystemRandom::new().fill(bytes).map_err(|_| {
        ZoeError::Io(std::io::Error::other(
            "the random source of the system failed",
        ))
    })
}

/// Return the AES-256-GCM key of the 32 bytes `bytes`.
fn aead_key(bytes: &[u8; KEY_LEN]) -> LessSafeKey {
    LessSafeKey::new(UnboundKey::new(&AES_256_GCM, bytes).expect("AES-256 takes 32 bytes"))
}

/// The key id of a wrapping key: the first 8 bytes of
/// `blake3::derive_key("ZOE format 5 wrapping key id", key)`. It is not
/// secret: an error message gives it, so that an operator can tell which
/// key a store needs.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyId(pub [u8; 8]);

impl fmt::Display for KeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for KeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KeyId({self})")
    }
}

/// The wrapping key of an encrypted store (ADR 0065, section 2): 32 bytes
/// that the operator keeps outside the store. Its drop writes zeros over
/// it. Its `Debug` gives its key id, never the key.
#[derive(Clone)]
pub struct WrappingKey(Zeroizing<[u8; KEY_LEN]>);

impl WrappingKey {
    /// Return the wrapping key of the 32 bytes `bytes`.
    pub fn from_bytes(bytes: [u8; KEY_LEN]) -> Self {
        Self(Zeroizing::new(bytes))
    }

    /// Read a key text: 64 hexadecimal digits, or the standard base64 of
    /// the 32 bytes, 44 characters with the padding. ASCII white space
    /// before and after it is ignored. Any other text fails with
    /// `KeySource`, and the message never holds the text.
    pub fn parse(text: &[u8]) -> Result<Self> {
        let text = text.trim_ascii();
        let mut key = Zeroizing::new([0u8; KEY_LEN]);
        let read = match text.len() {
            64 => hex_into(text, &mut key),
            44 => base64_into(text, &mut key),
            _ => false,
        };
        if !read {
            return Err(ZoeError::KeySource(
                "the key text is not 64 hexadecimal digits or the base64 of 32 bytes".to_owned(),
            ));
        }
        Ok(Self(key))
    }

    /// Return the key id of the key.
    pub fn key_id(&self) -> KeyId {
        let id = blake3::derive_key(WRAPPING_KEY_ID_CONTEXT, &self.0[..]);
        KeyId(id[..8].try_into().unwrap())
    }

    fn aead(&self) -> LessSafeKey {
        aead_key(&self.0)
    }
}

impl fmt::Debug for WrappingKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WrappingKey({})", self.key_id())
    }
}

impl PartialEq for WrappingKey {
    fn eq(&self, other: &Self) -> bool {
        self.0[..] == other.0[..]
    }
}

impl Eq for WrappingKey {}

/// Read 64 hexadecimal digits into `out`. Return false for any other
/// text.
fn hex_into(text: &[u8], out: &mut [u8; KEY_LEN]) -> bool {
    let digit = |c: u8| (c as char).to_digit(16);
    let (pairs, _) = text.as_chunks::<2>();
    for (byte, &[high, low]) in out.iter_mut().zip(pairs) {
        match (digit(high), digit(low)) {
            (Some(high), Some(low)) => *byte = (high * 16 + low) as u8,
            _ => return false,
        }
    }
    true
}

/// Read the standard base64 of 32 bytes, 44 characters with one `=` of
/// padding, into `out`. Return false for any other text.
fn base64_into(text: &[u8], out: &mut [u8; KEY_LEN]) -> bool {
    let value = |c: u8| -> Option<u32> {
        Some(match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        } as u32)
    };
    // 32 bytes are 43 characters of 6 bits, then one `=`. The last
    // character holds 4 bits of the key, so its 2 low bits are 0.
    if text[43] != b'=' {
        return false;
    }
    let mut bits = Zeroizing::new([0u32; 43]);
    for (slot, &c) in bits.iter_mut().zip(&text[..43]) {
        match value(c) {
            Some(v) => *slot = v,
            None => return false,
        }
    }
    if bits[42] & 0x03 != 0 {
        return false;
    }
    let mut n = 0;
    for group in bits.chunks(4) {
        let mut word = 0u32;
        for (i, v) in group.iter().enumerate() {
            word |= v << (18 - 6 * i);
        }
        for shift in [16, 8, 0].iter().take(group.len() - 1) {
            out[n] = (word >> shift) as u8;
            n += 1;
        }
    }
    n == KEY_LEN
}

/// The data key of an encrypted store: 32 random bytes that the store
/// makes at its creation. It never leaves the process in plain bytes, and
/// its drop writes zeros over it.
pub(crate) struct DataKey(Zeroizing<[u8; KEY_LEN]>);

impl DataKey {
    /// Make a new data key from the random source of the system.
    pub(crate) fn new() -> Result<Self> {
        let mut key = Zeroizing::new([0u8; KEY_LEN]);
        random(&mut key[..])?;
        Ok(Self(key))
    }

    /// Return the data key of the 32 bytes `bytes`. The tests of the
    /// known-answer vector use it.
    #[cfg(test)]
    pub(crate) fn from_bytes(bytes: [u8; KEY_LEN]) -> Self {
        Self(Zeroizing::new(bytes))
    }
}

impl fmt::Debug for DataKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DataKey(..)")
    }
}

/// Return the row `encryption` that holds `data` sealed under `wrapping`,
/// with a new random nonce.
pub(crate) fn wrap(wrapping: &WrappingKey, data: &DataKey) -> Result<[u8; ROW_LEN]> {
    let mut nonce = [0; NONCE_LEN];
    random(&mut nonce)?;
    Ok(wrap_with(wrapping, data, nonce))
}

/// Return the row `encryption` that holds `data` sealed under `wrapping`
/// with the nonce `nonce`. The associated data is `DATA_KEY_LABEL`, then
/// bytes 0 to 9 of the row.
pub(crate) fn wrap_with(
    wrapping: &WrappingKey,
    data: &DataKey,
    nonce: [u8; NONCE_LEN],
) -> [u8; ROW_LEN] {
    let mut row = [0; ROW_LEN];
    row[0] = ROW_VERSION;
    row[1] = ALGORITHM;
    row[2..10].copy_from_slice(&wrapping.key_id().0);
    row[10..22].copy_from_slice(&nonce);
    let label = seal::row_associated_data(&row);
    let mut sealed = Zeroizing::new(*data.0);
    let tag = wrapping
        .aead()
        .seal_in_place_separate_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(&label[..]),
            &mut sealed[..],
        )
        .expect("a seal of 32 bytes does not fail");
    row[22..54].copy_from_slice(&sealed[..]);
    row[54..].copy_from_slice(tag.as_ref());
    row
}

/// Open the row `encryption` `row` with `wrapping`, and return the data
/// key (ADR 0065, section 2). A row of another length, version or
/// algorithm fails with `Format`. A key id other than the key id of
/// `wrapping` fails with `WrongKey`. With the same key id, a tag that does
/// not open is damage: `Format`, which says that the row is damaged.
pub(crate) fn unwrap(wrapping: &WrappingKey, row: &[u8]) -> Result<DataKey> {
    let decoded = EncryptionRow::decode(row).ok_or_else(|| {
        ZoeError::Format(format!(
            "the row `{}` of `meta` is damaged: it is not {ROW_LEN} bytes of version \
             {ROW_VERSION:#04x} with the algorithm {ALGORITHM:#04x}",
            seal::ENCRYPTION
        ))
    })?;
    let given = wrapping.key_id();
    if decoded.key_id != given.0 {
        return Err(ZoeError::WrongKey {
            store: KeyId(decoded.key_id),
            given,
            folder: None,
        });
    }
    let row: &[u8; ROW_LEN] = row.try_into().expect("the row decoded");
    let label = seal::row_associated_data(row);
    let mut sealed = Zeroizing::new([0u8; KEY_LEN + TAG_LEN]);
    sealed.copy_from_slice(&row[22..]);
    let opened = wrapping.aead().open_in_place(
        Nonce::assume_unique_for_key(decoded.nonce),
        Aad::from(&label[..]),
        &mut sealed[..],
    );
    match opened {
        Ok(key) => Ok(DataKey(Zeroizing::new(key.try_into().unwrap()))),
        Err(_) => Err(ZoeError::Format(format!(
            "the row `{}` of `meta` is damaged: its seal does not open under the key {given}",
            seal::ENCRYPTION
        ))),
    }
}

/// The key that seals the frames of one open of an encrypted store, and
/// the nonce generator of that open (ADR 0065, sections 3 and 4).
///
/// The key is `blake3::derive_key("ZOE format 5 frame key", data key)`.
/// The generator draws a seed of 32 random bytes at the open. Each seal
/// takes the next value `n` of a counter from 0. Its nonce is the first 9
/// bytes of `blake3::keyed_hash(seed, n >> 24 as 8 bytes little-endian)`,
/// then `n mod 2^24` as 3 bytes big-endian.
pub struct FrameKey {
    key: LessSafeKey,
    /// The blob key: `blake3::derive_key("ZOE format 5 blob key", data
    /// key)`.
    blob: Zeroizing<[u8; KEY_LEN]>,
    seed: Zeroizing<[u8; KEY_LEN]>,
    next: AtomicU64,
    /// Each nonce that the key gave, for the tests of the nonces.
    #[cfg(feature = "testing")]
    given: std::sync::Mutex<Vec<[u8; NONCE_LEN]>>,
}

impl FrameKey {
    /// Return the frame key of `data`, with a new random seed.
    pub(crate) fn new(data: &DataKey) -> Result<Self> {
        let mut seed = [0u8; KEY_LEN];
        random(&mut seed)?;
        Ok(Self::with_seed(data, seed, 0))
    }

    /// Return the frame key of `data` with the seed `seed`, whose next seal
    /// takes the counter `next`.
    pub(crate) fn with_seed(data: &DataKey, seed: [u8; KEY_LEN], next: u64) -> Self {
        let key = Zeroizing::new(blake3::derive_key(FRAME_KEY_CONTEXT, &data.0[..]));
        Self {
            key: aead_key(&key),
            blob: Zeroizing::new(blake3::derive_key(BLOB_KEY_CONTEXT, &data.0[..])),
            seed: Zeroizing::new(seed),
            next: AtomicU64::new(next),
            #[cfg(feature = "testing")]
            given: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Return the key of the chunks of the blob file whose salt is `salt`:
    /// `blake3::keyed_hash(blob key, salt)` (ADR 0065, section 8).
    pub(crate) fn blob_file_key(&self, salt: &[u8; SALT_LEN]) -> ChunkKey {
        let key = Zeroizing::new(*blake3::keyed_hash(&self.blob, salt).as_bytes());
        ChunkKey::new(&key)
    }

    /// Return each nonce that the key gave, in the order of the seals.
    #[cfg(feature = "testing")]
    pub(crate) fn given(&self) -> Vec<[u8; NONCE_LEN]> {
        crate::lock(&self.given).clone()
    }

    /// Return the nonce of the next seal.
    fn nonce(&self) -> [u8; NONCE_LEN] {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let generation = n >> 24;
        let index = (n & u64::from(seal::FRAME_COUNTERS - 1)) as u32;
        let prefix = blake3::keyed_hash(&self.seed, &generation.to_le_bytes());
        let prefix: [u8; 9] = prefix.as_bytes()[..9].try_into().unwrap();
        let nonce = seal::frame_nonce(prefix, index).expect("the index is below 2^24");
        #[cfg(feature = "testing")]
        crate::lock(&self.given).push(nonce);
        nonce
    }

    /// Append to `out` the stored payload of a sealed frame: the nonce of
    /// the next seal, `payload` sealed under the key with the associated
    /// data `aad`, then the tag.
    pub(crate) fn seal_into(&self, aad: &[u8], payload: &[u8], out: &mut Vec<u8>) {
        let nonce = self.nonce();
        out.reserve(NONCE_LEN + payload.len() + TAG_LEN);
        out.extend_from_slice(&nonce);
        let start = out.len();
        out.extend_from_slice(payload);
        let tag = self
            .key
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad),
                &mut out[start..],
            )
            .expect("a seal of a payload of at most 4 GiB does not fail");
        out.extend_from_slice(tag.as_ref());
    }

    /// Open `stored`, the stored payload of a sealed frame, with the
    /// associated data `aad`, and return the payload. A payload shorter
    /// than a nonce and a tag, or a tag that does not open, gives `None`.
    pub(crate) fn open(&self, aad: &[u8], stored: &[u8]) -> Option<Vec<u8>> {
        if stored.len() < NONCE_LEN + TAG_LEN {
            return None;
        }
        let (nonce, sealed) = stored.split_at(NONCE_LEN);
        let mut buffer = sealed.to_vec();
        let len = self
            .key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce.try_into().unwrap()),
                Aad::from(aad),
                &mut buffer,
            )
            .ok()?
            .len();
        buffer.truncate(len);
        Some(buffer)
    }
}

impl fmt::Debug for FrameKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FrameKey(..)")
    }
}

/// The key of the spill file of one transaction of an encrypted store
/// (ADR 0065, section 9): 32 random bytes that live in the memory of the
/// transaction only. Each spilled pickle is sealed under it with a
/// counter as the nonce. The spill file is not part of the format.
pub(crate) struct SpillKey {
    key: LessSafeKey,
    next: u64,
}

impl SpillKey {
    /// Make the key of a new spill file.
    pub(crate) fn new() -> Result<Self> {
        let mut key = Zeroizing::new([0u8; KEY_LEN]);
        random(&mut key[..])?;
        Ok(Self {
            key: aead_key(&key),
            next: 0,
        })
    }

    /// Return `pickle` sealed: the nonce, the cipher text, then the tag.
    pub(crate) fn seal(&mut self, pickle: &[u8]) -> Vec<u8> {
        let mut nonce = [0; NONCE_LEN];
        nonce[4..].copy_from_slice(&self.next.to_be_bytes());
        self.next += 1;
        let mut out = Vec::with_capacity(NONCE_LEN + pickle.len() + TAG_LEN);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(pickle);
        let tag = self
            .key
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::empty(),
                &mut out[NONCE_LEN..],
            )
            .expect("a seal of a pickle does not fail");
        out.extend_from_slice(tag.as_ref());
        out
    }

    /// Return the pickle of `sealed`, a payload that `seal` gave, or
    /// `None` when it does not open.
    pub(crate) fn open(&self, sealed: &[u8]) -> Option<Vec<u8>> {
        if sealed.len() < NONCE_LEN + TAG_LEN {
            return None;
        }
        let (nonce, body) = sealed.split_at(NONCE_LEN);
        let mut buffer = body.to_vec();
        let len = self
            .key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce.try_into().unwrap()),
                Aad::empty(),
                &mut buffer,
            )
            .ok()?
            .len();
        buffer.truncate(len);
        Some(buffer)
    }

    /// Return the bytes that a seal adds to a pickle.
    pub(crate) const fn overhead() -> usize {
        NONCE_LEN + TAG_LEN
    }
}

impl fmt::Debug for SpillKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SpillKey(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{Codec, KeySpace};
    use crate::types::Tid;

    fn key() -> WrappingKey {
        WrappingKey::from_bytes(std::array::from_fn(|i| i as u8))
    }

    #[test]
    fn a_key_text_reads_as_hex_or_as_base64() {
        let hex: String = (0..32).map(|i| format!("{i:02x}")).collect();
        assert_eq!(WrappingKey::parse(hex.as_bytes()).unwrap(), key());
        let upper = format!("  {}\n", hex.to_uppercase());
        assert_eq!(WrappingKey::parse(upper.as_bytes()).unwrap(), key());
        let base64 = b"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
        assert_eq!(WrappingKey::parse(base64).unwrap(), key());
        let ones = format!("\t{}8=\r\n", "/".repeat(42));
        assert_eq!(
            WrappingKey::parse(ones.as_bytes()).unwrap(),
            WrappingKey::from_bytes([0xff; 32])
        );
    }

    #[test]
    fn another_text_is_refused_and_the_message_holds_no_text() {
        let hex: String = (0..32).map(|i| format!("{i:02x}")).collect();
        let bad = [
            hex[..62].to_owned(),
            format!("{}g", &hex[..63]),
            format!("{hex}00"),
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8".to_owned(),
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh9=".to_owned(),
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh*=".to_owned(),
            format!("{} {}", &hex[..32], &hex[32..]),
            String::new(),
        ];
        for text in bad {
            match WrappingKey::parse(text.as_bytes()) {
                Err(ZoeError::KeySource(message)) => {
                    assert!(text.is_empty() || !message.contains(&text), "{message}")
                }
                other => panic!("{text}: {other:?}"),
            }
        }
    }

    #[test]
    fn the_debug_of_a_key_gives_its_key_id_and_never_the_key() {
        let text = format!("{:?}", key());
        assert_eq!(text, format!("WrappingKey({})", key().key_id()));
        assert!(!text.contains("000102"), "{text}");
        assert_eq!(format!("{:?}", DataKey::new().unwrap()), "DataKey(..)");
    }

    #[test]
    fn a_wrapped_data_key_opens_under_its_key_only() {
        let data = DataKey::new().unwrap();
        let row = wrap(&key(), &data).unwrap();
        assert_eq!(*unwrap(&key(), &row).unwrap().0, *data.0);
        let other = WrappingKey::from_bytes([7; 32]);
        match unwrap(&other, &row) {
            Err(ZoeError::WrongKey { store, given, .. }) => {
                assert_eq!(store, key().key_id());
                assert_eq!(given, other.key_id());
            }
            other => panic!("{other:?}"),
        }
        // Two wraps of one data key take two nonces.
        assert_ne!(wrap(&key(), &data).unwrap(), row);
    }

    #[test]
    fn a_damaged_row_is_format_or_wrong_key() {
        let row = wrap(&key(), &DataKey::new().unwrap()).unwrap();
        for byte in 0..ROW_LEN {
            for bit in 0..8 {
                let mut bad = row;
                bad[byte] ^= 1 << bit;
                match unwrap(&key(), &bad) {
                    Err(ZoeError::WrongKey { .. }) => assert!((2..10).contains(&byte)),
                    Err(ZoeError::Format(text)) => {
                        assert!(text.contains("damaged"), "{text}");
                        assert!(!(2..10).contains(&byte));
                    }
                    other => panic!("byte {byte} bit {bit}: {other:?}"),
                }
            }
        }
        assert!(matches!(
            unwrap(&key(), &row[..69]),
            Err(ZoeError::Format(_))
        ));
    }

    #[test]
    fn the_nonces_of_one_open_never_repeat_and_change_prefix_with_the_generation() {
        let data = DataKey::new().unwrap();
        let frames = FrameKey::with_seed(&data, [9; 32], (1 << 24) - 2);
        let nonces: Vec<_> = (0..4).map(|_| frames.nonce()).collect();
        assert_eq!(&nonces[0][9..], &[0xff, 0xff, 0xfe]);
        assert_eq!(&nonces[1][9..], &[0xff, 0xff, 0xff]);
        assert_eq!(&nonces[2][9..], &[0, 0, 0]);
        assert_eq!(&nonces[3][9..], &[0, 0, 1]);
        assert_eq!(nonces[0][..9], nonces[1][..9]);
        assert_ne!(nonces[1][..9], nonces[2][..9]);
        assert_eq!(nonces[2][..9], nonces[3][..9]);
    }

    #[test]
    fn a_sealed_payload_opens_with_its_associated_data_only() {
        let frames = FrameKey::new(&DataKey::new().unwrap()).unwrap();
        let mut stored = Vec::new();
        frames.seal_into(b"aad", b"a pickle", &mut stored);
        assert_eq!(stored.len(), 8 + 28);
        assert_eq!(frames.open(b"aad", &stored).unwrap(), b"a pickle");
        assert_eq!(frames.open(b"aae", &stored), None);
        assert_eq!(frames.open(b"aad", &stored[..27]), None);
        let other = FrameKey::new(&DataKey::new().unwrap()).unwrap();
        assert_eq!(other.open(b"aad", &stored), None);
    }

    #[test]
    fn a_spilled_pickle_opens_under_its_key_only() {
        let mut key = SpillKey::new().unwrap();
        let a = key.seal(b"a pickle");
        let b = key.seal(b"a pickle");
        assert_ne!(a, b, "each seal takes the next nonce");
        assert_eq!(a.len(), 8 + SpillKey::overhead());
        assert_eq!(key.open(&a).unwrap(), b"a pickle");
        assert_eq!(SpillKey::new().unwrap().open(&a), None);
        let mut bad = a.clone();
        bad[13] ^= 1;
        assert_eq!(key.open(&bad), None);
    }

    /// Return the bytes of the hex text of `field` in `value`.
    fn bytes(value: &serde_json::Value, field: &str) -> Vec<u8> {
        let text = value[field].as_str().unwrap();
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    /// Return the 32 bytes of the hex text of `field` in `value`.
    fn key_bytes(value: &serde_json::Value, field: &str) -> [u8; KEY_LEN] {
        bytes(value, field).try_into().unwrap()
    }

    /// The known-answer vector `tests/data/encryption.json`, which the
    /// script `tests/data/encryption.py` computes with its own code of
    /// AES-256-GCM, BLAKE3 and XXH3, gives the key id, the frame key, the
    /// row `encryption` and the sealed frames of this code, byte for byte.
    #[test]
    fn the_known_answer_vector_gives_the_same_bytes() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/encryption.json");
        let vector: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let wrapping = WrappingKey::from_bytes(key_bytes(&vector, "wrapping_key"));
        let base64 = vector["wrapping_key_base64"].as_str().unwrap();
        assert_eq!(WrappingKey::parse(base64.as_bytes()).unwrap(), wrapping);
        assert_eq!(wrapping.key_id().0[..], bytes(&vector, "key_id")[..]);
        assert_eq!(
            wrapping.key_id().to_string(),
            vector["key_id"].as_str().unwrap()
        );

        let data = DataKey::from_bytes(key_bytes(&vector, "data_key"));
        assert_eq!(
            blake3::derive_key(FRAME_KEY_CONTEXT, &data.0[..])[..],
            bytes(&vector, "frame_key")[..]
        );
        let nonce = bytes(&vector, "row_nonce").try_into().unwrap();
        let row = wrap_with(&wrapping, &data, nonce);
        assert_eq!(row[..], bytes(&vector, "row")[..]);
        assert_eq!(*unwrap(&wrapping, &row).unwrap().0, *data.0);

        let seed = key_bytes(&vector, "seed");
        let frames = vector["frames"].as_array().unwrap();
        assert!(!frames.is_empty());
        for case in frames {
            let space = match case["space"].as_u64().unwrap() {
                1 => KeySpace::Records,
                3 => KeySpace::Txns,
                other => panic!("no case for the key space {other}"),
            };
            let codec = match case["codec"].as_u64().unwrap() {
                0 => Codec::None,
                other => panic!("no case for the codec {other}"),
            };
            let branch = u32::try_from(case["branch"].as_u64().unwrap()).unwrap();
            let prev = Tid(case["prev"].as_u64().unwrap());
            let counter = case["counter"].as_u64().unwrap();
            let key = bytes(case, "key");
            let payload = bytes(case, "payload");
            let frame_key = Arc::new(FrameKey::with_seed(&data, seed, counter));
            let sealed = Frames::sealed(branch, Arc::clone(&frame_key));
            let frame = sealed.encode_payload(space, &key, prev, codec, &payload);
            assert_eq!(frame, bytes(case, "frame"), "{case}");
            let nonce: [u8; NONCE_LEN] = bytes(case, "nonce").try_into().unwrap();
            assert_eq!(frame_key.given(), [nonce]);
            let decoded = sealed.decode(space, &key, &frame).unwrap();
            assert_eq!(decoded.data.as_ref(), &payload[..]);
            assert_eq!(decoded.prev, prev);
        }

        // The sealed blob files of the vector, byte for byte.
        assert_eq!(
            blake3::derive_key(BLOB_KEY_CONTEXT, &data.0[..])[..],
            bytes(&vector, "blob_key")[..]
        );
        let frame_key = FrameKey::with_seed(&data, seed, 0);
        let blobs = vector["blobs"].as_array().unwrap();
        assert_eq!(blobs.len(), 2);
        for case in blobs {
            let size = usize::try_from(case["size"].as_u64().unwrap()).unwrap();
            let plain: Vec<u8> = (0..size).map(|i| ((i * 7 + 3) % 251) as u8).collect();
            let salt: [u8; SALT_LEN] = bytes(case, "salt").try_into().unwrap();
            let head = crate::format::blob::sealed_head(&salt);
            let key = frame_key.blob_file_key(&salt);
            let mut writer = SealWriter::new(Vec::new(), key, head.to_vec()).unwrap();
            std::io::Write::write_all(&mut writer, &plain).unwrap();
            let file = writer.finish().unwrap();
            assert_eq!(file.len() as u64, case["file_len"].as_u64().unwrap());
            assert_eq!(file.len() as u64, seal::sealed_blob_len(size as u64));
            assert_eq!(
                blake3::hash(&file).as_bytes()[..],
                bytes(case, "file_blake3")[..]
            );
            assert_eq!(file[file.len() - 32..], bytes(case, "trailer")[..]);
            if case.get("file").is_some() {
                assert_eq!(file, bytes(case, "file"));
            }
            if case.get("head").is_some() {
                assert_eq!(file[..40], bytes(case, "head")[..]);
            }
            if let Some(tags) = case.get("chunk_tags") {
                let tags = tags.as_array().unwrap();
                let mut end = 40;
                for (i, tag) in tags.iter().enumerate() {
                    let plain_len = (size - i * seal::CHUNK_LEN).min(seal::CHUNK_LEN);
                    end += plain_len + TAG_LEN;
                    let want: Vec<u8> = (0..TAG_LEN)
                        .map(|j| {
                            u8::from_str_radix(&tag.as_str().unwrap()[2 * j..2 * j + 2], 16)
                                .unwrap()
                        })
                        .collect();
                    assert_eq!(file[end - TAG_LEN..end], want[..], "the tag of chunk {i}");
                }
                assert_eq!(end + 32, file.len());
            }
            // The file opens to its plain bytes.
            let body = (file.len() - 72) as u64;
            let mut reader = OpenReader::new(
                &file[40..],
                frame_key.blob_file_key(&salt),
                head.to_vec(),
                body,
                0,
            )
            .unwrap();
            let mut opened = Vec::new();
            std::io::Read::read_to_end(&mut reader, &mut opened).unwrap();
            assert!(opened == plain, "the blob of {size} bytes opens");
        }
    }
}
