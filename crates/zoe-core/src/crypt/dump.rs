//! The sealed dump (ADR 0065, section 11, an amendment of ADR 0030).
//!
//! A sealed dump holds a plain dump of ADR 0030 in the chunks of
//! `chunk.rs`. It is a head of 94 bytes, the chunks, then a trailer:
//!
//! - the magic `ZOESDMP`, then the version `0x01`: 8 bytes;
//! - `after` and `last`, 8 bytes each, big-endian;
//! - the dump key, wrapped under the wrapping key: 70 bytes in the form of
//!   the row `encryption`, with the associated data `ZOE sealed dump key`
//!   followed by bytes 0 to 9 of the wrapped key;
//! - the chunks, sealed under the dump key with the nonce of a chunk of a
//!   blob file and the 94 bytes of the head as associated data;
//! - the BLAKE3 hash of every byte before it: 32 bytes.
//!
//! Each dump has a dump key of 32 random bytes of its own. So a restore
//! needs the wrapping key only, and no two dumps share a chunk key.
//! `after`, `last` and the key id of the wrapping key stay plain: a backup
//! reads them without the key, and a check reads the trailer without it.
//!
//! The dump key and the plain bytes never reach a message or a `Debug`
//! output.

use std::fmt;
use std::io::{self, Read, Write};

use ring::aead::{Aad, Nonce};
use zeroize::Zeroizing;

use super::{
    ChunkKey, KEY_LEN, KeyId, OpenReader, SealWriter, WrappingKey, check_stream, chunk_count,
    random,
};
use crate::error::{Result, ZoeError};
use crate::format::seal::{
    AES_256_GCM as ALGORITHM, EncryptionRow, NONCE_LEN, ROW_LEN, ROW_VERSION, TAG_LEN, TRAILER_LEN,
};
use crate::types::Tid;

/// The first 8 bytes of a sealed dump: the name of the form, then its
/// version, 1.
pub const SEALED_DUMP_MAGIC: [u8; 8] = *b"ZOESDMP\x01";

/// The length of the head of a sealed dump: the magic, `after`, `last` and
/// the wrapped dump key.
pub const SEALED_DUMP_HEAD_LEN: usize = 8 + 8 + 8 + ROW_LEN;

/// The start of the associated data of the seal of a dump key.
const DUMP_KEY_LABEL: &[u8; 19] = b"ZOE sealed dump key";

/// The place of the wrapped dump key in the head.
const WRAPPED_AT: usize = 24;

/// What the head of a sealed dump gives without the key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SealedDumpHead {
    /// The last tid of the dump before it, or `Tid::ZERO`.
    pub after: Tid,
    /// The last tid that the dump covers.
    pub last: Tid,
    /// The key id of the wrapping key of the dump key.
    pub key_id: KeyId,
}

impl SealedDumpHead {
    /// Read the head `head` of a sealed dump. Bytes of another length or
    /// another magic, and a wrapped key of another version or algorithm,
    /// fail with `Format`.
    pub fn read(head: &[u8]) -> Result<Self> {
        let head: &[u8; SEALED_DUMP_HEAD_LEN] = head.try_into().map_err(|_| {
            ZoeError::Format(format!(
                "the head of a sealed dump is {SEALED_DUMP_HEAD_LEN} bytes"
            ))
        })?;
        if head[..8] != SEALED_DUMP_MAGIC {
            return Err(ZoeError::Format(
                "not a sealed dump of version 1: the magic is not ZOESDMP 0x01".to_owned(),
            ));
        }
        let wrapped = EncryptionRow::decode(&head[WRAPPED_AT..]).ok_or_else(|| {
            ZoeError::Format(format!(
                "the dump key is damaged: it is not {ROW_LEN} bytes of version \
                 {ROW_VERSION:#04x} with the algorithm {ALGORITHM:#04x}"
            ))
        })?;
        let tid = |at: usize| Tid(u64::from_be_bytes(head[at..at + 8].try_into().unwrap()));
        Ok(Self {
            after: tid(8),
            last: tid(16),
            key_id: KeyId(wrapped.key_id),
        })
    }
}

/// Return the associated data of the seal of the dump key in `wrapped`:
/// `DUMP_KEY_LABEL`, then bytes 0 to 9 of `wrapped`.
fn key_associated_data(wrapped: &[u8; ROW_LEN]) -> [u8; 29] {
    let mut data = [0; 29];
    data[..DUMP_KEY_LABEL.len()].copy_from_slice(DUMP_KEY_LABEL);
    data[DUMP_KEY_LABEL.len()..].copy_from_slice(&wrapped[..10]);
    data
}

/// Return the dump key `dump` wrapped under `key` with the nonce `nonce`.
fn wrap(
    key: &WrappingKey,
    dump: &Zeroizing<[u8; KEY_LEN]>,
    nonce: [u8; NONCE_LEN],
) -> [u8; ROW_LEN] {
    let mut wrapped = [0; ROW_LEN];
    wrapped[0] = ROW_VERSION;
    wrapped[1] = ALGORITHM;
    wrapped[2..10].copy_from_slice(&key.key_id().0);
    wrapped[10..22].copy_from_slice(&nonce);
    let label = key_associated_data(&wrapped);
    let mut sealed = Zeroizing::new(**dump);
    let tag = key
        .aead()
        .seal_in_place_separate_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(&label[..]),
            &mut sealed[..],
        )
        .expect("a seal of 32 bytes does not fail");
    wrapped[22..54].copy_from_slice(&sealed[..]);
    wrapped[54..].copy_from_slice(tag.as_ref());
    wrapped
}

/// Open the wrapped dump key `wrapped` with `key`. A key id other than the
/// key id of `key` fails with `WrongKey`. With the same key id, a tag that
/// does not open is damage: `Format`.
fn unwrap(key: &WrappingKey, wrapped: &[u8; ROW_LEN]) -> Result<Zeroizing<[u8; KEY_LEN]>> {
    let decoded = EncryptionRow::decode(wrapped)
        .ok_or_else(|| ZoeError::Format("the dump key is damaged".to_owned()))?;
    let given = key.key_id();
    if decoded.key_id != given.0 {
        return Err(ZoeError::WrongKey {
            store: KeyId(decoded.key_id),
            given,
            folder: None,
        });
    }
    let label = key_associated_data(wrapped);
    let mut sealed = Zeroizing::new([0u8; KEY_LEN + TAG_LEN]);
    sealed.copy_from_slice(&wrapped[22..]);
    let opened = key.aead().open_in_place(
        Nonce::assume_unique_for_key(decoded.nonce),
        Aad::from(&label[..]),
        &mut sealed[..],
    );
    match opened {
        Ok(dump) => Ok(Zeroizing::new(dump.try_into().unwrap())),
        Err(_) => Err(ZoeError::Format(format!(
            "the dump key is damaged: its seal does not open under the key {given}"
        ))),
    }
}

/// A writer that seals the plain bytes of a dump into a sealed dump on
/// `inner`. `new` writes the head, `finish` the last chunk and the
/// trailer. It keeps at most one chunk of plain bytes in memory, and
/// writes no plain byte to `inner`.
pub struct SealedDumpWriter<W: Write> {
    inner: SealWriter<W>,
}

impl<W: Write> SealedDumpWriter<W> {
    /// Write the head of the sealed dump of the tids after `after` up to
    /// `last` to `inner`, with a new dump key wrapped under `key`, and
    /// return the writer of its plain bytes.
    pub fn new(inner: W, key: &WrappingKey, after: Tid, last: Tid) -> io::Result<Self> {
        let mut dump = Zeroizing::new([0u8; KEY_LEN]);
        let mut nonce = [0u8; NONCE_LEN];
        for bytes in [&mut dump[..], &mut nonce[..]] {
            random(bytes)
                .map_err(|_| io::Error::other("the random source of the system failed"))?;
        }
        let mut head = Vec::with_capacity(SEALED_DUMP_HEAD_LEN);
        head.extend_from_slice(&SEALED_DUMP_MAGIC);
        head.extend_from_slice(&after.0.to_be_bytes());
        head.extend_from_slice(&last.0.to_be_bytes());
        head.extend_from_slice(&wrap(key, &dump, nonce));
        Ok(Self {
            inner: SealWriter::new(inner, ChunkKey::new(&dump), head)?,
        })
    }

    /// Seal the last chunk, write it and the trailer, and return `inner`.
    pub fn finish(self) -> io::Result<W> {
        self.inner.finish()
    }
}

impl<W: Write> Write for SealedDumpWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.inner.write(buf)
    }

    /// Flush the stored bytes. The plain bytes of the next chunk stay in
    /// memory until the chunk is sealed.
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<W: Write> fmt::Debug for SealedDumpWriter<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SealedDumpWriter(..)")
    }
}

/// A reader that opens the chunks of a sealed dump and gives the plain
/// bytes of its dump. It reads no trailer: `check_sealed_dump` checks it.
/// A chunk that does not open, and a dump that ends before its last chunk,
/// fail the read with `InvalidData`.
pub struct SealedDumpReader<R: Read> {
    head: SealedDumpHead,
    inner: OpenReader<R>,
}

impl<R: Read> SealedDumpReader<R> {
    /// Read the head of the sealed dump of `len` bytes from `inner`, open
    /// its dump key with `key`, and return the reader of its plain bytes.
    ///
    /// Without a key, the call fails with `KeyRequired`. A key whose key id
    /// is not the key id of the dump fails with `WrongKey`, whose `store`
    /// is the key id of the dump and whose folder is `None`. A head that
    /// does not read, a length that no sealed dump has and a dump key that
    /// does not open under its key fail with `Format`. A failed read is
    /// `Io`.
    pub fn open(mut inner: R, len: u64, key: Option<&WrappingKey>) -> Result<Self> {
        let mut head = vec![0; SEALED_DUMP_HEAD_LEN];
        match inner.read_exact(&mut head) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(ZoeError::Format("the file ends inside the head".to_owned()));
            }
            Err(error) => return Err(ZoeError::Io(error)),
        }
        let read = SealedDumpHead::read(&head)?;
        let key = key.ok_or(ZoeError::KeyRequired)?;
        let wrapped: &[u8; ROW_LEN] = head[WRAPPED_AT..].try_into().unwrap();
        let dump = unwrap(key, wrapped)?;
        let body = len
            .checked_sub((SEALED_DUMP_HEAD_LEN + TRAILER_LEN) as u64)
            .filter(|&body| chunk_count(body).is_some())
            .ok_or_else(|| {
                ZoeError::Format("no sealed dump has the length of the file".to_owned())
            })?;
        let inner = OpenReader::new(inner, ChunkKey::new(&dump), head, body, 0)?;
        Ok(Self { head: read, inner })
    }

    /// Return what the head of the dump gives.
    pub fn head(&self) -> SealedDumpHead {
        self.head
    }
}

impl<R: Read> Read for SealedDumpReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.read(buf)
    }
}

impl<R: Read> fmt::Debug for SealedDumpReader<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SealedDumpReader({:?})", self.head)
    }
}

/// Read the sealed dump `stored` to its end and check its stored bytes
/// without a key: the magic, a length that a sealed dump can have, and the
/// trailer. Return true when all three hold. The check reads the bytes as
/// a stream and reads no length in them.
pub fn check_sealed_dump(stored: impl Read) -> io::Result<bool> {
    Ok(check_stream(stored, &SEALED_DUMP_MAGIC, SEALED_DUMP_HEAD_LEN)?.sound)
}

#[cfg(test)]
mod tests {
    use ring::aead::{AES_256_GCM, LessSafeKey, UnboundKey};

    use super::*;
    use crate::crypt::body_len;
    use crate::format::seal::{CHUNK_LEN, chunk_nonce};

    fn key(n: u8) -> WrappingKey {
        WrappingKey::from_bytes(std::array::from_fn(|i| (i as u8).wrapping_mul(n)))
    }

    fn sealed(plain: &[u8], key: &WrappingKey) -> Vec<u8> {
        let mut writer = SealedDumpWriter::new(Vec::new(), key, Tid(5), Tid(9)).unwrap();
        for piece in plain.chunks(1_000) {
            writer.write_all(piece).unwrap();
        }
        writer.finish().unwrap()
    }

    fn opened(dump: &[u8], key: Option<&WrappingKey>) -> Result<Vec<u8>> {
        let mut reader = SealedDumpReader::open(dump, dump.len() as u64, key)?;
        let mut out = Vec::new();
        reader.read_to_end(&mut out)?;
        Ok(out)
    }

    fn plain(len: usize) -> Vec<u8> {
        let marker = b"a plain marker of the dump ";
        (0..len).map(|i| marker[i % marker.len()]).collect()
    }

    fn holds(bytes: &[u8], needle: &[u8]) -> bool {
        bytes.windows(needle.len()).any(|window| window == needle)
    }

    #[test]
    fn a_sealed_dump_opens_to_its_plain_bytes_under_its_key_only() {
        let key = key(3);
        for len in [0, 1, CHUNK_LEN, CHUNK_LEN + 1, 2 * CHUNK_LEN + 77] {
            let plain = plain(len);
            let dump = sealed(&plain, &key);
            assert_eq!(
                dump.len() as u64,
                (SEALED_DUMP_HEAD_LEN + TRAILER_LEN) as u64 + body_len(len as u64)
            );
            assert!(check_sealed_dump(&dump[..]).unwrap(), "{len}");
            assert!(len < 27 || !holds(&dump, b"a plain marker"), "{len}");
            assert_eq!(opened(&dump, Some(&key)).unwrap(), plain, "{len}");
            let head = SealedDumpHead::read(&dump[..SEALED_DUMP_HEAD_LEN]).unwrap();
            assert_eq!(
                head,
                SealedDumpHead {
                    after: Tid(5),
                    last: Tid(9),
                    key_id: key.key_id(),
                }
            );
        }
    }

    #[test]
    fn a_dump_without_its_key_fails_and_the_message_holds_no_key() {
        let (right, wrong) = (key(3), key(5));
        let dump = sealed(&plain(100), &right);
        assert!(matches!(opened(&dump, None), Err(ZoeError::KeyRequired)));
        match opened(&dump, Some(&wrong)) {
            Err(error @ ZoeError::WrongKey { store, given, .. }) => {
                assert_eq!((store, given), (right.key_id(), wrong.key_id()));
                let text = error.to_string();
                assert!(text.contains(&right.key_id().to_string()), "{text}");
                assert!(text.contains(&wrong.key_id().to_string()), "{text}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_flipped_bit_fails_the_check_and_the_read() {
        let key = key(3);
        let dump = sealed(&plain(CHUNK_LEN + 5), &key);
        // The sealed dump key, a chunk, its tag and the trailer.
        for at in [
            WRAPPED_AT + 30,
            SEALED_DUMP_HEAD_LEN + 3,
            SEALED_DUMP_HEAD_LEN + CHUNK_LEN + 2,
            dump.len() - 1,
        ] {
            let mut bytes = dump.clone();
            bytes[at] ^= 1;
            assert!(!check_sealed_dump(&bytes[..]).unwrap(), "{at}");
            if at < dump.len() - TRAILER_LEN {
                assert!(opened(&bytes, Some(&key)).is_err(), "{at}");
            }
        }
        // A flip in `after` changes the associated data of each chunk.
        let mut bytes = dump.clone();
        bytes[10] ^= 1;
        assert!(opened(&bytes, Some(&key)).is_err());
        // A flip in the key id names another key.
        let mut bytes = dump.clone();
        bytes[WRAPPED_AT + 3] ^= 1;
        assert!(matches!(
            opened(&bytes, Some(&key)),
            Err(ZoeError::WrongKey { .. })
        ));
        assert!(!check_sealed_dump(&dump[..50]).unwrap());
        assert!(matches!(
            opened(&dump[..50], Some(&key)),
            Err(ZoeError::Format(_))
        ));
    }

    /// Open a sealed dump with `ring` alone, from the bytes of the head of
    /// ADR 0065, section 11.
    fn open_by_layout(dump: &[u8], wrapping: [u8; KEY_LEN]) -> Vec<u8> {
        let aead = |bytes: &[u8]| LessSafeKey::new(UnboundKey::new(&AES_256_GCM, bytes).unwrap());
        assert_eq!(&dump[..8], b"ZOESDMP\x01");
        let wrapped = &dump[24..94];
        assert_eq!(&wrapped[..2], &[0x01, 0x01]);
        let mut label = b"ZOE sealed dump key".to_vec();
        label.extend_from_slice(&wrapped[..10]);
        let mut sealed = wrapped[22..].to_vec();
        let nonce = Nonce::try_assume_unique_for_key(&wrapped[10..22]).unwrap();
        let dump_key = aead(&wrapping)
            .open_in_place(nonce, Aad::from(&label[..]), &mut sealed)
            .unwrap()
            .to_vec();
        let trailer = &dump[dump.len() - 32..];
        assert_eq!(trailer, blake3::hash(&dump[..dump.len() - 32]).as_bytes());
        let body = &dump[94..dump.len() - 32];
        let mut plain = Vec::new();
        let chunks: Vec<&[u8]> = body.chunks(CHUNK_LEN + TAG_LEN).collect();
        for (i, chunk) in chunks.iter().enumerate() {
            let mut chunk = chunk.to_vec();
            let nonce = Nonce::assume_unique_for_key(chunk_nonce(i as u32, i + 1 == chunks.len()));
            let opened = aead(&dump_key)
                .open_in_place(nonce, Aad::from(&dump[..94]), &mut chunk)
                .unwrap();
            plain.extend_from_slice(opened);
        }
        plain
    }

    #[test]
    fn the_bytes_follow_the_layout_of_the_adr() {
        let bytes: [u8; KEY_LEN] = std::array::from_fn(|i| (i as u8).wrapping_mul(3));
        let key = WrappingKey::from_bytes(bytes);
        let plain = plain(CHUNK_LEN + 300);
        let dump = sealed(&plain, &key);
        assert_eq!(&dump[8..16], &5u64.to_be_bytes());
        assert_eq!(&dump[16..24], &9u64.to_be_bytes());
        assert_eq!(&dump[26..34], &key.key_id().0);
        assert_eq!(open_by_layout(&dump, bytes), plain);
        // Each dump has a key and a nonce of its own.
        let again = sealed(&plain, &key);
        assert_ne!(dump[34..94], again[34..94]);
        assert_ne!(dump[94..200], again[94..200]);
    }
}
