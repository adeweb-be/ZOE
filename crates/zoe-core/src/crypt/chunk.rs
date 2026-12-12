//! The chunked seal of a stream (ADR 0065, sections 8 and 11): the form of
//! a sealed blob file and of a sealed dump.
//!
//! A stream is a head, the chunks, then a trailer. The head starts with a
//! magic of 8 bytes. Chunk `i` is at most `CHUNK_LEN` plain bytes sealed
//! with AES-256-GCM, then its tag. Every chunk but the last holds
//! `CHUNK_LEN` plain bytes, the last holds 0 to `CHUNK_LEN`, and a stream
//! has at least one chunk. The nonce of chunk `i` is 7 zero bytes, `i` as
//! a `u32` big-endian, then `0x01` for the last chunk and `0x00` for the
//! others (`seal::chunk_nonce`). The associated data of each chunk is the
//! head. The trailer is the BLAKE3 hash of every byte before it.
//!
//! The index and the last flag differ for each chunk of a stream, so a
//! nonce repeats only when two streams share a key. A blob file takes the
//! key of its own salt, and a dump a key of its own.

use std::io::{self, Read, Write};

use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use zeroize::Zeroizing;

use super::KEY_LEN;
use crate::format::seal::{CHUNK_LEN, TAG_LEN, TRAILER_LEN, chunk_nonce};

/// The stored bytes of a chunk that is not the last: its plain bytes and
/// its tag.
const FULL: usize = CHUNK_LEN + TAG_LEN;

/// The AES-256-GCM key of the chunks of one stream.
pub(crate) struct ChunkKey(LessSafeKey);

impl ChunkKey {
    /// Return the chunk key of the 32 bytes `bytes`.
    pub(crate) fn new(bytes: &Zeroizing<[u8; KEY_LEN]>) -> Self {
        let key = UnboundKey::new(&AES_256_GCM, &bytes[..]).expect("AES-256 takes 32 bytes");
        Self(LessSafeKey::new(key))
    }

    /// Seal `chunk` in place as the chunk `index` of its stream, with the
    /// associated data `aad`, and append its tag.
    fn seal(&self, index: u32, last: bool, aad: &[u8], chunk: &mut Vec<u8>) {
        let tag = self
            .0
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(chunk_nonce(index, last)),
                Aad::from(aad),
                &mut chunk[..],
            )
            .expect("a seal of a chunk does not fail");
        chunk.extend_from_slice(tag.as_ref());
    }

    /// Open `sealed`, the chunk `index` of its stream with its tag, in
    /// place. Return the length of its plain bytes, or `None` when the tag
    /// does not open.
    fn open(&self, index: u32, last: bool, aad: &[u8], sealed: &mut [u8]) -> Option<usize> {
        self.0
            .open_in_place(
                Nonce::assume_unique_for_key(chunk_nonce(index, last)),
                Aad::from(aad),
                sealed,
            )
            .ok()
            .map(|plain| plain.len())
    }
}

impl std::fmt::Debug for ChunkKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ChunkKey(..)")
    }
}

/// Return the number of chunks of a stream whose chunks with their tags
/// take `body` bytes, or `None` when no stream has that length.
pub(crate) fn chunk_count(body: u64) -> Option<u64> {
    if body < TAG_LEN as u64 {
        return None;
    }
    Some(body.div_ceil(FULL as u64).max(1))
}

/// Return the plain length of a stream whose chunks with their tags take
/// `body` bytes, or `None` when no stream has that length.
#[cfg(test)]
fn plain_len(body: u64) -> Option<u64> {
    let chunks = chunk_count(body)?;
    Some(body - chunks * TAG_LEN as u64)
}

/// Return the stored length of the chunks of `plain` plain bytes, with
/// their tags.
#[cfg(test)]
pub(crate) fn body_len(plain: u64) -> u64 {
    let chunks = plain.div_ceil(CHUNK_LEN as u64).max(1);
    plain + chunks * TAG_LEN as u64
}

/// A writer that seals the bytes that it gets into a stream on `inner`.
/// `new` writes the head, `finish` the last chunk and the trailer. A
/// writer that does not finish leaves a stream without its last chunk.
///
/// It keeps at most one chunk of plain bytes in memory: a full chunk is
/// sealed when a byte after it comes, because only then is it not the
/// last chunk.
pub(crate) struct SealWriter<W: Write> {
    inner: W,
    key: ChunkKey,
    head: Vec<u8>,
    /// The index of the next chunk.
    index: u32,
    /// The plain bytes of the next chunk.
    pending: Zeroizing<Vec<u8>>,
    /// The hash of every byte written to `inner`.
    hasher: blake3::Hasher,
}

impl<W: Write> SealWriter<W> {
    /// Write `head` to `inner`, and return the writer of the chunks after
    /// it under `key`.
    pub(crate) fn new(mut inner: W, key: ChunkKey, head: Vec<u8>) -> io::Result<Self> {
        inner.write_all(&head)?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(&head);
        Ok(Self {
            inner,
            key,
            head,
            index: 0,
            pending: Zeroizing::new(Vec::with_capacity(CHUNK_LEN)),
            hasher,
        })
    }

    /// Seal the pending chunk and write it.
    fn put(&mut self, last: bool) -> io::Result<()> {
        let mut chunk = std::mem::replace(&mut *self.pending, Vec::with_capacity(CHUNK_LEN));
        self.key.seal(self.index, last, &self.head, &mut chunk);
        self.index = self
            .index
            .checked_add(1)
            .ok_or_else(|| io::Error::other("a sealed stream holds at most 2^32 chunks"))?;
        self.inner.write_all(&chunk)?;
        self.hasher.update(&chunk);
        Ok(())
    }

    /// Seal the last chunk, write it and the trailer, and return `inner`.
    pub(crate) fn finish(mut self) -> io::Result<W> {
        self.put(true)?;
        let trailer = self.hasher.finalize();
        self.inner.write_all(trailer.as_bytes())?;
        Ok(self.inner)
    }
}

impl<W: Write> Write for SealWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.pending.len() == CHUNK_LEN {
            self.put(false)?;
        }
        let n = buf.len().min(CHUNK_LEN - self.pending.len());
        self.pending.extend_from_slice(&buf[..n]);
        Ok(n)
    }

    /// Flush the stored bytes. The plain bytes of the next chunk stay in
    /// memory until the chunk is sealed.
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// The error of a chunk that does not open, or of a stream that ends too
/// soon.
fn damaged() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "a sealed chunk does not open")
}

/// A reader that opens the chunks of a stream from `inner`, which stands
/// right after the head, and gives their plain bytes. It reads no
/// trailer. A chunk that does not open, and a stream that ends before its
/// last chunk, fail the read with `InvalidData`.
pub(crate) struct OpenReader<R: Read> {
    inner: R,
    key: ChunkKey,
    head: Vec<u8>,
    /// The index of the next chunk.
    index: u32,
    /// The number of chunks of the stream.
    chunks: u64,
    /// The stored length of the last chunk, with its tag.
    last_len: usize,
    /// The plain bytes of the open chunk, and the place of the next byte.
    open: Zeroizing<Vec<u8>>,
    at: usize,
}

impl<R: Read> OpenReader<R> {
    /// Return the reader of the stream of `head` whose chunks with their
    /// tags take `body` bytes, from the chunk `first` on. It reads the
    /// chunks before `first` and drops them without opening them. A body
    /// length that no stream has fails with `InvalidData`.
    pub(crate) fn new(
        mut inner: R,
        key: ChunkKey,
        head: Vec<u8>,
        body: u64,
        first: u64,
    ) -> io::Result<Self> {
        let chunks = chunk_count(body).ok_or_else(damaged)?;
        let last_len = usize::try_from(body - (chunks - 1) * FULL as u64).map_err(|_| damaged())?;
        let index = u32::try_from(first.min(chunks)).map_err(|_| damaged())?;
        // A reader from the end of the stream reads no chunk.
        let skip = if u64::from(index) < chunks {
            u64::from(index) * FULL as u64
        } else {
            0
        };
        if io::copy(&mut (&mut inner).take(skip), &mut io::sink())? != skip {
            return Err(damaged());
        }
        Ok(Self {
            inner,
            key,
            head,
            index,
            chunks,
            last_len,
            open: Zeroizing::new(Vec::with_capacity(FULL)),
            at: 0,
        })
    }

    /// Return the reader of the stream, which stands after the last chunk
    /// that this reader read.
    pub(crate) fn into_inner(self) -> R {
        self.inner
    }

    /// Read and open the next chunk. Return false after the last chunk.
    fn next_chunk(&mut self) -> io::Result<bool> {
        if u64::from(self.index) >= self.chunks {
            return Ok(false);
        }
        let last = u64::from(self.index) + 1 == self.chunks;
        let len = if last { self.last_len } else { FULL };
        let mut chunk = std::mem::take(&mut *self.open);
        chunk.resize(len, 0);
        self.inner.read_exact(&mut chunk).map_err(|error| {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                damaged()
            } else {
                error
            }
        })?;
        let plain = self
            .key
            .open(self.index, last, &self.head, &mut chunk)
            .ok_or_else(damaged)?;
        chunk.truncate(plain);
        *self.open = chunk;
        self.at = 0;
        self.index += 1;
        Ok(true)
    }
}

impl<R: Read> Read for OpenReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        while self.at == self.open.len() {
            if !self.next_chunk()? {
                return Ok(0);
            }
        }
        let n = buf.len().min(self.open.len() - self.at);
        buf[..n].copy_from_slice(&self.open[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

/// What `check_stream` found in a stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Checked {
    /// The stream starts with the magic, has a length that a stream of its
    /// head can have, and its trailer is the hash of every byte before it.
    pub(crate) sound: bool,
    /// The length of the stream.
    pub(crate) len: u64,
}

/// The check of the stored bytes of a stream without a key, as the bytes
/// come: the magic at its start, a length that a stream of its head can
/// have, and the trailer.
pub(crate) struct StreamCheck {
    magic: &'static [u8],
    head_len: usize,
    hasher: blake3::Hasher,
    /// The first bytes of the stream, up to the length of the magic.
    start: Vec<u8>,
    /// The last bytes of the stream, at most `TRAILER_LEN`: the trailer at
    /// the end.
    tail: Vec<u8>,
    len: u64,
}

impl StreamCheck {
    /// Return the check of a stream that starts with `magic` and has a head
    /// of `head_len` bytes.
    pub(crate) fn new(magic: &'static [u8], head_len: usize) -> Self {
        Self {
            magic,
            head_len,
            hasher: blake3::Hasher::new(),
            start: Vec::with_capacity(magic.len()),
            tail: Vec::with_capacity(2 * TRAILER_LEN),
            len: 0,
        }
    }

    /// Add the next bytes of the stream.
    pub(crate) fn update(&mut self, mut bytes: &[u8]) {
        self.len += bytes.len() as u64;
        if self.start.len() < self.magic.len() {
            let take = (self.magic.len() - self.start.len()).min(bytes.len());
            self.start.extend_from_slice(&bytes[..take]);
        }
        // Only the last `TRAILER_LEN` bytes stay out of the hash.
        if bytes.len() > TRAILER_LEN {
            self.hasher.update(&self.tail);
            self.tail.clear();
            let hashed = bytes.len() - TRAILER_LEN;
            self.hasher.update(&bytes[..hashed]);
            bytes = &bytes[hashed..];
        }
        self.tail.extend_from_slice(bytes);
        if self.tail.len() > TRAILER_LEN {
            let hashed = self.tail.len() - TRAILER_LEN;
            self.hasher.update(&self.tail[..hashed]);
            self.tail.drain(..hashed);
        }
    }

    /// Return what the check found in the bytes so far.
    pub(crate) fn finish(&self) -> Checked {
        let body = self.len.checked_sub((self.head_len + TRAILER_LEN) as u64);
        let sound = self.start == self.magic
            && self.tail.len() == TRAILER_LEN
            && body.and_then(chunk_count).is_some()
            && self.hasher.finalize().as_bytes()[..] == self.tail[..];
        Checked {
            sound,
            len: self.len,
        }
    }
}

/// A reader that gives the bytes of `inner` as they are, and adds each byte
/// that it gives to a `StreamCheck`. So one read of a stream checks its
/// stored bytes and gives them to another reader.
pub(crate) struct CheckReader<R: Read> {
    inner: R,
    check: StreamCheck,
}

impl<R: Read> CheckReader<R> {
    /// Return the reader of `inner`, a stream that starts with `magic` and
    /// has a head of `head_len` bytes.
    pub(crate) fn new(inner: R, magic: &'static [u8], head_len: usize) -> Self {
        Self {
            inner,
            check: StreamCheck::new(magic, head_len),
        }
    }

    /// Read the stream to its end, and return what the check found in all
    /// its bytes.
    pub(crate) fn finish(mut self) -> io::Result<Checked> {
        io::copy(&mut self, &mut io::sink())?;
        Ok(self.check.finish())
    }
}

impl<R: Read> Read for CheckReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.check.update(&buf[..n]);
        Ok(n)
    }
}

/// Read the stream `stored` to its end and check its stored bytes, as
/// `StreamCheck` does.
pub(crate) fn check_stream(
    mut stored: impl Read,
    magic: &'static [u8],
    head_len: usize,
) -> io::Result<Checked> {
    let mut check = StreamCheck::new(magic, head_len);
    let mut piece = vec![0; 64 * 1024];
    loop {
        match stored.read(&mut piece) {
            Ok(0) => return Ok(check.finish()),
            Ok(n) => check.update(&piece[..n]),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAGIC: &[u8; 8] = b"TESTSTR\x01";

    fn key() -> ChunkKey {
        ChunkKey::new(&Zeroizing::new([7; KEY_LEN]))
    }

    fn head() -> Vec<u8> {
        let mut head = MAGIC.to_vec();
        head.extend_from_slice(&[9; 4]);
        head
    }

    fn sealed(plain: &[u8], pieces: usize) -> Vec<u8> {
        let mut writer = SealWriter::new(Vec::new(), key(), head()).unwrap();
        for piece in plain.chunks(pieces.max(1)) {
            writer.write_all(piece).unwrap();
        }
        writer.finish().unwrap()
    }

    fn opened(stream: &[u8], first: u64) -> io::Result<Vec<u8>> {
        let body = (stream.len() - head().len() - TRAILER_LEN) as u64;
        let mut reader = OpenReader::new(&stream[head().len()..], key(), head(), body, first)?;
        let mut out = Vec::new();
        reader.read_to_end(&mut out)?;
        Ok(out)
    }

    #[test]
    fn a_stream_opens_to_its_plain_bytes_from_each_chunk() {
        for len in [0, 1, CHUNK_LEN - 1, CHUNK_LEN, CHUNK_LEN + 1, 3 * CHUNK_LEN] {
            let plain: Vec<u8> = (0..len).map(|i| (i * 13 % 251) as u8).collect();
            for pieces in [1_000, CHUNK_LEN, 3 * CHUNK_LEN] {
                let stream = sealed(&plain, pieces);
                let body = body_len(len as u64);
                assert_eq!(
                    stream.len() as u64,
                    (head().len() + TRAILER_LEN) as u64 + body
                );
                assert_eq!(plain_len(body), Some(len as u64));
                assert_eq!(opened(&stream, 0).unwrap(), plain, "{len}");
                let chunks = chunk_count(body).unwrap();
                for first in 1..=chunks {
                    let start = (first as usize * CHUNK_LEN).min(len);
                    assert_eq!(opened(&stream, first).unwrap(), plain[start..], "{len}");
                }
                let checked = check_stream(&stream[..], MAGIC, head().len()).unwrap();
                assert!(checked.sound, "{len}");
                assert_eq!(checked.len, stream.len() as u64);
            }
        }
    }

    #[test]
    fn a_flipped_bit_or_a_cut_fails() {
        let plain: Vec<u8> = (0..2 * CHUNK_LEN + 5).map(|i| i as u8).collect();
        let stream = sealed(&plain, 4_096);
        for at in [
            0,
            9,
            head().len() + 3,
            head().len() + FULL + 1,
            stream.len() - 1,
        ] {
            let mut bytes = stream.clone();
            bytes[at] ^= 1;
            assert!(
                !check_stream(&bytes[..], MAGIC, head().len()).unwrap().sound,
                "{at}"
            );
            if at >= head().len() && at < stream.len() - TRAILER_LEN {
                assert!(opened(&bytes, 0).is_err(), "{at}");
            }
        }
        // A stream cut after a chunk, with a new trailer, has no last chunk.
        let mut cut = stream[..head().len() + FULL].to_vec();
        let trailer = *blake3::hash(&cut).as_bytes();
        cut.extend_from_slice(&trailer);
        assert!(check_stream(&cut[..], MAGIC, head().len()).unwrap().sound);
        assert!(opened(&cut, 0).is_err());
        assert!(
            !check_stream(&stream[..50], MAGIC, head().len())
                .unwrap()
                .sound
        );
    }
}
