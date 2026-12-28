//! The on-disk format: the frame and its checksum, the keys, and the
//! values of the transaction rows, the sequence rows, the rows of the KV
//! namespaces and the `meta` rows. `blob` gives the format of the blob
//! store and of the blob records, and `text` the keys and the payloads of
//! the text deltas. This module is a red zone.
//!
//! Each key space is a table of the backend, except the intent files,
//! which are files. A value with a tag is a frame. A key space without a
//! tag is an index: its values are empty.
//!
//! | Key space | Tag | Key | Codec | Layout |
//! | --- | --- | --- | --- | --- |
//! | `records` | 1 | oid, tid | *z* | `record_key`; the payload is the pickle, empty for a deletion |
//! | `blobs` | 2 | oid, tid | 0 | `blob` |
//! | `txns` | 3 | tid | 0 | `txn_key`, `encode_txn` |
//! | the intent files | 4 | tid | 0 | `blob` |
//! | `sequences` | 5 | the name of the sequence | 0 | `encode_sequence` |
//! | `vectors` | 6 | the key of the delta, the model, the number of the passage | 0 | `vectors` |
//! | `kv_ephemeral` | 7 | the namespace, the key | 0 | `kv_key`, `encode_kv_ephemeral` |
//! | `kv_durable` | 8 | the namespace, the key | 0 | `kv_key`, `encode_kv_generation` |
//! | `text_deltas` | 9 | the catalog, the index, the rid, the tid | *z* | `text` |
//! | `outbox` | 10 | the topic, the tid, the index in the transaction | *z* | `outbox` |
//! | `outbox_consumers` | 11 | the topic, the consumer | 0 | `outbox` |
//! | `derivations` | 12 | oid, tid, the kind, the name, the part | *z* | `outbox` |
//! | `pack_window` | 13 | 0 for the header of a window, or the tag of the key space of the row; the pack tid; the key of the row | 0 | `window` |
//! | `pack_marks` | 14 | oid, tid, the owner | 0 | `window` |
//! | `pack_kept` | 15 | oid, tid | 0 | `window` |
//! | `txn_oids` | none | tid, oid | | `txn_oid_key` |
//! | `text_txn` | none | the tid, the key of the delta without its tid | | `text` |
//! | `kv_expiry` | none | the expiry, the key of the ephemeral row | | `kv_expiry_key` |
//!
//! *z* is the codec of the setting `compression`, when it makes the
//! payload smaller, else 0. The previous serial of a record is the tid of
//! the previous record of the oid. That of a text delta is the tid of the
//! previous delta of its catalog, index and rid. It is 0 when there is no
//! previous one, and in every other frame.
//!
//! The versions of one object are one range of `records`, in the order of
//! their tids, as in the history-preserving schema of RelStorage.
//!
//! The table `meta` has text keys. Its values are not frames and have no
//! tag:
//!
//! | Row of `meta` | Value |
//! | --- | --- |
//! | `format` | `FORMAT_NAME` |
//! | `last_tid` | the tid of the last commit in the tables; the log holds the commits after it |
//! | `next_oid` | the next oid that no record in the tables uses |
//! | `pack_watermark` | the tid of the last pack; no row before the first pack |
//! | `object_count` | the number of oids with a record in the tables, a deletion included (ADR 0033) |
//! | `encryption` | the wrapped data key, in an encrypted store only (`seal`) |
//! | `fork_base`, `fork_tid`, `fork_base_txn`, `fork_branch`, `fork_base_blob_dir` | in a fork only (`fork`) |
//! | `identity` | the identity of the store, 16 random bytes (`pair`) |
//! | `terms`, `standby`, `solo` | in a store of a pair of servers only (`pair`) |
//! | `stored_bytes` | the count of the bytes of the rows, when the store counted them (`count`) |
//!
//! A frame is a 32-byte header, the typed-field slots, then the payload.
//! The header fields are little-endian:
//!
//! | Offset | Size | Field |
//! | --- | --- | --- |
//! | 0 | 1 | frame version |
//! | 1 | 1 | flags: 0; `0x01` the sealed flag (`FLAG_SEALED`, ADR 0065) |
//! | 2 | 1 | codec: 0 none, 1 zstd (see `codec`) |
//! | 3 | 1 | reserved, 0 |
//! | 4 | 4 | branch id |
//! | 8 | 8 | previous serial |
//! | 16 | 4 | payload length, as stored |
//! | 20 | 2 | length of the typed-field slots |
//! | 22 | 2 | reserved, 0 |
//! | 24 | 8 | checksum |
//!
//! The checksum is the xxh3-64 hash, with the default seed 0, of these
//! bytes in this order: the tag of the key space (1 byte), the key of the
//! row, header bytes 0 to 23, the slots, then the payload. `KeySpace`
//! gives the tags. The key of a record and of a blob record is the 16
//! bytes of `record_key`. The key of a transaction row and of an intent
//! file is the 8 bytes of `txn_key`. The key of a sequence row is the
//! UTF-8 bytes of the name of the sequence. The key of a row of a KV
//! namespace is the bytes of `kv_key`. The key of a text delta is its key
//! in `text_deltas` (`text`), and the key of a vector its key in `vectors`
//! (`vectors`). So a frame that is read under another key, or in another
//! key space, fails the check.
//!
//! The payload holds the data in the form that the codec byte gives. The
//! checksum covers the payload as stored, so a read verifies the stored
//! bytes before it decodes them. `decode_frame` decodes every codec, so
//! each read path gets the data, never the stored form.
//!
//! Keys are big-endian, so that the byte order of the keys is the numeric
//! order of oids and tids. The numbers in the rows of `meta` are 8-byte
//! big-endian values, as ZODB writes oids and tids. The numbers in the
//! payloads are little-endian, except the oids of an intent file.
//!
//! The transaction index gives the oids of each transaction. It has one
//! key for each record: the 16 bytes of `txn_oid_key`, the tid then the
//! oid. Its value is empty. So a range scan over the keys of one tid gives
//! the oids of that transaction in ascending order. The index has no
//! frame and no checksum of its own: the checksum of a record frame covers
//! the oid and the tid of the record.
//!
//! The KV namespaces have three key spaces (ADR 0043). `kv_ephemeral` and
//! `kv_durable` hold one row for each key of a namespace: its key is
//! `kv_key`, the length of the name in one byte, the name, then the key.
//! The payload of an ephemeral row is the expiry, a little-endian `u64` of
//! milliseconds since the Unix epoch, then the value. The payload of a
//! durable row is the value. The row of a durable namespace with the empty
//! key is its generation row: its payload is the tid of the last commit
//! that wrote the namespace, a little-endian `u64`. `kv_expiry` is the
//! index of the expiries: its key is `kv_expiry_key`, the expiry
//! big-endian, then the key of the ephemeral row. Its value is empty, so it
//! has no frame and no tag, as the transaction index.
//!
//! The text deltas have two key spaces (ADR 0060): `text_deltas`, whose
//! frames have the tag 9, and `text_txn`, the index of the deltas by tid,
//! with an empty value and no frame. `text` gives their keys.
//!
//! `ZOE format 5` (ADR 0067) declares the rows, the tables, the tags, the
//! flag, the ops of the log and the stored forms of the mechanisms of
//! phase 7: `fork` (ADR 0063), `outbox` (ADR 0064), `seal` (ADR 0065) and
//! `window` (ADR 0066). This build has each of these mechanisms.
//! `ZOE format 6` (ADR 0071) is format 5 with the table `vectors`, tag 6
//! (`vectors`). This build has the vectors (`crate::vectors`). `declared` lists the
//! declarations that make an open of a build without a mechanism refuse a
//! store, and names the mechanism of each. `ZOE format 7` (ADR 0075) is
//! format 6 with the row `identity` in each store, the rows `terms`,
//! `standby` and `solo` of a pair of servers (`pair`), and the file
//! `.identity` of the blob directory (`blob`).
//!
//! `Frames` gives how a store writes and reads its frames: the branch id
//! of the store (ADR 0063), and the seal of an encrypted store (ADR 0065).
//! A frame whose branch id is not the branch id of the store is `Branch`,
//! a damaged frame of its key space. In a plain store, a frame with a flag
//! is `Unsupported`.
//!
//! A sealed frame has the flag `FLAG_SEALED` and no slots. Its stored
//! payload is the nonce (12 bytes), the payload of its codec sealed with
//! AES-256-GCM under the frame key, then the tag (16 bytes). The
//! associated data of the seal is the tag of the key space, the key, then
//! header bytes 0 to 23. The checksum covers the stored bytes, as in every
//! frame, so a check of the checksum needs no key. A read checks the
//! checksum, then the flag, then opens the seal, then decodes the codec.
//! In an encrypted store, a frame without the flag is `Unsealed` and a
//! seal that does not open is `Seal`: each is a damaged frame of its key
//! space.

pub mod blob;
pub(crate) mod count;
pub mod declared;
pub mod fork;
pub mod outbox;
pub mod pair;
pub mod seal;
pub(crate) mod text;
pub mod vectors;
pub(crate) mod wal;
pub mod window;

use std::borrow::Cow;
use std::hash::Hasher;
use std::sync::Arc;

use twox_hash::XxHash3_64;
use xxhash_rust::xxh3::Xxh3;

use crate::backend::{TxnMeta, TxnStatus};
use crate::crypt::FrameKey;
use crate::error::ZoeError;
use crate::types::{Oid, Tid};

mod codec;

pub use codec::{Codec, Compression};

#[cfg(test)]
pub(crate) use codec::EMPTY_ZSTD_PAYLOADS;
#[cfg(feature = "testing")]
pub(crate) use codec::compressions;
pub(crate) use codec::{decode as decode_payload, encode as encode_payload};

/// The name and version of the format, in the `format` row of `meta`
/// (ADR 0075, section "What format 7 declares"). A store of this format
/// has the tables, the `meta` rows and the write-ahead log of
/// `FORMAT_6_NAME`, and the rows of `pair`. An open refuses a store with
/// another name. `zoe migrate` moves a store of `FORMAT_6_NAME`,
/// `FORMAT_5_NAME`, `FORMAT_4_NAME` or `FORMAT_3_NAME` to this format.
pub const FORMAT_NAME: &[u8] = b"ZOE format 7";

/// The name of format 6 (ADR 0071): the tables, the `meta` rows and the
/// write-ahead log of `FORMAT_5_NAME`, and the table `vectors` when the
/// store uses the vectors. Its log is the log of this format. An open
/// refuses it with a message that names `zoe migrate`.
pub const FORMAT_6_NAME: &[u8] = b"ZOE format 6";

/// The name of format 5 (ADR 0067): the tables, the `meta` rows and the
/// write-ahead log of `FORMAT_4_NAME`, and the declarations of phase 7. Its
/// log is the log of this format. An open refuses it with a message that
/// names `zoe migrate`.
pub const FORMAT_5_NAME: &[u8] = b"ZOE format 5";

/// The name of format 4: the row `object_count` in `meta`, the tables
/// `text_deltas` and `text_txn` (ADR 0060), and the write-ahead log in
/// `wal/` with the op of a delta (`wal`, ADR 0056). An open refuses it
/// with a message that names `zoe migrate`.
pub const FORMAT_4_NAME: &[u8] = b"ZOE format 4";

/// The name of format 3: the tables of format 4 without the text deltas,
/// and the same log without the op of a delta. An open refuses it with a
/// message that names `zoe migrate`.
pub const FORMAT_3_NAME: &[u8] = b"ZOE format 3";

/// The flag of a sealed frame: header byte 1 (ADR 0065). Every other bit
/// of the byte stays reserved. Each frame of an encrypted store has it,
/// and no frame of a plain store has it.
pub const FLAG_SEALED: u8 = 0x01;

/// The key space of a frame. Its tag is the first byte of the checksum
/// input, so a frame verifies only in the key space that wrote it.
///
/// A tag never changes, and no key space takes the tag of another, also
/// after one is removed. 0 is not a tag. The tags 10 to 15 are the key
/// spaces of format 5 (ADR 0067), and the tag 6 is the key space `vectors`
/// of format 6 (ADR 0071). A later frame kind takes the tag 16, with
/// another format name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum KeySpace {
    /// The records, in `records`.
    Records = 1,
    /// The blob records, in `blobs`.
    Blobs = 2,
    /// The transaction rows, in `txns`.
    Txns = 3,
    /// The intent files, in `blobs/tmp/`.
    Intents = 4,
    /// The sequence rows, in `sequences`.
    Sequences = 5,
    /// The vectors of the passages of the text deltas, in `vectors`
    /// (ADR 0071).
    Vectors = 6,
    /// The rows of the ephemeral KV namespaces, in `kv_ephemeral`.
    KvEphemeral = 7,
    /// The rows of the durable KV namespaces, in `kv_durable`.
    KvDurable = 8,
    /// The text deltas, in `text_deltas`.
    TextDeltas = 9,
    /// The messages of the outbox, in `outbox` (ADR 0064).
    Outbox = 10,
    /// The consumers of the outbox, in `outbox_consumers` (ADR 0064).
    OutboxConsumers = 11,
    /// The parts of the values of the derivations, in `derivations`
    /// (ADR 0064).
    Derivations = 12,
    /// The headers and the rows of the retention windows, in
    /// `pack_window` (ADR 0066).
    PackWindow = 13,
    /// The marks of the revisions, in `pack_marks` (ADR 0066).
    PackMarks = 14,
    /// The kept revisions, in `pack_kept` (ADR 0066).
    PackKept = 15,
}

impl KeySpace {
    /// Return the tag of the key space.
    pub const fn tag(self) -> u8 {
        self as u8
    }
}

/// The version of the frame header that this code writes and reads.
pub const FRAME_VERSION: u8 = 1;

/// The length of the frame header.
pub const HEADER_LEN: usize = 32;

/// The most bytes of the data of a frame. A whole frame has two limits. Its
/// length is a `u32` in the log and in a row that holds a frame (`window`).
/// A frame is also a value of a table, and redb takes a value of at most
/// 3 GiB (its `MAX_VALUE_LENGTH`). The limit of redb is the lower one, so
/// the bound comes from it.
///
/// The stored payload is never longer than the data, except for the seal.
/// So the bound leaves room for the header, the longest typed-field slots
/// and the seal. A frame that this build writes has no slots, and their
/// room holds the frames around a record in `pack_kept` and in a window.
pub(crate) const MAX_FRAME_DATA: usize =
    3 * 1024 * 1024 * 1024 - HEADER_LEN - u16::MAX as usize - seal::SEAL_OVERHEAD;

/// The branch id of the main store. Forks use other ids.
pub const MAIN_BRANCH: u32 = 0;

/// The codec byte of a payload that holds the data as it is.
pub const CODEC_NONE: u8 = 0;

/// The codec byte of a payload that is one zstd frame.
pub const CODEC_ZSTD: u8 = 1;

/// Why a frame cannot be read.
#[derive(Debug, PartialEq, Eq)]
pub enum FrameError {
    /// The bytes are shorter than the header or than the lengths it gives.
    Truncated,
    /// The frame version is not one that this code reads.
    Version(u8),
    /// The checksum does not match the key and the bytes.
    Checksum,
    /// The header byte at `offset` is a flag, a codec or a reserved byte
    /// with a value that this code cannot read. A newer format wrote the
    /// frame.
    Unsupported {
        /// The offset of the byte in the header.
        offset: usize,
        /// The value of the byte.
        value: u8,
    },
    /// The payload does not decode with its codec. For zstd, the payload is
    /// not one standard zstd frame, does not state the data length, states
    /// 0 bytes or a length over the bound, or decodes to another length.
    Payload,
    /// The branch id is not the branch id of the store that reads the
    /// frame (ADR 0063). The frame is a damaged frame of its key space.
    Branch(u32),
    /// The frame of an encrypted store has no seal flag (ADR 0065). No
    /// frame reads as plain in an encrypted store, so the frame is a
    /// damaged frame of its key space.
    Unsealed,
    /// The seal of the frame does not open under the key of the store. The
    /// open of the store checked the key, so the frame is a damaged frame
    /// of its key space.
    Seal,
    /// The frame is sealed, and the store was opened without its key, for
    /// `zoe scrub`. Its checksum and its flag passed.
    KeyRequired,
}

impl FrameError {
    /// Return the error of the store for this refusal of a frame of `row`:
    /// `Format` for a frame of a newer format, `KeyRequired` for a sealed
    /// frame of a store opened without its key, else `damaged`.
    pub(crate) fn or_damaged(self, row: impl std::fmt::Display, damaged: ZoeError) -> ZoeError {
        match self {
            FrameError::Unsupported { offset, value } => ZoeError::Format(format!(
                "{row}: header byte {offset} is {value:#04x}, which this build cannot read"
            )),
            FrameError::KeyRequired => ZoeError::KeyRequired,
            _ => damaged,
        }
    }
}

/// A frame that `decode_frame` read, checked and decoded.
#[derive(Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    /// The flags byte.
    pub flags: u8,
    /// The codec of the payload.
    pub codec: Codec,
    /// The branch id.
    pub branch: u32,
    /// The previous serial.
    pub prev: Tid,
    /// The typed-field slots.
    pub slots: &'a [u8],
    /// The length of the payload as stored, before the seal opens and the
    /// codec decodes it.
    pub stored_len: usize,
    /// The data: the payload, opened and decoded with its codec.
    pub data: Cow<'a, [u8]>,
}

/// How a store writes and reads its frames: the branch id that each frame
/// carries (ADR 0063), and the seal of an encrypted store (ADR 0065).
///
/// The frames of a plain store are the frames of `encode_frame_with` and
/// `decode_frame_in`, byte for byte. Each frame of an encrypted store is
/// sealed with a new nonce of its frame key.
#[derive(Clone, Debug)]
pub struct Frames {
    branch: u32,
    seal: Seal,
}

/// The seal of the frames of a store.
#[derive(Clone, Debug)]
enum Seal {
    /// A plain store: no frame has a flag.
    Plain,
    /// An encrypted store opened with its key: each frame is sealed under
    /// the frame key.
    Key(Arc<FrameKey>),
    /// An encrypted store opened without its key, for `zoe scrub`: each
    /// frame must have the flag, and no seal opens. Such a store writes no
    /// frame.
    Locked,
}

impl Frames {
    /// Return the frames of a plain store whose branch id is `branch`.
    pub const fn plain(branch: u32) -> Self {
        Self {
            branch,
            seal: Seal::Plain,
        }
    }

    /// Return the frames of an encrypted store whose branch id is `branch`,
    /// sealed under `key`.
    pub(crate) fn sealed(branch: u32, key: Arc<FrameKey>) -> Self {
        Self {
            branch,
            seal: Seal::Key(key),
        }
    }

    /// Return the frames of an encrypted store whose branch id is `branch`,
    /// opened without its key: a check passes on the checksum and the flag,
    /// and a decode fails with `KeyRequired`.
    pub(crate) fn locked(branch: u32) -> Self {
        Self {
            branch,
            seal: Seal::Locked,
        }
    }

    /// Return the branch id of the frames.
    pub fn branch(&self) -> u32 {
        self.branch
    }

    /// Tell if the store is encrypted: each of its frames has the flag.
    pub fn is_sealed(&self) -> bool {
        !matches!(self.seal, Seal::Plain)
    }

    /// Return the frame key of an encrypted store opened with its key. The
    /// blob store takes the keys of its files from it.
    pub(crate) fn key(&self) -> Option<&Arc<FrameKey>> {
        match &self.seal {
            Seal::Key(key) => Some(key),
            _ => None,
        }
    }

    /// Encode the frame of the row `key` of `space`, with no typed-field
    /// slots. `compression` selects the codec of the payload.
    pub fn encode(
        &self,
        space: KeySpace,
        key: &[u8],
        prev: Tid,
        data: &[u8],
        compression: Compression,
    ) -> Vec<u8> {
        let mut frame = Vec::new();
        self.append(&mut frame, space, key, prev, data, compression);
        frame
    }

    /// Encode the frame of the row `key` of `space` around `payload`, a
    /// payload that `encode_payload` gave with `codec`. It is the frame
    /// that `encode` gives for the same data and compression, with another
    /// nonce in an encrypted store.
    pub(crate) fn encode_payload(
        &self,
        space: KeySpace,
        key: &[u8],
        prev: Tid,
        codec: Codec,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut frame = Vec::new();
        self.append_payload(&mut frame, space, key, prev, codec, payload);
        frame
    }

    /// Append to `out` the frame that `encode` gives.
    pub(crate) fn append(
        &self,
        out: &mut Vec<u8>,
        space: KeySpace,
        key: &[u8],
        prev: Tid,
        data: &[u8],
        compression: Compression,
    ) {
        // The reader refuses a longer data length, for every codec.
        assert!(
            u32::try_from(data.len()).is_ok(),
            "the data of a frame fits in 4 GiB"
        );
        let (codec, payload) = codec::encode(data, compression);
        self.append_payload(out, space, key, prev, codec, &payload);
    }

    /// Append to `out` the frame that `encode_payload` gives. The log
    /// writes its frames into its entry with this call, so no frame is
    /// copied after its encode.
    ///
    /// A sealed frame takes the header first, then the seal of `payload`
    /// with the next nonce of the frame key, then the checksum over the
    /// stored bytes.
    pub(crate) fn append_payload(
        &self,
        out: &mut Vec<u8>,
        space: KeySpace,
        key: &[u8],
        prev: Tid,
        codec: Codec,
        payload: &[u8],
    ) {
        let frames = match &self.seal {
            Seal::Plain => {
                return append_plain(out, space, key, self.branch, prev, codec, payload);
            }
            Seal::Key(frames) => frames,
            Seal::Locked => panic!("a store opened without its key writes no frame"),
        };
        let stored_len = payload.len() + seal::SEAL_OVERHEAD;
        let stored_len = u32::try_from(stored_len).expect("a payload fits in 4 GiB");
        let start = out.len();
        out.reserve(HEADER_LEN + stored_len as usize);
        push_header(out, FLAG_SEALED, codec, self.branch, prev, stored_len);
        let aad =
            seal::frame_associated_data(space, key, out[start..start + 24].try_into().unwrap());
        out.extend_from_slice(&[0; 8]);
        frames.seal_into(&aad, payload, out);
        let sum = checksum(
            space,
            key,
            &out[start..start + 24],
            &[],
            &out[start + HEADER_LEN..],
        );
        out[start + 24..start + HEADER_LEN].copy_from_slice(&sum.to_le_bytes());
    }

    /// Read the frame of the row `key` of `space`, verify its checksum, its
    /// flag and its branch id, open its seal and decode its payload. A
    /// frame that another key space wrote fails the checksum.
    ///
    /// A frame with a flag that the store does not write, a codec that this
    /// code does not know or a non-zero reserved byte is refused with
    /// `Unsupported`. A frame whose branch id is not the branch id of the
    /// frames is refused with `Branch`. In an encrypted store, a frame
    /// without the flag is `Unsealed`, a seal that does not open is `Seal`,
    /// and a store opened without its key gives `KeyRequired`. The
    /// typed-field slots of a plain frame are opaque, so slots of any
    /// length are accepted.
    pub fn decode<'a>(
        &self,
        space: KeySpace,
        key: &[u8],
        bytes: &'a [u8],
    ) -> Result<Frame<'a>, FrameError> {
        let (frame, payload) = self.check(space, key, bytes)?;
        let data = match &self.seal {
            Seal::Plain => codec::decode(frame.codec, payload)?,
            Seal::Key(frames) => {
                let aad = seal::frame_associated_data(space, key, bytes[..24].try_into().unwrap());
                let opened = frames.open(&aad, payload).ok_or(FrameError::Seal)?;
                match codec::decode(frame.codec, &opened)? {
                    Cow::Borrowed(_) => Cow::Owned(opened),
                    Cow::Owned(data) => Cow::Owned(data),
                }
            }
            Seal::Locked => return Err(FrameError::KeyRequired),
        };
        Ok(Frame { data, ..frame })
    }

    /// Verify the frame of the row `key` of `space` as `decode` does, and
    /// leave its payload as it is stored: the checksum, the flag, the
    /// header bytes and the branch id. The call opens no seal, so it needs
    /// no key. A reader that needs only the key of a row, the fold and the
    /// scrub verify a frame with this call.
    pub fn verify(&self, space: KeySpace, key: &[u8], bytes: &[u8]) -> Result<(), FrameError> {
        self.check(space, key, bytes).map(drop)
    }

    /// Verify the frame of the row `key` of `space` as `decode` does, and
    /// return the length of the data that `decode` gives, without a decode
    /// of the payload. A zstd payload states that length in the header of
    /// its zstd frame. A sealed payload opens first, because the seal
    /// authenticates it, and gives that length after the open. The call
    /// reads no field that the format does not have.
    pub(crate) fn data_len(
        &self,
        space: KeySpace,
        key: &[u8],
        bytes: &[u8],
    ) -> Result<usize, FrameError> {
        let (frame, payload) = self.check(space, key, bytes)?;
        match &self.seal {
            Seal::Plain => codec::data_len(frame.codec, payload),
            Seal::Key(frames) => {
                let aad = seal::frame_associated_data(space, key, bytes[..24].try_into().unwrap());
                let opened = frames.open(&aad, payload).ok_or(FrameError::Seal)?;
                codec::data_len(frame.codec, &opened)
            }
            Seal::Locked => Err(FrameError::KeyRequired),
        }
    }

    /// Check the header and the checksum of a frame, its flag against the
    /// seal of the frames, and its branch id. Return the frame with the
    /// stored payload in `data`, and the stored payload.
    fn check<'a>(
        &self,
        space: KeySpace,
        key: &[u8],
        bytes: &'a [u8],
    ) -> Result<(Frame<'a>, &'a [u8]), FrameError> {
        let header = bytes.get(..HEADER_LEN).ok_or(FrameError::Truncated)?;
        // This check comes before the checksum. A newer version and a
        // damaged version byte look the same here, so both are a corrupt
        // frame.
        if header[0] != FRAME_VERSION {
            return Err(FrameError::Version(header[0]));
        }
        let payload_len = u32::from_le_bytes(header[16..20].try_into().unwrap()) as usize;
        let slots_len = usize::from(u16::from_le_bytes(header[20..22].try_into().unwrap()));
        let body = &bytes[HEADER_LEN..];
        if body.len() != slots_len + payload_len {
            return Err(FrameError::Truncated);
        }
        let (slots, payload) = body.split_at(slots_len);
        let stored = u64::from_le_bytes(header[24..32].try_into().unwrap());
        if checksum(space, key, &header[..24], slots, payload) != stored {
            return Err(FrameError::Checksum);
        }
        let unsupported = |offset: usize| FrameError::Unsupported {
            offset,
            value: header[offset],
        };
        let sealed = self.is_sealed();
        match header[1] {
            0 if sealed => return Err(FrameError::Unsealed),
            0 => {}
            // A later format that uses the slots of a sealed frame says how
            // they are sealed.
            FLAG_SEALED if sealed && slots_len != 0 => return Err(unsupported(20)),
            FLAG_SEALED if sealed => {}
            _ => return Err(unsupported(1)),
        }
        for offset in [3, 22, 23] {
            if header[offset] != 0 {
                return Err(unsupported(offset));
            }
        }
        let codec = Codec::from_byte(header[2]).ok_or_else(|| unsupported(2))?;
        let branch = u32::from_le_bytes(header[4..8].try_into().unwrap());
        if branch != self.branch {
            return Err(FrameError::Branch(branch));
        }
        let frame = Frame {
            flags: header[1],
            codec,
            branch,
            prev: Tid(u64::from_le_bytes(header[8..16].try_into().unwrap())),
            slots,
            stored_len: payload.len(),
            data: Cow::Borrowed(payload),
        };
        Ok((frame, payload))
    }
}

/// Encode the frame of the row `key` of `space` of a plain store, with the
/// data as it is, no flags and no typed-field slots.
pub fn encode_frame(space: KeySpace, key: &[u8], branch: u32, prev: Tid, data: &[u8]) -> Vec<u8> {
    encode_frame_with(space, key, branch, prev, data, Compression::None)
}

/// Encode the frame of the row `key` of `space` of a plain store, with no
/// flags and no typed-field slots. `compression` selects the codec of the
/// payload.
pub fn encode_frame_with(
    space: KeySpace,
    key: &[u8],
    branch: u32,
    prev: Tid,
    data: &[u8],
    compression: Compression,
) -> Vec<u8> {
    Frames::plain(branch).encode(space, key, prev, data, compression)
}

/// Push the first 24 bytes of a frame header to `out`: the version, the
/// flags `flags`, the codec, the branch id, the previous serial, the
/// stored payload length `len` and no slots.
fn push_header(out: &mut Vec<u8>, flags: u8, codec: Codec, branch: u32, prev: Tid, len: u32) {
    out.push(FRAME_VERSION);
    out.push(flags);
    out.push(codec.byte());
    out.push(0);
    out.extend_from_slice(&branch.to_le_bytes());
    out.extend_from_slice(&prev.0.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
}

/// Append to `out` the frame of a plain store around `payload`, with no
/// flags and no typed-field slots.
fn append_plain(
    out: &mut Vec<u8>,
    space: KeySpace,
    key: &[u8],
    branch: u32,
    prev: Tid,
    codec: Codec,
    payload: &[u8],
) {
    let payload_len = u32::try_from(payload.len()).expect("a payload fits in 4 GiB");
    let start = out.len();
    out.reserve(HEADER_LEN + payload.len());
    push_header(out, 0, codec, branch, prev, payload_len);
    let checksum = checksum(space, key, &out[start..start + 24], &[], payload);
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(payload);
}

/// Return `frame`, a frame of the row `key` of `space` that `from` wrote,
/// as `to` writes it: with the branch id of `to`. The call checks the
/// frame with `from` first, so a damaged frame gives its error and no new
/// frame.
///
/// Between plain frames, only the branch id and the checksum change. A
/// sealed frame opens under the key of `from` and seals again under the
/// key of `to`, with a new nonce (ADR 0065, section 5): its codec, its
/// previous serial and its payload stay.
pub(crate) fn rebranch(
    space: KeySpace,
    key: &[u8],
    frame: &[u8],
    from: &Frames,
    to: &Frames,
) -> Result<Vec<u8>, FrameError> {
    let (checked, payload) = from.check(space, key, frame)?;
    let opened = match &from.seal {
        Seal::Plain if !to.is_sealed() => {
            let slots_end = frame.len() - payload.len();
            let mut out = frame.to_vec();
            out[4..8].copy_from_slice(&to.branch.to_le_bytes());
            let sum = checksum(
                space,
                key,
                &out[..24],
                &frame[HEADER_LEN..slots_end],
                payload,
            );
            out[24..HEADER_LEN].copy_from_slice(&sum.to_le_bytes());
            return Ok(out);
        }
        Seal::Plain => Cow::Borrowed(payload),
        Seal::Key(frames) => {
            let aad = seal::frame_associated_data(space, key, frame[..24].try_into().unwrap());
            Cow::Owned(frames.open(&aad, payload).ok_or(FrameError::Seal)?)
        }
        Seal::Locked => return Err(FrameError::KeyRequired),
    };
    Ok(to.encode_payload(space, key, checked.prev, checked.codec, &opened))
}

/// Return the previous serial in the header of `frame`, a frame that a
/// caller checked or wrote. A frame shorter than its header gives
/// `Tid::ZERO`.
pub(crate) fn frame_prev(frame: &[u8]) -> Tid {
    frame.get(8..16).map_or(Tid::ZERO, |bytes| {
        Tid(u64::from_le_bytes(bytes.try_into().unwrap()))
    })
}

/// Encode the frame of the row `key` of `space` with the codec byte
/// `codec` and `payload` as the stored payload. Tests use it to write
/// frames that the encoder never writes.
#[cfg(test)]
pub(crate) fn encode_stored_frame(
    space: KeySpace,
    key: &[u8],
    codec: u8,
    payload: &[u8],
) -> Vec<u8> {
    let mut frame = encode_frame(space, key, MAIN_BRANCH, Tid::ZERO, payload);
    frame[2] = codec;
    seal(space, key, &mut frame);
    frame
}

/// Write the checksum of `frame`, the frame of the row `key` of `space`,
/// into its header. Tests use it to change a header byte and keep the
/// checksum valid.
#[cfg(test)]
pub(crate) fn seal(space: KeySpace, key: &[u8], frame: &mut [u8]) {
    let slots_len = usize::from(u16::from_le_bytes(frame[20..22].try_into().unwrap()));
    let (header, body) = frame.split_at(HEADER_LEN);
    let (slots, payload) = body.split_at(slots_len);
    let sum = checksum(space, key, &header[..24], slots, payload);
    frame[24..HEADER_LEN].copy_from_slice(&sum.to_le_bytes());
}

/// Read the frame of the row `key` of `space` of a plain store that is not
/// a fork, as `decode_frame_in` does with the branch id `MAIN_BRANCH`.
pub fn decode_frame<'a>(
    space: KeySpace,
    key: &[u8],
    bytes: &'a [u8],
) -> Result<Frame<'a>, FrameError> {
    decode_frame_in(space, key, bytes, MAIN_BRANCH)
}

/// Read the frame of the row `key` of `space` of the plain store whose
/// branch id is `branch`, as `Frames::decode` does.
pub fn decode_frame_in<'a>(
    space: KeySpace,
    key: &[u8],
    bytes: &'a [u8],
    branch: u32,
) -> Result<Frame<'a>, FrameError> {
    Frames::plain(branch).decode(space, key, bytes)
}

/// Return the checksum of a frame: the xxh3-64 hash of the tag of
/// `space`, `key`, `header`, `slots` and `payload`, in this order.
fn checksum(space: KeySpace, key: &[u8], header: &[u8], slots: &[u8], payload: &[u8]) -> u64 {
    hash(&[&[space.tag()], key, header, slots, payload])
}

/// The length from which `hash` uses twox-hash.
const LONG_HASH: usize = 4096;

/// Return the xxh3-64 hash, with the seed 0, of `parts` in this order.
///
/// Two libraries give the same hash. twox-hash uses AVX2 when the processor
/// has it, so it is faster for long data. xxhash-rust starts faster.
fn hash(parts: &[&[u8]]) -> u64 {
    if parts.iter().map(|part| part.len()).sum::<usize>() < LONG_HASH {
        let mut hasher = Xxh3::new();
        for part in parts {
            hasher.update(part);
        }
        return hasher.digest();
    }
    let mut hasher = XxHash3_64::new();
    for part in parts {
        hasher.write(part);
    }
    hasher.finish()
}

/// Return the key of a record: the oid, then the tid, both big-endian.
pub fn record_key(oid: Oid, tid: Tid) -> [u8; 16] {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&oid.0.to_be_bytes());
    key[8..].copy_from_slice(&tid.0.to_be_bytes());
    key
}

/// Split a record key into its oid and tid.
pub fn split_record_key(key: &[u8; 16]) -> (Oid, Tid) {
    let oid = u64::from_be_bytes(key[..8].try_into().unwrap());
    let tid = u64::from_be_bytes(key[8..].try_into().unwrap());
    (Oid(oid), Tid(tid))
}

/// Return the key of a transaction row: the tid, big-endian.
pub fn txn_key(tid: Tid) -> [u8; 8] {
    tid.0.to_be_bytes()
}

/// Return the key of the transaction index for the record of `oid` at
/// `tid`: the tid, then the oid, both big-endian.
pub fn txn_oid_key(tid: Tid, oid: Oid) -> [u8; 16] {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&tid.0.to_be_bytes());
    key[8..].copy_from_slice(&oid.0.to_be_bytes());
    key
}

/// Split a key of the transaction index into its tid and oid.
pub fn split_txn_oid_key(key: &[u8; 16]) -> (Tid, Oid) {
    let tid = u64::from_be_bytes(key[..8].try_into().unwrap());
    let oid = u64::from_be_bytes(key[8..].try_into().unwrap());
    (Tid(tid), Oid(oid))
}

/// Encode a number for a row of `meta`.
pub fn encode_u64(n: u64) -> [u8; 8] {
    n.to_be_bytes()
}

/// Decode a number of a row of `meta`.
pub fn decode_u64(bytes: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(bytes.try_into().ok()?))
}

/// Encode the payload of a transaction row: the status byte, the oid
/// count, then the user, the description and the extension, each with a
/// 4-byte length. Numbers are little-endian.
pub fn encode_txn(meta: &TxnMeta) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.push(match meta.status {
        TxnStatus::Committing => 0,
        TxnStatus::Committed => 1,
    });
    payload.extend_from_slice(&meta.oid_count.to_le_bytes());
    for field in [&meta.user, &meta.description, &meta.extension] {
        let len = u32::try_from(field.len()).expect("a field fits in 4 GiB");
        payload.extend_from_slice(&len.to_le_bytes());
        payload.extend_from_slice(field);
    }
    payload
}

/// Decode the payload of the transaction row of `tid`.
pub fn decode_txn(tid: Tid, payload: &[u8]) -> Result<TxnMeta, FrameError> {
    let status = match payload.first() {
        Some(0) => TxnStatus::Committing,
        Some(1) => TxnStatus::Committed,
        _ => return Err(FrameError::Truncated),
    };
    let mut rest = &payload[1..];
    let oid_count = u64::from_le_bytes(take(&mut rest, 8)?.try_into().unwrap());
    let mut fields = [Vec::new(), Vec::new(), Vec::new()];
    for field in &mut fields {
        let len = u32::from_le_bytes(take(&mut rest, 4)?.try_into().unwrap()) as usize;
        *field = take(&mut rest, len)?.to_vec();
    }
    if !rest.is_empty() {
        return Err(FrameError::Truncated);
    }
    let [user, description, extension] = fields;
    Ok(TxnMeta {
        tid,
        user,
        description,
        extension,
        oid_count,
        status,
    })
}

/// The length of the payload of a sequence row.
pub const SEQUENCE_LEN: usize = 8;

/// Encode the payload of a sequence row: the end of the reserved values,
/// little-endian. The end is the first value that the store has not
/// reserved.
pub fn encode_sequence(end: u64) -> [u8; SEQUENCE_LEN] {
    end.to_le_bytes()
}

/// Decode the payload of a sequence row. Return the end of the reserved
/// values.
pub fn decode_sequence(payload: &[u8]) -> Result<u64, FrameError> {
    let bytes: [u8; SEQUENCE_LEN] = payload.try_into().map_err(|_| FrameError::Truncated)?;
    Ok(u64::from_le_bytes(bytes))
}

/// The most bytes of the name of a KV namespace. The key of a row holds
/// the length of the name in one byte.
pub const KV_MAX_NAME_LEN: usize = 255;

/// The most bytes of a key of a KV namespace.
pub const KV_MAX_KEY_LEN: usize = 1024;

/// The length of the expiry at the start of the payload of an ephemeral
/// row, and of the payload of a generation row.
pub const KV_U64_LEN: usize = 8;

/// Return the key of the row of `key` in the KV namespace `name`: the
/// length of the name in one byte, the name, then the key. The empty key
/// of a durable namespace is the key of its generation row.
///
/// The name is 1 to `KV_MAX_NAME_LEN` bytes. The caller checks it.
pub fn kv_key(name: &[u8], key: &[u8]) -> Vec<u8> {
    let len = u8::try_from(name.len()).expect("a namespace name fits in 255 bytes");
    let mut row = Vec::with_capacity(1 + name.len() + key.len());
    row.push(len);
    row.extend_from_slice(name);
    row.extend_from_slice(key);
    row
}

/// Split the key of a row of a KV namespace into the name and the key.
/// Return `None` when the length of the name is 0 or runs past the end of
/// the row.
pub fn split_kv_key(row: &[u8]) -> Option<(&[u8], &[u8])> {
    let (&len, rest) = row.split_first()?;
    let len = usize::from(len);
    if len == 0 || rest.len() < len {
        return None;
    }
    Some(rest.split_at(len))
}

/// Return the key of `row`, the key of an ephemeral row, in the index of
/// the expiries: `expiry` big-endian, then `row`. So a scan of the index
/// gives the rows in the order of their expiries.
pub fn kv_expiry_key(expiry: u64, row: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(KV_U64_LEN + row.len());
    key.extend_from_slice(&expiry.to_be_bytes());
    key.extend_from_slice(row);
    key
}

/// Split a key of the index of the expiries into the expiry and the key of
/// the row. Return `None` when the key is shorter than the expiry.
pub fn split_kv_expiry_key(key: &[u8]) -> Option<(u64, &[u8])> {
    let (expiry, row) = key.split_at_checked(KV_U64_LEN)?;
    Some((u64::from_be_bytes(expiry.try_into().unwrap()), row))
}

/// Encode the payload of an ephemeral row: `expiry` in milliseconds since
/// the Unix epoch, little-endian, then `value`.
pub fn encode_kv_ephemeral(expiry: u64, value: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(KV_U64_LEN + value.len());
    payload.extend_from_slice(&expiry.to_le_bytes());
    payload.extend_from_slice(value);
    payload
}

/// Decode the payload of an ephemeral row. Return the expiry and the
/// value. A payload shorter than the expiry is `Truncated`.
pub fn decode_kv_ephemeral(payload: &[u8]) -> Result<(u64, &[u8]), FrameError> {
    let (expiry, value) = payload
        .split_at_checked(KV_U64_LEN)
        .ok_or(FrameError::Truncated)?;
    Ok((u64::from_le_bytes(expiry.try_into().unwrap()), value))
}

/// Encode the payload of the generation row of a durable namespace: `tid`,
/// little-endian.
pub fn encode_kv_generation(tid: Tid) -> [u8; KV_U64_LEN] {
    tid.0.to_le_bytes()
}

/// Decode the payload of the generation row of a durable namespace. A
/// payload of another length is `Truncated`.
pub fn decode_kv_generation(payload: &[u8]) -> Result<Tid, FrameError> {
    let bytes: [u8; KV_U64_LEN] = payload.try_into().map_err(|_| FrameError::Truncated)?;
    Ok(Tid(u64::from_le_bytes(bytes)))
}

fn take<'a>(rest: &mut &'a [u8], n: usize) -> Result<&'a [u8], FrameError> {
    if rest.len() < n {
        return Err(FrameError::Truncated);
    }
    let (head, tail) = rest.split_at(n);
    *rest = tail;
    Ok(head)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The key of the record of oid 1 at tid 9.
    fn key() -> [u8; 16] {
        record_key(Oid(1), Tid(9))
    }

    /// The two libraries of `hash` give the hash of the reference, for each
    /// split of the data.
    #[test]
    fn a_hash_of_parts_is_the_hash_of_the_whole() {
        let data: Vec<u8> = (0..70_000_usize).map(|i| (i * 31 % 253) as u8).collect();
        let long = LONG_HASH - 70..LONG_HASH + 1100;
        for len in (0..1100).chain(long).chain([16_384, 65_535, 70_000]) {
            let whole = &data[..len];
            let (key, rest) = whole.split_at(len.min(17));
            let (header, payload) = rest.split_at(rest.len().min(24));
            let expected = xxhash_rust::xxh3::xxh3_64(whole);
            assert_eq!(hash(&[whole]), expected, "{len} bytes");
            assert_eq!(hash(&[key, header, &[], payload]), expected, "{len} bytes");
        }
    }

    #[test]
    fn a_frame_round_trips() {
        let frame = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"pickle");
        assert_eq!(frame.len(), HEADER_LEN + 6);
        let read = decode_frame(KeySpace::Records, &key(), &frame).unwrap();
        assert_eq!(read.prev, Tid(7));
        assert_eq!(read.branch, MAIN_BRANCH);
        assert_eq!(read.codec, Codec::None);
        assert_eq!(read.stored_len, 6);
        assert_eq!(&read.data[..], b"pickle");
        assert!(read.slots.is_empty());
    }

    #[test]
    fn every_flipped_bit_is_detected() {
        let frame = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"pickle");
        for byte in 0..frame.len() {
            for bit in 0..8 {
                let mut bad = frame.clone();
                bad[byte] ^= 1 << bit;
                assert!(
                    decode_frame(KeySpace::Records, &key(), &bad).is_err(),
                    "byte {byte} bit {bit}"
                );
            }
        }
    }

    #[test]
    fn every_flipped_bit_of_the_key_is_detected() {
        let frame = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"pickle");
        for byte in 0..key().len() {
            for bit in 0..8 {
                let mut bad = key();
                bad[byte] ^= 1 << bit;
                assert_eq!(
                    decode_frame(KeySpace::Records, &bad, &frame),
                    Err(FrameError::Checksum),
                    "byte {byte} bit {bit}"
                );
            }
        }
    }

    #[test]
    fn a_frame_under_another_oid_or_tid_is_refused() {
        let frame = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"pickle");
        for (oid, tid) in [(Oid(2), Tid(9)), (Oid(1), Tid(10))] {
            assert_eq!(
                decode_frame(KeySpace::Records, &record_key(oid, tid), &frame),
                Err(FrameError::Checksum),
                "{oid:?} {tid:?}"
            );
        }
    }

    #[test]
    fn a_transaction_row_frame_covers_its_tid() {
        let frame = encode_frame(
            KeySpace::Txns,
            &txn_key(Tid(9)),
            MAIN_BRANCH,
            Tid::ZERO,
            b"row",
        );
        assert!(decode_frame(KeySpace::Txns, &txn_key(Tid(9)), &frame).is_ok());
        assert_eq!(
            decode_frame(KeySpace::Txns, &txn_key(Tid(10)), &frame),
            Err(FrameError::Checksum)
        );
    }

    /// Every key space of this build.
    const SPACES: [KeySpace; 15] = [
        KeySpace::Records,
        KeySpace::Blobs,
        KeySpace::Txns,
        KeySpace::Intents,
        KeySpace::Sequences,
        KeySpace::Vectors,
        KeySpace::KvEphemeral,
        KeySpace::KvDurable,
        KeySpace::TextDeltas,
        KeySpace::Outbox,
        KeySpace::OutboxConsumers,
        KeySpace::Derivations,
        KeySpace::PackWindow,
        KeySpace::PackMarks,
        KeySpace::PackKept,
    ];

    #[test]
    fn the_tags_of_the_key_spaces_never_change() {
        let tags = SPACES.map(KeySpace::tag);
        assert_eq!(tags, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]);
    }

    #[test]
    fn a_frame_verifies_only_in_its_own_key_space() {
        for written in SPACES {
            for compression in [Compression::None, Compression::default()] {
                let frame =
                    encode_frame_with(written, &key(), MAIN_BRANCH, Tid(7), &pickle(), compression);
                for read in SPACES {
                    let decoded = decode_frame(read, &key(), &frame);
                    if read == written {
                        assert_eq!(&decoded.unwrap().data[..], &pickle()[..]);
                    } else {
                        assert_eq!(
                            decoded,
                            Err(FrameError::Checksum),
                            "{written:?} read as {read:?}"
                        );
                    }
                }
            }
        }
    }

    /// Build a frame from the first 24 header bytes, the slots and the
    /// payload, with a valid checksum.
    fn sealed(header: &[u8], slots: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut frame = header[..24].to_vec();
        frame.extend_from_slice(
            &checksum(KeySpace::Records, &key(), &frame, slots, payload).to_le_bytes(),
        );
        frame.extend_from_slice(slots);
        frame.extend_from_slice(payload);
        frame
    }

    #[test]
    fn a_frame_of_a_newer_format_is_refused() {
        let frame = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"pickle");
        for (offset, value) in [(1, 1), (2, 2), (2, 0xff), (3, 1), (22, 1), (23, 1)] {
            let mut header = frame[..24].to_vec();
            header[offset] = value;
            assert_eq!(
                decode_frame(KeySpace::Records, &key(), &sealed(&header, &[], b"pickle")),
                Err(FrameError::Unsupported { offset, value }),
                "offset {offset}"
            );
        }
    }

    /// A pickle with the repetition of a content object: the same keys
    /// many times.
    fn pickle() -> Vec<u8> {
        b"X\x05\x00\x00\x00titleq\x02X\x0b\x00\x00\x00descriptionq\x03".repeat(100)
    }

    /// The frame of `pickle()` under `key()`, compressed with zstd.
    fn compressed() -> Vec<u8> {
        let frame = encode_frame_with(
            KeySpace::Records,
            &key(),
            MAIN_BRANCH,
            Tid(7),
            &pickle(),
            Compression::default(),
        );
        assert_eq!(frame[2], CODEC_ZSTD);
        frame
    }

    #[test]
    fn a_compressed_frame_round_trips() {
        let frame = compressed();
        let read = decode_frame(KeySpace::Records, &key(), &frame).unwrap();
        assert_eq!(read.codec, Codec::Zstd);
        assert_eq!(read.prev, Tid(7));
        assert_eq!(read.stored_len, frame.len() - HEADER_LEN);
        assert!(read.stored_len * 10 < pickle().len(), "{}", read.stored_len);
        assert_eq!(&read.data[..], &pickle()[..]);
    }

    #[test]
    fn the_data_length_of_a_frame_is_the_length_of_its_decoded_data() {
        let frames = Frames::plain(MAIN_BRANCH);
        let plain = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"pickle");
        let deletion = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"");
        for frame in [plain, deletion, compressed()] {
            let read = decode_frame(KeySpace::Records, &key(), &frame).unwrap();
            assert_eq!(
                frames.data_len(KeySpace::Records, &key(), &frame),
                Ok(read.data.len())
            );
            // The checks of `decode` apply: a flipped bit fails the checksum.
            let mut bad = frame.clone();
            *bad.last_mut().unwrap() ^= 1;
            assert_eq!(
                frames.data_len(KeySpace::Records, &key(), &bad),
                Err(FrameError::Checksum)
            );
        }
    }

    #[test]
    fn the_header_states_the_stored_length_and_the_checksum_covers_the_stored_bytes() {
        let frame = compressed();
        let stored = &frame[HEADER_LEN..];
        let payload_len = u32::from_le_bytes(frame[16..20].try_into().unwrap());
        assert_eq!(payload_len as usize, stored.len());
        let sum = u64::from_le_bytes(frame[24..32].try_into().unwrap());
        assert_eq!(
            checksum(KeySpace::Records, &key(), &frame[..24], &[], stored),
            sum
        );
    }

    #[test]
    fn every_flipped_bit_of_a_compressed_frame_is_detected() {
        let frame = compressed();
        for byte in 0..frame.len() {
            for bit in 0..8 {
                let mut bad = frame.clone();
                bad[byte] ^= 1 << bit;
                assert!(
                    decode_frame(KeySpace::Records, &key(), &bad).is_err(),
                    "byte {byte} bit {bit}"
                );
            }
        }
    }

    #[test]
    fn a_zstd_payload_that_does_not_decode_is_refused() {
        let frame = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"pickle");
        let mut header = frame[..24].to_vec();
        header[2] = CODEC_ZSTD;
        assert_eq!(
            decode_frame(KeySpace::Records, &key(), &sealed(&header, &[], b"pickle")),
            Err(FrameError::Payload)
        );
    }

    #[test]
    fn a_zstd_frame_that_states_no_data_is_refused() {
        for payload in EMPTY_ZSTD_PAYLOADS {
            let frame = encode_stored_frame(KeySpace::Records, &key(), CODEC_ZSTD, payload);
            assert_eq!(
                decode_frame(KeySpace::Records, &key(), &frame),
                Err(FrameError::Payload),
                "{payload:02x?}"
            );
        }
    }

    #[test]
    fn a_transaction_row_is_written_as_it_is() {
        let frame = encode_frame(
            KeySpace::Txns,
            &txn_key(Tid(9)),
            MAIN_BRANCH,
            Tid::ZERO,
            &pickle(),
        );
        assert_eq!(frame[2], CODEC_NONE);
        assert_eq!(frame.len(), HEADER_LEN + pickle().len());
    }

    #[test]
    fn typed_field_slots_of_any_length_are_read() {
        let frame = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"pickle");
        let mut header = frame[..24].to_vec();
        header[20..22].copy_from_slice(&3u16.to_le_bytes());
        let slotted = sealed(&header, b"abc", b"pickle");
        let read = decode_frame(KeySpace::Records, &key(), &slotted).unwrap();
        assert_eq!(read.slots, b"abc");
        assert_eq!(&read.data[..], b"pickle");
    }

    #[test]
    fn a_short_frame_is_truncated() {
        let frame = encode_frame(KeySpace::Records, &key(), MAIN_BRANCH, Tid(7), b"pickle");
        assert_eq!(
            decode_frame(KeySpace::Records, &key(), &frame[..10]),
            Err(FrameError::Truncated)
        );
        assert_eq!(
            decode_frame(KeySpace::Records, &key(), &frame[..frame.len() - 1]),
            Err(FrameError::Truncated)
        );
    }

    #[test]
    fn keys_sort_by_oid_then_tid() {
        let a = record_key(Oid(1), Tid(u64::MAX));
        let b = record_key(Oid(2), Tid(0));
        assert!(a < b);
        assert_eq!(split_record_key(&b), (Oid(2), Tid(0)));
    }

    #[test]
    fn index_keys_sort_by_tid_then_oid() {
        let key = txn_oid_key(Tid(0x0102), Oid(0x0304));
        assert_eq!(
            key,
            [0, 0, 0, 0, 0, 0, 1, 2, 0, 0, 0, 0, 0, 0, 3, 4],
            "the tid, then the oid, big-endian"
        );
        assert_eq!(split_txn_oid_key(&key), (Tid(0x0102), Oid(0x0304)));
        let a = txn_oid_key(Tid(1), Oid(u64::MAX));
        let b = txn_oid_key(Tid(2), Oid(0));
        let c = txn_oid_key(Tid(2), Oid(1));
        assert!(a < b && b < c);
    }

    #[test]
    fn a_transaction_row_round_trips() {
        let meta = TxnMeta {
            tid: Tid(9),
            user: b"user".to_vec(),
            description: b"description".to_vec(),
            extension: Vec::new(),
            oid_count: 3,
            status: TxnStatus::Committed,
        };
        assert_eq!(decode_txn(Tid(9), &encode_txn(&meta)), Ok(meta));
    }

    #[test]
    fn a_sequence_row_is_a_frame_of_codec_0_with_the_end_in_8_bytes() {
        let key = "intids".as_bytes();
        let frame = encode_frame(
            KeySpace::Sequences,
            key,
            MAIN_BRANCH,
            Tid::ZERO,
            &encode_sequence(0x0102),
        );
        assert_eq!(frame.len(), HEADER_LEN + SEQUENCE_LEN);
        assert_eq!(frame[2], CODEC_NONE);
        assert_eq!(&frame[16..20], &8u32.to_le_bytes());
        assert_eq!(&frame[HEADER_LEN..], &[0x02, 0x01, 0, 0, 0, 0, 0, 0]);
        let read = decode_frame(KeySpace::Sequences, key, &frame).unwrap();
        assert_eq!(read.prev, Tid::ZERO);
        assert_eq!(decode_sequence(&read.data), Ok(0x0102));
    }

    #[test]
    fn a_sequence_row_under_another_name_is_refused() {
        let frame = encode_frame(
            KeySpace::Sequences,
            b"intids",
            MAIN_BRANCH,
            Tid::ZERO,
            &encode_sequence(101),
        );
        assert_eq!(
            decode_frame(KeySpace::Sequences, b"lexicon", &frame),
            Err(FrameError::Checksum)
        );
    }

    #[test]
    fn a_sequence_payload_of_another_length_is_refused() {
        for payload in [&[][..], &[1; 7], &[1; 9]] {
            assert_eq!(decode_sequence(payload), Err(FrameError::Truncated));
        }
        assert_eq!(decode_sequence(&encode_sequence(u64::MAX)), Ok(u64::MAX));
    }

    #[test]
    fn a_kv_key_holds_the_length_of_the_name_the_name_and_the_key() {
        let row = kv_key(b"sessions", b"id");
        assert_eq!(row, b"\x08sessionsid");
        assert_eq!(split_kv_key(&row), Some((&b"sessions"[..], &b"id"[..])));
        // The generation row of a durable namespace has the empty key.
        assert_eq!(
            split_kv_key(&kv_key(b"registry", b"")),
            Some((&b"registry"[..], &b""[..]))
        );
        let longest = vec![b'n'; KV_MAX_NAME_LEN];
        assert_eq!(kv_key(&longest, b"k")[0], 255);
    }

    #[test]
    fn a_kv_key_whose_name_runs_past_the_row_does_not_split() {
        for row in [&b""[..], b"\x00key", b"\x09sessions", b"\xffshort"] {
            assert_eq!(split_kv_key(row), None, "{row:?}");
        }
    }

    #[test]
    fn the_keys_of_one_namespace_sort_as_their_bytes() {
        let a = kv_key(b"sessions", b"a");
        let b = kv_key(b"sessions", b"ab");
        let c = kv_key(b"sessions", b"b");
        assert!(a < b && b < c);
        // UTF-8 byte order is the code point order of a Python str.
        let e = kv_key(b"sessions", "\u{e9}".as_bytes());
        let z = kv_key(b"sessions", "\u{1f600}".as_bytes());
        assert!(c < e && e < z);
    }

    #[test]
    fn an_expiry_key_sorts_by_the_expiry_then_the_row() {
        let row = kv_key(b"locks", b"doc");
        let key = kv_expiry_key(0x0102, &row);
        assert_eq!(&key[..8], &[0, 0, 0, 0, 0, 0, 1, 2]);
        assert_eq!(split_kv_expiry_key(&key), Some((0x0102, &row[..])));
        assert!(kv_expiry_key(1, &kv_key(b"z", b"z")) < kv_expiry_key(2, &kv_key(b"a", b"a")));
        assert_eq!(split_kv_expiry_key(&[0; 7]), None);
    }

    #[test]
    fn an_ephemeral_row_is_a_frame_with_the_expiry_then_the_value() {
        let row = kv_key(b"sessions", b"id");
        let payload = encode_kv_ephemeral(0x0102, b"value");
        let frame = encode_frame(
            KeySpace::KvEphemeral,
            &row,
            MAIN_BRANCH,
            Tid::ZERO,
            &payload,
        );
        assert_eq!(frame[2], CODEC_NONE);
        assert_eq!(
            &frame[HEADER_LEN..HEADER_LEN + 8],
            &[2, 1, 0, 0, 0, 0, 0, 0]
        );
        let read = decode_frame(KeySpace::KvEphemeral, &row, &frame).unwrap();
        assert_eq!(decode_kv_ephemeral(&read.data), Ok((0x0102, &b"value"[..])));
        assert_eq!(decode_kv_ephemeral(&[0; 7]), Err(FrameError::Truncated));
        assert_eq!(decode_kv_ephemeral(&[0; 8]), Ok((0, &b""[..])));
    }

    #[test]
    fn a_generation_row_holds_a_tid_in_8_bytes() {
        assert_eq!(encode_kv_generation(Tid(0x0102)), [2, 1, 0, 0, 0, 0, 0, 0]);
        assert_eq!(
            decode_kv_generation(&encode_kv_generation(Tid(9))),
            Ok(Tid(9))
        );
        for payload in [&[][..], &[1; 7], &[1; 9]] {
            assert_eq!(decode_kv_generation(payload), Err(FrameError::Truncated));
        }
    }

    #[test]
    fn a_kv_row_verifies_only_under_its_key_and_in_its_flavour() {
        let row = kv_key(b"registry", b"plone.title");
        let frame = encode_frame(KeySpace::KvDurable, &row, MAIN_BRANCH, Tid::ZERO, b"v");
        assert!(decode_frame(KeySpace::KvDurable, &row, &frame).is_ok());
        let other = kv_key(b"registry", b"plone.titlf");
        assert_eq!(
            decode_frame(KeySpace::KvDurable, &other, &frame),
            Err(FrameError::Checksum)
        );
        assert_eq!(
            decode_frame(KeySpace::KvEphemeral, &row, &frame),
            Err(FrameError::Checksum)
        );
    }
}
