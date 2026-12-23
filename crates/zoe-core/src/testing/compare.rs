//! The comparison of two stores: a leader and its standby (ADR 0075).
//!
//! It reads each row of the tables of both stores, opens and decodes each
//! frame, and compares the content. So two stores with other encryption
//! keys, or with another compression, can be equal. It does not read
//! through the stream of a store, so it finds what the stream forgets. It
//! also reads each blob file.
//!
//! The comparison leaves these out, because the stream does not carry them
//! or because they are not content:
//!
//! - the frame around the content: the seal, the codec, the branch id and
//!   the previous serial of a record. After a pack, the copy of an old
//!   record has no previous serial;
//! - `pack_window`: each server moves the rows of its own pack, at the time
//!   of its own clock;
//! - the keys of the index of the expiries that no row has any more, which
//!   the next sweep removes. The key of each row that exists counts;
//! - the rows `standby` and `solo`, which are the state of one server.
//!
//! Each server sweeps its store at a time of its own. So the caller sweeps
//! no store between the last whole state and the comparison.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::{self, Read};

use crate::error::Result;
use crate::format::{self, KeySpace};
use crate::kv::{self, Flavour};
use crate::store::Store;
use crate::types::{Oid, Tid};

/// What a row belongs to, and its key.
type Key = (&'static str, Vec<u8>);

/// The content of each row of a store ([`contents`]), by what the row
/// belongs to and by its key.
pub type Contents = BTreeMap<Key, Vec<u8>>;

/// The name of the rows of the vectors in a [`Difference`].
const VECTORS: &str = "vectors";

/// The name of the rows of the derivations in a [`Difference`].
const DERIVATIONS: &str = "derivations";

/// A row that two stores do not hold alike.
#[derive(Clone, PartialEq, Eq)]
pub struct Difference {
    /// What the row belongs to: the name of its table, or of a fact of the
    /// whole store.
    pub of: &'static str,
    /// The key of the row.
    pub key: Vec<u8>,
    /// The content that the first store holds.
    pub first: Option<Vec<u8>>,
    /// The content that the second store holds.
    pub second: Option<Vec<u8>>,
}

impl Difference {
    /// Tell if the row is a vector or a derivation. A crash can lose the
    /// last of them, because their writes have no sync of their own.
    pub fn is_derived(&self) -> bool {
        matches!(self.of, VECTORS | DERIVATIONS)
    }
}

impl fmt::Debug for Difference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let show = |content: &Option<Vec<u8>>| match content {
            Some(content) => content[..content.len().min(48)].escape_ascii().to_string(),
            None => "absent".to_owned(),
        };
        let key = self.key.escape_ascii();
        let (first, second) = (show(&self.first), show(&self.second));
        write!(f, "{} {key}: {first} / {second}", self.of)
    }
}

/// Return the content of each row of `store`, after a fold of the whole
/// log.
pub fn contents(store: &Store) -> Result<Contents> {
    let mut rows = Contents::new();
    let frames = store.backend.frames();
    for row in super::stored_frames(store)? {
        let of = match row.space {
            KeySpace::Records => "records",
            KeySpace::Blobs => "blobs",
            KeySpace::Txns => "txns",
            KeySpace::Sequences => "sequences",
            KeySpace::KvEphemeral => "kv_ephemeral",
            KeySpace::KvDurable => "kv_durable",
            KeySpace::TextDeltas => "text_deltas",
            KeySpace::Vectors => VECTORS,
            KeySpace::Outbox => "outbox",
            KeySpace::OutboxConsumers => "outbox_consumers",
            KeySpace::Derivations => DERIVATIONS,
            KeySpace::PackMarks => "pack_marks",
            KeySpace::PackKept => "pack_kept",
            KeySpace::PackWindow | KeySpace::Intents => continue,
        };
        let content = if row.space == KeySpace::PackKept {
            let (oid, tid) = revision(&row.key);
            let kept = crate::mark::decode_kept(oid, tid, &row.frame, frames)?;
            if kept.blob.is_some() {
                let hash = blob_hash(store, oid, tid)?;
                rows.insert(("blob files", row.key.clone()), hash);
            }
            [&kept.pack.0.to_be_bytes()[..], &kept.data].concat()
        } else {
            let frame = frames.decode(row.space, &row.key, &row.frame);
            frame.expect("a frame decodes").data.into_owned()
        };
        if row.space == KeySpace::Blobs {
            let (oid, tid) = revision(&row.key);
            let hash = blob_hash(store, oid, tid)?;
            rows.insert(("blob files", row.key.clone()), hash);
        }
        if row.space == KeySpace::KvEphemeral {
            let decoded = kv::decode_row(Flavour::Ephemeral, &row.key, &row.frame, frames)?;
            let expiry = decoded.expiry.expect("an ephemeral row expires");
            let key = format::kv_expiry_key(expiry, &row.key);
            let indexed = store.backend.kv_expiry_has(&key)?;
            rows.insert(("kv_expiry", key), vec![u8::from(indexed)]);
        }
        rows.insert((of, row.key), content);
    }
    for key in super::index_keys(store)? {
        rows.insert(("index keys", key), Vec::new());
    }
    let mut fact = |name: &'static str, value: Vec<u8>| rows.insert((name, Vec::new()), value);
    fact("identity", store.identity().as_bytes().to_vec());
    fact("terms", format!("{:?}", store.terms()).into_bytes());
    let last = store.last_transaction();
    fact("last tid", last.0.to_be_bytes().to_vec());
    let watermark = store.pack_watermark()?;
    fact("pack watermark", watermark.0.to_be_bytes().to_vec());
    let objects = format!("{:?}", store.object_count());
    fact("object count", objects.into_bytes());
    Ok(rows)
}

/// Return the oid and the tid of `key`, the key of a record, of a blob
/// record or of a kept revision.
fn revision(key: &[u8]) -> (Oid, Tid) {
    let key = key.try_into().expect("the key of a revision has 16 bytes");
    format::split_record_key(key)
}

/// Return the hash of the bytes of the blob file of `oid` at `tid`.
fn blob_hash(store: &Store, oid: Oid, tid: Tid) -> Result<Vec<u8>> {
    let mut hasher = blake3::Hasher::new();
    let mut reader = store.open_blob(oid, tid)?;
    let mut bytes = [0; 8 << 10];
    loop {
        match reader.read(&mut bytes) {
            Ok(0) => return Ok(hasher.finalize().as_bytes().to_vec()),
            Ok(read) => hasher.update(&bytes[..read]),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
    }
}

/// Return each row that `first` and `second` do not hold alike, in the
/// order of the names and of the keys.
pub fn differences(first: &Contents, second: &Contents) -> Vec<Difference> {
    let keys: BTreeSet<&Key> = first.keys().chain(second.keys()).collect();
    keys.into_iter()
        .filter(|key| first.get(key) != second.get(key))
        .map(|key| Difference {
            of: key.0,
            key: key.1.clone(),
            first: first.get(key).cloned(),
            second: second.get(key).cloned(),
        })
        .collect()
}

/// Check that the stores `first` and `second` hold the same content. With
/// `derived`, the vectors and the derivations count too. `context` names
/// the case in the message of a failure.
pub fn assert_same(first: &Store, second: &Store, derived: bool, context: &str) {
    let read = |store| contents(store).unwrap_or_else(|error| panic!("{context}: {error}"));
    assert_none(
        differences(&read(first), &read(second)),
        |difference| derived || !difference.is_derived(),
        context,
    );
}

/// Check that `found` holds no difference that `counts` accepts.
pub fn assert_none(
    mut found: Vec<Difference>,
    counts: impl Fn(&Difference) -> bool,
    context: &str,
) {
    found.retain(counts);
    assert!(
        found.is_empty(),
        "{context}: {} rows differ, the first of them: {:#?}",
        found.len(),
        &found[..found.len().min(20)]
    );
}
