//! The identity of a store, and the rows of a pair of servers: the rows of
//! `meta` that `ZOE format 7` adds (ADR 0075, section "What format 7
//! declares"). This module is a red zone.
//!
//! | Row of `meta` | Value | Written |
//! | --- | --- | --- |
//! | `identity` | 16 random bytes | at the creation of the store, and by `zoe migrate` |
//! | `terms` | for each term in rising order: the term, then the last tid before it | at the first promotion |
//! | `standby` | 1 byte: 2 when the store holds each write of its transactions, 1 while a copy or a long catch-up is not complete | while a server fills the store as a standby |
//! | `solo` | the last tid that a standby confirmed | while a leader acknowledges alone |
//!
//! The numbers are 8 bytes big-endian, as in the other rows of `meta`. Each
//! store of the format has the row `identity`. A store without a row of the
//! others has no term, is no standby, or does not run alone.
//!
//! The blob directory holds the identity too, in the file `.identity`, as
//! 32 hexadecimal digits (`blob::IDENTITY_FILE`).

use std::fmt;
use std::str::FromStr;

use crate::crypt;
use crate::error::{Result, ZoeError};
use crate::types::Tid;

/// The `meta` row of the identity of the store: 16 bytes.
pub const IDENTITY: &str = "identity";

/// The `meta` row of the terms: 16 bytes for each term.
pub const TERMS: &str = "terms";

/// The `meta` row of a standby: 1 byte.
pub const STANDBY: &str = "standby";

/// The `meta` row of a leader that acknowledges alone: 8 bytes.
pub const SOLO: &str = "solo";

/// The length of an identity.
pub const IDENTITY_LEN: usize = 16;

/// The identity of a store: 16 random bytes. Its text is 32 lowercase
/// hexadecimal digits.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Identity([u8; IDENTITY_LEN]);

#[cfg(feature = "testing")]
thread_local! {
    /// The identity that each new store of this thread gets, for
    /// `testing::with_identity`.
    pub(crate) static FIXED: std::cell::Cell<Option<Identity>> =
        const { std::cell::Cell::new(None) };
}

impl Identity {
    /// Return a new random identity.
    pub(crate) fn random() -> Result<Self> {
        #[cfg(feature = "testing")]
        if let Some(fixed) = FIXED.get() {
            return Ok(fixed);
        }
        let mut bytes = [0; IDENTITY_LEN];
        crypt::random(&mut bytes)?;
        Ok(Self(bytes))
    }

    /// Return the identity with the bytes `bytes`.
    pub fn from_bytes(bytes: [u8; IDENTITY_LEN]) -> Self {
        Self(bytes)
    }

    /// Return the bytes of the identity: the value of the row `identity`.
    pub fn as_bytes(&self) -> &[u8; IDENTITY_LEN] {
        &self.0
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Identity({self})")
    }
}

impl FromStr for Identity {
    type Err = ZoeError;

    /// Read an identity from its 32 hexadecimal digits. Any other text is a
    /// `Format` error.
    fn from_str(text: &str) -> Result<Self> {
        let digits = text.len() == 2 * IDENTITY_LEN && text.bytes().all(|b| b.is_ascii_hexdigit());
        digits
            .then(|| u128::from_str_radix(text, 16).ok())
            .flatten()
            .map(|value| Self(value.to_be_bytes()))
            .ok_or_else(|| {
                ZoeError::Format(format!(
                    "{text:?} is not an identity: 32 hexadecimal digits"
                ))
            })
    }
}

/// A term of the row `terms`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Term {
    /// The number of the term. The first promotion starts the term 1. No
    /// row holds the time before it.
    pub term: u64,
    /// The last tid before the term.
    pub before: Tid,
}

/// The state of a standby, in the row `standby`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Standby {
    /// The store is not whole: a copy, or a long catch-up, did not end. A
    /// transaction can lack a write, so the store cannot lead.
    Copying = 1,
    /// The store is whole: it holds each write of its transactions.
    Complete = 2,
}

/// The rows of this module in one store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PairRows {
    pub identity: Identity,
    pub terms: Vec<Term>,
    pub standby: Option<Standby>,
    pub solo: Option<Tid>,
}

impl PairRows {
    /// Return the value of each row, `None` for a row that the store does
    /// not hold.
    fn encode(&self) -> [(&'static str, Option<Vec<u8>>); 4] {
        [
            (IDENTITY, Some(self.identity.0.to_vec())),
            (TERMS, encode_terms(&self.terms)),
            (STANDBY, self.standby.map(|s| encode_standby(s).to_vec())),
            (SOLO, self.solo.map(|tid| encode_solo(tid).to_vec())),
        ]
    }

    /// Return the rows whose value is not the one in `old`, with the new
    /// value of each, or `None` for a row to remove.
    pub(crate) fn changes_from(&self, old: &Self) -> Vec<(&'static str, Option<Vec<u8>>)> {
        let rows = self.encode().into_iter().zip(old.encode());
        rows.filter(|(new, old)| new != old)
            .map(|(new, _)| new)
            .collect()
    }

    /// Tell if the terms rise, as the row `terms` needs them.
    pub(crate) fn terms_rise(&self) -> bool {
        rise(&self.terms)
    }

    /// Read the rows with `read`, which gives the value of a row of `meta`.
    /// A store without the row `identity`, and a row whose value does not
    /// decode, is a `Format` error that names the row.
    pub(crate) fn read(read: impl Fn(&str) -> Result<Option<Vec<u8>>>) -> Result<Self> {
        let identity = read(IDENTITY)?.unwrap_or_default();
        Ok(Self {
            identity: decode_identity(&identity).ok_or_else(|| damaged(IDENTITY))?,
            terms: decoded(TERMS, read(TERMS)?, decode_terms)?.unwrap_or_default(),
            standby: decoded(STANDBY, read(STANDBY)?, decode_standby)?,
            solo: decoded(SOLO, read(SOLO)?, decode_solo)?,
        })
    }
}

/// Decode `value`, the value of the row `row`, with `decode`.
fn decoded<T>(
    row: &str,
    value: Option<Vec<u8>>,
    decode: impl Fn(&[u8]) -> Option<T>,
) -> Result<Option<T>> {
    value
        .map(|value| decode(&value).ok_or_else(|| damaged(row)))
        .transpose()
}

/// Return the error of a row that is missing or does not decode.
fn damaged(row: &str) -> ZoeError {
    ZoeError::Format(format!(
        "the row `{row}` of meta is missing or does not decode"
    ))
}

/// Decode the value of `identity`.
pub fn decode_identity(value: &[u8]) -> Option<Identity> {
    value.try_into().ok().map(Identity)
}

/// Encode the value of `terms`. An empty list has no row.
pub fn encode_terms(terms: &[Term]) -> Option<Vec<u8>> {
    let numbers = terms.iter().flat_map(|term| [term.term, term.before.0]);
    let value: Vec<u8> = numbers.flat_map(u64::to_be_bytes).collect();
    (!value.is_empty()).then_some(value)
}

/// Decode the value of `terms`. The terms rise from 1, and no term starts
/// before the one below it. An empty value, or a part of a term, gives
/// `None`.
pub fn decode_terms(value: &[u8]) -> Option<Vec<Term>> {
    let (numbers, []) = value.as_chunks::<8>() else {
        return None;
    };
    let (terms, []) = numbers.as_chunks::<2>() else {
        return None;
    };
    let terms: Vec<Term> = terms
        .iter()
        .map(|&[term, before]| Term {
            term: u64::from_be_bytes(term),
            before: Tid(u64::from_be_bytes(before)),
        })
        .collect();
    (!terms.is_empty() && rise(&terms)).then_some(terms)
}

/// Tell if `terms` rise from 1, and no term starts before the one below it.
fn rise(terms: &[Term]) -> bool {
    terms.first().is_none_or(|first| first.term > 0)
        && terms
            .windows(2)
            .all(|pair| pair[0].term < pair[1].term && pair[0].before <= pair[1].before)
}

/// Encode the value of `standby`.
pub fn encode_standby(standby: Standby) -> [u8; 1] {
    [standby as u8]
}

/// Decode the value of `standby`.
pub fn decode_standby(value: &[u8]) -> Option<Standby> {
    match value {
        [1] => Some(Standby::Copying),
        [2] => Some(Standby::Complete),
        _ => None,
    }
}

/// Encode the value of `solo`.
pub fn encode_solo(confirmed: Tid) -> [u8; 8] {
    super::encode_u64(confirmed.0)
}

/// Decode the value of `solo`.
pub fn decode_solo(value: &[u8]) -> Option<Tid> {
    super::decode_u64(value).map(Tid)
}
