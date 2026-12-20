//! The declaration of the vectors (ADR 0071, section "What format 6
//! declares"). This module is a red zone.
//!
//! `vectors` holds the vector of one passage of one text delta for one
//! model, with the tag 6. Its key is the key of the text delta in
//! `text_deltas`, byte for byte (`text`): the oid of the catalog (`u64`),
//! the length of the index id (1 byte, 1 to 255), the index id (UTF-8),
//! the rid (4 bytes, the sign bit flipped) and the tid of the delta
//! (`u64`). Then come the length of the model id (1 byte, 1 to 255), the
//! model id (UTF-8) and the number of the passage (`u32`, from 0). Numbers
//! in keys are big-endian. So the rows of one delta are one range of keys,
//! and the rows of one delta and one model are one range inside it. A
//! clear delta has the byte 0 after the oid of the catalog, so no key of
//! `vectors` names one.
//!
//! The value is a frame with the codec 0, the previous serial 0 and the
//! flag 0. Numbers in the payload are little-endian. The payload is the
//! encoding (1 byte), the dimension d (`u16`, 1 to 65,535), the start and
//! the end of the passage (`u32` each, byte offsets into the UTF-8 text of
//! the delta), then the components:
//!
//! - encoding 1, float32: d IEEE 754 binary32 values; 11 + 4d bytes;
//! - encoding 2, float16: d IEEE 754 binary16 values; 11 + 2d bytes;
//! - encoding 3, int8 with a scale: the scale s, a binary32 value of at
//!   least 0, then d signed bytes q; the component i is q[i] × s / 127;
//!   15 + d bytes.
//!
//! Every value is finite. The start is before the end. A read of a row
//! cannot check the rest of the rules: the end is at most the length of
//! the text, both offsets fall on characters, and the rows of one delta
//! and one model have the numbers 0 to n − 1, one encoding, one dimension
//! and starts that increase.
//!
//! An encrypted store holds no row of `vectors`: an open of an encrypted
//! store that holds the table fails (`declared`).

use super::text;
use crate::types::{Oid, Tid};

/// The table of the vectors.
pub const VECTORS: &str = "vectors";

/// The most bytes of a model id: its length is one byte.
pub const MAX_MODEL_LEN: usize = 255;

/// The most components of a vector: the dimension is a `u16`.
pub const MAX_DIMENSION: usize = u16::MAX as usize;

/// The bytes of a payload before the components: the encoding, the
/// dimension, the start and the end.
pub const HEAD_LEN: usize = 11;

/// The length of the rid in a key of a text delta.
const RID_LEN: usize = 4;

/// The length of a tid in a key.
const TID_LEN: usize = 8;

/// The length of the number of a passage at the end of a key.
const NUMBER_LEN: usize = 4;

/// The encoding of the components of a vector: the first byte of the
/// payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Encoding {
    /// IEEE 754 binary32 values, 4 bytes each.
    Float32 = 1,
    /// IEEE 754 binary16 values, 2 bytes each.
    Float16 = 2,
    /// A binary32 scale, then one signed byte for each component.
    Int8 = 3,
}

impl Encoding {
    /// Return the byte of the encoding.
    pub const fn byte(self) -> u8 {
        self as u8
    }

    /// Return the encoding of `byte`, or `None` for a byte that format 6
    /// does not declare.
    pub const fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Encoding::Float32),
            2 => Some(Encoding::Float16),
            3 => Some(Encoding::Int8),
            _ => None,
        }
    }

    /// Return the length of a payload of this encoding with `dimension`
    /// components.
    pub const fn payload_len(self, dimension: usize) -> usize {
        match self {
            Encoding::Float32 => HEAD_LEN + 4 * dimension,
            Encoding::Float16 => HEAD_LEN + 2 * dimension,
            Encoding::Int8 => HEAD_LEN + 4 + dimension,
        }
    }
}

/// The components of a vector, in their stored form.
#[derive(Clone, Debug, PartialEq)]
pub enum Components {
    /// The binary32 values.
    Float32(Vec<f32>),
    /// The binary16 values, as their bits.
    Float16(Vec<u16>),
    /// The scale and the signed bytes.
    Int8 {
        /// The scale s, at least 0.
        scale: f32,
        /// The bytes q: the component i is q[i] × s / 127.
        values: Vec<i8>,
    },
}

impl Components {
    /// Return the encoding of the components.
    pub fn encoding(&self) -> Encoding {
        match self {
            Components::Float32(_) => Encoding::Float32,
            Components::Float16(_) => Encoding::Float16,
            Components::Int8 { .. } => Encoding::Int8,
        }
    }

    /// Return the number of components.
    pub fn dimension(&self) -> usize {
        match self {
            Components::Float32(values) => values.len(),
            Components::Float16(values) => values.len(),
            Components::Int8 { values, .. } => values.len(),
        }
    }

    /// Return the components as binary32 values. A binary16 value converts
    /// exactly. The component i of int8 is q[i] × s / 127.
    pub fn to_f32(&self) -> Vec<f32> {
        match self {
            Components::Float32(values) => values.clone(),
            Components::Float16(values) => values.iter().map(|&bits| f16_to_f32(bits)).collect(),
            Components::Int8 { scale, values } => values
                .iter()
                .map(|&q| f32::from(q) * scale / 127.0)
                .collect(),
        }
    }

    /// Return the rule of format 6 that the components break, or `None`:
    /// a dimension of 0 or over 65,535, a value that is not finite, or a
    /// negative scale.
    fn broken_rule(&self) -> Option<&'static str> {
        let dimension = self.dimension();
        if dimension == 0 {
            return Some("the dimension is 0");
        }
        if dimension > MAX_DIMENSION {
            return Some("the dimension is over 65,535");
        }
        let finite = match self {
            Components::Float32(values) => values.iter().all(|value| value.is_finite()),
            Components::Float16(values) => values.iter().all(|&bits| f16_is_finite(bits)),
            Components::Int8 { scale, .. } => {
                if !scale.is_finite() {
                    false
                } else if *scale < 0.0 {
                    return Some("the scale is negative");
                } else {
                    true
                }
            }
        };
        (!finite).then_some("a value is not finite")
    }
}

/// Tell if the binary16 value of `bits` is finite: its exponent bits are
/// not all 1.
pub const fn f16_is_finite(bits: u16) -> bool {
    bits & 0x7c00 != 0x7c00
}

/// Return the binary16 value of `bits` as a binary32 value. The
/// conversion is exact.
pub fn f16_to_f32(bits: u16) -> f32 {
    let sign = u32::from(bits >> 15) << 31;
    let exponent = u32::from((bits >> 10) & 0x1f);
    let fraction = u32::from(bits & 0x3ff);
    match exponent {
        0 => {
            // Zero or a subnormal value: the fraction times 2^-24.
            let magnitude = fraction as f32 * f32::from_bits(0x3380_0000);
            if sign == 0 { magnitude } else { -magnitude }
        }
        0x1f => f32::from_bits(sign | 0x7f80_0000 | (fraction << 13)),
        _ => f32::from_bits(sign | ((exponent + 112) << 23) | (fraction << 13)),
    }
}

/// The payload of a row of `vectors`: the passage and its components.
#[derive(Clone, Debug, PartialEq)]
pub struct Vector {
    /// The byte offset of the start of the passage in the UTF-8 text of
    /// the delta.
    pub start: u32,
    /// The byte offset of the end of the passage, after its last byte.
    pub end: u32,
    /// The components.
    pub components: Components,
}

/// Why the payload of a row of `vectors` does not decode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadError {
    /// The encoding byte is one that format 6 does not declare: a newer
    /// format wrote the row. A read gives `Format`.
    Encoding(u8),
    /// The payload breaks a rule of format 6: a read gives `CorruptVector`.
    /// The text names the rule.
    Corrupt(&'static str),
}

/// Encode the payload of `vector`. A vector that breaks a rule of format 6
/// gives `None`: a dimension of 0 or over 65,535, a start at or after the
/// end, a value that is not finite, or a negative scale.
pub fn encode_payload(vector: &Vector) -> Option<Vec<u8>> {
    let components = &vector.components;
    if components.broken_rule().is_some() || vector.start >= vector.end {
        return None;
    }
    let dimension = components.dimension();
    let encoding = components.encoding();
    let mut payload = Vec::with_capacity(encoding.payload_len(dimension));
    payload.push(encoding.byte());
    payload.extend_from_slice(&(dimension as u16).to_le_bytes());
    payload.extend_from_slice(&vector.start.to_le_bytes());
    payload.extend_from_slice(&vector.end.to_le_bytes());
    match components {
        Components::Float32(values) => {
            for value in values {
                payload.extend_from_slice(&value.to_le_bytes());
            }
        }
        Components::Float16(values) => {
            for bits in values {
                payload.extend_from_slice(&bits.to_le_bytes());
            }
        }
        Components::Int8 { scale, values } => {
            payload.extend_from_slice(&scale.to_le_bytes());
            payload.extend(values.iter().map(|&q| q as u8));
        }
    }
    Some(payload)
}

/// Decode the payload of a row of `vectors`. An encoding that format 6
/// does not declare gives `PayloadError::Encoding`. A payload shorter than
/// its head, a dimension of 0, a length that is not the length of its
/// encoding and dimension, a start at or after the end, a value that is not
/// finite and a negative scale give `PayloadError::Corrupt`.
pub fn decode_payload(payload: &[u8]) -> Result<Vector, PayloadError> {
    let Some((&byte, _)) = payload.split_first() else {
        return Err(PayloadError::Corrupt("the payload is empty"));
    };
    let encoding = Encoding::from_byte(byte).ok_or(PayloadError::Encoding(byte))?;
    let head: &[u8; HEAD_LEN] = payload
        .get(..HEAD_LEN)
        .and_then(|head| head.try_into().ok())
        .ok_or(PayloadError::Corrupt(
            "the payload is shorter than its head",
        ))?;
    let dimension = usize::from(u16::from_le_bytes([head[1], head[2]]));
    let start = u32::from_le_bytes(head[3..7].try_into().unwrap());
    let end = u32::from_le_bytes(head[7..11].try_into().unwrap());
    if dimension == 0 {
        return Err(PayloadError::Corrupt("the dimension is 0"));
    }
    if payload.len() != encoding.payload_len(dimension) {
        return Err(PayloadError::Corrupt(
            "the length is not the length of the encoding and the dimension",
        ));
    }
    if start >= end {
        return Err(PayloadError::Corrupt("the start is not before the end"));
    }
    let body = &payload[HEAD_LEN..];
    let components = match encoding {
        Encoding::Float32 => Components::Float32(
            body.as_chunks::<4>()
                .0
                .iter()
                .map(|value| f32::from_le_bytes(*value))
                .collect(),
        ),
        Encoding::Float16 => Components::Float16(
            body.as_chunks::<2>()
                .0
                .iter()
                .map(|value| u16::from_le_bytes(*value))
                .collect(),
        ),
        Encoding::Int8 => Components::Int8 {
            scale: f32::from_le_bytes(body[..4].try_into().unwrap()),
            values: body[4..].iter().map(|&q| q as i8).collect(),
        },
    };
    if let Some(rule) = components.broken_rule() {
        return Err(PayloadError::Corrupt(rule));
    }
    Ok(Vector {
        start,
        end,
        components,
    })
}

/// Return the key of the text delta of `rid` in `index` of `catalog` at
/// `tid`, as `text_deltas` keys it. An index id of 0 or of more than 255
/// bytes gives `None`.
pub fn delta_key(catalog: Oid, index: &str, rid: i32, tid: Tid) -> Option<Vec<u8>> {
    if !(1..=text::MAX_INDEX_LEN).contains(&index.len()) {
        return None;
    }
    Some(text::delta_key(
        &text::text_prefix(catalog, index, rid),
        tid,
    ))
}

/// Return the first part of the keys of the rows of the delta `delta` for
/// `model`: the key of the delta, the length of the model id and the model
/// id. Every key of these rows starts with it, and no other key does. A
/// key that is not the key of a text delta, and a model id of 0 or of more
/// than 255 bytes, give `None`.
pub fn model_prefix(delta: &[u8], model: &str) -> Option<Vec<u8>> {
    let (parts, ..) = text::split_key(delta)?;
    parts.rid?;
    let len = u8::try_from(model.len()).ok().filter(|&len| len != 0)?;
    let mut key = Vec::with_capacity(delta.len() + 1 + model.len() + NUMBER_LEN);
    key.extend_from_slice(delta);
    key.push(len);
    key.extend_from_slice(model.as_bytes());
    Some(key)
}

/// Return the key of `vectors` of the passage `number` of the delta
/// `delta` for `model`. A key that is not the key of a text delta, and a
/// model id of 0 or of more than 255 bytes, give `None`.
pub fn vector_key(delta: &[u8], model: &str, number: u32) -> Option<Vec<u8>> {
    let mut key = model_prefix(delta, model)?;
    key.extend_from_slice(&number.to_be_bytes());
    Some(key)
}

/// The parts of a key of `vectors`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorKey<'a> {
    /// The oid of the catalog.
    pub catalog: Oid,
    /// The index id.
    pub index: &'a str,
    /// The rid.
    pub rid: i32,
    /// The tid of the delta.
    pub tid: Tid,
    /// The model id.
    pub model: &'a str,
    /// The number of the passage.
    pub number: u32,
    /// The key of the delta in `text_deltas`, the first bytes of the key.
    pub delta: &'a [u8],
}

/// Read a key of `vectors`. A key that breaks the rules of the format
/// gives `None`: a key of a clear delta, a length of 0, a length that runs
/// past the key, a name that is not UTF-8, or bytes after the number.
pub fn split_key(key: &[u8]) -> Option<VectorKey<'_>> {
    let index_len = usize::from(*key.get(8)?);
    if index_len == 0 {
        return None;
    }
    let delta_len = 8 + 1 + index_len + RID_LEN + TID_LEN;
    let delta = key.get(..delta_len)?;
    let (parts, _, tid) = text::split_key(delta)?;
    let rid = parts.rid?;
    let rest = &key[delta_len..];
    let (&model_len, rest) = rest.split_first()?;
    let model_len = usize::from(model_len);
    if model_len == 0 || rest.len() != model_len + NUMBER_LEN {
        return None;
    }
    let (model, number) = rest.split_at(model_len);
    Some(VectorKey {
        catalog: parts.catalog,
        index: parts.index,
        rid,
        tid,
        model: std::str::from_utf8(model).ok()?,
        number: u32::from_be_bytes(number.try_into().ok()?),
        delta,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta() -> Vec<u8> {
        delta_key(Oid(7), "SearchableText", -3, Tid(9)).unwrap()
    }

    #[test]
    fn a_key_reads_back() {
        let delta = delta();
        let key = vector_key(&delta, "model-a", 4).unwrap();
        let parts = split_key(&key).unwrap();
        assert_eq!(
            parts,
            VectorKey {
                catalog: Oid(7),
                index: "SearchableText",
                rid: -3,
                tid: Tid(9),
                model: "model-a",
                number: 4,
                delta: &delta,
            }
        );
        assert!(key.starts_with(&model_prefix(&delta, "model-a").unwrap()));
    }

    #[test]
    fn a_key_that_breaks_the_format_does_not_read() {
        let delta = delta();
        let key = vector_key(&delta, "m", 0).unwrap();
        assert_eq!(split_key(&key[..key.len() - 1]), None);
        let mut longer = key.clone();
        longer.push(0);
        assert_eq!(split_key(&longer), None);
        let mut empty = delta.clone();
        empty.extend_from_slice(&[0, 0, 0, 0, 0]);
        assert_eq!(split_key(&empty), None);
        assert_eq!(vector_key(&delta, "", 0), None);
        assert_eq!(vector_key(&delta, &"m".repeat(256), 0), None);
        let clear = text::delta_key(&text::clear_prefix(Oid(7), "a"), Tid(1));
        assert_eq!(vector_key(&clear, "m", 0), None);
        assert_eq!(delta_key(Oid(1), "", 1, Tid(1)), None);
    }

    #[test]
    fn a_payload_reads_back() {
        for components in [
            Components::Float32(vec![0.5, -1.25, 3.0e-5]),
            Components::Float16(vec![0x3c00, 0xbc00, 0x7bff, 0x0001]),
            Components::Int8 {
                scale: 0.25,
                values: vec![-128, 0, 127],
            },
        ] {
            let vector = Vector {
                start: 3,
                end: 17,
                components,
            };
            let payload = encode_payload(&vector).unwrap();
            assert_eq!(
                payload.len(),
                vector
                    .components
                    .encoding()
                    .payload_len(vector.components.dimension()),
                "{vector:?}"
            );
            assert_eq!(decode_payload(&payload), Ok(vector));
        }
    }

    #[test]
    fn a_binary16_value_converts_exactly() {
        assert_eq!(f16_to_f32(0x3c00), 1.0);
        assert_eq!(f16_to_f32(0xc000), -2.0);
        assert_eq!(f16_to_f32(0x7bff), 65_504.0);
        assert_eq!(f16_to_f32(0x0001), 2f32.powi(-24));
        assert_eq!(f16_to_f32(0x8000).to_bits(), (-0.0f32).to_bits());
        assert!(f16_to_f32(0x7c00).is_infinite());
        assert!(f16_to_f32(0x7e00).is_nan());
        assert!(!f16_is_finite(0xfc00));
    }

    #[test]
    fn a_payload_that_breaks_the_format_does_not_read() {
        let vector = Vector {
            start: 0,
            end: 1,
            components: Components::Float32(vec![1.0]),
        };
        let payload = encode_payload(&vector).unwrap();
        let mut other = payload.clone();
        other[0] = 4;
        assert_eq!(decode_payload(&other), Err(PayloadError::Encoding(4)));
        assert!(matches!(
            decode_payload(&payload[..payload.len() - 1]),
            Err(PayloadError::Corrupt(_))
        ));
        let mut zero = payload.clone();
        zero[1..3].copy_from_slice(&[0, 0]);
        assert!(matches!(
            decode_payload(&zero),
            Err(PayloadError::Corrupt(_))
        ));
        let mut backwards = payload.clone();
        backwards[3..7].copy_from_slice(&1u32.to_le_bytes());
        assert!(matches!(
            decode_payload(&backwards),
            Err(PayloadError::Corrupt(_))
        ));
        let mut nan = payload.clone();
        nan[11..].copy_from_slice(&f32::NAN.to_le_bytes());
        assert!(matches!(
            decode_payload(&nan),
            Err(PayloadError::Corrupt(_))
        ));
        let negative = Vector {
            start: 0,
            end: 1,
            components: Components::Int8 {
                scale: -1.0,
                values: vec![1],
            },
        };
        assert_eq!(encode_payload(&negative), None);
        assert_eq!(
            decode_payload(&[]),
            Err(PayloadError::Corrupt("the payload is empty"))
        );
    }
}
