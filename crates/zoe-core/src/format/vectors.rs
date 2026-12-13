//! The keys and the payloads of the vectors (prototype of the spike of the
//! passages). This module is a red zone.
//!
//! `vectors` holds one row for each passage of a text delta and each
//! model. The key is the key of the text delta in `text_deltas` (the oid of
//! the catalog, the length of the index id, the index id, the rid with the
//! sign bit flipped, the tid), then the length of the model id (1 byte, 1
//! to 255), the model id (UTF-8), then the number of the passage (4 bytes).
//! Numbers in keys are big-endian. So the rows of one delta start with the
//! key of the delta, and the rows of one delta and one model are one range.
//!
//! The value is a frame with the tag 6, codec 0 and the previous serial 0.
//! The payload is the encoding (1 byte, 1: float32), the dimension (`u16`),
//! the start and the end of the passage in the text of the delta (byte
//! offsets, `u32` each), then the components of the vector. Numbers in the
//! payload are little-endian.

/// The most bytes of a model id.
pub const MAX_MODEL_LEN: usize = 255;

/// The encoding of a vector of float32 components, little-endian.
pub const ENCODING_F32: u8 = 1;

/// The length of the payload before the components.
pub const PAYLOAD_HEAD: usize = 11;

/// The most components of a vector.
pub const MAX_DIMENSION: usize = u16::MAX as usize;

/// Return the key of `vectors` of the passage `passage` of the model
/// `model` of the text delta whose key in `text_deltas` is `delta`.
pub fn vector_key(delta: &[u8], model: &str, passage: u32) -> Vec<u8> {
    let mut key = model_prefix(delta, model);
    key.extend_from_slice(&passage.to_be_bytes());
    key
}

/// Return the key of the rows of `model` of the text delta `delta`,
/// without the number of the passage.
pub fn model_prefix(delta: &[u8], model: &str) -> Vec<u8> {
    let name = model.as_bytes();
    debug_assert!((1..=MAX_MODEL_LEN).contains(&name.len()));
    let mut key = Vec::with_capacity(delta.len() + 1 + name.len() + 4);
    key.extend_from_slice(delta);
    key.push(name.len() as u8);
    key.extend_from_slice(name);
    key
}

/// Split a key of `vectors` whose delta key has `delta_len` bytes into
/// the delta key, the model id and the number of the passage.
pub fn split_key(key: &[u8], delta_len: usize) -> Option<(&[u8], &str, u32)> {
    let delta = key.get(..delta_len)?;
    let len = usize::from(*key.get(delta_len)?);
    let model = key.get(delta_len + 1..delta_len + 1 + len)?;
    let rest = key.get(delta_len + 1 + len..)?;
    if len == 0 || rest.len() != 4 {
        return None;
    }
    let model = std::str::from_utf8(model).ok()?;
    Some((delta, model, u32::from_be_bytes(rest.try_into().ok()?)))
}

/// The encoding of a vector of float16 components, little-endian.
pub const ENCODING_F16: u8 = 2;

/// The encoding of a vector of int8 components after a float32 scale: a
/// component is its int8 times the scale over 127.
pub const ENCODING_I8: u8 = 3;

/// Return the float16 bits of `value`, rounded to the nearest even.
fn f16_bits(value: f32) -> u16 {
    let bits = value.to_bits();
    let sign = ((bits >> 16) & 0x8000) as u16;
    let exponent = ((bits >> 23) & 0xff) as i32;
    let mantissa = bits & 0x007f_ffff;
    if exponent == 0xff {
        return sign | 0x7c00 | if mantissa != 0 { 0x200 } else { 0 };
    }
    let e = exponent - 127 + 15;
    if e >= 0x1f {
        return sign | 0x7c00;
    }
    if e <= 0 {
        if e < -10 {
            return sign;
        }
        let m = mantissa | 0x0080_0000;
        let shift = (14 - e) as u32;
        let half = 1u32 << (shift - 1);
        let rounded = (m + half - 1 + ((m >> shift) & 1)) >> shift;
        return sign | rounded as u16;
    }
    let rounded = mantissa + 0x0fff + ((mantissa >> 13) & 1);
    if rounded & 0x0080_0000 != 0 {
        let e = e + 1;
        if e >= 0x1f {
            return sign | 0x7c00;
        }
        return sign | ((e as u16) << 10);
    }
    sign | ((e as u16) << 10) | (rounded >> 13) as u16
}

/// Return the float32 value of the float16 bits `bits`.
fn f16_value(bits: u16) -> f32 {
    let sign = if bits & 0x8000 != 0 { -1.0 } else { 1.0 };
    let exponent = i32::from((bits >> 10) & 0x1f);
    let mantissa = f32::from(bits & 0x3ff);
    match exponent {
        0 => sign * mantissa * 2f32.powi(-24),
        0x1f if mantissa == 0.0 => sign * f32::INFINITY,
        0x1f => f32::NAN,
        _ => sign * (1.0 + mantissa / 1024.0) * 2f32.powi(exponent - 15),
    }
}

/// Return the bytes of one component in `encoding`.
fn component_len(encoding: u8) -> Option<usize> {
    match encoding {
        ENCODING_F32 => Some(4),
        ENCODING_F16 => Some(2),
        ENCODING_I8 => Some(1),
        _ => None,
    }
}

/// Return the payload of a passage from `start` to `end` with the vector
/// `vector` in `encoding`.
pub fn encode_payload(start: u32, end: u32, vector: &[f32], encoding: u8) -> Vec<u8> {
    debug_assert!(vector.len() <= MAX_DIMENSION);
    let mut payload = Vec::with_capacity(PAYLOAD_HEAD + 4 + 4 * vector.len());
    payload.push(encoding);
    payload.extend_from_slice(&(vector.len() as u16).to_le_bytes());
    payload.extend_from_slice(&start.to_le_bytes());
    payload.extend_from_slice(&end.to_le_bytes());
    match encoding {
        ENCODING_F16 => {
            for value in vector {
                payload.extend_from_slice(&f16_bits(*value).to_le_bytes());
            }
        }
        ENCODING_I8 => {
            let scale = vector.iter().fold(0f32, |m, v| m.max(v.abs()));
            payload.extend_from_slice(&scale.to_le_bytes());
            for value in vector {
                let q = if scale > 0.0 {
                    (value / scale * 127.0).round()
                } else {
                    0.0
                };
                payload.push(q as i8 as u8);
            }
        }
        _ => {
            for value in vector {
                payload.extend_from_slice(&value.to_le_bytes());
            }
        }
    }
    payload
}

/// A decoded payload of `vectors`.
#[derive(Clone, Debug, PartialEq)]
pub struct Passage {
    /// The byte offset of the start of the passage in the text.
    pub start: u32,
    /// The byte offset of the end of the passage in the text, exclusive.
    pub end: u32,
    /// The components of the vector.
    pub vector: Vec<f32>,
}

/// Decode a payload of `vectors`. An unknown encoding, a length that the
/// dimension does not give, or an end before the start is `None`.
pub fn decode_payload(payload: &[u8]) -> Option<Passage> {
    let head = payload.get(..PAYLOAD_HEAD)?;
    let encoding = head[0];
    let width = component_len(encoding)?;
    let dimension = usize::from(u16::from_le_bytes([head[1], head[2]]));
    let start = u32::from_le_bytes(head[3..7].try_into().ok()?);
    let end = u32::from_le_bytes(head[7..11].try_into().ok()?);
    let mut body = &payload[PAYLOAD_HEAD..];
    let mut scale = 0f32;
    if encoding == ENCODING_I8 {
        scale = f32::from_le_bytes(body.get(..4)?.try_into().ok()?);
        body = &body[4..];
    }
    if body.len() != width * dimension || end < start || dimension == 0 {
        return None;
    }
    let vector = match encoding {
        ENCODING_F16 => body
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| f16_value(u16::from_le_bytes(*c)))
            .collect(),
        ENCODING_I8 => body
            .iter()
            .map(|b| f32::from(*b as i8) * scale / 127.0)
            .collect(),
        _ => body
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| f32::from_le_bytes(*c))
            .collect(),
    };
    Some(Passage { start, end, vector })
}

/// Return the length of the delta key at the start of the key `key` of
/// `vectors`: the oid of the catalog, the length of the index id, the
/// index id, the rid and the tid. A key too short for it is `None`.
pub fn delta_len(key: &[u8]) -> Option<usize> {
    let index = usize::from(*key.get(8)?);
    let len = 8 + 1 + index + 4 + 8;
    (index > 0 && key.len() > len).then_some(len)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_splits_back() {
        let delta = [
            1u8, 2, 3, 4, 5, 6, 7, 8, 1, b'S', 0x80, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 9,
        ];
        let key = vector_key(&delta, "stub-384", 7);
        assert_eq!(key.len(), delta.len() + 1 + 8 + 4);
        assert_eq!(
            split_key(&key, delta.len()),
            Some((&delta[..], "stub-384", 7))
        );
        assert!(key.starts_with(&delta));
    }

    #[test]
    fn a_payload_decodes_back() {
        let payload = encode_payload(3, 40, &[0.5, -1.0, 2.0], ENCODING_F32);
        assert_eq!(payload.len(), PAYLOAD_HEAD + 12);
        let passage = decode_payload(&payload).expect("decodes");
        assert_eq!((passage.start, passage.end), (3, 40));
        assert_eq!(passage.vector, vec![0.5, -1.0, 2.0]);
        assert!(decode_payload(&payload[..payload.len() - 1]).is_none());
        let half = decode_payload(&encode_payload(0, 1, &[0.5, -1.0, 0.1], ENCODING_F16))
            .expect("decodes");
        assert!((half.vector[2] - 0.1).abs() < 1e-4, "{:?}", half.vector);
        let byte =
            decode_payload(&encode_payload(0, 1, &[0.5, -1.0, 0.1], ENCODING_I8)).expect("decodes");
        assert!((byte.vector[0] - 0.5).abs() < 0.01, "{:?}", byte.vector);
    }
}
