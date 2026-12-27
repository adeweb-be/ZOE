//! The heads of a msgpack bin, array and map, and the length of a value,
//! read and written without a decoder. The server writes the head of the
//! bin of a record, so the bytes of the record go to the socket without a
//! copy. The client reads the head of a long reply, so the bytes of its bin
//! go from the socket into a buffer of their own. The rows of a catalog
//! reply go from the mirror to the reader of a row as their bytes.

/// Write the head of a bin of `len` bytes to `out`: bin 8, bin 16 or bin
/// 32, the shortest that holds `len`, as rmpv writes it.
pub fn write_bin_head(out: &mut Vec<u8>, len: u32) {
    if let Ok(len) = u8::try_from(len) {
        out.extend_from_slice(&[0xc4, len]);
    } else if let Ok(len) = u16::try_from(len) {
        out.push(0xc5);
        out.extend_from_slice(&len.to_be_bytes());
    } else {
        out.push(0xc6);
        out.extend_from_slice(&len.to_be_bytes());
    }
}

/// Read the head of a msgpack array at the start of `bytes`, and move
/// `bytes` past it. Return its number of items. Return `None` for another
/// value, and for a head that `bytes` cuts.
pub fn array_len(bytes: &mut &[u8]) -> Option<usize> {
    let (&marker, rest) = bytes.split_first()?;
    let (len, size) = match marker {
        0x90..=0x9f => (usize::from(marker & 0x0f), 0),
        0xdc => (big_endian(rest, 2)?, 2),
        0xdd => (big_endian(rest, 4)?, 4),
        _ => return None,
    };
    *bytes = &rest[size..];
    Some(len)
}

/// Read the head of a msgpack map at the start of `bytes`, and move
/// `bytes` past it. Return its number of pairs. Return `None` for another
/// value, and for a head that `bytes` cuts.
pub fn map_len(bytes: &mut &[u8]) -> Option<usize> {
    let (&marker, rest) = bytes.split_first()?;
    let (len, size) = match marker {
        0x80..=0x8f => (usize::from(marker & 0x0f), 0),
        0xde => (big_endian(rest, 2)?, 2),
        0xdf => (big_endian(rest, 4)?, 4),
        _ => return None,
    };
    *bytes = &rest[size..];
    Some(len)
}

/// Return the number of bytes of the msgpack value at the start of `bytes`.
/// Return `None` when `bytes` cuts the value, and for the marker that
/// msgpack does not use. The scan makes no value and does not recurse.
pub fn value_len(bytes: &[u8]) -> Option<usize> {
    let mut at = 0usize;
    // The values that the scan must still read.
    let mut pending = 1usize;
    while pending > 0 {
        let rest = bytes.get(at..)?;
        let (&marker, rest) = rest.split_first()?;
        // The bytes after the marker, and the values that it announces.
        let (skip, values) = match marker {
            0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => (0, 0),
            0x80..=0x8f => (0, 2 * usize::from(marker & 0x0f)),
            0x90..=0x9f => (0, usize::from(marker & 0x0f)),
            0xa0..=0xbf => (usize::from(marker & 0x1f), 0),
            0xc1 => return None,
            0xc4 | 0xd9 => (1 + big_endian(rest, 1)?, 0),
            0xc5 | 0xda => (2 + big_endian(rest, 2)?, 0),
            0xc6 | 0xdb => (4 + big_endian(rest, 4)?, 0),
            0xc7 => (2 + big_endian(rest, 1)?, 0),
            0xc8 => (3 + big_endian(rest, 2)?, 0),
            0xc9 => (5 + big_endian(rest, 4)?, 0),
            0xcc | 0xd0 => (1, 0),
            0xcd | 0xd1 | 0xd4 => (2, 0),
            0xd5 => (3, 0),
            0xca | 0xce | 0xd2 => (4, 0),
            0xd6 => (5, 0),
            0xcb | 0xcf | 0xd3 => (8, 0),
            0xd7 => (9, 0),
            0xd8 => (17, 0),
            0xdc => (2, big_endian(rest, 2)?),
            0xdd => (4, big_endian(rest, 4)?),
            0xde => (2, 2 * big_endian(rest, 2)?),
            0xdf => (4, 2 * big_endian(rest, 4)?),
        };
        at += 1 + skip;
        pending = pending - 1 + values;
    }
    (at <= bytes.len()).then_some(at)
}

/// Read the head of a msgpack bin at the start of `bytes`, and move
/// `bytes` past it. Return its number of bytes. Return `None` for another
/// value, and for a head that `bytes` cuts.
pub fn bin_len(bytes: &mut &[u8]) -> Option<usize> {
    let (&marker, rest) = bytes.split_first()?;
    let size = match marker {
        0xc4 => 1,
        0xc5 => 2,
        0xc6 => 4,
        _ => return None,
    };
    let len = big_endian(rest, size)?;
    *bytes = &rest[size..];
    Some(len)
}

/// Return the big-endian number in the first `size` bytes of `bytes`, or
/// `None` when `bytes` is shorter. `size` is at most 8.
pub fn big_endian(bytes: &[u8], size: usize) -> Option<usize> {
    let bytes = bytes.get(..size)?;
    Some(bytes.iter().fold(0, |n, &byte| n << 8 | usize::from(byte)))
}

#[cfg(test)]
mod tests {
    use rmpv::Value;

    use super::*;

    #[test]
    fn a_bin_head_takes_the_shortest_form() {
        for (len, head) in [
            (0, vec![0xc4, 0]),
            (255, vec![0xc4, 255]),
            (256, vec![0xc5, 1, 0]),
            (65_535, vec![0xc5, 255, 255]),
            (65_536, vec![0xc6, 0, 1, 0, 0]),
        ] {
            let mut out = Vec::new();
            write_bin_head(&mut out, len);
            assert_eq!(out, head, "{len}");
            let mut bytes = out.as_slice();
            assert_eq!(bin_len(&mut bytes), Some(len as usize));
            assert!(bytes.is_empty());
        }
    }

    #[test]
    fn the_heads_read_and_move_past_their_bytes() {
        let mut bytes: &[u8] = &[0x93, 0xdc, 0, 20, 0xdd, 0, 1, 0, 0, 0xc0];
        assert_eq!(array_len(&mut bytes), Some(3));
        assert_eq!(array_len(&mut bytes), Some(20));
        assert_eq!(array_len(&mut bytes), Some(65_536));
        assert_eq!(array_len(&mut bytes), None);
        assert_eq!(bytes, [0xc0]);
        // A cut head reads nothing and moves nothing.
        let mut cut: &[u8] = &[0xc5, 1];
        assert_eq!(bin_len(&mut cut), None);
        assert_eq!(cut, [0xc5, 1]);
        assert_eq!(big_endian(&[1, 2, 3], 4), None);
        assert_eq!(big_endian(&[1, 2, 3], 2), Some(0x0102));
    }

    #[test]
    fn a_map_head_reads_and_moves_past_its_bytes() {
        let mut bytes: &[u8] = &[0x83, 0xde, 0, 20, 0xdf, 0, 1, 0, 0, 0x90];
        assert_eq!(map_len(&mut bytes), Some(3));
        assert_eq!(map_len(&mut bytes), Some(20));
        assert_eq!(map_len(&mut bytes), Some(65_536));
        assert_eq!(map_len(&mut bytes), None);
        assert_eq!(bytes, [0x90]);
    }

    #[test]
    fn the_length_of_a_value_ends_at_its_last_byte() {
        let values = [
            Value::Nil,
            Value::Boolean(true),
            Value::from(7),
            Value::from(-7),
            Value::from(200),
            Value::from(-200),
            Value::from(40_000),
            Value::from(-40_000),
            Value::from(3_000_000_000u32),
            Value::from(-3_000_000_000i64),
            Value::from(u64::MAX),
            Value::F32(1.5),
            Value::F64(1.5),
            Value::from("a"),
            Value::from("a".repeat(40)),
            Value::from("a".repeat(300)),
            Value::from("a".repeat(70_000)),
            Value::Binary(vec![1; 40]),
            Value::Binary(vec![1; 300]),
            Value::Binary(vec![1; 70_000]),
            Value::Array(vec![Value::from(1); 20]),
            Value::Array(vec![Value::from("ab"); 70_000]),
            Value::Map(vec![(Value::from(1), Value::from("a")); 3]),
            Value::Map(vec![(Value::from(1), Value::from("a")); 20]),
            Value::Map(vec![(Value::from(1), Value::from("a")); 70_000]),
        ];
        let exts = [0, 1, 2, 3, 4, 8, 16, 17, 300, 70_000];
        let exts = exts.map(|n| Value::Ext(2, vec![9; n]));
        let nested = Value::Array(values.iter().chain(&exts).cloned().collect());
        for value in values.iter().chain(&exts).chain([&nested]) {
            let mut bytes = Vec::new();
            rmpv::encode::write_value(&mut bytes, value).unwrap();
            let len = bytes.len();
            assert_eq!(value_len(&bytes[..len - 1]), None, "a cut value");
            // The bytes after the value do not count.
            bytes.push(0x05);
            assert_eq!(value_len(&bytes), Some(len));
        }
        assert_eq!(value_len(&[]), None);
        assert_eq!(value_len(&[0xc1]), None);
        // An array that announces more values than there are bytes.
        assert_eq!(value_len(&[0xdd, 0xff, 0xff, 0xff, 0xff, 0x01]), None);
    }
}
