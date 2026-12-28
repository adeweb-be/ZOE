//! The row `stored_bytes` of `meta`: the count of the bytes of the rows of
//! a store, so that an open does not count them again (ADR 0075, section
//! "The count of the stored bytes"). This module is a red zone.
//!
//! The value is three numbers of 8 bytes, big-endian, as in the other rows
//! of `meta`:
//!
//! | Number | Value |
//! | --- | --- |
//! | bytes | the bytes of the rows of the tables and of their blob files, this row included |
//! | rows | the rows of the tables, this row included |
//! | last tid | the row `last_tid` of `meta` |
//!
//! Each write of the tables writes the row, in the same transaction. The
//! commits that only the log holds are not in it.
//!
//! The row is optional, so it has no format name of its own. A build that
//! does not know it leaves it as it is when it writes to the store. So the
//! row counts only when its last tid and its rows are those of the tables.
//! A store whose row does not count, or that has none, counts its rows
//! once and then writes the row.

use crate::types::Tid;

/// The `meta` row of the count.
pub(crate) const STORED_BYTES: &str = "stored_bytes";

/// The length of the value.
pub(crate) const LEN: usize = 24;

/// The value of the row `stored_bytes`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StoredBytes {
    /// The bytes of the rows and of their blob files.
    pub(crate) bytes: u64,
    /// The number of rows of the tables.
    pub(crate) rows: u64,
    /// The last tid of the tables.
    pub(crate) last_tid: Tid,
}

impl StoredBytes {
    /// Return the bytes of the row.
    pub(crate) fn encode(&self) -> [u8; LEN] {
        let mut value = [0; LEN];
        value[..8].copy_from_slice(&self.bytes.to_be_bytes());
        value[8..16].copy_from_slice(&self.rows.to_be_bytes());
        value[16..].copy_from_slice(&self.last_tid.0.to_be_bytes());
        value
    }

    /// Decode the bytes of the row. Another length gives `None`.
    pub(crate) fn decode(value: &[u8]) -> Option<Self> {
        let value: &[u8; LEN] = value.try_into().ok()?;
        let number = |at: usize| super::decode_u64(&value[at..at + 8]);
        Some(Self {
            bytes: number(0)?,
            rows: number(8)?,
            last_tid: Tid(number(16)?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_row_is_three_big_endian_numbers() {
        let row = StoredBytes {
            bytes: 0x0102,
            rows: 3,
            last_tid: Tid(0x0405),
        };
        let mut value = [0; LEN];
        (value[6], value[7], value[15]) = (1, 2, 3);
        (value[22], value[23]) = (4, 5);
        assert_eq!(row.encode(), value);
        assert_eq!(StoredBytes::decode(&value), Some(row));
        assert_eq!(StoredBytes::decode(&value[..LEN - 1]), None);
        assert_eq!(StoredBytes::decode(&[]), None);
    }
}
