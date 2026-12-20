//! The live text of one rid at a snapshot and the vectors of its delta
//! (ADR 0071, section 5), and the exact score of its passages against a
//! query vector (ADR 0073, sections 2 and 6).
//!
//! The holder reads a replaced rid with them. The vector clause of a plan
//! reads them for the passages of a rid that the vector side did not give,
//! and for the vector of a seed.

use zoe_core::{Oid, Store, Tid};

use super::{Hit, PassageHit, normalize};
use crate::builtin::simd::dot;

/// The live text of a rid at a snapshot.
#[derive(Clone, Debug, PartialEq)]
pub enum Live {
    /// No live text.
    None,
    /// A live text with no vectors of the model.
    Text {
        /// The tid of its delta.
        tid: u64,
        /// The text.
        text: String,
    },
    /// A live text with vectors of the model.
    Vectors {
        /// The tid of its delta.
        tid: u64,
        /// The text.
        text: String,
        /// For each passage in the order of its number: its byte offsets
        /// and its unit vector. A vector of length 0 has every component
        /// at 0.
        rows: Vec<(u32, u32, Vec<f32>)>,
    },
}

/// The live text of `rid` in the text index `index` of `catalog` before
/// the exclusive tid `before`, and the vectors of its delta for `model`.
pub fn read(
    store: &Store,
    catalog: u64,
    index: &str,
    model: &str,
    rid: i32,
    before: u64,
) -> zoe_core::Result<Live> {
    let oid = Oid(catalog);
    let Some((tid, live)) = store.text_delta_before(oid, index, rid, Tid(before))? else {
        return Ok(Live::None);
    };
    let found = store.vectors(oid, index, rid, tid, model)?;
    if found.is_empty() {
        return Ok(Live::Text {
            tid: tid.0,
            text: live.text,
        });
    }
    let mut rows = Vec::with_capacity(found.len());
    for row in found {
        let mut v = row.components.to_f32();
        if !normalize(&mut v) {
            v.iter_mut().for_each(|x| *x = 0.0);
        }
        rows.push((row.start, row.end, v));
    }
    Ok(Live::Vectors {
        tid: tid.0,
        text: live.text,
        rows,
    })
}

/// The hit of the text of `rid` at the delta `tid`, whose passages `rows`
/// score exactly against the unit vector `query`, with its best `keep`
/// passages. `None` when the text has no passage, or a vector of another
/// dimension than the query.
pub fn score(
    rid: i32,
    tid: u64,
    rows: &[(u32, u32, Vec<f32>)],
    query: &[f32],
    keep: usize,
) -> Option<Hit> {
    if rows.iter().any(|(_, _, v)| v.len() != query.len()) {
        return None;
    }
    let mut passages: Vec<PassageHit> = (0u32..)
        .zip(rows)
        .map(|(n, (start, end, v))| PassageHit {
            n,
            start: *start,
            end: *end,
            score: dot(query, v),
        })
        .collect();
    passages.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.n.cmp(&b.n)));
    let score = passages.first()?.score;
    passages.truncate(keep);
    Some(Hit {
        rid,
        tid,
        score,
        passages,
    })
}

/// The vector of a seed: the mean of the vectors of `rows`, made unit
/// length. `None` for no row, rows of several dimensions, or a mean of
/// length 0.
pub fn mean(rows: &[(u32, u32, Vec<f32>)]) -> Option<Vec<f32>> {
    let dimension = rows.first()?.2.len();
    if dimension == 0 || rows.iter().any(|(_, _, v)| v.len() != dimension) {
        return None;
    }
    let mut sum = vec![0f64; dimension];
    for (_, _, v) in rows {
        for (s, x) in sum.iter_mut().zip(v) {
            *s += f64::from(*x);
        }
    }
    let mut out: Vec<f32> = sum.iter().map(|s| (s / rows.len() as f64) as f32).collect();
    normalize(&mut out).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_mean_of_two_rows_is_unit_length() {
        let rows = vec![(0, 1, vec![1.0, 0.0]), (2, 3, vec![0.0, 1.0])];
        let v = mean(&rows).unwrap();
        assert!((v[0] - v[1]).abs() < 1e-6);
        assert!((v[0] * v[0] + v[1] * v[1] - 1.0).abs() < 1e-5);
        assert_eq!(mean(&[]), None);
        assert_eq!(
            mean(&[(0, 1, vec![1.0, 0.0]), (1, 2, vec![-1.0, 0.0])]),
            None
        );
    }

    #[test]
    fn a_score_orders_the_passages_and_keeps_the_best() {
        let rows = vec![
            (0, 4, vec![0.0, 1.0]),
            (5, 9, vec![1.0, 0.0]),
            (10, 14, vec![0.6, 0.8]),
        ];
        let hit = score(7, 3, &rows, &[1.0, 0.0], 2).unwrap();
        assert_eq!(hit.passages.len(), 2);
        assert_eq!(hit.passages[0].n, 1);
        assert_eq!(hit.passages[1].n, 2);
        assert!((hit.score - 1.0).abs() < 1e-6);
        assert!(score(7, 3, &rows, &[1.0], 2).is_none());
    }
}
