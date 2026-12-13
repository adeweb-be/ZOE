//! Reciprocal rank fusion of the hits of the text clause and of the
//! vector clause.
//!
//! The rank of a rid in a list counts from 1. Its fused score is the sum,
//! over the lists that hold it, of `1 / (c + rank)`. A list gives at most
//! `depth` rids. The fused order is the score descending, then the rid
//! descending, as the text clause orders its ties.

/// The settings of a fusion.
#[derive(Clone, Copy, Debug)]
pub struct Rrf {
    /// The constant `c`.
    pub c: f64,
    /// The most rids that each list gives.
    pub depth: usize,
}

impl Default for Rrf {
    fn default() -> Self {
        Self {
            c: 60.0,
            depth: 100,
        }
    }
}

/// The scale of a fused score in the integer score of a reply.
pub const SCALE: f64 = 1e9;

/// Fuse `lists`, each best first. Return each rid with its fused score.
pub fn fuse(lists: &[&[i32]], rrf: Rrf) -> Vec<(i32, f64)> {
    let mut scores: std::collections::HashMap<i32, f64> = std::collections::HashMap::new();
    for list in lists {
        for (i, rid) in list.iter().take(rrf.depth).enumerate() {
            *scores.entry(*rid).or_default() += 1.0 / (rrf.c + (i + 1) as f64);
        }
    }
    let mut out: Vec<(i32, f64)> = scores.into_iter().collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then(b.0.cmp(&a.0)));
    out
}

/// The integer score of a fused score in a reply.
pub fn integer(score: f64) -> i32 {
    (score * SCALE)
        .round()
        .clamp(f64::from(i32::MIN), f64::from(i32::MAX)) as i32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rid_of_both_lists_leads() {
        let text = [1, 2, 3];
        let vector = [3, 4, 1];
        let fused = fuse(&[&text, &vector], Rrf::default());
        let order: Vec<i32> = fused.iter().map(|f| f.0).collect();
        // 1: 1/61 + 1/63; 3: 1/63 + 1/61. A tie: the greater rid first.
        assert_eq!(order, vec![3, 1, 4, 2]);
    }

    #[test]
    fn the_depth_cuts_each_list() {
        let text = [1, 2, 3];
        let fused = fuse(&[&text], Rrf { c: 60.0, depth: 2 });
        assert_eq!(fused.len(), 2);
    }
}
