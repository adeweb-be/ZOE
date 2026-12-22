//! A backend outside the process (ADR 0073, section 5): an index that the
//! host of the holder makes, as `zoe serve` makes `qdrant`.
//!
//! The backend keeps its own state beside its vectors: the tid, the target
//! of the step that runs and the fingerprint of the index, the model and
//! the dimension of its vectors, and the rid and the tid of each text. The
//! holder reads them at the open (`External::open`), and steps the index as
//! it steps `builtin`. With each text, the backend keeps the labels of its
//! row: the `portal_type` and the tokens of `allowedRolesAndUsers`, which
//! it reads at the target of the step (`External::stepping`). A search
//! filters on them in the backend, then the holder checks each hit against
//! the prefilter. So a stale label costs recall, never a refused row.
//!
//! The host gives the tokens from its mirror (`TokensOf`), and the rows
//! whose tokens changed between two tids (`Relabelled`). After each pass,
//! the holder writes again the labels of these rows (`External::relabel`),
//! and of the rows whose tokens the mirror did not give at their write.

use std::sync::Arc;

use super::{Hints, Hit, IndexError, IndexId, Prefilter, VectorIndex, Want};
use crate::builtin::Way;

/// What a backend keeps of its index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    /// The tid up to which the index holds the live texts.
    pub tid: u64,
    /// The target of the last step that started: the index can hold some
    /// texts at this tid. Equal to `tid` after the step.
    pub target: u64,
    /// The fingerprint of the policy and of the provider of its vectors.
    pub fingerprint: u64,
    /// The model of its vectors.
    pub model: String,
    /// The dimension of its vectors.
    pub dimension: usize,
}

/// The labels of a row at a tid, which a backend filters on.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Labels {
    /// The `portal_type` of the row. `None` when the mirror does not give
    /// it.
    pub portal_type: Option<String>,
    /// The tokens of `allowedRolesAndUsers` of the row, as the mirror
    /// resolves them. `None` when the mirror does not give them.
    pub tokens: Option<Vec<String>>,
}

/// Gives the labels of a rid of a catalog at a tid: `(catalog, rid, tid)`.
pub type LabelsOf = Arc<dyn Fn(u64, i32, u64) -> Labels + Send + Sync>;

/// Gives the tokens of `allowedRolesAndUsers` of a rid of a catalog at a
/// tid, from the mirror of the catalog: `(catalog, rid, tid)`. An empty
/// list for a rid with no tokens. `None` when the mirror does not hold the
/// tid: the holder writes the labels of the rid again later.
pub type TokensOf = Arc<dyn Fn(u64, i32, u64) -> Option<Vec<String>> + Send + Sync>;

/// Gives the rids of a catalog whose resolved `allowedRolesAndUsers`
/// changed after a tid and up to another, from the mirror of the catalog:
/// `(catalog, after, last)`. Each rid at `last` when the mirror no longer
/// holds `after`. `None` when the mirror does not hold `last`: the holder
/// asks again from the same `after` later.
pub type Relabelled = Arc<dyn Fn(u64, u64, u64) -> Option<Vec<i32>> + Send + Sync>;

/// Makes the backend of an index, with the labels of its rows.
pub type Externals = Arc<dyn Fn(&IndexId, LabelsOf) -> Arc<dyn External> + Send + Sync>;

/// An index whose vectors live outside the process.
pub trait External: VectorIndex {
    /// Read what the backend keeps of the index: its head, and the rid and
    /// the tid of each text. `None` when the backend holds no index that
    /// is whole: none, or one that a rebuild did not end.
    fn open(&self) -> Result<Option<Head>, IndexError>;

    /// Record that a step to `target` starts. The upserts that follow read
    /// their labels at `target`, and an open after a crash in the step
    /// knows that some texts can be at `target`.
    fn stepping(&self, target: u64) -> Result<(), IndexError>;

    /// Write again the labels of each rid of `rids`, read at the target of
    /// the last step, with no change of a vector.
    fn relabel(&self, rids: &[i32]) -> Result<(), IndexError>;

    /// Search as `VectorIndex::search` does, and give the way that the
    /// search took.
    fn search_way(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        hints: &Hints<'_>,
    ) -> Result<(Vec<Hit>, Way), IndexError>;

    /// The rids that the index holds.
    fn rids(&self) -> Vec<i32>;

    /// The tid of the text delta of the vectors of `rid`, or `None` when
    /// the index does not hold the rid.
    fn tid_of(&self, rid: i32) -> Option<u64>;
}
