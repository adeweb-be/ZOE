//! The matrix of the vectors of an index: float32 rows of one dimension,
//! in chunks of `CHUNK` rows.
//!
//! A full chunk never changes. The last chunk takes the rows that an
//! upsert appends. A build of a graph in the background holds the chunks
//! of the rows that it indexes: an append to a chunk that a build holds
//! copies that chunk first, so the build reads rows that do not change.

use std::sync::Arc;

/// The rows of one chunk.
pub const CHUNK: usize = 1_024;

/// The rows of an index.
#[derive(Clone, Debug, Default)]
pub struct Matrix {
    dim: usize,
    rows: usize,
    chunks: Vec<Arc<Vec<f32>>>,
}

impl Matrix {
    /// An empty matrix of `dim` components.
    pub fn new(dim: usize) -> Matrix {
        Matrix {
            dim,
            rows: 0,
            chunks: Vec::new(),
        }
    }

    /// The dimension.
    pub fn dim(&self) -> usize {
        self.dim
    }

    /// The number of the rows.
    pub fn len(&self) -> usize {
        self.rows
    }

    /// Tell if the matrix has no row.
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Append the row `row`, of `dim` components.
    pub fn push(&mut self, row: &[f32]) {
        debug_assert_eq!(row.len(), self.dim);
        if self.rows.is_multiple_of(CHUNK) {
            self.chunks
                .push(Arc::new(Vec::with_capacity(CHUNK * self.dim)));
        }
        let last = self.chunks.last_mut().expect("a chunk");
        Arc::make_mut(last).extend_from_slice(row);
        self.rows += 1;
    }

    /// The row `i`.
    #[inline]
    pub fn row(&self, i: usize) -> &[f32] {
        let at = (i % CHUNK) * self.dim;
        &self.chunks[i / CHUNK][at..at + self.dim]
    }

    /// The rows as a graph reads them.
    pub fn rows(&self) -> Rows<'_> {
        Rows {
            chunks: &self.chunks,
            dim: self.dim,
            len: self.rows,
        }
    }

    /// The bytes of the components: 4 for each component of each row that
    /// the chunks can hold.
    pub fn bytes(&self) -> usize {
        self.chunks.len() * CHUNK * self.dim * 4
    }

    /// The bytes that `rows` rows of `dim` components take.
    pub fn bytes_of(rows: usize, dim: usize) -> usize {
        rows.div_ceil(CHUNK) * CHUNK * dim * 4
    }
}

/// The rows of a matrix, as a graph reads them.
#[derive(Clone, Copy)]
pub struct Rows<'a> {
    chunks: &'a [Arc<Vec<f32>>],
    dim: usize,
    len: usize,
}

impl Rows<'_> {
    /// The row `i`.
    #[inline]
    pub fn row(&self, i: u32) -> &[f32] {
        let i = i as usize;
        let at = (i % CHUNK) * self.dim;
        &self.chunks[i / CHUNK][at..at + self.dim]
    }

    /// The number of the rows.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Tell if there is no row.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The first `len` rows.
    pub fn first(self, len: usize) -> Self {
        Rows {
            len: len.min(self.len),
            ..self
        }
    }
}

/// The chunks of a matrix that a build holds while it reads them.
#[derive(Clone, Debug)]
pub struct Held {
    dim: usize,
    rows: usize,
    chunks: Vec<Arc<Vec<f32>>>,
}

impl Held {
    /// The first `rows` rows of `matrix`.
    pub fn of(matrix: &Matrix, rows: usize) -> Held {
        let rows = rows.min(matrix.rows);
        Held {
            dim: matrix.dim,
            rows,
            chunks: matrix.chunks[..rows.div_ceil(CHUNK)].to_vec(),
        }
    }

    /// The rows.
    pub fn rows(&self) -> Rows<'_> {
        Rows {
            chunks: &self.chunks,
            dim: self.dim,
            len: self.rows,
        }
    }

    /// The dimension.
    pub fn dim(&self) -> usize {
        self.dim
    }
}
