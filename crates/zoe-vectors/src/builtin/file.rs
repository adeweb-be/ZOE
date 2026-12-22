//! The file of an index of `builtin` (ADR 0073, section 4).
//!
//! The index of each catalog, text index and model lives in
//! `vectors/<oid>/` of the store directory, `<oid>` as 16 lowercase
//! hexadecimal digits, in one file named by the xxh3-64 hash of the text
//! index and the model. The file is a cache outside N13: the store keeps
//! the vectors, and a file that does not serve costs a load from the store.
//!
//! The file holds blocks, each followed by the xxh3-64 checksum of its
//! bytes, little-endian:
//!
//! 1. the head: the magic `ZOEVIDX1`, the dimension, the rows, the groups,
//!    the tid, the fingerprint, the pending keys, and whether a graph
//!    follows;
//! 2. the groups: for each, the rid, the tid of its delta, its first row,
//!    its rows and whether it is live;
//! 3. the offsets of each row;
//! 4. the matrix, float32;
//! 5. the pending keys;
//! 6. when the head says so, the graph: its fixed values, then its links.
//!
//! A block that fails its checksum before the graph refuses the file. A
//! graph that fails its checksum, or has other fixed values, leaves the
//! file without a graph.

use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use roaring::RoaringBitmap;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

use super::graph::{Graph, PARAMS};
use super::matrix::Matrix;
use super::{Group, RowInfo, State};

/// The first bytes of a file.
const MAGIC: &[u8; 8] = b"ZOEVIDX1";

/// The directory of the files in the store directory.
pub const DIRECTORY: &str = "vectors";

/// The name of the file of `index` and `model`: the xxh3-64 hash of the
/// length of the index id (1 byte), the index id, the length of the model
/// id (1 byte) and the model id, as 16 lowercase hexadecimal digits.
pub fn name(index: &str, model: &str) -> String {
    let mut bytes = Vec::with_capacity(index.len() + model.len() + 2);
    bytes.push(index.len().min(255) as u8);
    bytes.extend_from_slice(index.as_bytes());
    bytes.push(model.len().min(255) as u8);
    bytes.extend_from_slice(model.as_bytes());
    format!("{:016x}", xxh3_64(&bytes))
}

/// The folder of the files of `catalog` in the store directory `dir`.
pub fn folder(dir: &Path, catalog: u64) -> PathBuf {
    dir.join(DIRECTORY).join(format!("{catalog:016x}"))
}

/// The path of the file of `index` and `model` of `catalog` in the store
/// directory `dir`.
pub fn path(dir: &Path, catalog: u64, index: &str, model: &str) -> PathBuf {
    folder(dir, catalog).join(name(index, model))
}

/// The head of a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    /// The dimension of the vectors.
    pub dim: usize,
    /// The rows of the matrix.
    pub rows: usize,
    /// The groups.
    pub groups: usize,
    /// The tid up to which the index holds the live texts.
    pub tid: u64,
    /// The fingerprint of the policy and of the provider of its vectors.
    pub fingerprint: u64,
    /// The pending keys.
    pub pending: usize,
    /// Whether a graph follows.
    pub graph: bool,
}

/// Why a file does not serve.
#[derive(Debug)]
pub enum Refused {
    /// There is no file.
    Missing,
    /// The file does not read, fails a checksum before its graph, or does
    /// not hold an index: the reason.
    Damaged(String),
    /// The head refused it: the reason.
    Stale(String),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refused::Missing => write!(f, "no file"),
            Refused::Damaged(why) => write!(f, "a damaged file: {why}"),
            Refused::Stale(why) => write!(f, "a stale file: {why}"),
        }
    }
}

/// What a file gives.
pub(crate) struct Loaded {
    pub(crate) state: State,
    pub(crate) pending: RoaringBitmap,
    /// Why the graph did not load, when the head says that a graph follows.
    pub(crate) graph_refused: Option<String>,
}

/// Write the index `state` with its pending keys `pending` to `path`: to a
/// temporary file beside it, then a rename.
pub(crate) fn save(path: &Path, state: &State, pending: &RoaringBitmap) -> io::Result<()> {
    let Some(folder) = path.parent() else {
        return Err(io::Error::other("the path of an index has no folder"));
    };
    fs::create_dir_all(folder)?;
    let temporary = path.with_extension("tmp");
    {
        let mut out = Blocks::new(BufWriter::new(File::create(&temporary)?));
        let (tid, fingerprint) = state.state.unwrap_or((0, 0));
        let mut head = Vec::with_capacity(64);
        head.extend_from_slice(MAGIC);
        put32(&mut head, state.matrix.dim() as u32);
        put64(&mut head, state.rows.len() as u64);
        put64(&mut head, state.groups.len() as u64);
        put64(&mut head, tid);
        put64(&mut head, fingerprint);
        put64(&mut head, pending.len());
        head.push(u8::from(state.graph.is_some()));
        out.block(&head)?;
        let mut groups = Vec::with_capacity(state.groups.len() * 21);
        for group in &state.groups {
            groups.extend_from_slice(&group.rid.to_le_bytes());
            put64(&mut groups, group.tid);
            put32(&mut groups, group.first);
            put32(&mut groups, group.count);
            groups.push(u8::from(group.live));
        }
        out.block(&groups)?;
        let mut rows = Vec::with_capacity(state.rows.len() * 8);
        for row in &state.rows {
            put32(&mut rows, row.start);
            put32(&mut rows, row.end);
        }
        out.block(&rows)?;
        let mut buffer = Vec::with_capacity(state.matrix.dim() * 4);
        for i in 0..state.matrix.len() {
            buffer.clear();
            for v in state.matrix.row(i) {
                buffer.extend_from_slice(&v.to_le_bytes());
            }
            out.part(&buffer)?;
        }
        out.end()?;
        let mut keys = Vec::with_capacity(pending.len() as usize * 4);
        for key in pending {
            put32(&mut keys, key);
        }
        out.block(&keys)?;
        if let Some(graph) = &state.graph {
            let mut bytes = Vec::new();
            put32(&mut bytes, PARAMS.m as u32);
            put32(&mut bytes, PARAMS.m0 as u32);
            put32(&mut bytes, PARAMS.ef_construction as u32);
            put64(&mut bytes, PARAMS.seed);
            graph.encode(&mut bytes);
            out.sized_block(&bytes)?;
        }
        let written = out.finish()?;
        written
            .into_inner()
            .map_err(|e| e.into_error())?
            .sync_all()?;
    }
    fs::rename(&temporary, path)
}

/// Read the file at `path`. `accept` checks its head first: a head that it
/// refuses gives `Stale`, and the rest of the file is not read.
pub(crate) fn load(
    path: &Path,
    accept: impl FnOnce(&Head) -> Result<(), String>,
) -> Result<Loaded, Refused> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(Refused::Missing),
        Err(e) => return Err(Refused::Damaged(format!("it does not open: {e}"))),
    };
    let mut input = Input {
        reader: BufReader::new(file),
        hasher: Xxh3::new(),
    };
    let damaged = |why: &str| Refused::Damaged(why.to_owned());
    let head_bytes = input
        .read(8 + 4 + 8 * 5 + 1)
        .map_err(|_| damaged("no head"))?;
    input
        .check()
        .map_err(|_| damaged("the head fails its checksum"))?;
    if &head_bytes[..8] != MAGIC {
        return Err(damaged("not a file of an index"));
    }
    let mut at = 8;
    let head = Head {
        dim: take32(&head_bytes, &mut at) as usize,
        rows: take64(&head_bytes, &mut at) as usize,
        groups: take64(&head_bytes, &mut at) as usize,
        tid: take64(&head_bytes, &mut at),
        fingerprint: take64(&head_bytes, &mut at),
        pending: take64(&head_bytes, &mut at) as usize,
        graph: head_bytes[at] != 0,
    };
    if head.dim == 0 && head.rows > 0 {
        return Err(damaged("rows of no dimension"));
    }
    accept(&head).map_err(Refused::Stale)?;
    let group_bytes = input
        .read(
            head.groups
                .checked_mul(21)
                .ok_or_else(|| damaged("too many groups"))?,
        )
        .map_err(|_| damaged("the groups are short"))?;
    input
        .check()
        .map_err(|_| damaged("the groups fail their checksum"))?;
    let mut groups = Vec::with_capacity(head.groups);
    let mut at = 0;
    let mut next = 0u64;
    for _ in 0..head.groups {
        let rid = i32::from_le_bytes(group_bytes[at..at + 4].try_into().expect("4 bytes"));
        at += 4;
        let tid = take64(&group_bytes, &mut at);
        let first = take32(&group_bytes, &mut at);
        let count = take32(&group_bytes, &mut at);
        let live = group_bytes[at] != 0;
        at += 1;
        if u64::from(first) != next || count == 0 {
            return Err(damaged("the groups do not tile the rows"));
        }
        next += u64::from(count);
        groups.push(Group {
            rid,
            tid,
            first,
            count,
            live,
        });
    }
    if next != head.rows as u64 {
        return Err(damaged("the groups do not tile the rows"));
    }
    let row_bytes = input
        .read(
            head.rows
                .checked_mul(8)
                .ok_or_else(|| damaged("too many rows"))?,
        )
        .map_err(|_| damaged("the offsets are short"))?;
    input
        .check()
        .map_err(|_| damaged("the offsets fail their checksum"))?;
    let mut rows = Vec::with_capacity(head.rows);
    let mut at = 0;
    for (place, group) in groups.iter().enumerate() {
        for _ in 0..group.count {
            let start = take32(&row_bytes, &mut at);
            let end = take32(&row_bytes, &mut at);
            rows.push(RowInfo {
                group: place as u32,
                start,
                end,
            });
        }
    }
    let mut matrix = Matrix::new(head.dim);
    let mut row = vec![0f32; head.dim];
    for _ in 0..head.rows {
        let bytes = input
            .read(head.dim * 4)
            .map_err(|_| damaged("the matrix is short"))?;
        for (v, b) in row.iter_mut().zip(bytes.as_chunks::<4>().0) {
            *v = f32::from_le_bytes(*b);
        }
        if row.iter().any(|v| !v.is_finite()) {
            return Err(damaged("the matrix holds a value that is not finite"));
        }
        matrix.push(&row);
    }
    input
        .check()
        .map_err(|_| damaged("the matrix fails its checksum"))?;
    let key_bytes = input
        .read(
            head.pending
                .checked_mul(4)
                .ok_or_else(|| damaged("too many keys"))?,
        )
        .map_err(|_| damaged("the pending keys are short"))?;
    input
        .check()
        .map_err(|_| damaged("the pending keys fail their checksum"))?;
    let pending: RoaringBitmap = key_bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| u32::from_le_bytes(*b))
        .collect();
    let mut state = State {
        matrix,
        rows,
        groups,
        state: Some((head.tid, head.fingerprint)),
        ..State::default()
    };
    for (place, group) in state.groups.iter().enumerate() {
        if group.live {
            if state.by_rid.insert(group.rid, place as u32).is_some() {
                return Err(damaged("two live groups of one rid"));
            }
        } else {
            state.dead += group.count as usize;
        }
    }
    let mut graph_refused = None;
    if head.graph {
        match read_graph(&mut input, head.rows) {
            Ok(graph) => state.graph = Some(Arc::new(graph)),
            Err(why) => graph_refused = Some(why),
        }
    }
    Ok(Loaded {
        state,
        pending,
        graph_refused,
    })
}

/// Read the graph block of a file over `rows` rows.
fn read_graph<R: Read>(input: &mut Input<R>, rows: usize) -> Result<Graph, String> {
    let sized = input.read(8).map_err(|_| "the graph is short".to_owned())?;
    let len = u64::from_le_bytes(sized[..8].try_into().expect("8 bytes"));
    let len = usize::try_from(len).map_err(|_| "the graph is too long".to_owned())?;
    let bytes = input
        .read(len)
        .map_err(|_| "the graph is short".to_owned())?;
    input
        .check()
        .map_err(|_| "the graph fails its checksum".to_owned())?;
    if bytes.len() < 20 {
        return Err("the graph is short".to_owned());
    }
    let mut at = 0;
    let m = take32(&bytes, &mut at) as usize;
    let m0 = take32(&bytes, &mut at) as usize;
    let ef = take32(&bytes, &mut at) as usize;
    let seed = take64(&bytes, &mut at);
    if m != PARAMS.m || m0 != PARAMS.m0 || ef != PARAMS.ef_construction || seed != PARAMS.seed {
        return Err("the graph has other fixed values".to_owned());
    }
    Graph::decode(&bytes[at..], rows).ok_or_else(|| "the graph does not decode".to_owned())
}

fn put32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn take32(bytes: &[u8], at: &mut usize) -> u32 {
    let v = u32::from_le_bytes(bytes[*at..*at + 4].try_into().expect("4 bytes"));
    *at += 4;
    v
}

fn take64(bytes: &[u8], at: &mut usize) -> u64 {
    let v = u64::from_le_bytes(bytes[*at..*at + 8].try_into().expect("8 bytes"));
    *at += 8;
    v
}

/// A writer of blocks, each followed by its checksum.
struct Blocks<W: Write> {
    out: W,
    hasher: Xxh3,
}

impl<W: Write> Blocks<W> {
    fn new(out: W) -> Self {
        Blocks {
            out,
            hasher: Xxh3::new(),
        }
    }

    /// Write `bytes` as a part of the block that runs.
    fn part(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.hasher.update(bytes);
        self.out.write_all(bytes)
    }

    /// End the block that runs with its checksum.
    fn end(&mut self) -> io::Result<()> {
        let sum = self.hasher.digest();
        self.hasher = Xxh3::new();
        self.out.write_all(&sum.to_le_bytes())
    }

    /// Write `bytes` as one block.
    fn block(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.part(bytes)?;
        self.end()
    }

    /// Write `bytes` as one block, after their length.
    fn sized_block(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.part(&(bytes.len() as u64).to_le_bytes())?;
        self.block(bytes)
    }

    fn finish(mut self) -> io::Result<W> {
        self.out.flush()?;
        Ok(self.out)
    }
}

/// A reader of blocks, which checks the checksum of each.
struct Input<R: Read> {
    reader: R,
    hasher: Xxh3,
}

impl<R: Read> Input<R> {
    /// Read `len` bytes of the block that runs.
    fn read(&mut self, len: usize) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        (&mut self.reader)
            .take(len as u64)
            .read_to_end(&mut bytes)?;
        if bytes.len() != len {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        self.hasher.update(&bytes);
        Ok(bytes)
    }

    /// Read the checksum of the block that ends, and check it.
    fn check(&mut self) -> io::Result<()> {
        let mut sum = [0u8; 8];
        self.reader.read_exact(&mut sum)?;
        let want = self.hasher.digest();
        self.hasher = Xxh3::new();
        if u64::from_le_bytes(sum) != want {
            return Err(io::Error::from(io::ErrorKind::InvalidData));
        }
        Ok(())
    }
}
