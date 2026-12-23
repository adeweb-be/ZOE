//! The scratch of a backup from a stream: entries of a dump, and the bytes
//! of their blobs, in two files without a name.
//!
//! A dump starts with its last tid and its state, and a stream gives them
//! after the transactions. A blob comes in a stream before its record, and
//! in a dump after it. So the entries wait in one file and the blobs in
//! another one, and `Scratch::copy_into` joins them. Each file is written
//! once and read once, from its start to its end.
//!
//! The files lose their names as soon as they are open. So a backup that
//! stops leaves nothing, also after a kill. The scratch of a sealed dump is
//! sealed under the same wrapping key: no plain byte reaches a file.
//!
//! The file of the entries is a list of parts: a length in 4 bytes, then
//! that many bytes of entries. The length 0 stands for a blob: the size of
//! the blob follows in 8 bytes, and its bytes are the next ones of the
//! file of the blobs.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, ErrorKind, Read, Seek, Write};
use std::path::{Path, PathBuf};

use zoe_core::Tid;
use zoe_core::crypt::{SealedDumpReader, WrappingKey};

use super::backup::TEMP_SUFFIX;
use super::chain::dump_name;
use super::dump::{DumpWriter, Entries, Out};
use crate::Error;
use crate::fsutil::{CHUNK, io_error, sibling};

/// The two files of a scratch, while a backup writes them.
pub(super) struct Scratch {
    /// The backup directory, for the errors.
    dir: PathBuf,
    entries: Out,
    blobs: Out,
    /// The bytes of the next part of the entries.
    part: Vec<u8>,
}

impl Entries for Scratch {
    fn put(&mut self, bytes: &[u8]) -> Result<(), Error> {
        for bytes in bytes.chunks(CHUNK) {
            if self.part.len() + bytes.len() > CHUNK {
                self.end_part()?;
            }
            self.part.extend_from_slice(bytes);
        }
        Ok(())
    }

    fn path(&self) -> &Path {
        &self.dir
    }
}

impl Scratch {
    /// Return an empty scratch in the backup directory `dir`, sealed under
    /// `key` when there is one. `number` tells the scratches of one backup
    /// apart. The caller holds the lock of `dir`.
    pub(super) fn new(dir: &Path, number: u64, key: Option<&WrappingKey>) -> Result<Self, Error> {
        let file = |number| {
            let file = unnamed(dir, number)?;
            Out::new(file, key, Tid::ZERO, Tid::ZERO).map_err(|source| io_error(dir, source))
        };
        Ok(Self {
            dir: dir.to_owned(),
            entries: file(2 * number)?,
            blobs: file(2 * number + 1)?,
            part: Vec::with_capacity(CHUNK),
        })
    }

    /// Add `bytes` to the bytes of the blobs. A later entry takes them with
    /// `blob`, in the same order.
    pub(super) fn blob_bytes(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let written = self.blobs.write_all(bytes);
        written.map_err(|source| io_error(&self.dir, source))
    }

    /// Put the next `size` bytes of the blobs after the entries.
    pub(super) fn blob(&mut self, size: u64) -> Result<(), Error> {
        self.end_part()?;
        self.write(&0u32.to_be_bytes())?;
        self.write(&size.to_be_bytes())
    }

    fn end_part(&mut self) -> Result<(), Error> {
        if self.part.is_empty() {
            return Ok(());
        }
        // A part is at most `CHUNK` bytes long.
        let len = (self.part.len() as u32).to_be_bytes();
        let part = std::mem::take(&mut self.part);
        self.write(&len)?;
        self.write(&part)?;
        self.part = part;
        self.part.clear();
        Ok(())
    }

    fn write(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let written = self.entries.write_all(bytes);
        written.map_err(|source| io_error(&self.dir, source))
    }

    /// Write every entry with its blobs into `out`. `key` is the key of
    /// `new`.
    pub(super) fn copy_into(
        mut self,
        out: &mut DumpWriter<'_>,
        key: Option<&WrappingKey>,
    ) -> Result<(), Error> {
        self.end_part()?;
        let Self {
            dir,
            entries,
            blobs,
            mut part,
        } = self;
        let io = |source| io_error(&dir, source);
        let mut entries = reader(entries, key).map_err(io)?;
        let mut blobs = reader(blobs, key).map_err(io)?;
        loop {
            let mut len = [0; 4];
            match entries.read(&mut len[..1]) {
                Ok(0) => return Ok(()),
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(io(error)),
            }
            entries.read_exact(&mut len[1..]).map_err(io)?;
            let (mut left, from) = match u32::from_be_bytes(len) {
                0 => {
                    let mut size = [0; 8];
                    entries.read_exact(&mut size).map_err(io)?;
                    (u64::from_be_bytes(size), &mut blobs)
                }
                len => (u64::from(len), &mut entries),
            };
            while left > 0 {
                let n = usize::try_from(left).map_or(CHUNK, |left| left.min(CHUNK));
                part.resize(n, 0);
                from.read_exact(&mut part).map_err(io)?;
                out.put(&part)?;
                left -= n as u64;
            }
        }
    }
}

/// Create a file in `dir`, remove its name and return it. The name is the
/// one of a temporary dump file, so the next backup removes a file that a
/// kill left between the two steps.
fn unnamed(dir: &Path, number: u64) -> Result<File, Error> {
    let path = sibling(&dir.join(dump_name(Tid::ZERO, Tid(number))), TEMP_SUFFIX)?;
    let io = |source| io_error(&path, source);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(io)?;
    fs::remove_file(&path).map_err(io)?;
    Ok(file)
}

/// End the write of `out` and return the reader of its plain bytes.
fn reader(out: Out, key: Option<&WrappingKey>) -> io::Result<Box<dyn Read>> {
    let sealed = matches!(out, Out::Sealed(_));
    let mut file = out.finish()?;
    file.rewind()?;
    if !sealed {
        return Ok(Box::new(BufReader::with_capacity(CHUNK, file)));
    }
    let len = file.metadata()?.len();
    let reader = SealedDumpReader::open(file, len, key).map_err(io::Error::other)?;
    Ok(Box::new(reader))
}
