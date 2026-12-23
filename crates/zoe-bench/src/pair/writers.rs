//! The write load: clients that commit, each on objects of its own, so no
//! commit meets a conflict.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use zoe_client::Client;
use zoe_core::{Oid, Tid};

use super::fail;
use crate::load::Value;

/// The least objects of each client.
const OBJECTS: usize = 16;

/// The record of a blob object.
const BLOB_RECORD: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// What each client commits.
#[derive(Clone, Debug, PartialEq)]
pub struct Load {
    /// The clients, each with a connection of its own.
    pub clients: usize,
    /// The records of each transaction.
    pub records: usize,
    /// The size of the value in each record, in bytes.
    pub record_size: usize,
    /// The size of the blob of each record, in bytes. `None` stores no
    /// blob.
    pub blob_size: Option<usize>,
}

impl Load {
    /// Return a load without blobs.
    pub fn small(clients: usize, records: usize, record_size: usize) -> Load {
        Load {
            clients,
            records,
            record_size,
            blob_size: None,
        }
    }

    /// Return the objects that the load writes.
    pub fn objects(&self) -> usize {
        self.clients * self.own()
    }

    /// Return the objects of each client.
    fn own(&self) -> usize {
        self.records.max(OBJECTS)
    }
}

/// How long the clients write.
#[derive(Clone, Copy, Debug)]
pub enum Span {
    /// Each client makes this number of commits, and each one counts.
    Count(usize),
    /// Each client commits until `warmup` plus `time` ends. The commits
    /// that start in `warmup` do not count.
    Time {
        /// The time that does not count.
        warmup: Duration,
        /// The time that counts.
        time: Duration,
    },
}

/// What the clients wrote.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Written {
    /// The time of each commit that counts, in nanoseconds.
    pub times: Vec<u64>,
    /// The commits, those that do not count included.
    pub commits: u64,
    /// The longest of these commits.
    pub longest: Duration,
    /// The time from the first commit that can count to the end of the last
    /// one.
    pub elapsed: Duration,
}

/// One client and its objects.
struct Writer {
    client: Client,
    /// The objects and their serials.
    own: Vec<(Oid, Tid)>,
    next: usize,
    value: Value,
    records: usize,
    blob: Option<Value>,
}

/// The clients of a load.
pub struct Writers(Vec<Writer>);

impl Writers {
    /// Connect the clients of `load` to the server at `addr`. They share
    /// out `oids`.
    pub async fn connect(addr: SocketAddr, load: &Load, oids: &[Oid]) -> Result<Writers, String> {
        assert!(oids.len() >= load.objects(), "too few objects");
        let mut writers = Vec::with_capacity(load.clients);
        for (index, oids) in oids.chunks(load.own()).take(load.clients).enumerate() {
            let client = Client::connect(addr, "1").await.map_err(fail)?;
            let mut own = Vec::with_capacity(oids.len());
            for &oid in oids {
                let (_, serial) = client.load(oid).await.map_err(fail)?;
                own.push((oid, serial));
            }
            let index = index as u64;
            writers.push(Writer {
                client,
                own,
                next: 0,
                value: Value::new(index, load.record_size),
                records: load.records,
                blob: load.blob_size.map(|size| Value::new(index, size)),
            });
        }
        Ok(Writers(writers))
    }

    /// Commit for `span`.
    pub async fn write(&mut self, span: Span) -> Result<Written, String> {
        let start = Instant::now();
        let (counts_from, end, count) = match span {
            Span::Count(count) => (start, None, count),
            Span::Time { warmup, time } => {
                let from = start + warmup;
                (from, Some(from + time), usize::MAX)
            }
        };
        let tasks: Vec<_> = std::mem::take(&mut self.0)
            .into_iter()
            .map(|mut writer| {
                tokio::spawn(async move {
                    let mut written = Written::default();
                    for _ in 0..count {
                        let start = Instant::now();
                        if end.is_some_and(|end| start >= end) {
                            break;
                        }
                        let time = writer.commit().await?;
                        written.commits += 1;
                        written.longest = written.longest.max(time);
                        if start >= counts_from {
                            let time = u64::try_from(time.as_nanos()).unwrap_or(u64::MAX);
                            written.times.push(time);
                        }
                    }
                    Ok::<_, String>((written, writer))
                })
            })
            .collect();
        let mut all = Written::default();
        let mut failure = None;
        for task in tasks {
            match task.await.expect("a writer panicked") {
                Ok((written, writer)) => {
                    all.commits += written.commits;
                    all.longest = all.longest.max(written.longest);
                    all.times.extend(written.times);
                    self.0.push(writer);
                }
                Err(error) => failure = failure.or(Some(error)),
            }
        }
        all.elapsed = Instant::now().saturating_duration_since(counts_from);
        match failure {
            Some(error) => Err(error),
            None => Ok(all),
        }
    }

    /// Close the connections.
    pub async fn close(self) {
        for writer in self.0 {
            writer.client.close().await;
        }
    }
}

impl Writer {
    /// Commit one transaction. Return the time from its begin to the reply
    /// of its finish.
    async fn commit(&mut self) -> Result<Duration, String> {
        let at: Vec<usize> = (0..self.records)
            .map(|n| (self.next + n) % self.own.len())
            .collect();
        self.next = (self.next + self.records) % self.own.len();
        let data: Vec<_> = at
            .iter()
            .map(|_| match &mut self.blob {
                None => (self.value.next_record(), None),
                Some(blob) => (BLOB_RECORD.to_vec(), Some(blob.next_bytes())),
            })
            .collect();
        let start = Instant::now();
        let mut txn = self
            .client
            .begin(b"zoe-bench", b"pair", b"")
            .await
            .map_err(fail)?;
        for (&at, (record, blob)) in at.iter().zip(&data) {
            let (oid, serial) = self.own[at];
            match blob {
                None => txn.store(oid, serial, record).await,
                Some(blob) => txn.store_blob(oid, serial, record, blob).await,
            }
            .map_err(fail)?;
        }
        txn.vote().await.map_err(fail)?;
        let tid = txn.finish().await.map_err(fail)?;
        let time = start.elapsed();
        for at in at {
            self.own[at].1 = tid;
        }
        Ok(time)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_client_has_objects_for_a_whole_transaction() {
        assert_eq!(Load::small(4, 1, 10).objects(), 4 * OBJECTS);
        assert_eq!(Load::small(4, 100, 10).objects(), 400);
    }
}
