//! Where the tools read: a store folder, a running server, or a store that
//! the process holds open.
//!
//! A folder opens once, at the start, and stays open. A server connects
//! once at the start too, read-only. When its connection closes, the read
//! that finds it closed fails, and the next read connects again with the
//! same settings. So a stop of the server fails the reads until it runs
//! again, and the session goes on.
//!
//! An open store is a store of `zoe serve`, for its MCP listener. The
//! target holds only a weak reference to it, and each read holds the store
//! only while it runs. So a session keeps no store open between its calls,
//! and a read after the close fails with `Closed`. A read that runs at the
//! stop of the server holds its store until it ends: the stop waits for it
//! until its deadline (`Http::wait`).

use std::sync::{Arc, Mutex, PoisonError, Weak};

use zoe_core::{CurrentRecord, Oid, Store, Tid, ZoeError};
use zoe_loupe::{
    Commit, Commits, Folder, Growth, Revision, Server, Settings, Source, Transactions, note,
};

/// Where the tools read.
pub(crate) enum Target {
    /// A store folder, open for reads only.
    Folder(Box<Folder>),
    /// A running server, with a read-only connection.
    Server(Remote),
    /// A store that the process holds open.
    Open(Weak<Store>),
}

impl Target {
    /// Run `read` on the source. On a server, connect again first when the
    /// connection is closed. A connect that fails is the error of `read`.
    /// On an open store, a store that closed is the error `Closed`.
    pub(crate) fn read<T, E>(&self, read: impl FnOnce(&dyn Source) -> Result<T, E>) -> Result<T, E>
    where
        E: From<zoe_loupe::Error>,
    {
        match self {
            Target::Folder(folder) => read(&**folder),
            Target::Server(remote) => remote.read(read),
            Target::Open(store) => read(&Live(upgrade(store)?)),
        }
    }

    /// Run `check` on the store of a folder or on an open store. Return
    /// `None` for a server, which gives no files.
    pub(crate) fn with_store<T, E>(
        &self,
        check: impl FnOnce(&Store) -> Result<T, E>,
    ) -> Option<Result<T, E>>
    where
        E: From<zoe_loupe::Error>,
    {
        match self {
            Target::Folder(folder) => Some(check(folder.store())),
            Target::Server(_) => None,
            Target::Open(store) => Some(
                upgrade(store)
                    .map_err(E::from)
                    .and_then(|store| check(&store)),
            ),
        }
    }
}

/// Return the store of `store`, or `Closed` when it closed.
fn upgrade(store: &Weak<Store>) -> zoe_loupe::Result<Arc<Store>> {
    store
        .upgrade()
        .ok_or(zoe_loupe::Error::Store(ZoeError::Closed))
}

/// A running server and the settings of its connection.
pub(crate) struct Remote {
    /// The settings of each connect. They register read-only.
    settings: Settings,
    /// The open connection, or `None` after a connect that failed.
    server: Mutex<Option<Arc<Server>>>,
}

impl Remote {
    /// Connect to the server of `settings`, and register read-only.
    pub(crate) fn connect(settings: Settings) -> zoe_loupe::Result<Self> {
        let settings = Settings {
            read_only: true,
            ..settings
        };
        let server = Server::connect(&settings)?;
        Ok(Remote {
            settings,
            server: Mutex::new(Some(Arc::new(server))),
        })
    }

    /// Run `read` on the open connection. Connect again first when it is
    /// closed.
    fn read<T, E>(&self, read: impl FnOnce(&dyn Source) -> Result<T, E>) -> Result<T, E>
    where
        E: From<zoe_loupe::Error>,
    {
        let server = self.server()?;
        read(&*server)
    }

    /// Return the open connection. When it is closed, connect again with
    /// the same settings.
    fn server(&self) -> zoe_loupe::Result<Arc<Server>> {
        // The lock holds during a connect, so the reads of other tools
        // wait for it, and the session opens one connection at a time.
        let mut open = self.server.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(server) = open.as_ref().filter(|server| server.is_connected()) {
            return Ok(Arc::clone(server));
        }
        // Drop the closed connection before the connect.
        *open = None;
        let server = Arc::new(Server::connect(&self.settings)?);
        *open = Some(Arc::clone(&server));
        Ok(server)
    }
}

/// An open store as a source of Loupe. It reads as the folder source of
/// Loupe reads its store, so a tool gives the same JSON on both.
struct Live(Arc<Store>);

impl Source for Live {
    fn last_transaction(&self) -> zoe_loupe::Result<Tid> {
        Ok(self.0.last_transaction())
    }

    fn load_before(&self, oid: Oid, before: Tid) -> zoe_loupe::Result<Option<(Vec<u8>, Tid)>> {
        Ok(self
            .0
            .load_before(oid, before)?
            .map(|record| (record.data, record.serial)))
    }

    fn load_serial(&self, oid: Oid, serial: Tid) -> zoe_loupe::Result<Vec<u8>> {
        Ok(self.0.load_serial(oid, serial)?)
    }

    fn revisions(&self, oid: Oid, size: usize) -> zoe_loupe::Result<Vec<Revision>> {
        let entries = self.0.history(oid, size)?;
        Ok(entries
            .into_iter()
            .map(|entry| Revision {
                tid: entry.tid,
                user: note(&entry.user),
                description: note(&entry.description),
                size: entry.size,
            })
            .collect())
    }

    fn record_iternext(&self, next: Option<Oid>) -> zoe_loupe::Result<Option<CurrentRecord>> {
        Ok(self.0.record_iternext(next)?)
    }

    fn transactions(&self, stop: Tid) -> zoe_loupe::Result<Transactions<'_>> {
        let transactions = self.0.iterator(None, Some(stop))?;
        Ok(Box::new(transactions.map(|txn| {
            let txn = txn?;
            let bytes = txn
                .records
                .iter()
                .map(|record| record.data.as_ref().map_or(0, |data| data.len() as u64))
                .sum();
            Ok(Growth {
                tid: txn.tid,
                bytes,
            })
        })))
    }

    fn blob_size(&self, oid: Oid, tid: Tid, _record: &[u8]) -> zoe_loupe::Result<Option<u64>> {
        // As the folder source: a blob record without its file is
        // `CorruptBlob`, as for a read of the blob.
        let path = match self.0.blob_path(oid, tid) {
            Ok(path) => path,
            Err(ZoeError::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        match std::fs::metadata(&path) {
            Ok(metadata) => Ok(Some(metadata.len())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(ZoeError::CorruptBlob { oid, tid }.into())
            }
            Err(e) => Err(ZoeError::Io(e).into()),
        }
    }

    fn commits(&self, start: Option<Tid>, stop: Option<Tid>) -> zoe_loupe::Result<Commits<'_>> {
        let transactions = self.0.iterator(start, stop)?;
        Ok(Box::new(transactions.map(|txn| {
            let txn = txn?;
            Ok(Commit {
                tid: txn.tid,
                user: txn.user,
                description: txn.description,
                records: txn.records,
            })
        })))
    }
}
