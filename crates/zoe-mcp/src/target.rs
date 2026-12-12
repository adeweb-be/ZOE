//! Where the tools read: a store folder or a running server.
//!
//! A folder opens once, at the start, and stays open. A server connects
//! once at the start too, read-only. When its connection closes, the read
//! that finds it closed fails, and the next read connects again with the
//! same settings. So a stop of the server fails the reads until it runs
//! again, and the session goes on.

use std::sync::{Arc, Mutex, PoisonError};

use zoe_loupe::{Folder, Server, Settings, Source};

/// Where the tools read.
pub(crate) enum Target {
    /// A store folder, open for reads only.
    Folder(Box<Folder>),
    /// A running server, with a read-only connection.
    Server(Remote),
}

impl Target {
    /// Run `read` on the source. On a server, connect again first when the
    /// connection is closed. A connect that fails is the error of `read`.
    pub(crate) fn read<T, E>(&self, read: impl FnOnce(&dyn Source) -> Result<T, E>) -> Result<T, E>
    where
        E: From<zoe_loupe::Error>,
    {
        match self {
            Target::Folder(folder) => read(&**folder),
            Target::Server(remote) => remote.read(read),
        }
    }

    /// Return the folder, or `None` for a server.
    pub(crate) fn folder(&self) -> Option<&Folder> {
        match self {
            Target::Folder(folder) => Some(folder),
            Target::Server(_) => None,
        }
    }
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
