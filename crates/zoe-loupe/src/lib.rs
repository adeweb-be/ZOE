//! The Rust side of Loupe, the desktop inspector. The window code lives
//! in `apps/loupe/`.
//!
//! Loupe reads a [`Source`]: a store folder or a running server. The same
//! screens read both, through the same calls.
//!
//! [`Folder`] opens a store folder for reads only and holds the lock of
//! the store. It writes to the folder only to repair a store that a writer
//! left open, at the open, until [`Folder::into_writer`] opens it for
//! writes. [`Server`] connects to a running server through `zoe-client`,
//! over the ZEO protocol, as any client does.
//!
//! The editor writes, in expert mode only. [`Editor`] gives the edit of
//! one object by a JSON pointer of its state, the revert to an earlier
//! record, a new blob file, the dry run and the commit of one transaction.
//! It also undoes a transaction: [`UndoPreview`] tells for each object of
//! the transaction whether the undo is plain, goes through the merge
//! tiers, or fails. While the store holds the marker of the reindex queue
//! of `zoe.plone` ([`ReindexQueue`]), each commit of the editor stages the
//! keys of the objects that it writes in the queue, and Plone reindexes
//! them.
//!
//! Each object shows as an [`Object`]: the class, the oid, the serial, the
//! size, the decoded state as JSON and the outbound references. Loupe
//! resolves the paths of a Plone site.
//!
//! Loupe also travels in time. `as_of` gives a [`Snapshot`]: the store as
//! it was after a transaction. `history` lists the revisions of an object,
//! and `diff` compares the decoded states of two revisions.
//!
//! The space screen measures the store. `space` gives the space of each
//! class, the blobs, the largest records and the growth. `path_size` and
//! `path_space` give the size of a path and of its items.
//! [`Folder::reclaimable`] gives what a pack would remove. A long call
//! takes a progress function that can stop it.
//!
//! The module [`operations`] gives one function for each panel of the
//! operations screen: the integrity check, the scrub, the pack and its
//! revert, the dumps, the fork, the rename of classes and the Parquet
//! export. Each one calls the library of its tool. A panel that writes
//! needs expert mode and its typed confirmation.
//!
//! The module [`admin`] gives the operations screen of a server: the
//! connected clients, the lock table, the maintenance mode and the gauges
//! of the store from the admin port, and the pack, the drain and the
//! resume, in expert mode with a typed confirmation.
//!
//! [`ReverseIndex`] gives the inbound references of each object: the
//! objects whose current record refers to it. It reads a [`Folder`]. The
//! window keeps it in [`INDEX_DIR`], a directory in the store folder.

pub mod admin;
mod container;
mod crud;
mod diff;
mod edit;
mod folder;
mod ids;
mod inbound;
mod model;
pub mod operations;
mod path;
mod reindex;
mod report;
mod server;
mod snapshot;
mod source;
mod space;
mod state;
mod tail;
mod text;
mod undo;
mod write;

use zoe_core::{Oid, Tid, ZoeError};

pub use crud::{
    Action, Link, NewOids, Note, Operation, Place, Plan, PlanDryRun, Planned, Removal, Stored,
};
pub use diff::Change;
pub use edit::{Edit, Field, Typed};
pub use folder::{Folder, HISTORY_LIMIT};
pub use ids::{oid_repr, parse_oid, parse_tid, tid_repr};
pub use inbound::{INDEX_DIR, Origin, ReverseIndex};
pub use model::{Base, MAX_NOTE, Object, Reference, Revision, note};
pub use reindex::{REINDEX_MARKER, REINDEX_NAMESPACE, ReindexQueue};
pub use report::{
    ClassWrites, NEWEST, OID_LIMIT, REQUEST_METHOD, RequestRow, RequestRows, Requests, Write,
    WritesOnGet, is_get,
};
pub use server::{Connection, Server, Settings, TlsSettings};
pub use snapshot::Snapshot;
pub use source::{Commit, Commits, Source, Transactions};
pub use space::{
    Growth, ITEM_LIMIT, Large, Others, PathItem, PathReach, PathSpace, Progress, REACH_LIMIT,
    Reclaim, Space, Totals, Walk,
};
pub use tail::{
    CLASS_LIMIT, OBJECT_LIMIT, TAIL_LIMIT, Tail, TailCommit, TailObject, TailState, TailStatus,
};
pub use undo::{UndoKind, UndoObject, UndoPreview, undo_description};
pub use write::{Catalogued, Draft, DryRun, Editor, Upload, VERSION, commit_user};

/// An error of Loupe.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The folder holds no store.
    #[error("{path} holds no store")]
    NoStore {
        /// The path of the folder.
        path: String,
    },

    /// The store failed. For example, another process holds the lock, the
    /// repair of a store that was not closed cleanly failed, or the oid has
    /// no record.
    #[error(transparent)]
    Store(#[from] ZoeError),

    /// A path leads to no object.
    #[error("{path}: {segment} leads to no object")]
    NoObject {
        /// The path.
        path: String,
        /// The segment of the path where the walk stops.
        segment: String,
    },

    /// zoe-pickle refuses a record that a path goes through.
    #[error("oid {}: {source}", .oid.repr())]
    Refused {
        /// The oid of the record.
        oid: Oid,
        /// The refusal of the decoder.
        source: zoe_pickle::Error,
    },

    /// A text is not an oid or a tid in ZODB form.
    #[error("{0}: not a ZODB id")]
    BadId(String),

    /// The object has no record at or before the tid of a view. A later
    /// transaction creates it.
    #[error("oid {}: no record as of tid {}", .oid.repr(), .tid.repr())]
    NoRecordAsOf {
        /// The oid of the object.
        oid: Oid,
        /// The tid of the view.
        tid: Tid,
    },

    /// The progress function of a long call stopped it.
    #[error("the walk stopped before its end")]
    Stopped,

    /// The connection to a server did not open. For example, the address
    /// does not resolve, a TLS file does not read, or the server refuses
    /// the connection, the handshake or the storage.
    #[error("{address}: the connection failed: {message}")]
    Connect {
        /// The address of the settings.
        address: String,
        /// The reason, without key material.
        message: String,
    },

    /// The connection to the server is lost or closed.
    #[error("{address}: the connection to the server is lost")]
    Disconnected {
        /// The address of the settings.
        address: String,
    },

    /// The server answered with an error, or broke the protocol.
    #[error("{address}: {message}")]
    Server {
        /// The address of the settings.
        address: String,
        /// The error of the server, with its class.
        message: String,
    },

    /// The file of the reverse-reference index cannot be written.
    #[error("{path}: the reverse-reference index cannot be written: {source}")]
    Index {
        /// The directory of the index.
        path: String,
        /// The error of the system.
        source: std::io::Error,
    },

    /// The editor refuses an edit, a revert or a new blob file: a pointer
    /// that names no value, a value inside an opaque node, a value that
    /// another place of the record shares, a value that does not parse, a
    /// deletion, or an object that is not a blob.
    #[error("the editor refuses the change: {reason}")]
    Edit {
        /// The pointer of the edit, or `""` for the whole record.
        at: String,
        /// The reason, with the pointer.
        reason: String,
    },

    /// Expert mode is off, so the call of the write path does nothing.
    #[error("expert mode is off: Loupe does not write")]
    NotExpert,

    /// A commit needs a description that is not empty.
    #[error("a commit needs a description")]
    EmptyDescription,

    /// Another transaction changed the object since the pane read it, so
    /// the commit wrote nothing. `serials` is `(committed, read)`, or
    /// `None` when the vote did not give them.
    #[error("oid {}: another transaction changed the object since the pane read it", .oid.repr())]
    Conflict {
        /// The oid of the object.
        oid: Oid,
        /// The committed serial and the serial that the pane read.
        serials: Option<(Tid, Tid)>,
    },

    /// The source cannot write: a read-only server connection, or a folder
    /// that is not open for writes.
    #[error("the source is read-only")]
    ReadOnly,

    /// The server is not `zoe serve`: Loupe only reads a classic ZEO
    /// server, so it has no expert mode there.
    #[error("{address}: a classic ZEO server, which Loupe only reads")]
    ClassicServer {
        /// The address of the settings.
        address: String,
    },

    /// A new blob file does not read.
    #[error("{path}: the file does not read: {source}")]
    File {
        /// The path of the file.
        path: String,
        /// The error of the system.
        source: std::io::Error,
    },

    /// A new blob file is not the file of the dry run: its size or its
    /// hash changed. The commit wrote nothing.
    #[error("{path}: the file changed after the dry run")]
    FileChanged {
        /// The path of the file.
        path: String,
    },

    /// The undo of a transaction is refused, so it wrote nothing. For
    /// example, the transaction is at or before the last pack, a later
    /// transaction changed an object that the undo cannot merge, or the
    /// merge tiers refuse the merge of an object.
    #[error("{}the undo is refused: {reason}", .oid.map(|oid| format!("oid {}: ", oid.repr())).unwrap_or_default())]
    Undo {
        /// The object that stops the undo, when one stops it.
        oid: Option<Oid>,
        /// Why the undo is refused.
        reason: String,
    },

    /// A delete reads the reverse-reference index, and the index is not at
    /// the last tid of the source, so it can miss an inbound reference.
    /// `index` is the tid of the index, or `None` when the caller has no
    /// index.
    #[error("the reverse-reference index is not at the last tid {}: a delete needs it", .last.repr())]
    IndexNotCurrent {
        /// The tid of the index.
        index: Option<Tid>,
        /// The last tid of the source.
        last: Tid,
    },

    /// Objects that stay refer to an object that the operation deletes, so
    /// the operation is refused.
    #[error("oid {}: other objects refer to it: {}", .oid.repr(), .sources.iter().map(|oid| oid.repr()).collect::<Vec<_>>().join(", "))]
    Referenced {
        /// The object that the operation deletes.
        oid: Oid,
        /// The objects that refer to it and stay.
        sources: Vec<Oid>,
    },

    /// The reverse-reference index holds objects whose references
    /// zoe-pickle refuses. Such an object can refer to any object, so a
    /// delete is refused.
    #[error("Loupe cannot read the references of {}: a delete needs every reference", .oids.iter().map(|oid| oid.repr()).collect::<Vec<_>>().join(", "))]
    Unreadable {
        /// The objects whose references zoe-pickle refuses.
        oids: Vec<Oid>,
    },

    /// The folder keeps the order of its items for `plone.folder`, and
    /// Loupe does not write the order. Plone must add, remove or move
    /// the item.
    #[error("oid {}: the folder keeps an order of plone.folder: use Plone to add, remove or move its items", .folder.repr())]
    OrderedFolder {
        /// The folder.
        folder: Oid,
    },

    /// A panel of the operations screen that writes needs its word, typed
    /// by the operator, as its confirmation. The call wrote nothing.
    #[error("the operation needs the word {word:?} as its confirmation")]
    NotConfirmed {
        /// The word of the panel.
        word: &'static str,
    },

    /// A tool of the operations screen refused or failed: for example, a
    /// map of classes that does not parse, a chain of dumps that does not
    /// hold together, or a file that does not write.
    #[error("{message}")]
    Tool {
        /// The text of the error of the tool.
        message: String,
    },
}

/// The result type of Loupe.
pub type Result<T> = std::result::Result<T, Error>;

/// Return a new, empty directory for the unit test `name`. The drop of
/// the directory removes it, except when the test panics.
#[cfg(test)]
fn fresh_dir(name: &str) -> zoe_core::testing::TempDir {
    zoe_core::testing::fresh_dir(&format!("loupe-{name}"))
}
