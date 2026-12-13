//! The errors of the IPC commands. Each error is a kind with parameters,
//! and no text for people. The window turns the kind into the UI string
//! `error.<kind>` of its translation catalog.

use serde::Serialize;
use zoe_core::ZoeError;
use zoe_loupe::{Error, oid_repr, tid_repr};

/// An error of an IPC command.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub(crate) enum Failure {
    /// No folder is open and no server is connected.
    NotOpen,
    /// The folder holds no store.
    NoStore { path: String },
    /// Another process holds the lock of the store.
    Locked,
    /// The store was not closed cleanly, and its repair failed. `message`
    /// is the text of the error, with the error of the system.
    NotRepaired { message: String },
    /// The oid has no record.
    NoRecord { oid: String },
    /// The oid has no record at or before the tid of the view.
    NoRecordAsOf { oid: String, tid: String },
    /// A path leads to no object.
    NoObject { path: String, segment: String },
    /// zoe-pickle refuses a record that a path goes through.
    Refused { oid: String, message: String },
    /// A text is not an oid or a tid in ZODB form.
    BadId { text: String },
    /// A background job stopped: the operator stopped it, or its source
    /// closed.
    Stopped,
    /// The connection to the server at `address` did not open. `message`
    /// gives the reason, without key material.
    Connect { address: String, message: String },
    /// The connection to the server at `address` is lost or closed.
    Disconnected { address: String },
    /// The server at `address` answered with an error.
    Server { address: String, message: String },
    /// The command needs a store folder. A server has no call for it.
    NotOnServer,
    /// The command needs the live tail: a server that the window connected
    /// with an admin address.
    NoTail,
    /// The command needs a server. A store folder has no call for it.
    NotOnFolder,
    /// The command needs the admin port: a server that the window
    /// connected with its admin address.
    NoAdmin,
    /// The reverse-reference index cannot be written. `message` is the
    /// text of the error, with the error of the system.
    IndexNotWritten { message: String },
    /// Expert mode is off, so the window does not write.
    NotExpert,
    /// A commit needs a description.
    EmptyDescription,
    /// Another transaction changed the object since the pane read it, so
    /// the commit wrote nothing. `committed` and `read` are the serials,
    /// or null when the vote did not give them.
    Conflict {
        oid: String,
        committed: Option<String>,
        read: Option<String>,
    },
    /// The source cannot write: a read-only connection.
    ReadOnly,
    /// The server at `address` is a classic ZEO server, which Loupe only
    /// reads, so expert mode stays off.
    ClassicServer { address: String },
    /// The editor refuses the change at the pointer `at`. `message` gives
    /// the reason.
    EditRefused { at: String, message: String },
    /// The file of a new blob does not read.
    File { path: String, message: String },
    /// The file of a new blob is not the file of the dry run: its size or
    /// its hash changed. The commit wrote nothing.
    FileChanged { path: String },
    /// A read or a job held the folder past the wait of the open for
    /// writes. The commit wrote nothing, and the folder stays open for
    /// reads.
    Busy,
    /// The folder at `path` opened neither for writes nor for reads again,
    /// so no folder is open. `message` is the text of the error of the open
    /// for writes.
    FolderClosed { path: String, message: String },
    /// Another folder or server opened while the commit ran. The commit
    /// goes only to the source that checked its draft, so it wrote
    /// nothing.
    SourceChanged,
    /// The undo of a transaction is refused, so it wrote nothing. `oid` is
    /// the object that stops it, or null, and `reason` the reason of the
    /// store.
    UndoRefused { oid: Option<String>, reason: String },
    /// A delete needs the reverse-reference index at the last tid `last`,
    /// and the index is at the tid `index`, or absent (null): its job runs,
    /// or the source is a server. The delete wrote nothing.
    IndexNotCurrent { index: Option<String>, last: String },
    /// Objects that stay refer to the object `oid` that the operation
    /// deletes: the oids of `sources`. The operation wrote nothing.
    Referenced { oid: String, sources: Vec<String> },
    /// The index holds the objects `oids`, whose references Loupe cannot
    /// read, so a delete is refused. The delete wrote nothing.
    Unreadable { oids: Vec<String> },
    /// The folder `folder` keeps an order of `plone.folder`, which Loupe
    /// does not write. The operation wrote nothing.
    OrderedFolder { folder: String },
    /// A panel of the operations screen that writes needs the word `word`,
    /// typed by the operator. The panel wrote nothing.
    NotConfirmed { word: String },
    /// A tool of the operations screen refused or failed. `message` is the
    /// text of its error.
    Tool { message: String },
    /// Another error. `message` is the text of the error, for a report.
    Other { message: String },
}

impl Failure {
    /// Return another error with its text.
    pub(crate) fn other(error: impl std::fmt::Display) -> Self {
        Failure::Other {
            message: error.to_string(),
        }
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        match error {
            Error::NoStore { path } => Failure::NoStore { path },
            Error::Store(ZoeError::Locked) => Failure::Locked,
            Error::Store(error @ ZoeError::RepairFailed(_)) => Failure::NotRepaired {
                message: error.to_string(),
            },
            Error::Store(ZoeError::NotFound { oid }) => Failure::NoRecord { oid: oid_repr(oid) },
            Error::NoObject { path, segment } => Failure::NoObject { path, segment },
            Error::Refused { oid, source } => Failure::Refused {
                oid: oid_repr(oid),
                message: source.to_string(),
            },
            Error::BadId(text) => Failure::BadId { text },
            Error::NoRecordAsOf { oid, tid } => Failure::NoRecordAsOf {
                oid: oid_repr(oid),
                tid: tid_repr(tid),
            },
            Error::Stopped => Failure::Stopped,
            Error::Connect { address, message } => Failure::Connect { address, message },
            Error::Disconnected { address } => Failure::Disconnected { address },
            Error::Server { address, message } => Failure::Server { address, message },
            error @ Error::Index { .. } => Failure::IndexNotWritten {
                message: error.to_string(),
            },
            Error::NotExpert => Failure::NotExpert,
            Error::EmptyDescription => Failure::EmptyDescription,
            Error::Conflict { oid, serials } => Failure::Conflict {
                oid: oid_repr(oid),
                committed: serials.map(|(committed, _)| tid_repr(committed)),
                read: serials.map(|(_, read)| tid_repr(read)),
            },
            Error::ReadOnly | Error::Store(ZoeError::ReadOnly) => Failure::ReadOnly,
            Error::Edit { at, reason } => Failure::EditRefused {
                at,
                message: reason,
            },
            Error::ClassicServer { address } => Failure::ClassicServer { address },
            Error::File { path, source } => Failure::File {
                path,
                message: source.to_string(),
            },
            Error::FileChanged { path } => Failure::FileChanged { path },
            Error::Undo { oid, reason } => Failure::UndoRefused {
                oid: oid.map(oid_repr),
                reason,
            },
            Error::IndexNotCurrent { index, last } => Failure::IndexNotCurrent {
                index: index.map(tid_repr),
                last: tid_repr(last),
            },
            Error::Referenced { oid, sources } => Failure::Referenced {
                oid: oid_repr(oid),
                sources: sources.into_iter().map(oid_repr).collect(),
            },
            Error::Unreadable { oids } => Failure::Unreadable {
                oids: oids.into_iter().map(oid_repr).collect(),
            },
            Error::OrderedFolder { folder } => Failure::OrderedFolder {
                folder: oid_repr(folder),
            },
            Error::NotConfirmed { word } => Failure::NotConfirmed { word: word.into() },
            Error::Tool { message } => Failure::Tool { message },
            other => Failure::other(other),
        }
    }
}

#[cfg(test)]
mod tests {
    use zoe_core::{Oid, Tid};

    use super::*;

    #[test]
    fn a_failure_is_a_kind_with_parameters() {
        let failure = Failure::from(Error::Store(ZoeError::NotFound { oid: Oid(1) }));
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "noRecord", "oid": "0x01"})
        );
        let failure = Failure::from(Error::NoRecordAsOf {
            oid: Oid(8),
            tid: Tid(0x0100),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "noRecordAsOf", "oid": "0x08", "tid": "0x0100"})
        );
        let system = std::io::Error::from_raw_os_error(30);
        let failure = Failure::from(Error::Store(ZoeError::RepairFailed(Box::new(system))));
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({
                "kind": "notRepaired",
                "message": "the store was not closed cleanly, and its repair failed: \
                            Read-only file system (os error 30)",
            })
        );
        let failure = Failure::from(Error::Stopped);
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "stopped"})
        );
    }

    #[test]
    fn a_failure_of_a_server_names_its_address() {
        let failure = Failure::from(Error::Connect {
            address: "127.0.0.1:8100".into(),
            message: "connection refused".into(),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({
                "kind": "connect",
                "address": "127.0.0.1:8100",
                "message": "connection refused",
            })
        );
        let failure = Failure::from(Error::Disconnected {
            address: "/run/zoe.sock".into(),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "disconnected", "address": "/run/zoe.sock"})
        );
        assert_eq!(
            serde_json::to_value(Failure::NotOnServer).unwrap(),
            serde_json::json!({"kind": "notOnServer"})
        );
        assert_eq!(
            serde_json::to_value(Failure::NotOnFolder).unwrap(),
            serde_json::json!({"kind": "notOnFolder"})
        );
        assert_eq!(
            serde_json::to_value(Failure::NoAdmin).unwrap(),
            serde_json::json!({"kind": "noAdmin"})
        );
    }

    #[test]
    fn a_failure_of_the_editor_names_the_object_or_the_pointer() {
        let failure = Failure::from(Error::Conflict {
            oid: Oid(3),
            serials: Some((Tid(0x20), Tid(0x10))),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({
                "kind": "conflict",
                "oid": "0x03",
                "committed": "0x20",
                "read": "0x10",
            })
        );
        let failure = Failure::from(Error::Edit {
            at: "/title".into(),
            reason: "/title: no such key".into(),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({
                "kind": "editRefused",
                "at": "/title",
                "message": "/title: no such key",
            })
        );
        for (error, kind) in [
            (Error::NotExpert, "notExpert"),
            (Error::EmptyDescription, "emptyDescription"),
            (Error::ReadOnly, "readOnly"),
        ] {
            assert_eq!(
                serde_json::to_value(Failure::from(error)).unwrap(),
                serde_json::json!({ "kind": kind })
            );
        }
    }

    #[test]
    fn a_refused_delete_names_the_index_or_the_sources() {
        let failure = Failure::from(Error::IndexNotCurrent {
            index: Some(Tid(0x10)),
            last: Tid(0x20),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "indexNotCurrent", "index": "0x10", "last": "0x20"})
        );
        let failure = Failure::from(Error::IndexNotCurrent {
            index: None,
            last: Tid(0x20),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "indexNotCurrent", "index": null, "last": "0x20"})
        );
        let failure = Failure::from(Error::Referenced {
            oid: Oid(1),
            sources: vec![Oid(5), Oid(7)],
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "referenced", "oid": "0x01", "sources": ["0x05", "0x07"]})
        );
        let failure = Failure::from(Error::Unreadable {
            oids: vec![Oid(2), Oid(3)],
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "unreadable", "oids": ["0x02", "0x03"]})
        );
    }

    #[test]
    fn a_refused_write_in_an_ordered_folder_names_the_folder() {
        let failure = Failure::from(Error::OrderedFolder { folder: Oid(9) });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "orderedFolder", "folder": "0x09"})
        );
    }

    #[test]
    fn a_failure_of_a_new_blob_file_names_its_path() {
        let failure = Failure::from(Error::FileChanged {
            path: "/tmp/new.bin".into(),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "fileChanged", "path": "/tmp/new.bin"})
        );
        let failure = Failure::from(Error::File {
            path: "/tmp/new.bin".into(),
            source: std::io::Error::from_raw_os_error(2),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap()["kind"],
            serde_json::json!("file")
        );
        let failure = Failure::from(Error::ClassicServer {
            address: "127.0.0.1:8100".into(),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"kind": "classicServer", "address": "127.0.0.1:8100"})
        );
        assert_eq!(
            serde_json::to_value(Failure::Busy).unwrap(),
            serde_json::json!({"kind": "busy"})
        );
    }

    #[test]
    fn a_refused_undo_names_its_object_and_its_reason() {
        let failure = Failure::from(Error::Undo {
            oid: Some(Oid(3)),
            reason: "Some data were modified by a later transaction".into(),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({
                "kind": "undoRefused",
                "oid": "0x03",
                "reason": "Some data were modified by a later transaction",
            })
        );
        let failure = Failure::from(Error::Undo {
            oid: None,
            reason: "the transaction is at or before the last pack".into(),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap()["oid"],
            serde_json::Value::Null
        );
    }

    #[test]
    fn a_panel_without_its_word_names_the_word() {
        let failure = Failure::from(Error::NotConfirmed { word: "pack" });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({ "kind": "notConfirmed", "word": "pack" })
        );
        let failure = Failure::from(Error::Tool {
            message: "line 1: a class needs a module".into(),
        });
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({ "kind": "tool", "message": "line 1: a class needs a module" })
        );
    }
}
