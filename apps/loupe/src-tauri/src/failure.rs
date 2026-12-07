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
    /// The reverse-reference index cannot be written. `message` is the
    /// text of the error, with the error of the system.
    IndexNotWritten { message: String },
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
    }
}
