//! The arguments and the replies of the outbox (ADR 0064, section 9), for
//! `zoe.Storage` and for the native client: the topic, the name of a
//! consumer, the tid after which a read starts and its limit, the messages
//! of a read, and the log lines of the consumers that a sweep step dropped
//! or that a subscribe made live again.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use zoe_core::Tid;

use crate::errors::{p64, u64_of};

/// The reply of `outbox_read`: the tid, the index and the payload of each
/// message, with the tid and the payload as bytes.
pub(crate) type Read<'py> = Vec<(Bound<'py, PyBytes>, u32, Bound<'py, PyBytes>)>;

/// Return the topic `topic` as text. A topic is bytes, the UTF-8 bytes of
/// the text. Bytes that are not UTF-8 raise `ValueError`.
pub(crate) fn topic(topic: &[u8]) -> PyResult<&str> {
    std::str::from_utf8(topic).map_err(|_| PyValueError::new_err("a topic is not UTF-8"))
}

/// Return the name of a consumer `consumer` as text. Bytes that are not
/// UTF-8 raise `ValueError`.
pub(crate) fn consumer(consumer: &[u8]) -> PyResult<&str> {
    std::str::from_utf8(consumer)
        .map_err(|_| PyValueError::new_err("the name of a consumer is not UTF-8"))
}

/// Return the tid `after` of a read: `None`, or 8 bytes.
pub(crate) fn after(after: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Tid>> {
    match after.filter(|after| !after.is_none()) {
        Some(after) => Ok(Some(Tid(u64_of(after)?))),
        None => Ok(None),
    }
}

/// Return the limit `limit` of a read. A limit of 0 or less raises
/// `ValueError`.
pub(crate) fn limit(limit: i64) -> PyResult<u64> {
    u64::try_from(limit)
        .ok()
        .filter(|&limit| limit > 0)
        .ok_or_else(|| PyValueError::new_err("the limit of a read is 1 or more"))
}

/// Return the messages `messages` as the reply of `outbox_read`.
pub(crate) fn read<'py>(py: Python<'py>, messages: Vec<(Tid, u32, Vec<u8>)>) -> Read<'py> {
    messages
        .into_iter()
        .map(|(tid, index, payload)| (p64(py, tid.0), index, PyBytes::new(py, &payload)))
        .collect()
}

/// Log the warning `message` under the logger `zoe.storage`. A failed log
/// is ignored: the line is for the operator only.
fn warn(py: Python<'_>, message: &str, args: (&str, &str, &str)) {
    let logger = py
        .import("logging")
        .and_then(|logging| logging.call_method1("getLogger", ("zoe.storage",)));
    if let Ok(logger) = logger {
        let _ = logger.call_method1("warning", (message, args.0, args.1, args.2));
    }
}

/// Log the line of the consumer `consumer` of `topic` of the storage
/// `storage` that a sweep step dropped (ADR 0064, section 4).
pub(crate) fn log_dropped(py: Python<'_>, storage: &str, topic: &str, consumer: &str) {
    warn(
        py,
        "a sweep step dropped the consumer %r of the topic %r of the outbox of %s: \
         it fell behind by more than outbox-max-age",
        (consumer, topic, storage),
    );
}

/// Log the line of a subscribe that made the dropped consumer `consumer`
/// of `topic` of the storage `storage` live again (ADR 0064, section 4).
pub(crate) fn log_revived(py: Python<'_>, storage: &str, topic: &str, consumer: &str) {
    warn(
        py,
        "a subscribe made the dropped consumer %r of the topic %r of the outbox of %s \
         live again",
        (consumer, topic, storage),
    );
}
