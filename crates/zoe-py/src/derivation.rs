//! The arguments of the derivations (ADR 0064), for `zoe.Storage` and for
//! the native client: the name, the retention and the limit of a drop.

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyInt};

/// The reply of `derivation_list`: the tid, the name and the length of each
/// value, with the tid and the name as bytes.
pub(crate) type Listed<'py> = Vec<(Bound<'py, PyBytes>, Bound<'py, PyBytes>, u64)>;

/// Return the name `name` as text. A name is bytes, the UTF-8 bytes of the
/// text. Bytes that are not UTF-8 raise `ValueError`.
pub(crate) fn name(name: &[u8]) -> PyResult<&str> {
    std::str::from_utf8(name)
        .map_err(|_| PyValueError::new_err("the name of a derivation is not UTF-8"))
}

/// Return the retention `keep` in seconds: an int of 0 or more, or `None`
/// for none. A bool or another type raises `TypeError`. A negative int
/// raises `ValueError`.
pub(crate) fn keep(keep: Option<&Bound<'_, PyAny>>) -> PyResult<Option<u64>> {
    let Some(keep) = keep.filter(|keep| !keep.is_none()) else {
        return Ok(None);
    };
    if keep.is_instance_of::<PyBool>() {
        return Err(PyTypeError::new_err(
            "the retention of a derivation is an int, not a bool",
        ));
    }
    if let Ok(seconds) = keep.extract::<u64>() {
        return Ok(Some(seconds));
    }
    if keep.is_instance_of::<PyInt>() {
        return Err(PyValueError::new_err(
            "the retention of a derivation is a number of seconds from 0 to 2^64 - 1",
        ));
    }
    Err(PyTypeError::new_err(
        "the retention of a derivation is an int or None",
    ))
}

/// Return the limit `limit` of a drop. A negative limit raises
/// `ValueError`.
pub(crate) fn limit(limit: i64) -> PyResult<u64> {
    u64::try_from(limit).map_err(|_| PyValueError::new_err("the limit of a drop is negative"))
}
