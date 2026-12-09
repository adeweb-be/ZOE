//! `zoe._zoe.main`: the `zoe` command for the console script of the wheel.
//!
//! The function runs `zoe_server::cli::main_with`, the code of the `zoe`
//! binary. So the console script and the binary run the same code. The
//! console script also gives the command the resolver of Python of
//! `zoe replay --python`: the function `vote` of the module `zoe.replay`.

use std::ffi::OsString;
use std::path::Path;

use pyo3::prelude::*;
use zoe_core::{Oid, Tid};
use zoe_server::cli::PythonResolver;
use zoe_server::conflicts::Raised;

use crate::errors::u64_of;

/// Run the `zoe` command with `argv`, the program name first, and return
/// the exit code: 0 on success, 1 on a failure, 2 on a usage error.
///
/// The command runs without the GIL. It writes its report to the stdout
/// of the process and its messages to the stderr of the process, not to
/// `sys.stdout` and `sys.stderr`.
#[pyfunction]
pub(crate) fn main(py: Python<'_>, argv: Vec<OsString>) -> i32 {
    py.detach(move || zoe_server::cli::main_with(argv, Some(&Replay)))
}

/// The resolver of `zoe replay --python`: `zoe.replay.vote` in this
/// interpreter.
struct Replay;

impl PythonResolver for Replay {
    fn vote(
        &self,
        fork: &Path,
        line: &str,
        script: Option<&Path>,
    ) -> Result<Option<Raised>, String> {
        Python::attach(|py| {
            let voted = py
                .import("zoe.replay")
                .and_then(|replay| replay.call_method1("vote", (fork, line, script)))
                .and_then(|result| raised_of(&result));
            voted.map_err(|error| {
                // The traceback goes to stderr, for the operator.
                error.display(py);
                format!("the vote in Python failed: {error}")
            })
        })
    }
}

/// The result of `zoe.replay.vote` when the vote raised: the class of the
/// exception, the oid, the class name and the serials.
type Voted<'py> = (
    String,
    Option<Bound<'py, PyAny>>,
    Option<String>,
    Option<(Bound<'py, PyAny>, Bound<'py, PyAny>)>,
);

/// Return the conflict of the result of `zoe.replay.vote`: `None`, or the
/// class of the exception, the oid, the class name and the serials.
fn raised_of(result: &Bound<'_, PyAny>) -> PyResult<Option<Raised>> {
    if result.is_none() {
        return Ok(None);
    }
    let (error, oid, class, serials): Voted<'_> = result.extract()?;
    let oid = match oid {
        Some(oid) => Oid(u64_of(&oid)?),
        None => Oid(0),
    };
    let serials = match serials {
        Some((current, read)) => Some((Tid(u64_of(&current)?), Tid(u64_of(&read)?))),
        None => None,
    };
    Ok(Some(Raised {
        error,
        oid,
        class,
        serials,
    }))
}
