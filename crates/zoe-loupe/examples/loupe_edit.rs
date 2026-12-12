//! A test binary: commit edits of one object of a store folder through the
//! editor of Loupe, in expert mode, as the window does.
//!
//! `loupe_edit STORE OID DESCRIPTION EDITS` opens the folder `STORE` for
//! writes, applies `EDITS`, a JSON list of edits, to the current record of
//! the object `OID` (ZODB form), and commits the draft with the
//! description `DESCRIPTION`. It prints one JSON object on stdout: the tid
//! of the commit and the changes of the dry run. An error goes to stderr,
//! and the exit code is 1.
//!
//! `python/zoedb/tests/test_loupe_edits.py` runs it, and checks that ZODB
//! loads the edits.

use std::process::ExitCode;

use zoe_loupe::{Edit, Editor, Folder, parse_oid, tid_repr};

fn main() -> ExitCode {
    match run() {
        Ok(report) => {
            println!("{report}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("loupe_edit: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<String, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [path, oid, description, edits] = &args[..] else {
        return Err("usage: loupe_edit STORE OID DESCRIPTION EDITS".into());
    };
    let oid = parse_oid(oid).map_err(|error| error.to_string())?;
    let edits: Vec<Edit> = serde_json::from_str(edits).map_err(|error| error.to_string())?;
    let folder = Folder::open(path)
        .and_then(Folder::into_writer)
        .map_err(|error| error.to_string())?;
    let editor: &dyn Editor = &folder;
    let commit = || -> zoe_loupe::Result<serde_json::Value> {
        editor.set_expert(true)?;
        let serial = folder.object(oid)?.serial;
        let draft = editor.update(oid, serial, &edits)?;
        let dry = editor.dry_run(&draft, None)?;
        let tid = editor.commit(&draft, description)?;
        Ok(serde_json::json!({ "tid": tid_repr(tid), "changes": dry.changes }))
    };
    commit()
        .map(|report| report.to_string())
        .map_err(|error| error.to_string())
}
