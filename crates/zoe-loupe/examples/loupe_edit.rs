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
//! `loupe_edit --plan STORE DESCRIPTION OPERATIONS` commits each operation
//! of `OPERATIONS`, a JSON list of create, delete, move and copy
//! operations, in one transaction each, with the description
//! `DESCRIPTION`. An operation without a serial takes the current serial
//! of its object, and a link without a serial the current serial of its
//! container. Before each operation, the binary brings the
//! reverse-reference index of the folder to the last tid. It prints a JSON
//! list on stdout: for each operation, the tid of its commit, the new
//! objects, the deleted objects and the garbage of its plan. The first
//! error goes to stderr, and the exit code is 1.
//!
//! `python/zoedb/tests/test_loupe_edits.py` runs the first form, and
//! checks that ZODB loads the edits. `python/zoedb/tests/
//! test_loupe_containers.py` runs the second form on folders with the data
//! structures of `BTreeFolder2`.

use std::ops::ControlFlow;
use std::path::Path;
use std::process::ExitCode;

use serde_json::Value;
use zoe_loupe::{
    Edit, Editor, Folder, INDEX_DIR, NewOids, Operation, ReverseIndex, oid_repr, parse_oid,
    tid_repr,
};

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
    if let [flag, path, description, operations] = &args[..]
        && flag == "--plan"
    {
        return plan(path, description, operations);
    }
    let [path, oid, description, edits] = &args[..] else {
        return Err(
            "usage: loupe_edit STORE OID DESCRIPTION EDITS, or loupe_edit --plan STORE DESCRIPTION OPERATIONS"
                .into(),
        );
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

/// Commit each operation of `operations` in one transaction.
fn plan(path: &str, description: &str, operations: &str) -> Result<String, String> {
    let operations: Vec<Value> =
        serde_json::from_str(operations).map_err(|error| error.to_string())?;
    let folder = Folder::open(path)
        .and_then(Folder::into_writer)
        .map_err(|error| error.to_string())?;
    let editor: &dyn Editor = &folder;
    editor.set_expert(true).map_err(|error| error.to_string())?;
    let index_dir = Path::new(path).join(INDEX_DIR);
    let mut reports = Vec::new();
    for mut operation in operations {
        fill_serials(&folder, &mut operation)?;
        let operation: Operation =
            serde_json::from_value(operation).map_err(|error| error.to_string())?;
        let commit = || -> zoe_loupe::Result<Value> {
            let (index, _) =
                ReverseIndex::open(&folder, &index_dir, |_| ControlFlow::Continue(()))?;
            let plan = editor.plan(&operation, Some(&index), NewOids::Allocate)?;
            editor.dry_run_plan(&plan)?;
            let tid = editor.commit_plan(&plan, description)?;
            let oids =
                |oids: &[zoe_core::Oid]| oids.iter().map(|oid| oid_repr(*oid)).collect::<Vec<_>>();
            let deleted: Vec<_> = plan.deletes.iter().map(|(oid, _)| *oid).collect();
            Ok(serde_json::json!({
                "tid": tid_repr(tid),
                "created": oids(&plan.created),
                "deleted": oids(&deleted),
                "garbage": plan.garbage.as_deref().map(oids),
                "notes": plan.notes,
            }))
        };
        reports.push(commit().map_err(|error| error.to_string())?);
    }
    Ok(Value::Array(reports).to_string())
}

/// Give the operation the current serial of its object, and each link the
/// current serial of its container, where the JSON has none.
fn fill_serials(folder: &Folder, operation: &mut Value) -> Result<(), String> {
    let serial = |oid: &Value| -> Result<Value, String> {
        let oid = oid.as_str().ok_or("an oid is not a string")?;
        let oid = parse_oid(oid).map_err(|error| error.to_string())?;
        let object = folder.object(oid).map_err(|error| error.to_string())?;
        Ok(Value::String(tid_repr(object.serial)))
    };
    let Some(fields) = operation.as_object_mut() else {
        return Err("an operation is not a JSON object".into());
    };
    if let Some(oid) = fields.get("oid").cloned()
        && !fields.contains_key("serial")
    {
        fields.insert("serial".into(), serial(&oid)?);
    }
    for key in ["link", "from", "to"] {
        if let Some(Value::Object(link)) = fields.get_mut(key)
            && !link.contains_key("serial")
        {
            let container = link.get("container").cloned().unwrap_or(Value::Null);
            link.insert("serial".into(), serial(&container)?);
        }
    }
    Ok(())
}
