//! Acceptance test of the operations screen of Loupe on a store folder.
//! Each panel is a thin face of a tool: `zoe_convert` or the core.
//!
//! For each reading panel, the JSON of Loupe equals the report of the
//! tool on the same store: `verify`, `scrub`, the dry run of pack and the
//! dry run of `rename-class`. A pack through Loupe leaves the store that
//! `zoe pack` leaves, and a revert gives the store back. The check of a
//! chain of dumps counts the records that a revert gave back and the chain
//! lacks, and gives each field of the report of the tool. A fork that Loupe
//! makes opens and reads as the base at its tid, and an export writes the
//! file of `zoe export`. A writing panel without expert mode, or without
//! its typed confirmation, is refused and writes nothing. The reading
//! panels change no byte of the store.
//!
//! The end-to-end test of the window, `apps/loupe/tests/e2e/operations.spec.ts`,
//! runs `the_operations_fixture_store_opens` with `ZOE_LOUPE_FIXTURE` set
//! to get the store of these tests in a directory of its own.

mod common;

use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use zoe_convert::{BackupCheck, ClassMap, IdForm, RenameReport, Restored};
use zoe_core::testing::{Key, read_frame, write_frame};
use zoe_core::{Oid, Options, PackReport, Scrubbed, Store, Tid, TxnMeta, ZoeError};
use zoe_loupe::operations::{self, BackupState, Write};
use zoe_loupe::{Editor, Error, Folder, Progress, oid_repr, tid_repr};

use common::{E2E_STORE, files, fresh_dir, write_store};

/// The oid that the reference of the dangling record names. No record of
/// the fixture has it.
const MISSING: Oid = Oid(0x7fff_0000);

/// The map of the renames of the tests.
const MAP: &str = "app.content.Document app.content.Page\n";

/// A progress function that never stops.
fn go_on(_: Progress) -> ControlFlow<()> {
    ControlFlow::Continue(())
}

/// A progress function that stops at once.
fn stop(_: Progress) -> ControlFlow<()> {
    ControlFlow::Break(())
}

/// A `PersistentMapping` record whose state refers to `refs`.
fn mapping(refs: &[u64]) -> Vec<u8> {
    let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.".to_vec();
    pickle.extend_from_slice(b"\x80\x03}X\x04\x00\x00\x00refs]");
    for oid in refs {
        pickle.extend_from_slice(b"(C\x08");
        pickle.extend_from_slice(&oid.to_be_bytes());
        pickle.extend_from_slice(b"cpersistent.mapping\nPersistentMapping\ntQa");
    }
    pickle.extend_from_slice(b"s.");
    pickle
}

/// Write the fixture store to `dir`, then one transaction that stores a
/// new object with a reference to `MISSING`. Return the oid of the new
/// object, the source of the dangling reference.
fn write_dangling_store(dir: &Path) -> Oid {
    write_store(dir);
    let store = Store::open(dir).unwrap();
    let oid = store.new_oid().unwrap();
    let mut txn = store
        .tpc_begin(b"someone", b"a dangling reference", b"")
        .unwrap();
    txn.store(oid, Tid::ZERO, &mapping(&[MISSING.0])).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    oid
}

/// Flip one bit in the frame of the newest record of the oid `oid`.
/// Return the tid of that record.
fn damage_record(dir: &Path, oid: Oid) -> Tid {
    let store = Store::open(dir).unwrap();
    let (_, tid) = *store
        .record_keys(oid, 1)
        .unwrap()
        .iter()
        .rev()
        .find(|(key, _)| *key == oid)
        .unwrap();
    let key = Key::Record(oid, tid);
    let mut frame = read_frame(&store, key).unwrap();
    let last = frame.len() - 1;
    frame[last] ^= 0x01;
    write_frame(&store, key, &frame).unwrap();
    tid
}

/// What a store holds, as `zoe pack` and `zoe pack --revert` leave it:
/// each record key with its bytes (`None` for a deletion), each
/// transaction row, and the pack watermark.
#[derive(Debug, PartialEq)]
struct Contents {
    records: Vec<(Oid, Tid, Option<Vec<u8>>)>,
    txns: Vec<TxnMeta>,
    watermark: Tid,
}

/// Read the contents of the store in `dir`.
fn contents(dir: &Path) -> Contents {
    let store = Store::open_read_only(dir).unwrap();
    let records = store
        .record_keys(Oid(0), usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(oid, tid)| {
            let data = match store.load_serial(oid, tid) {
                Ok(data) => Some(data),
                Err(ZoeError::NotFound { .. }) => None,
                Err(error) => panic!("the record {oid:?} at {tid:?} does not read: {error}"),
            };
            (oid, tid, data)
        })
        .collect();
    let txns = store.txn_rows().map(Result::unwrap).collect();
    let watermark = store.pack_watermark().unwrap();
    Contents {
        records,
        txns,
        watermark,
    }
}

/// The options of `zoe pack` with its defaults: garbage collection, the
/// marks kept, and no retention window.
fn zoe_pack_options() -> Options {
    Options {
        pack_gc: true,
        pack_keep: true,
        pack_retention: 0,
        ..Options::default()
    }
}

/// The report of a dry run of pack at `tid`, as the window shows it.
fn pack_json(tid: Tid, report: &PackReport) -> Value {
    let by_class: serde_json::Map<String, Value> = report
        .by_class
        .iter()
        .map(|(class, totals)| {
            let totals = json!({"count": totals.records, "bytes": totals.bytes});
            (class.clone(), totals)
        })
        .collect();
    json!({
        "tid": tid_repr(tid),
        "records": report.records,
        "bytes": report.bytes,
        "objects": report.objects,
        "blobs": report.blobs,
        "blob_bytes": report.blob_bytes,
        "by_class": by_class,
        "text_deltas": report.text_deltas,
        "clear_deltas": report.clear_deltas,
        "derivations": report.derivations,
        "kept": report.kept,
        "kept_bytes": report.kept_bytes,
        "marks": report.marks,
    })
}

/// The report of a rename, as `zoe rename-class --format json` gives it,
/// with the oids and the tids in ZODB form.
fn rename_json(report: &RenameReport) -> Value {
    let classes: Vec<Value> = report
        .classes
        .iter()
        .map(|c| {
            json!({
                "old": c.old,
                "new": c.new,
                "records": c.records,
                "states": c.states,
                "references": c.references,
                "unchanged": c.unchanged,
            })
        })
        .collect();
    let unchanged: Vec<Value> = report
        .unchanged
        .iter()
        .map(|r| json!({"oid": oid_repr(r.oid), "tid": tid_repr(r.tid), "classes": r.classes}))
        .collect();
    let unreadable: Vec<Value> = report
        .unreadable
        .iter()
        .map(|r| json!({"oid": oid_repr(r.oid), "tid": tid_repr(r.tid), "error": r.error}))
        .collect();
    json!({
        "dry_run": report.dry_run,
        "records": report.records,
        "rewritten": report.rewritten,
        "transactions": report.transactions,
        "classes": classes,
        "unchanged": unchanged,
        "unreadable": unreadable,
    })
}

/// Open the folder `dir` for writes with `options`, with expert mode on.
fn expert_writer(dir: &Path, options: Options) -> Folder {
    let folder = Folder::open(dir)
        .unwrap()
        .into_writer_with(options)
        .unwrap();
    folder.set_expert(true).unwrap();
    folder
}

#[test]
fn the_operations_fixture_store_opens() {
    // The end-to-end test of the window keeps its store in `E2E_STORE`.
    // Another run gets a directory that the test removes at its end.
    let temp;
    let dir = match std::env::var_os(E2E_STORE) {
        Some(dir) => PathBuf::from(dir),
        None => {
            temp = fresh_dir("operations-fixture");
            temp.to_path_buf()
        }
    };
    let source = write_dangling_store(&dir);
    let folder = Folder::open(&dir).unwrap();
    let report = operations::integrity(&folder, &mut go_on).unwrap();
    let references = report["references"].as_array().unwrap();
    assert_eq!(references.len(), 1, "{report}");
    assert_eq!(references[0]["oid"], json!(oid_repr(source)));
}

#[test]
fn the_integrity_panel_gives_the_report_of_verify() {
    let dir = fresh_dir("operations-integrity");
    let source = write_dangling_store(&dir);
    let folder = Folder::open(&dir).unwrap();

    let loupe = operations::integrity(&folder, &mut go_on).unwrap();
    let tool = zoe_convert::verify(folder.store(), None);
    assert_eq!(tool.problems(), 1, "{tool:?}");
    assert_eq!(loupe, tool.to_json(IdForm::Zodb, operations::FINDING_LIMIT));
    // The finding names the source object, so the window jumps to it.
    assert_eq!(
        loupe["references"],
        json!([{
            "oid": oid_repr(source),
            "tid": tid_repr(folder.last_tid()),
            "missing": oid_repr(MISSING),
        }])
    );

    // The walk stops when the progress function asks.
    let stopped = operations::integrity(&folder, &mut stop);
    assert!(matches!(stopped, Err(Error::Stopped)), "{stopped:?}");
}

#[test]
fn the_scrub_panel_gives_the_report_of_scrub() {
    let dir = fresh_dir("operations-scrub");
    write_store(&dir);
    let tid = damage_record(&dir, Oid(1));
    let folder = Folder::open(&dir).unwrap();

    let loupe = serde_json::to_value(operations::scrub(&folder, &mut go_on).unwrap()).unwrap();
    let Scrubbed::Done(tool) = folder.store().scrub(&mut |_| ControlFlow::Continue(())) else {
        panic!("the scrub stopped");
    };
    assert!(!tool.faults.is_empty(), "the damaged frame is no fault");
    assert_eq!(loupe["frames"], json!(tool.frames));
    assert_eq!(loupe["bytes"], json!(tool.bytes));
    assert_eq!(loupe["blob_files"], json!(tool.blob_files));
    assert_eq!(loupe["log_entries"], json!(tool.log_entries));
    let faults = loupe["faults"].as_array().unwrap();
    assert_eq!(faults.len(), tool.faults.len());
    for (shown, fault) in faults.iter().zip(&tool.faults) {
        assert_eq!(shown["space"], json!(fault.space.name()));
        assert_eq!(shown["problem"], json!(fault.problem));
        assert_eq!(shown["text"], json!(fault.to_string()));
    }
    // A fault of a record names its object.
    assert!(
        faults.iter().any(|fault| fault["space"] == json!("records")
            && fault["oid"] == json!(oid_repr(Oid(1)))
            && fault["tid"] == json!(tid_repr(tid))),
        "{loupe}"
    );

    let stopped = operations::scrub(&folder, &mut stop);
    assert!(matches!(stopped, Err(Error::Stopped)), "{stopped:?}");
}

#[test]
fn the_pack_panel_gives_the_dry_run_of_pack() {
    let dir = fresh_dir("operations-pack-dry-run");
    write_store(&dir);
    let folder = Folder::open(&dir).unwrap();
    let at = folder.last_tid();

    let loupe = serde_json::to_value(operations::pack_dry_run(&folder, at).unwrap()).unwrap();
    let tool = folder.store().pack_dry_run(at).unwrap();
    assert!(tool.records > 0, "the fixture has old revisions");
    assert_eq!(loupe, pack_json(at, &tool));

    // A tid after the last transaction packs at the last transaction.
    let after = Tid(at.0 + 1);
    let loupe = serde_json::to_value(operations::pack_dry_run(&folder, after).unwrap()).unwrap();
    assert_eq!(loupe, pack_json(at, &tool));
}

#[test]
fn the_rename_panel_gives_the_dry_run_of_rename_class() {
    let dir = fresh_dir("operations-rename-dry-run");
    write_store(&dir);
    let folder = Folder::open(&dir).unwrap();
    let map = ClassMap::parse(MAP).unwrap();

    let loupe = serde_json::to_value(operations::rename_preview(&folder, MAP).unwrap()).unwrap();
    let tool = zoe_convert::rename_classes(folder.store(), &map, "a preview", true).unwrap();
    assert!(tool.rewritten > 0, "the fixture has documents");
    assert_eq!(loupe, rename_json(&tool));

    // A map that does not parse names its line.
    let refused = operations::rename_preview(&folder, "app.content.Document\n");
    assert!(refused.is_err(), "{refused:?}");
}

#[test]
fn a_rename_through_loupe_writes_what_its_preview_shows() {
    let dir = fresh_dir("operations-rename");
    write_store(&dir);
    let folder = expert_writer(&dir, Options::default());
    let preview = serde_json::to_value(operations::rename_preview(&folder, MAP).unwrap()).unwrap();

    let renamed = operations::rename(&folder, MAP, "rename the documents", Write::Rename.word());
    let mut renamed = serde_json::to_value(renamed.unwrap()).unwrap();
    assert_eq!(renamed["dry_run"], json!(false));
    renamed["dry_run"] = json!(true);
    assert_eq!(renamed, preview);

    // The store holds the new class, and no current record names the old.
    let tool = zoe_convert::rename_classes(
        folder.store(),
        &ClassMap::parse(MAP).unwrap(),
        "again",
        true,
    )
    .unwrap();
    assert_eq!(tool.rewritten, 0, "{tool:?}");
    let last = folder.store().last_transaction();
    let rows: Vec<TxnMeta> = folder.store().txn_rows().map(Result::unwrap).collect();
    let row = rows.iter().find(|row| row.tid == last).unwrap();
    assert_eq!(&row.user[..], zoe_convert::RENAME_USER.as_bytes());
    assert_eq!(&row.description[..], b"rename the documents");
}

#[test]
fn a_pack_through_loupe_leaves_the_store_that_zoe_pack_leaves() {
    let (loupe_dir, tool_dir) = (
        fresh_dir("operations-pack"),
        fresh_dir("operations-zoe-pack"),
    );
    write_store(&loupe_dir);
    write_store(&tool_dir);

    let folder = expert_writer(&loupe_dir, operations::pack_options(&Options::default(), 0));
    let at = folder.last_tid();
    let mut steps = 0;
    let packed = operations::pack(&folder, at, Write::Pack.word(), &mut |_| {
        steps += 1;
        ControlFlow::Continue(())
    })
    .unwrap();
    assert!(steps > 0, "the pack gave no progress");
    drop(folder);

    let store = Store::open_with(&tool_dir, zoe_pack_options()).unwrap();
    let report = store.pack_full(at).unwrap();
    drop(store);

    assert!(report.records > 0, "the fixture has old revisions");
    assert_eq!(
        serde_json::to_value(packed).unwrap(),
        pack_json(at, &report)
    );
    assert_eq!(contents(&loupe_dir), contents(&tool_dir));
}

#[test]
fn a_revert_through_loupe_gives_the_store_back() {
    let dir = fresh_dir("operations-revert");
    write_store(&dir);
    let before = contents(&dir);

    // A pack with a retention window of one day.
    let folder = expert_writer(&dir, operations::pack_options(&Options::default(), 1));
    let at = folder.last_tid();
    operations::pack(&folder, at, Write::Pack.word(), &mut go_on).unwrap();
    let windows = serde_json::to_value(operations::windows(&folder).unwrap()).unwrap();
    let windows = windows.as_array().unwrap();
    assert_eq!(windows.len(), 1, "{windows:?}");
    assert_eq!(windows[0]["pack"], json!(tid_repr(at)));
    assert!(windows[0]["rows"].as_u64().unwrap() > 0, "{windows:?}");
    drop(folder);
    assert_ne!(contents(&dir), before, "the pack removed nothing");

    let folder = expert_writer(&dir, Options::default());
    let reverted = operations::revert(&folder, Write::Revert.word()).unwrap();
    let reverted = serde_json::to_value(reverted).unwrap();
    assert_eq!(reverted["pack"], json!(tid_repr(at)));
    assert!(reverted["records"].as_u64().unwrap() > 0, "{reverted}");
    drop(folder);
    assert_eq!(contents(&dir), before);
}

#[test]
fn a_chain_that_a_revert_made_incomplete_is_not_the_same_as_the_store() {
    let root = fresh_dir("operations-revert-chain");
    let (dir, backups) = (root.join("store"), root.join("backups"));
    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    // No object refers to the source of the dangling reference, so the
    // pack removes its only record.
    let removed = write_dangling_store(&dir);
    let folder = expert_writer(&dir, operations::pack_options(&Options::default(), 1));
    let at = folder.last_tid();
    let check = || {
        let check = operations::verify_backup(&folder, &backups, &scratch).unwrap();
        serde_json::to_value(check).unwrap()
    };

    // The chain starts after the pack, so it does not hold that record.
    operations::pack(&folder, at, Write::Pack.word(), &mut go_on).unwrap();
    assert!(folder.store().load(removed).is_err());
    operations::dump(&folder, &backups, Write::Dump.word()).unwrap();
    let packed = check();
    assert_eq!(packed["differences"], json!([]), "{packed}");
    assert_eq!(packed["missing"], json!(0), "{packed}");
    assert_eq!(packed["same"], json!(true), "{packed}");

    // The revert gives the record back. The check has no difference, and
    // counts what the chain lacks.
    operations::revert(&folder, Write::Revert.word()).unwrap();
    folder.store().load(removed).unwrap();
    let reverted = check();
    let open = || Ok::<_, zoe_convert::Error>(folder.store());
    let tool = zoe_convert::verify_backup(&backups, &scratch, open).unwrap();
    assert!(tool.missing > 0, "{tool:?}");
    assert_eq!(reverted["differences"], json!([]), "{reverted}");
    assert_eq!(reverted["missing"], json!(tool.missing), "{reverted}");
    assert_eq!(reverted["same"], json!(false), "{reverted}");
}

#[test]
fn the_check_of_the_dumps_gives_each_field_of_the_tool() {
    // The two values name each field of the report of the tool. So a new
    // field in that report does not compile here until this test has it.
    let check = BackupCheck {
        restored: Restored {
            dumps: 1,
            transactions: 2,
            records: 3,
            blobs: 4,
            sequences: 5,
            durable_rows: 6,
            deltas: 7,
            marks: 8,
            kept: 9,
            vectors: 10,
            vectors_left_out: 11,
            last_tid: Tid(12),
        },
        differences: vec!["a difference".to_owned()],
        missing: 13,
    };
    let state = serde_json::to_value(BackupState::from(check)).unwrap();
    // The keys are those of `zoe verify --backup --format json`, and
    // `same`.
    assert_eq!(
        state,
        json!({
            "dumps": 1,
            "last_tid": tid_repr(Tid(12)),
            "transactions": 2,
            "records": 3,
            "blobs": 4,
            "sequences": 5,
            "durable_rows": 6,
            "deltas": 7,
            "marks": 8,
            "kept": 9,
            "vectors": 10,
            "vectors_left_out": 11,
            "differences": ["a difference"],
            "missing": 13,
            "same": false,
        })
    );
}

#[test]
fn a_fork_made_by_loupe_reads_as_the_base_at_its_tid() {
    let root = fresh_dir("operations-fork");
    let (base, target) = (root.join("base"), root.join("fork"));
    let fixture = write_store(&base);
    // A tid in the middle of the history.
    let at = fixture.txns[fixture.txns.len() / 2].tid;
    let oids: BTreeSet<Oid> = fixture
        .created()
        .into_iter()
        .filter(|(_, created)| *created <= at)
        .map(|(oid, _)| oid)
        .collect();
    assert!(!oids.is_empty());

    // The objects of the base as of the tid.
    let folder = Folder::open(&base).unwrap();
    let view = folder.as_of(at);
    let expected: Vec<Value> = oids
        .iter()
        .map(|oid| serde_json::to_value(view.object(*oid).unwrap()).unwrap())
        .collect();
    let options = Options::default();
    drop(folder);
    let base_files = files(&base);

    let tid = operations::fork(&base, &options, &target, at).unwrap();
    assert_eq!(tid, at);
    assert_eq!(files(&base), base_files, "the fork changed the base");

    let fork = Folder::open(&target).unwrap();
    assert_eq!(fork.last_tid(), at);
    let base_of = fork.base().unwrap();
    assert_eq!(base_of.tid, at);
    let read: Vec<Value> = oids
        .iter()
        .map(|oid| serde_json::to_value(fork.object(*oid).unwrap()).unwrap())
        .collect();
    assert_eq!(read, expected);
    drop(fork);
    assert_eq!(files(&base), base_files, "the fork changed the base");

    // A target that holds files is refused, and stays as it is.
    let refused = operations::fork(&base, &options, &target, at);
    assert!(refused.is_err(), "{refused:?}");
}

#[test]
fn an_export_writes_the_file_of_zoe_export() {
    let dir = fresh_dir("operations-export");
    write_store(&dir);
    let out = fresh_dir("operations-export-files");
    let (loupe_file, tool_file) = (out.join("loupe.parquet"), out.join("zoe.parquet"));
    let attributes = vec!["title".to_owned(), "text".to_owned()];
    let folder = Folder::open(&dir).unwrap();

    let exported = operations::export(
        &folder,
        &loupe_file,
        "app.content.Document",
        &attributes,
        None,
    )
    .unwrap();
    let tool = zoe_convert::export_parquet(
        &folder,
        &tool_file,
        "app.content.Document",
        &attributes,
        None,
    )
    .unwrap();
    assert!(tool.rows > 0, "the fixture has documents");
    let exported = serde_json::to_value(exported).unwrap();
    assert_eq!(exported["rows"], json!(tool.rows));
    assert_eq!(exported["not_decoded"], json!(tool.not_decoded));
    assert_eq!(exported["tid"], json!(tid_repr(tool.tid)));
    assert_eq!(
        std::fs::read(&loupe_file).unwrap(),
        std::fs::read(&tool_file).unwrap()
    );
}

#[test]
fn a_writing_panel_without_expert_mode_or_its_confirmation_is_refused() {
    let dir = fresh_dir("operations-refused");
    write_store(&dir);
    let backups = fresh_dir("operations-refused-backups");
    // A writer open changes the files of the store, and no record.
    let before = contents(&dir);

    // Expert mode is off at each open.
    let folder = Folder::open(&dir)
        .unwrap()
        .into_writer_with(operations::pack_options(&Options::default(), 1))
        .unwrap();
    let at = folder.last_tid();
    let refused = [
        operations::pack(&folder, at, Write::Pack.word(), &mut go_on).map(|_| ()),
        operations::revert(&folder, Write::Revert.word()).map(|_| ()),
        operations::dump(&folder, &backups, Write::Dump.word()).map(|_| ()),
        operations::rename(&folder, MAP, "a rename", Write::Rename.word()).map(|_| ()),
    ];
    for result in refused {
        assert!(matches!(result, Err(Error::NotExpert)), "{result:?}");
    }

    // With expert mode on, each one needs its word.
    folder.set_expert(true).unwrap();
    let refused = [
        operations::pack(&folder, at, "yes", &mut go_on).map(|_| ()),
        operations::revert(&folder, "yes").map(|_| ()),
        operations::dump(&folder, &backups, "yes").map(|_| ()),
        operations::rename(&folder, MAP, "a rename", "yes").map(|_| ()),
    ];
    for result in refused {
        assert!(
            matches!(result, Err(Error::NotConfirmed { .. })),
            "{result:?}"
        );
    }
    drop(folder);
    assert_eq!(contents(&dir), before, "a refused panel wrote to the store");
    assert!(
        operations::dumps(&backups).unwrap().is_empty(),
        "a refused dump wrote a file"
    );

    // A folder for reads refuses the panels that write to the store.
    let before = files(&dir);
    let folder = Folder::open(&dir).unwrap();
    folder.set_expert(true).unwrap();
    let refused = [
        operations::pack(&folder, at, Write::Pack.word(), &mut go_on).map(|_| ()),
        operations::revert(&folder, Write::Revert.word()).map(|_| ()),
        operations::rename(&folder, MAP, "a rename", Write::Rename.word()).map(|_| ()),
    ];
    for result in refused {
        assert!(matches!(result, Err(Error::ReadOnly)), "{result:?}");
    }
    drop(folder);
    assert_eq!(files(&dir), before, "a refused panel wrote to the store");
}

#[test]
fn the_reading_panels_change_no_byte_of_the_store() {
    let dir = fresh_dir("operations-reading");
    write_dangling_store(&dir);
    let work = fresh_dir("operations-reading-work");
    let (backups, scratch) = (work.join("backups"), work.join("scratch"));
    std::fs::create_dir_all(&scratch).unwrap();
    let before = files(&dir);

    let folder = Folder::open(&dir).unwrap();
    let at = folder.last_tid();
    operations::integrity(&folder, &mut go_on).unwrap();
    operations::scrub(&folder, &mut go_on).unwrap();
    operations::pack_dry_run(&folder, at).unwrap();
    operations::windows(&folder).unwrap();
    operations::rename_preview(&folder, MAP).unwrap();
    operations::export(
        &folder,
        &work.join("documents.parquet"),
        "app.content.Document",
        &["title".to_owned()],
        Some(at),
    )
    .unwrap();

    // A new dump writes into the backup directory only. The folder stays
    // open for reads.
    folder.set_expert(true).unwrap();
    let dumped = operations::dump(&folder, &backups, Write::Dump.word()).unwrap();
    let dumped = serde_json::to_value(dumped).unwrap();
    assert_eq!(dumped["last"], json!(tid_repr(at)));
    assert!(!folder.is_writer());
    let dumps = serde_json::to_value(operations::dumps(&backups).unwrap()).unwrap();
    let dumps = dumps.as_array().unwrap();
    assert_eq!(dumps.len(), 1, "{dumps:?}");
    assert_eq!(dumps[0]["after"], json!(tid_repr(Tid::ZERO)));
    assert_eq!(dumps[0]["last"], json!(tid_repr(at)));
    assert_eq!(dumps[0]["problem"], Value::Null);
    let check = operations::verify_backup(&folder, &backups, &scratch).unwrap();
    let check = serde_json::to_value(check).unwrap();
    assert_eq!(check["differences"], json!([]), "{check}");
    assert_eq!(check["last_tid"], json!(tid_repr(at)));
    drop(folder);

    assert_eq!(files(&dir), before, "a reading panel wrote to the store");
}

#[test]
fn a_pack_through_loupe_runs_in_the_batches_of_zoe_pack() {
    let options = operations::pack_options(&Options::default(), 3);
    assert_eq!(options.pack_step, operations::PACK_BATCH);
    assert_eq!(options.pack_pause, std::time::Duration::ZERO);
    assert!(options.pack_gc && options.pack_keep);
    assert_eq!(options.pack_retention, 3);
}

#[test]
fn a_revert_needs_the_window_of_the_last_pack() {
    let dir = fresh_dir("operations-revert-window");
    write_store(&dir);

    // A store that was never packed has no window to give back.
    let folder = Folder::open(&dir).unwrap();
    assert!(operations::windows(&folder).unwrap().is_empty());
    let refused = operations::revert_window(&folder);
    assert!(matches!(refused, Err(Error::Tool { .. })), "{refused:?}");
    drop(folder);

    // A pack with a retention window: a revert gives that window back.
    let folder = expert_writer(&dir, operations::pack_options(&Options::default(), 1));
    let first = folder.last_tid();
    operations::pack(&folder, first, Write::Pack.word(), &mut go_on).unwrap();
    assert_eq!(operations::revert_window(&folder).unwrap(), first);
    let windows = serde_json::to_value(operations::windows(&folder).unwrap()).unwrap();
    assert_eq!(windows[0]["revert"], json!(true), "{windows}");

    // A later pack without a window moves the watermark past the window.
    let oid = folder.store().new_oid().unwrap();
    let mut txn = folder
        .store()
        .tpc_begin(b"someone", b"one more", b"")
        .unwrap();
    txn.store(oid, Tid::ZERO, &mapping(&[])).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    drop(folder);
    let folder = expert_writer(&dir, operations::pack_options(&Options::default(), 0));
    let second = folder.last_tid();
    operations::pack(&folder, second, Write::Pack.word(), &mut go_on).unwrap();
    let windows = serde_json::to_value(operations::windows(&folder).unwrap()).unwrap();
    assert_eq!(windows.as_array().unwrap().len(), 1, "{windows}");
    assert_eq!(windows[0]["pack"], json!(tid_repr(first)));
    assert_eq!(windows[0]["revert"], json!(false), "{windows}");
    drop(folder);

    // The revert is refused before it writes anything.
    let before = contents(&dir);
    let folder = expert_writer(&dir, Options::default());
    let refused = operations::revert_window(&folder);
    assert!(matches!(refused, Err(Error::Tool { .. })), "{refused:?}");
    let refused = operations::revert(&folder, Write::Revert.word());
    assert!(matches!(refused, Err(Error::Tool { .. })), "{refused:?}");
    drop(folder);
    assert_eq!(
        contents(&dir),
        before,
        "a refused revert wrote to the store"
    );
}

#[test]
fn a_rename_refuses_a_map_that_does_not_parse_before_it_writes() {
    let refused = operations::class_map("app.content.Document");
    assert!(matches!(refused, Err(Error::Tool { .. })), "{refused:?}");

    let dir = fresh_dir("operations-rename-map");
    write_store(&dir);
    let before = contents(&dir);
    let folder = expert_writer(&dir, Options::default());
    let refused = operations::rename(&folder, "no map", "a rename", Write::Rename.word());
    assert!(matches!(refused, Err(Error::Tool { .. })), "{refused:?}");
    drop(folder);
    assert_eq!(
        contents(&dir),
        before,
        "a refused rename wrote to the store"
    );
}

#[test]
fn the_integrity_panel_refuses_a_blob_directory_without_a_layout_as_zoe_verify_does() {
    let dir = fresh_dir("operations-blob-dir");
    write_store(&dir);
    let store = Store::open(&dir).unwrap();
    let oid = store.new_oid().unwrap();
    let mut txn = store.tpc_begin(b"someone", b"a blob", b"").unwrap();
    let mut file = store.new_blob_file().unwrap();
    std::io::Write::write_all(&mut file, b"the bytes of a blob").unwrap();
    txn.store_blob(
        oid,
        Tid::ZERO,
        b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.",
        file,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    drop(store);

    // The blob directory of the store is not where the open looks.
    let moved = fresh_dir("operations-blob-dir-moved");
    std::fs::rename(dir.join("blobs"), moved.join("blobs")).unwrap();
    let folder = Folder::open(&dir).unwrap();
    let Err(ZoeError::MissingBlobDir { path }) = folder.store().check_blob_dir() else {
        panic!("the store has a blob record and no blob directory");
    };
    let expected = format!(
        "{}: {}",
        folder.path().display(),
        zoe_convert::missing_blob_dir(&path)
    );
    match operations::integrity(&folder, &mut go_on) {
        Err(Error::Tool { message }) => assert_eq!(message, expected),
        other => panic!("the check ran without its blob directory: {other:?}"),
    }
}

#[test]
fn a_panel_writes_no_file_in_the_folders_of_the_store() {
    let root = fresh_dir("operations-targets");
    let dir = root.join("store");
    write_store(&dir);
    let outside = root.join("outside");
    std::fs::create_dir(&outside).unwrap();
    let before = files(&dir);
    let folder = Folder::open(&dir).unwrap();
    let attributes = ["title".to_owned()];

    // A file of the store, a new file in its folder, and the same file
    // through a symbolic link: the export refuses each one.
    let link = root.join("link");
    std::os::unix::fs::symlink(&dir, &link).unwrap();
    for target in [
        dir.join("zoe.redb"),
        dir.join("export.parquet"),
        dir.join("new").join("export.parquet"),
        link.join("zoe.redb"),
    ] {
        let refused =
            operations::export(&folder, &target, "app.content.Document", &attributes, None);
        assert!(
            matches!(refused, Err(Error::Tool { .. })),
            "{target:?}: {refused:?}"
        );
        let refused = operations::check_target(&folder, &target);
        assert!(
            matches!(refused, Err(Error::Tool { .. })),
            "{target:?}: {refused:?}"
        );
    }
    operations::check_target(&folder, &outside.join("export.parquet")).unwrap();

    // A fork needs a missing or empty folder outside the store.
    let file = outside.join("a file");
    std::fs::write(&file, b"bytes").unwrap();
    let full = root.join("full");
    std::fs::create_dir(&full).unwrap();
    std::fs::write(full.join("a file"), b"bytes").unwrap();
    for target in [dir.join("fork"), file.clone(), full.clone()] {
        let refused = operations::check_fork_target(&folder, &target);
        assert!(
            matches!(refused, Err(Error::Tool { .. })),
            "{target:?}: {refused:?}"
        );
    }
    operations::check_fork_target(&folder, &root.join("missing")).unwrap();
    operations::check_fork_target(&folder, &outside).unwrap_err();
    let empty = root.join("empty");
    std::fs::create_dir(&empty).unwrap();
    operations::check_fork_target(&folder, &empty).unwrap();
    let at = folder.last_tid();
    drop(folder);

    let refused = operations::fork(&dir, &Options::default(), &dir.join("fork"), at);
    assert!(matches!(refused, Err(Error::Tool { .. })), "{refused:?}");
    assert_eq!(files(&dir), before, "a refused target changed the store");
    assert_eq!(std::fs::read(&file).unwrap(), b"bytes");
}
