//! A check of the dumps keeps the directories of a check whose process
//! runs, and removes those of a check whose process is gone.
//!
//! The test spawns `cat`. Until a child passes its `exec`, it holds a copy
//! of each descriptor of the test process, so it also holds each `flock`
//! of the other tests. A test that then takes such a lock again gets
//! `Locked`. So this test has its own process, and it takes its locks only
//! after each child passed its `exec`.

use std::fs;
use std::io::{Read, Write};
use std::process::{Child, Command, Stdio};

use zoe_convert::{Error, backup, verify_backup};
use zoe_core::{Oid, Store, Tid};

mod support;
use support::fresh_dir;

/// The prefix of the directory of a check, as `zoe-convert` names it.
const CHECK_PREFIX: &str = "zoe-backup-check-";

/// The suffix of the work directory of the restore of a check.
const WORK_SUFFIX: &str = ".restore";

/// Spawn `cat`, and return when it passed its `exec`: it echoes one byte.
fn running_cat() -> Child {
    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(b"x").unwrap();
    let mut echo = [0; 1];
    child
        .stdout
        .as_mut()
        .unwrap()
        .read_exact(&mut echo)
        .unwrap();
    child
}

#[test]
fn a_check_keeps_the_directories_of_a_check_that_runs() {
    let dir = fresh_dir("backup-live");
    let mut running = running_cat();
    let mut ended = running_cat();
    drop(ended.stdin.take());
    ended.wait().unwrap();

    let (source, dumps, scratch) = (dir.join("source"), dir.join("dumps"), dir.join("scratch"));
    let store = Store::open(&source).unwrap();
    let mut txn = store
        .tpc_begin_restore(Tid(100), b"user", b"one", b"")
        .unwrap();
    txn.restore(Oid(1), Some(&b"one"[..])).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    backup(&store, &dumps).unwrap();

    let live = scratch.join(format!("{CHECK_PREFIX}{}-0", running.id()));
    let live_work = scratch.join(format!("{CHECK_PREFIX}{}-1{WORK_SUFFIX}", running.id()));
    // The process 1 always runs. A test that does not run as root has no
    // right to signal it.
    let first = scratch.join(format!("{CHECK_PREFIX}1-0"));
    let gone = scratch.join(format!("{CHECK_PREFIX}{}-0", ended.id()));
    for path in [&live, &live_work, &first, &gone] {
        fs::create_dir_all(path.join("inside")).unwrap();
    }
    verify_backup(&dumps, &scratch, || Ok::<_, Error>(&store)).unwrap();
    let kept = [&live, &live_work, &first, &gone].map(|path| path.exists());
    drop(running.stdin.take());
    running.wait().unwrap();
    assert_eq!(kept, [true, true, true, false]);
}
