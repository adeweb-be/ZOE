//! Acceptance test of the retention window through `zoe pack` and `zoe
//! serve` (ADR 0066, sections 1, 3 and 6).
//!
//! `zoe pack --pack-retention N` moves the rows that it removes into a
//! window, and its report names the window. A dry run names it and writes
//! none. `zoe verify` reports the window. `zoe pack --revert` gives the
//! rows back and exits with 0; without a window to revert it exits with 1
//! and changes nothing; with `--days` or `--dry-run`, and without both
//! `--days` and `--revert`, it exits with 2.
//!
//! Through `zoe serve --pack-retention N`, the pack of a ZEO client moves
//! the rows into the window, so `loadSerial` no longer reads them, and
//! `zoe pack --revert` gives them back after the stop. The close of a
//! window at its close time by the sweep of `zoe serve` runs with a
//! simulated clock in the unit tests of `protocol::sweep`, because the
//! sweep of the process runs once a minute on the system clock.
//!
//! A header of a window with one flipped bit is a finding (ADR 0066,
//! section 3): the writer open fails with `Format`, and its message names
//! the pack tid and `zoe scrub`; `zoe scrub` and `zoe verify` exit with 1
//! and name the header; `zoe pack --revert` exits with 1. A header in the
//! state reverting opens only for the revert. No command changes a byte
//! of the store.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use zoe_client::{Client, Error, Options, Tokio};
use zoe_core::testing::{
    self,
    format::{KeySpace, MAIN_BRANCH, encode_frame, window},
};
use zoe_core::{Oid, Store, Tid, WindowState, ZoeError};

mod common;

use common::{Server, Value, assert_exit, fresh_dir, record, s, zoe};

/// Commit `value` for `oid` over `serial` in `store`, and return the tid of
/// the commit.
fn commit_in(store: &Store, oid: Oid, serial: Tid, value: &[u8]) -> Tid {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(oid, serial, &record(value)).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Return the line of `report` that starts with `head`, after its spaces.
fn line<'a>(report: &'a str, head: &str) -> &'a str {
    report
        .lines()
        .map(str::trim_start)
        .find(|line| line.starts_with(head))
        .unwrap_or_else(|| panic!("no line {head:?} in {report}"))
}

/// Return the bytes of each file of the store in `dir`, by name.
fn files(dir: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file())
        .map(|path| {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            (name, std::fs::read(&path).unwrap())
        })
        .collect();
    files.sort();
    files
}

/// A boolean option that the command line or its twin sets to false is not
/// the option. So `--revert=false` and `ZOE_REVERT=false` without `--days`
/// are usage errors that change nothing, and never a pack at 0 days.
/// `--revert=false` with `--days` packs, and `--revert` with
/// `--dry-run=false` reverts.
#[test]
fn a_revert_option_of_false_is_a_pack_that_needs_its_days() {
    let dir = fresh_dir("pack-retention-false");
    let path = dir.join("store");
    let (oid, first) = {
        let store = common::open_store(&path);
        let oid = store.new_oid().unwrap();
        let first = commit_in(&store, oid, Tid(0), b"1");
        commit_in(&store, oid, first, b"2");
        (oid, first)
    };
    let pack = |args: &[&str], env: &[(&str, &str)]| {
        let mut all = vec!["pack", "--path", s(&path)];
        all.extend_from_slice(args);
        zoe(&all, env)
    };

    let before = files(&path);
    for (args, env) in [
        (&["--revert=false"][..], &[][..]),
        (&[][..], &[("ZOE_REVERT", "false")][..]),
        (&["--revert=false", "--dry-run"][..], &[][..]),
    ] {
        let refused = pack(args, env);
        assert_exit(&refused, 2, &format!("{args:?} {env:?}"));
        let message = String::from_utf8(refused.stderr).unwrap();
        assert!(message.contains("--days"), "{message}");
    }
    assert_eq!(files(&path), before);
    assert!(common::open_store(&path).load_serial(oid, first).is_ok());

    // --revert with --dry-run=false is a revert: without a window it fails
    // with 1, not with a usage error.
    assert_exit(&pack(&["--revert", "--dry-run=false"], &[]), 1, "a revert");

    // --revert=false with --days is a pack.
    assert_exit(&pack(&["--days", "0", "--revert=false"], &[]), 0, "a pack");
    assert!(common::open_store(&path).load_serial(oid, first).is_err());
}

#[test]
fn zoe_pack_reverts_its_window_with_its_exit_codes() {
    let dir = fresh_dir("pack-retention-cli");
    let path = dir.join("store");
    // Three revisions of an object that no reader reaches: a pack at the
    // last tid removes each of them.
    let (oid, revisions) = {
        let store = common::open_store(&path);
        let oid = store.new_oid().unwrap();
        let first = commit_in(&store, oid, Tid(0), b"1");
        let second = commit_in(&store, oid, first, b"2");
        let third = commit_in(&store, oid, second, b"3");
        (oid, [first, second, third])
    };
    let pack = |args: &[&str], env: &[(&str, &str)]| {
        let mut all = vec!["pack", "--path", s(&path)];
        all.extend_from_slice(args);
        zoe(&all, env)
    };

    // Usage errors change nothing: --revert with --days or --dry-run, and
    // a pack without --days.
    let before = files(&path);
    for args in [
        &["--revert", "--days", "0"][..],
        &["--revert", "--dry-run"][..],
        &[][..],
    ] {
        assert_exit(&pack(args, &[]), 2, &format!("{args:?}"));
    }
    assert_eq!(files(&path), before);
    // A revert without a window fails with 1 and gives back nothing.
    let refused = pack(&["--revert"], &[]);
    assert_exit(&refused, 1, "a revert without a window");
    let message = String::from_utf8(refused.stderr).unwrap();
    assert!(message.starts_with("zoe pack:"), "{message}");
    assert_eq!(
        common::open_store(&path).pack_watermark().unwrap(),
        Tid::ZERO
    );

    // The dry run names the window that the pack would open, and writes
    // none.
    let dry = pack(&["--days", "0", "--pack-retention", "7", "--dry-run"], &[]);
    assert_exit(&dry, 0, "the dry run");
    let report = String::from_utf8(dry.stdout).unwrap();
    let window = line(&report, "window ");
    assert!(window.starts_with("window   the rows go into"), "{report}");
    assert!(common::open_store(&path).pack_windows().unwrap().is_empty());

    // The pack, with the twin, moves the revisions into the window.
    let packed = pack(&["--days", "0"], &[("ZOE_PACK_RETENTION", "7")]);
    assert_exit(&packed, 0, "the pack");
    let report = String::from_utf8(packed.stdout).unwrap();
    assert_eq!(line(&report, "window "), window, "{report}");
    let pack_tid = {
        let store = common::open_store(&path);
        for tid in revisions {
            assert!(store.load_serial(oid, tid).is_err(), "{tid:?}");
        }
        let windows = store.pack_windows().unwrap();
        assert_eq!(windows.len(), 1, "{windows:?}");
        let header = windows[0].header.unwrap();
        assert_eq!(header.state, WindowState::Open);
        assert_eq!(header.close - header.time, 7 * 86_400_000);
        windows[0].pack
    };
    assert!(window.ends_with(&pack_tid.hex()), "{report}");

    // `zoe verify` reports the window and finds nothing.
    let verified = zoe(&["verify", "--path", s(&path)], &[]);
    assert_exit(&verified, 0, "zoe verify");
    let report = String::from_utf8(verified.stdout).unwrap();
    let head = format!("window of {}: packed ", pack_tid.hex());
    assert!(line(&report, &head).contains(", open, "), "{report}");

    // The revert gives back each revision, and the twin `ZOE_REVERT` gives
    // the same flag.
    let reverted = pack(&[], &[("ZOE_REVERT", "true")]);
    assert_exit(&reverted, 0, "the revert");
    let report = String::from_utf8(reverted.stdout).unwrap();
    assert_eq!(line(&report, "records "), "records  3", "{report}");
    {
        let store = common::open_store(&path);
        for (tid, value) in revisions.into_iter().zip([b"1", b"2", b"3"]) {
            assert_eq!(store.load_serial(oid, tid).unwrap(), record(value));
        }
        assert!(store.pack_windows().unwrap().is_empty());
        assert_eq!(store.pack_watermark().unwrap(), Tid::ZERO);
    }

    // A second revert finds no window.
    assert_exit(&pack(&["--revert"], &[]), 1, "a second revert");
}

/// Return the bytes of each file under `dir`, at any depth, by its path
/// under `dir`.
fn tree(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(next) = dirs.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let name = path.strip_prefix(dir).unwrap().display().to_string();
                files.push((name, std::fs::read(&path).unwrap()));
            }
        }
    }
    files.sort();
    files
}

/// Make a store in `path` with three revisions of an object that no reader
/// reaches, and pack it with a retention of 7 days: the revisions go into
/// the window. Return the oid, the tids of the revisions and the pack tid.
fn packed_with_window(path: &Path) -> (Oid, [Tid; 3], Tid) {
    let (oid, revisions) = {
        let store = common::open_store(path);
        let oid = store.new_oid().unwrap();
        let first = commit_in(&store, oid, Tid(0), b"1");
        let second = commit_in(&store, oid, first, b"2");
        let third = commit_in(&store, oid, second, b"3");
        (oid, [first, second, third])
    };
    let packed = zoe(
        &[
            "pack",
            "--path",
            s(path),
            "--days",
            "0",
            "--pack-retention",
            "7",
        ],
        &[],
    );
    assert_exit(&packed, 0, "the pack");
    let store = common::open_store(path);
    let windows = store.pack_windows().unwrap();
    assert_eq!(windows.len(), 1, "{windows:?}");
    (oid, revisions, windows[0].pack)
}

/// Return the text of the output `bytes`.
fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[test]
fn a_damaged_header_is_a_finding_of_zoe_scrub_and_zoe_verify() {
    let dir = fresh_dir("pack-retention-damaged-header");
    let path = dir.join("store");
    let (_, _, pack) = packed_with_window(&path);
    let key = window::header_key(pack);
    {
        let store = common::open_store(&path);
        let mut frame = testing::read_window_frame(&store, &key).unwrap();
        let last = frame.len() - 1;
        frame[last] ^= 0x01;
        testing::write_window_frame(&store, &key, Some(&frame)).unwrap();
    }

    // The writer open refuses the store, and names the pack tid and the
    // scrub.
    let opened = {
        let _spawn = common::spawn_lock();
        Store::open(&path)
    };
    match opened {
        Err(ZoeError::Format(message)) => {
            assert!(message.contains(&pack.hex()), "{message}");
            assert!(message.contains("zoe scrub"), "{message}");
            assert!(!message.contains("zoe pack --revert"), "{message}");
        }
        other => panic!("{:?}", other.map(|_| ())),
    }
    // redb writes its own state at the close of a refused writer open
    // (ADR 0033). The snapshot comes after that open, so the commands
    // below must change no byte.
    let before = tree(&path);

    // `zoe scrub` opens the store and names the header.
    let scrubbed = zoe(&["scrub", "--path", s(&path)], &[]);
    assert_exit(&scrubbed, 1, "zoe scrub");
    let report = text(&scrubbed.stdout);
    let header = format!("pack_window the header of the window of {}: ", pack.hex());
    assert!(report.contains("Faults: 1\n"), "{report}");
    assert!(report.contains(&header), "{report}");

    // `zoe verify` opens the store and names the header too.
    let verified = zoe(&["verify", "--path", s(&path)], &[]);
    assert_exit(&verified, 1, "zoe verify");
    let report = text(&verified.stdout);
    assert!(report.contains("Findings: 1\n"), "{report}");
    let finding = format!("tid {}: the retention window: the header", pack.hex());
    assert!(report.contains(&finding), "{report}");
    let line = format!("window of {}: the header does not read", pack.hex());
    assert!(report.contains(&line), "{report}");

    // The revert refuses the store.
    let reverted = zoe(&["pack", "--path", s(&path), "--revert"], &[]);
    assert_exit(&reverted, 1, "zoe pack --revert");
    let message = text(&reverted.stderr);
    assert!(message.contains(&pack.hex()), "{message}");
    assert!(message.contains("zoe scrub"), "{message}");

    assert!(tree(&path) == before, "a command changed the store");
}

#[test]
fn a_header_in_the_state_reverting_opens_only_for_the_revert() {
    let dir = fresh_dir("pack-retention-reverting-header");
    let path = dir.join("store");
    let (oid, revisions, pack) = packed_with_window(&path);
    let key = window::header_key(pack);
    {
        let store = common::open_store(&path);
        let header = store.pack_windows().unwrap()[0].header.unwrap();
        let reverting = zoe_core::WindowHeader {
            state: WindowState::Reverting,
            ..header
        };
        let frame = encode_frame(
            KeySpace::PackWindow,
            &key,
            MAIN_BRANCH,
            Tid::ZERO,
            &reverting.encode(),
        );
        testing::write_window_frame(&store, &key, Some(&frame)).unwrap();
    }

    let opened = {
        let _spawn = common::spawn_lock();
        Store::open(&path)
    };
    match opened {
        Err(ZoeError::Format(message)) => {
            assert!(message.contains("zoe pack --revert"), "{message}");
        }
        other => panic!("{:?}", other.map(|_| ())),
    }
    // The snapshot comes after the refused writer open (ADR 0033).
    let before = tree(&path);
    for command in ["scrub", "verify"] {
        let refused = zoe(&[command, "--path", s(&path)], &[]);
        assert_exit(&refused, 1, command);
        let message = text(&refused.stderr);
        assert!(
            message.contains("zoe pack --revert"),
            "{command}: {message}"
        );
    }
    assert!(tree(&path) == before, "a command changed the store");

    // The revert opens the store and gives back each revision.
    let reverted = zoe(&["pack", "--path", s(&path), "--revert"], &[]);
    assert_exit(&reverted, 0, "zoe pack --revert");
    let store = common::open_store(&path);
    for (tid, value) in revisions.into_iter().zip([b"1", b"2", b"3"]) {
        assert_eq!(store.load_serial(oid, tid).unwrap(), record(value));
    }
    assert!(store.pack_windows().unwrap().is_empty());
}

/// Commit `value` for `oid` over `serial` through `client`, and return the
/// tid of the commit.
async fn commit(client: &Client, oid: Oid, serial: Tid, value: &[u8]) -> Tid {
    let mut txn = client.begin(b"", b"", b"").await.unwrap();
    txn.store(oid, serial, &record(value)).await.unwrap();
    txn.vote().await.unwrap();
    txn.finish().await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pack_of_a_zeo_client_moves_into_the_window_of_zoe_serve() {
    let dir = fresh_dir("pack-retention-serve");
    let path = dir.join("store");
    let mut server = Server::start(&["--path", s(&path), "--pack-retention", "7"], &[]);
    let client = Client::open(Arc::new(Tokio), server.addr, "1", &Options::default())
        .await
        .unwrap();

    let oid = client.new_oids(1).await.unwrap()[0];
    let first = commit(&client, oid, Tid(0), b"1").await;
    let second = commit(&client, oid, first, b"2").await;
    let packed = client
        .call("pack", vec![Value::F64(4.0e9), Value::Boolean(true)])
        .await;
    assert_eq!(packed.unwrap(), Value::Nil);
    for tid in [first, second] {
        match client.load_serial(oid, tid).await {
            Err(Error::Server { class, .. }) => {
                assert_eq!(class, "ZODB.POSException.POSKeyError");
            }
            other => panic!("{tid:?}: {other:?}"),
        }
    }
    drop(client);
    let (status, _) = server.terminate(Duration::from_secs(30));
    assert!(status.success(), "{status:?}");

    {
        let store = common::open_store(&path);
        let windows = store.pack_windows().unwrap();
        assert_eq!(windows.len(), 1, "{windows:?}");
        assert!(windows[0].rows >= 2, "{windows:?}");
        assert_eq!(windows[0].header.unwrap().state, WindowState::Open);
    }
    let reverted = zoe(&["pack", "--path", s(&path), "--revert"], &[]);
    assert_exit(&reverted, 0, "the revert");
    let store = common::open_store(&path);
    assert_eq!(store.load_serial(oid, first).unwrap(), record(b"1"));
    assert_eq!(store.load_serial(oid, second).unwrap(), record(b"2"));
    assert!(store.pack_windows().unwrap().is_empty());
}
