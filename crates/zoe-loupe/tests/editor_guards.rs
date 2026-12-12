//! The guards of the write path of Loupe, on a folder and on a server that
//! is not `zoe serve`.
//!
//! `Editor::write` checks expert mode and the description itself, so a
//! caller that skips `commit` writes nothing either. A vote that merges
//! the record of the draft with a later change is a conflict, and writes
//! nothing: Loupe shows a conflict and never resolves it. A new blob file
//! from a path commits only when it is the file of the dry run. A classic
//! ZEO server has no expert mode.

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::thread;

use rmpv::Value;
use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{Draft, Edit, Editor, Error, Folder, Server, Settings, Typed, Upload};

/// The record of an `IIBucket` of `items`, as ZODB's pickler writes it.
fn bucket(items: &[(u8, u8)]) -> Vec<u8> {
    let mut record = b"\x80\x03cBTrees.IIBTree\nIIBucket\nq\x00.\x80\x03(".to_vec();
    for (key, value) in items {
        record.extend([b'K', *key, b'K', *value]);
    }
    record.extend(b"tq\x01\x85q\x02.");
    record
}

/// Commit `record` for `oid` over `serial` in `store`, and return the tid.
fn commit(store: &Store, oid: Oid, serial: Tid, record: &[u8]) -> Tid {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(oid, serial, record).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// A new store in `dir` with the bucket `{1: 1, 2: 2}` at the oid 1, open
/// as a folder that writes.
fn bucket_folder(dir: &Path) -> Folder {
    {
        let store = Store::open(dir).unwrap();
        commit(&store, Oid(1), Tid(0), &bucket(&[(1, 1), (2, 2)]));
    }
    let folder = Folder::open(dir).unwrap().into_writer().unwrap();
    assert!(folder.is_writer());
    folder
}

fn set(at: &str, value: Typed) -> Edit {
    Edit::Set {
        at: at.to_owned(),
        value,
    }
}

#[test]
fn write_checks_expert_mode_and_the_description_itself() {
    let dir = common::fresh_dir("guards-write");
    let folder = bucket_folder(&dir);
    let editor: &dyn Editor = &folder;
    let read = folder.object(Oid(1)).unwrap().serial;
    let before = folder.last_tid();
    let draft = Draft {
        oid: Oid(1),
        serial: read,
        record: bucket(&[(1, 1), (2, 5)]),
        blob: None,
    };

    // A direct call of the trait, past `commit`, without expert mode.
    assert!(!editor.expert());
    let refused = editor.write(&draft, None, "edit");
    assert!(matches!(refused, Err(Error::NotExpert)), "{refused:?}");

    // In expert mode, an empty description.
    editor.set_expert(true).unwrap();
    for description in ["", " \n\t"] {
        let refused = editor.write(&draft, None, description);
        assert!(
            matches!(refused, Err(Error::EmptyDescription)),
            "{refused:?}"
        );
    }
    assert_eq!(folder.last_tid(), before);

    // With both, the write commits.
    let tid = editor.write(&draft, None, "edit").unwrap();
    assert!(tid > before);

    // A folder that is not open for writes refuses the write.
    drop(folder);
    let reader = Folder::open(&dir).unwrap();
    let editor: &dyn Editor = &reader;
    editor.set_expert(true).unwrap();
    let draft = Draft {
        serial: tid,
        ..draft
    };
    let refused = editor.write(&draft, None, "edit");
    assert!(matches!(refused, Err(Error::ReadOnly)), "{refused:?}");
    assert_eq!(reader.last_tid(), tid);
}

#[test]
fn a_vote_that_merges_a_stale_bucket_is_a_conflict_and_writes_nothing() {
    let dir = common::fresh_dir("guards-merge");
    let folder = bucket_folder(&dir);
    folder.set_expert(true).unwrap();
    let editor: &dyn Editor = &folder;
    let read = folder.object(Oid(1)).unwrap().serial;
    let draft = editor
        .update(Oid(1), read, &[set("/0/3", Typed::Int("5".into()))])
        .unwrap();
    assert_eq!(draft.record, bucket(&[(1, 1), (2, 5)]));

    // Another transaction adds a key. Tier 1 of the store merges the two
    // changes, so the vote of the draft passes with a merged record.
    let store = folder.store();
    let other = commit(store, Oid(1), read, &bucket(&[(1, 1), (2, 2), (3, 3)]));
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(1), read, &draft.record).unwrap();
    txn.vote().unwrap();
    assert_eq!(txn.natively_resolved(), [Oid(1)]);
    txn.abort();

    let failed = editor.commit(&draft, "edit a stale bucket");
    assert!(
        matches!(failed, Err(Error::Conflict { oid, .. }) if oid == Oid(1)),
        "{failed:?}"
    );
    assert_eq!(folder.last_tid(), other);
    assert_eq!(
        store.load_serial(Oid(1), other).unwrap(),
        bucket(&[(1, 1), (2, 2), (3, 3)])
    );
    assert_eq!(folder.history(Oid(1)).unwrap().len(), 2);
    assert!(editor.dry_run(&draft, None).unwrap().changed);
}

#[test]
fn a_new_blob_file_commits_only_as_the_dry_run_read_it() {
    let dir = common::fresh_dir("guards-blob");
    let files = common::fresh_dir("guards-blob-files");
    let folder = bucket_folder(&dir);
    folder.set_expert(true).unwrap();
    let editor: &dyn Editor = &folder;
    let blob_record = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";
    let store = folder.store();
    let oid = store.new_oid().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"old bytes").unwrap();
    txn.store_blob(oid, Tid(0), blob_record, file).unwrap();
    txn.vote().unwrap();
    let first = txn.finish().unwrap();

    // A file of several chunks.
    let path = files.join("new.bin");
    let bytes: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(&path, &bytes).unwrap();
    let upload = Upload::read(&path).unwrap();
    let draft = editor.replace_blob_file(oid, first).unwrap();
    assert_eq!(draft.blob, None);
    let dry = editor.dry_run_file(&draft, &upload, None).unwrap();
    assert_eq!(dry.blob, Some(bytes.len() as u64));
    assert_eq!(dry.hash.as_deref(), Some(upload.hash.as_str()));

    // One byte changes after the dry run: the commit writes nothing.
    let mut changed = bytes.clone();
    changed[100_000] ^= 1;
    std::fs::write(&path, &changed).unwrap();
    let refused = editor.commit_file(&draft, &upload, "replace the file");
    assert!(
        matches!(refused, Err(Error::FileChanged { .. })),
        "{refused:?}"
    );
    assert_eq!(folder.last_tid(), first);
    // The gates of a commit hold for a file too.
    assert!(matches!(
        editor.commit_file(&draft, &upload, ""),
        Err(Error::EmptyDescription)
    ));

    // The file of the dry run commits.
    std::fs::write(&path, &bytes).unwrap();
    let tid = editor
        .commit_file(&draft, &upload, "replace the file")
        .unwrap();
    let mut read = Vec::new();
    store
        .open_blob(oid, tid)
        .unwrap()
        .read_to_end(&mut read)
        .unwrap();
    assert_eq!(read, bytes);
    assert_eq!(store.load_serial(oid, tid).unwrap(), blob_record);
}

/// Write the frame `bytes` to `stream`: its length, then the bytes.
fn write_frame(stream: &mut TcpStream, bytes: &[u8]) {
    stream
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(bytes).unwrap();
}

/// Read a frame from `stream`, or `None` at the end of the stream.
fn read_frame(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut length = [0; 4];
    stream.read_exact(&mut length).ok()?;
    let mut bytes = vec![0; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut bytes).ok()?;
    Some(bytes)
}

/// Send the reply `result` to the call `id`.
fn reply(stream: &mut TcpStream, id: Value, result: Result<Value, &str>) {
    let (flags, value) = match result {
        Ok(value) => (0, value),
        Err(class) => (
            2,
            Value::Array(vec![
                class.into(),
                Value::Array(vec!["register() takes 3 positional arguments".into()]),
            ]),
        ),
    };
    let message = Value::Array(vec![id, flags.into(), ".reply".into(), value]);
    let mut bytes = Vec::new();
    rmpv::encode::write_value(&mut bytes, &message).unwrap();
    write_frame(stream, &bytes);
}

/// Serve one client as a classic ZEO server does: `register` takes two
/// arguments only. Return the methods that the client called.
fn classic_server(listener: TcpListener) -> Vec<String> {
    let (mut stream, _) = listener.accept().unwrap();
    write_frame(&mut stream, b"M5");
    assert_eq!(read_frame(&mut stream).unwrap(), b"M5");
    let tid = Value::Binary(1u64.to_be_bytes().to_vec());
    let mut methods = Vec::new();
    while let Some(frame) = read_frame(&mut stream) {
        let message = rmpv::decode::read_value(&mut &frame[..]).unwrap();
        let [id, _, method, args]: [Value; 4] =
            message.as_array().unwrap().clone().try_into().unwrap();
        let method = method.as_str().unwrap().to_owned();
        if method == ".reply" {
            continue;
        }
        methods.push(method.clone());
        let arguments = args.as_array().map_or(0, Vec::len);
        match method.as_str() {
            "register" if arguments == 3 => reply(&mut stream, id, Err("builtins.TypeError")),
            "register" | "lastTransaction" => reply(&mut stream, id, Ok(tid.clone())),
            "get_info" => {
                let info = Value::Map(vec![("length".into(), 1.into())]);
                reply(&mut stream, id, Ok(info));
            }
            // A call without a reply.
            _ if id == Value::from(0) => {}
            _ => reply(&mut stream, id, Ok(Value::Nil)),
        }
    }
    methods
}

#[test]
fn a_classic_zeo_server_has_no_expert_mode() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let server = thread::spawn(move || classic_server(listener));

    let loupe = Server::connect(&Settings::new(address)).unwrap();
    assert!(!loupe.read_only());
    assert!(!loupe.is_zoe());
    let editor: &dyn Editor = &loupe;
    let refused = editor.set_expert(true);
    assert!(
        matches!(refused, Err(Error::ClassicServer { .. })),
        "{refused:?}"
    );
    assert!(!editor.expert());
    let draft = Draft {
        oid: Oid(1),
        serial: Tid(1),
        record: bucket(&[(1, 1)]),
        blob: None,
    };
    let refused = editor.write(&draft, None, "edit");
    assert!(matches!(refused, Err(Error::NotExpert)), "{refused:?}");
    loupe.disconnect();
    drop(loupe);

    // The client declared its extension, then registered with two
    // arguments, and began no transaction.
    let methods = server.join().unwrap();
    assert_eq!(methods[..2], ["register", "register"]);
    assert!(
        !methods.iter().any(|method| method == "tpc_begin"),
        "{methods:?}"
    );
}
