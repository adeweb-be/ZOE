//! Acceptance test of the blob files, the dumps and the text index of an
//! encrypted store through the `zoe` command (ADR 0065, sections 8 to 11).
//!
//! - A blob goes up through `zoe serve` on an encrypted store and comes
//!   down whole through `sendBlob`. No file of the store folder holds a
//!   plain piece of it.
//! - `zoe serve --shared-blob-dir` with an encrypted store is a usage
//!   error, with the key from the command line or from the environment,
//!   and makes nothing on disk.
//! - The store folder, `blobs/tmp/` included, holds no plain piece of a
//!   blob while it goes up, after a kill of the server during the upload,
//!   and after the restart, which removes the temporary file.
//! - A dump of an encrypted store holds no plain pickle, text or blob
//!   chunk. It restores with the key only, and `zoe verify --backup` with
//!   the key passes. After `zoe rekey`, `zoe backup` refuses to extend the
//!   chain, names both key ids and writes nothing.
//! - On an encrypted store with a registered catalog, the open of the
//!   server makes no `text/` directory, a text query raises
//!   `Unsupported`, and `catalog_query` without a text clause answers.
//!   `zoe catalog rebuild-text` fails with 1, with the key or without it,
//!   and writes nothing.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use zoe_catalog::testing::{self as catalog_testing, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::{CatalogSettings, IndexSettings};
use zoe_catalog::value::Val;
use zoe_core::crypt::WrappingKey;
use zoe_core::{Oid, Options, Store, Tid};
use zoe_server::serve::{ServeOptions, Server as InProcess, StorageOptions};

mod common;

use common::{
    Conn, Server, Value, assert_exit, begin, fresh_dir, new_oids, p64, record, s, spawn_lock,
    u64_of, zoe,
};

/// The pickle of each blob record.
const BLOB_PICKLE: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// The plain bytes of one chunk of a sealed blob file.
const CHUNK: usize = 65_536;

/// The length of a window of the scans for plain bytes.
const WINDOW: usize = 32;

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(30);

/// The value of the pickle of each test. It is a needle of the scans.
const MARKER: &[u8] = b"encryption-blob-marker-of-the-test";

/// The text of the text delta of each test. It is a needle of the scans.
const TEXT: &str = "encryption-text-marker-of-the-test";

/// The class of the exception `Unsupported`.
const UNSUPPORTED: &str = "ZODB.POSException.Unsupported";

/// Return a new key text: 64 hexadecimal digits, made at run time from the
/// clock, the process and `n`.
fn key_text(n: u8) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let mut state = nanos ^ u64::from(std::process::id()) ^ (u64::from(n) << 56);
    (0..32)
        .map(|_| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            format!("{:02x}", (state >> 56) as u8)
        })
        .collect()
}

/// Write the key text `hex` with a line feed in the file `path`.
fn write_key(path: &Path, hex: &str) {
    std::fs::write(path, format!("{hex}\n")).unwrap();
}

/// Return the key of the key text `hex`.
fn key_of(hex: &str) -> WrappingKey {
    WrappingKey::parse(hex.as_bytes()).unwrap()
}

/// Return `len` bytes that no other blob of the test holds: a xorshift
/// sequence from `seed`.
fn content(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

/// Return the bytes of every file under `dir`, by path.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(next) = todo.pop() {
        let Ok(entries) = std::fs::read_dir(&next) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
            } else if let Ok(bytes) = std::fs::read(&path) {
                found.insert(path, bytes);
            }
        }
    }
    found
}

/// Return the windows of `blob` that the scans look for: one at each 4 KiB
/// of the blob, and the last one.
fn windows(blob: &[u8]) -> Vec<&[u8]> {
    let mut out: Vec<&[u8]> = (0..=blob.len() - WINDOW)
        .step_by(4_096)
        .map(|at| &blob[at..at + WINDOW])
        .collect();
    out.push(&blob[blob.len() - WINDOW..]);
    out
}

/// Return the files under `dir` that hold a window of `blob`, or one of
/// `needles` whole.
fn holders(dir: &Path, blob: &[u8], needles: &[&[u8]]) -> Vec<PathBuf> {
    let windows = windows(blob);
    files(dir)
        .into_iter()
        .filter(|(_, bytes)| {
            windows
                .iter()
                .chain(needles)
                .any(|needle| bytes.windows(needle.len()).any(|w| w == *needle))
        })
        .map(|(path, _)| path)
        .collect()
}

/// Check that no file under `dir` holds a plain piece of `blob`, or one of
/// `needles`.
fn assert_sealed(dir: &Path, blob: &[u8], needles: &[&[u8]], when: &str) {
    let found = holders(dir, blob, needles);
    assert!(found.is_empty(), "{when}: plain bytes in {found:?}");
}

/// Send `storea`, the upload of `blob` in pieces of 50,000 bytes and
/// `storeBlobEnd` for the new object `oid` in the open transaction `txn`.
fn upload(conn: &mut Conn, txn: i64, oid: u64, blob: &[u8]) {
    let id = Value::from(txn);
    let store = vec![
        p64(oid),
        p64(0),
        Value::Binary(BLOB_PICKLE.to_vec()),
        id.clone(),
    ];
    conn.send_async("storea", store.clone());
    conn.send_async("storeBlobStart", vec![]);
    for piece in blob.chunks(50_000) {
        conn.send_async("storeBlobChunk", vec![Value::Binary(piece.to_vec())]);
    }
    conn.send_async("storeBlobEnd", store);
}

/// Commit `blob` for a new object through `conn`. Return the oid and the
/// tid.
fn commit_blob(conn: &mut Conn, txn: i64, blob: &[u8]) -> (u64, u64) {
    let oid = new_oids(conn, 1)[0];
    begin(conn, txn);
    upload(conn, txn, oid, blob);
    conn.call("vote", vec![Value::from(txn)]).unwrap();
    let tid = u64_of(&conn.call("tpc_finish", vec![Value::from(txn)]).unwrap());
    (oid, tid)
}

/// Download the blob of `oid` at `tid` through `conn` with `sendBlob`, and
/// return its bytes.
fn download(conn: &mut Conn, oid: u64, tid: u64) -> Vec<u8> {
    conn.received.clear();
    assert_eq!(
        conn.call("sendBlob", vec![p64(oid), p64(tid)]).unwrap(),
        Value::Nil
    );
    let messages: Vec<_> = conn.received.drain(..).collect();
    let methods: Vec<&str> = messages.iter().map(|m| m.method.as_str()).collect();
    assert_eq!(methods.first(), Some(&"receiveBlobStart"), "{methods:?}");
    assert_eq!(methods.last(), Some(&"receiveBlobStop"), "{methods:?}");
    messages
        .iter()
        .filter(|m| m.method == "receiveBlobChunk")
        .flat_map(|m| common::bytes_of(&common::items(&m.args)[2]))
        .collect()
}

/// Return the temporary files of `blobs/tmp/` of the store `store`, with
/// their lengths.
fn temp_files(store: &Path) -> Vec<(PathBuf, u64)> {
    let Ok(entries) = std::fs::read_dir(store.join("blobs").join("tmp")) else {
        return Vec::new();
    };
    entries
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "tmp"))
        .map(|path| {
            let len = std::fs::metadata(&path).map_or(0, |m| m.len());
            (path, len)
        })
        .filter(|(path, _)| !path.ends_with("layout.tmp"))
        .collect()
}

/// Open the store in `dir` with `key`, under the lock of the spawns.
fn open_encrypted(dir: &Path, key: &WrappingKey) -> Store {
    let _spawn = spawn_lock();
    Store::open_with(
        dir,
        Options {
            encryption_key: Some(key.clone()),
            ..Options::default()
        },
    )
    .unwrap()
}

#[test]
fn a_blob_goes_up_and_comes_down_through_zoe_serve_on_an_encrypted_store() {
    let dir = fresh_dir("encryption-blob-serve");
    let key_file = dir.join("key");
    write_key(&key_file, &key_text(1));
    let store = dir.join("store");
    let server = Server::start(
        &["--path", s(&store), "--encryption-key-file", s(&key_file)],
        &[],
    );
    let mut conn = server.client("1");
    let blob = content(1, 3 * CHUNK + 777);
    let (oid, tid) = commit_blob(&mut conn, 1, &blob);
    assert_eq!(download(&mut conn, oid, tid), blob);
    let empty_blob = Vec::new();
    let (empty, empty_tid) = commit_blob(&mut conn, 2, &empty_blob);
    assert_eq!(download(&mut conn, empty, empty_tid), empty_blob);
    assert_sealed(&store, &blob, &[], "while the server runs");
    drop(conn);
    drop(server);
    assert_sealed(&store, &blob, &[], "after the stop");
}

#[test]
fn shared_blob_dir_with_an_encrypted_store_is_a_usage_error() {
    let dir = fresh_dir("encryption-blob-shared");
    let hex = key_text(2);
    let key_file = dir.join("key");
    write_key(&key_file, &hex);
    let store = dir.join("store");
    let output = zoe(
        &[
            "serve",
            "--path",
            s(&store),
            "--encryption-key-file",
            s(&key_file),
            "--shared-blob-dir",
        ],
        &[],
    );
    assert_exit(&output, 2, "--shared-blob-dir with a key file");
    let text = String::from_utf8_lossy(&output.stderr);
    assert!(text.contains("--shared-blob-dir"), "{text}");
    assert!(text.contains("encrypt"), "{text}");
    assert!(!store.exists(), "the usage error made the store");

    let output = zoe(
        &["serve", "--path", s(&store)],
        &[
            ("ZOE_ENCRYPTION_KEY", hex.as_str()),
            ("ZOE_SHARED_BLOB_DIR", "true"),
        ],
    );
    assert_exit(&output, 2, "ZOE_SHARED_BLOB_DIR with ZOE_ENCRYPTION_KEY");
    assert!(!store.exists(), "the usage error made the store");
}

#[test]
fn a_kill_during_an_upload_leaves_no_plain_piece_in_the_store_folder() {
    let dir = fresh_dir("encryption-blob-kill");
    let key_file = dir.join("key");
    write_key(&key_file, &key_text(3));
    let store = dir.join("store");
    let mut server = Server::start(
        &["--path", s(&store), "--encryption-key-file", s(&key_file)],
        &[],
    );
    let mut conn = server.client("1");
    let oid = new_oids(&mut conn, 1)[0];
    let blob = content(2, 5 * CHUNK + 10);
    begin(&mut conn, 1);
    upload(&mut conn, 1, oid, &blob[..4 * CHUNK + 5]);

    // Wait until the temporary file holds the sealed chunks of the pieces
    // that the server took.
    let deadline = Instant::now() + WAIT;
    while temp_files(&store).iter().map(|(_, len)| *len).sum::<u64>() < 4 * CHUNK as u64 {
        assert!(Instant::now() < deadline, "no temporary file grows");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_sealed(&store, &blob, &[], "during the upload");
    server.kill();
    assert!(!temp_files(&store).is_empty(), "the kill left no upload");
    assert_sealed(&store, &blob, &[], "after the kill");

    server.restart();
    let conn = server.client("1");
    drop(conn);
    assert!(temp_files(&store).is_empty(), "{:?}", temp_files(&store));
    assert_sealed(&store, &blob, &[], "after the restart");
}

#[test]
fn a_dump_holds_no_plain_bytes_and_restores_with_the_key_only() {
    let dir = fresh_dir("encryption-blob-dumps");
    let hex = key_text(4);
    let key_file = dir.join("key");
    write_key(&key_file, &hex);
    let key = key_of(&hex);
    let store_dir = dir.join("store");
    let blob = content(3, 2 * CHUNK + 99);
    let catalog = Oid(0x7a7a);
    let (oid, blob_oid, tid) = {
        let store = open_encrypted(&store_dir, &key);
        let oid = store.new_oid().unwrap();
        zoe_core::testing::commit(&store, oid, Tid::ZERO, &record(MARKER));
        let blob_oid = store.new_oid().unwrap();
        let mut file = store.new_blob_file().unwrap();
        std::io::Write::write_all(&mut file, &blob).unwrap();
        let mut txn = store.tpc_begin(b"", b"blob", b"").unwrap();
        txn.store_blob(blob_oid, Tid::ZERO, BLOB_PICKLE, file)
            .unwrap();
        txn.text_set(catalog, "Title", 7, "en", TEXT, Tid::ZERO)
            .unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        (oid, blob_oid, tid)
    };

    let dumps = dir.join("dumps");
    let key_arg = ["--encryption-key-file", s(&key_file)];
    let output = zoe(
        &[
            &["backup", "--path", s(&store_dir), "--to", s(&dumps)][..],
            &key_arg,
        ]
        .concat(),
        &[],
    );
    assert_exit(&output, 0, "backup of an encrypted store");
    assert!(!files(&dumps).is_empty(), "the backup wrote no dump");
    assert_sealed(&dumps, &blob, &[MARKER, TEXT.as_bytes()], "in the dumps");

    // Without the key, the dumps do not restore, and the target holds no
    // store.
    let target = dir.join("target");
    let output = zoe(&["restore", "--from", s(&dumps), "--path", s(&target)], &[]);
    assert_exit(&output, 1, "restore of sealed dumps without the key");
    assert!(
        !target.join("zoe.redb").exists(),
        "a restore without the key made a store"
    );
    let output = zoe(
        &[
            &["restore", "--from", s(&dumps), "--path", s(&target)][..],
            &key_arg,
        ]
        .concat(),
        &[],
    );
    assert_exit(&output, 0, "restore of sealed dumps with the key");
    assert_sealed(
        &target,
        &blob,
        &[MARKER, TEXT.as_bytes()],
        "after the restore",
    );
    {
        let restored = open_encrypted(&target, &key);
        assert!(restored.is_encrypted());
        assert_eq!(restored.load(oid).unwrap().0, record(MARKER));
        let mut got = Vec::new();
        std::io::Read::read_to_end(&mut restored.open_blob(blob_oid, tid).unwrap(), &mut got)
            .unwrap();
        assert!(got == blob, "the restored blob differs");
        let text = restored
            .text_before(catalog, "Title", 7, Tid::MAX)
            .unwrap()
            .unwrap();
        assert_eq!(text.text, TEXT);
    }

    let scratch = dir.join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let output = zoe(
        &[
            &[
                "verify",
                "--path",
                s(&store_dir),
                "--backup",
                s(&dumps),
                "--scratch",
                s(&scratch),
            ][..],
            &key_arg,
        ]
        .concat(),
        &[],
    );
    assert_exit(&output, 0, "verify --backup with the key");

    // After a rekey, the chain under the old key does not go on.
    let new_hex = key_text(5);
    let new_file = dir.join("new-key");
    write_key(&new_file, &new_hex);
    let output = zoe(
        &[
            "rekey",
            "--path",
            s(&store_dir),
            "--encryption-key-file",
            s(&key_file),
            "--new-key-file",
            s(&new_file),
        ],
        &[],
    );
    assert_exit(&output, 0, "rekey");
    {
        let store = open_encrypted(&store_dir, &key_of(&new_hex));
        let more = store.new_oid().unwrap();
        zoe_core::testing::commit(&store, more, Tid::ZERO, &record(MARKER));
    }
    let before = files(&dumps);
    let output = zoe(
        &[
            "backup",
            "--path",
            s(&store_dir),
            "--to",
            s(&dumps),
            "--encryption-key-file",
            s(&new_file),
        ],
        &[],
    );
    assert_exit(&output, 1, "backup onto a chain of another key");
    let text = String::from_utf8_lossy(&output.stderr);
    for id in [key.key_id(), key_of(&new_hex).key_id()] {
        assert!(text.contains(&id.to_string()), "{text}");
    }
    assert!(files(&dumps) == before, "the refused backup wrote a dump");
}

/// A catalog with a FieldIndex `portal_type`, the column `getId` and the
/// text index `Title`. The entry `i` has the rid `1000 + i` and the type
/// `Document` or `Folder`.
fn catalog_model() -> (CatalogModel, Vec<i32>) {
    let mut model = CatalogModel::new(10, &[("portal_type", IndexKind::Field)], &["getId"]);
    let mut documents = Vec::new();
    for i in 0..6 {
        let rid = 1000 + i;
        let kind = if i % 2 == 0 { "Document" } else { "Folder" };
        if kind == "Document" {
            documents.push(rid);
        }
        model.catalog(
            rid,
            &format!("/site/item-{i}"),
            &[
                ("portal_type", Val::Str(kind.into())),
                ("getId", Val::Str(format!("item-{i}").into())),
            ],
        );
    }
    (model, documents)
}

fn map(items: Vec<(&str, Value)>) -> Value {
    Value::Map(
        items
            .into_iter()
            .map(|(k, v)| (Value::from(k), v))
            .collect(),
    )
}

/// The plan of `clauses`, without sort and without rows.
fn plan(clauses: Vec<Value>) -> Value {
    map(vec![
        ("c", Value::Array(clauses)),
        ("s", Value::Array(vec![])),
        ("l", Value::Nil),
        ("bs", Value::from(0)),
        ("bz", Value::Nil),
        ("cols", Value::Nil),
        ("rn", Value::from(0)),
    ])
}

/// The clause `portal_type == kind`.
fn of_type(kind: &str) -> Value {
    map(vec![
        ("k", Value::from("v")),
        ("i", Value::from("portal_type")),
        ("q", Value::Array(vec![Value::from(kind)])),
        ("and", Value::Boolean(false)),
        ("r", Value::Nil),
        ("not", Value::Array(vec![])),
    ])
}

/// The text clause on `Title` for the word `word`, without the key `k`.
fn word(word: &str) -> Vec<(&'static str, Value)> {
    vec![
        ("i", Value::from("Title")),
        (
            "q",
            map(vec![
                ("n", Value::from("atom")),
                ("w", Value::Array(vec![Value::from(word)])),
            ]),
        ),
        ("lg", Value::Nil),
        ("cl", Value::Array(vec![])),
        ("st", Value::Array(vec![])),
        ("set", Value::Nil),
    ]
}

/// The value of `key` in the map `reply`.
fn get<'a>(reply: &'a Value, key: &str) -> Option<&'a Value> {
    reply
        .as_map()
        .expect("a reply is a map")
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}

/// The rids of a native reply of `catalog_query`, or the reason of a
/// fallback.
fn answer(reply: &Value) -> Result<Vec<i32>, String> {
    for key in ["f", "e"] {
        if let Some(reason) = get(reply, key) {
            return Err(reason.as_str().unwrap_or("?").to_owned());
        }
    }
    let Some(Value::Binary(bytes)) = get(reply, "r") else {
        panic!("a reply without r: {reply:?}");
    };
    Ok(bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|c| i32::from_be_bytes(*c))
        .collect())
}

#[test]
fn an_encrypted_store_has_no_text_index() {
    let dir = fresh_dir("encryption-text");
    let hex = key_text(6);
    let key_file = dir.join("key");
    write_key(&key_file, &hex);
    let key = key_of(&hex);
    let store_dir = dir.join("store");
    let (mut model, documents) = catalog_model();
    let catalog = model.oid();
    {
        let store = open_encrypted(&store_dir, &key);
        let records = model.records();
        catalog_testing::commit(&store, &records, &[model.key()], &[]).unwrap();
        let mut settings = CatalogSettings::default();
        settings
            .indexes
            .insert("Title".into(), IndexSettings::enhanced(&["en"]));
        let ops: Vec<TextOp<'_>> = (1000..1006)
            .map(|rid| TextOp::Set {
                index: "Title",
                rid,
                language: "en",
                text: "kalo",
            })
            .collect();
        catalog_testing::commit_text(&store, catalog, &ops, Some(&settings), false).unwrap();
    }

    let options = ServeOptions::with_storages([
        StorageOptions::new("1", &store_dir).encryption_key(key.clone())
    ]);
    let server = {
        let _spawn = spawn_lock();
        InProcess::start(options).unwrap()
    };
    let addr: SocketAddr = server.addr();
    let mut conn = Conn::open(addr);
    conn.call(
        "register",
        vec![
            Value::from("1"),
            Value::Boolean(false),
            Value::Array(
                ["kv", "catalog_query", "text"]
                    .iter()
                    .map(|e| Value::from(*e))
                    .collect(),
            ),
        ],
    )
    .unwrap();
    let tid = u64_of(&conn.call("lastTransaction", vec![]).unwrap()) + 1;

    // `catalog_query` without a text clause answers from the mirror.
    let deadline = Instant::now() + WAIT;
    let found = loop {
        let args = vec![
            p64(catalog),
            p64(tid),
            plan(vec![of_type("Document")]),
            Value::Nil,
        ];
        let found = answer(&conn.call("catalog_query", args).unwrap());
        if found.is_ok() || Instant::now() > deadline {
            break found;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(found, Ok(documents));

    // A text query raises `Unsupported`, alone or in a plan.
    let clause = map(word("kalo"));
    let fault = conn
        .call(
            "text_query",
            vec![p64(catalog), p64(tid), clause, Value::Nil],
        )
        .unwrap_err();
    assert_eq!(fault.class, UNSUPPORTED, "{fault:?}");
    let mut in_plan = vec![("k", Value::from("t"))];
    in_plan.extend(word("kalo"));
    let args = vec![
        p64(catalog),
        p64(tid),
        plan(vec![of_type("Document"), map(in_plan)]),
        Value::Nil,
    ];
    let fault = conn.call("catalog_query", args).unwrap_err();
    assert_eq!(fault.class, UNSUPPORTED, "{fault:?}");
    assert!(!store_dir.join("text").exists(), "the server made text/");
    drop(conn);
    drop(server);

    // `zoe catalog rebuild-text` fails with 1 and writes nothing.
    let before = files(&store_dir);
    for env in [vec![], vec![("ZOE_ENCRYPTION_KEY", hex.as_str())]] {
        let output = zoe(&["catalog", "rebuild-text", s(&store_dir)], &env);
        assert_exit(&output, 1, "rebuild-text of an encrypted store");
        let text = String::from_utf8_lossy(&output.stderr);
        assert!(text.contains("encrypted"), "{text}");
        assert!(!store_dir.join("text").exists(), "rebuild-text made text/");
        assert!(
            files(&store_dir) == before,
            "rebuild-text changed the store"
        );
    }
}
