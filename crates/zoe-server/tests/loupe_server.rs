//! Acceptance test of the server mode of Loupe (F15, "Two ways in, same
//! screens").
//!
//! Loupe reads a running `zoe serve` through `zoe-client`, as any ZEO
//! client does. The test serves a generated store and opens a copy of the
//! same store as a folder. The root, each object, each path, each history,
//! each diff and each view as of an old tid of the server equal, as JSON,
//! the answers of the folder. So does the space screen.
//!
//! A commit of another client shows at the next read at the last tid, and
//! never in a view as of an older tid. A read-only client certificate
//! makes a read-only connection. A stop of the server gives the connection
//! error, and a new connect works.
//!
//! The store is the fixture of the zoe-loupe tests, a small site with the
//! shapes of a Plone site, with a deletion and a blob after it. The test
//! makes its certificates with the `openssl` command, so the repository
//! holds no key.

mod common;

use std::io::Write;
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use serde_json::{Value as Json, json};
use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{Error, Folder, Server, Settings, Source, TlsSettings};

use common::{Fresh, Server as Serve, commit, fresh_dir, record, s, spawn_lock};

/// The fixture of the zoe-loupe tests: the transactions of a small site,
/// which `fixture/generate.py` of zoe-loupe wrote with ZODB.
const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../zoe-loupe/tests/fixture/records.txt"
);

/// The record of a `ZODB.blob.Blob`, with an empty state.
const BLOB: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// One transaction of the fixture.
struct Txn {
    tid: Tid,
    user: Vec<u8>,
    description: Vec<u8>,
    extension: Vec<u8>,
    records: Vec<(Oid, Vec<u8>)>,
}

/// What the test knows of its generated store.
struct Generated {
    /// The tid of each transaction, in commit order.
    tids: Vec<Tid>,
    /// Every oid with a record.
    oids: Vec<Oid>,
    /// The paths of the fixture.
    paths: Vec<String>,
    /// The oid that the last transaction but one deletes.
    deleted: Oid,
}

fn hex_bytes(field: &str) -> Vec<u8> {
    let hex = field.strip_prefix('x').unwrap();
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

/// Read the transactions and the paths of the fixture.
fn fixture() -> (Vec<Txn>, Vec<String>) {
    let text = std::fs::read_to_string(FIXTURE).unwrap();
    let mut txns: Vec<Txn> = Vec::new();
    let mut paths: Vec<String> = Vec::new();
    for line in text.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        match fields[..] {
            ["txn", tid, user, description, extension] => txns.push(Txn {
                tid: Tid(u64::from_str_radix(tid, 16).unwrap()),
                user: hex_bytes(user),
                description: hex_bytes(description),
                extension: hex_bytes(extension),
                records: Vec::new(),
            }),
            ["rec", oid, data] => txns
                .last_mut()
                .unwrap()
                .records
                .push((Oid(u64::from_str_radix(oid, 16).unwrap()), hex_bytes(data))),
            ["path", path, ..] => {
                if !paths.iter().any(|p| p == path) {
                    paths.push(path.to_owned());
                }
            }
            _ => panic!("unknown line in records.txt: {line}"),
        }
    }
    (txns, paths)
}

/// Write the fixture to a new store in `dir`, with its tids. Then delete
/// one object and store a blob, each in a transaction of its own, and
/// close the store.
fn generate(dir: &Path) -> Generated {
    let (txns, paths) = fixture();
    let _spawn = spawn_lock();
    let store = Store::open(dir).unwrap();
    let mut tids = Vec::new();
    let mut oids: Vec<Oid> = Vec::new();
    for txn in &txns {
        let mut copy = store
            .tpc_begin_restore(txn.tid, &txn.user, &txn.description, &txn.extension)
            .unwrap();
        for (oid, data) in &txn.records {
            copy.restore(*oid, Some(data.as_slice())).unwrap();
            if !oids.contains(oid) {
                oids.push(*oid);
            }
        }
        copy.vote().unwrap();
        tids.push(copy.finish().unwrap());
    }

    // The deletion: the last object of the fixture.
    let deleted = *oids.last().unwrap();
    let serial = store
        .load_before(deleted, Tid::MAX)
        .unwrap()
        .unwrap()
        .serial;
    let mut txn = store
        .tpc_begin(b"editor", b"delete an object", b"")
        .unwrap();
    txn.delete(deleted, serial).unwrap();
    txn.vote().unwrap();
    tids.push(txn.finish().unwrap());

    // The blob, in an object of its own.
    let blob = store.new_oid().unwrap();
    let mut txn = store.tpc_begin(b"editor", b"add a blob", b"").unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of the blob").unwrap();
    txn.store_blob(blob, Tid(0), BLOB, file).unwrap();
    txn.vote().unwrap();
    tids.push(txn.finish().unwrap());
    oids.push(blob);
    drop(store);

    Generated {
        tids,
        oids,
        paths,
        deleted,
    }
}

/// Copy the directory `from` and everything in it to `to`.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// A generated store in `<dir>/store`, served by `zoe serve`, and a copy
/// of it in `<dir>/copy`, open as a folder.
struct Both {
    generated: Generated,
    serve: Serve,
    folder: Folder,
    // The directory of both stores. Its drop comes last.
    _dir: Fresh,
}

impl Both {
    fn new(name: &str) -> Both {
        let dir = fresh_dir(name);
        let store = dir.join("store");
        let generated = generate(&store);
        copy_dir(&store, &dir.join("copy"));
        let serve = Serve::path(&store);
        let folder = {
            let _spawn = spawn_lock();
            Folder::open(dir.join("copy")).unwrap()
        };
        Both {
            generated,
            serve,
            folder,
            _dir: dir,
        }
    }

    /// Connect Loupe to the server, without TLS.
    fn connect(&self) -> Server {
        Server::connect(&Settings::new(self.serve.addr.to_string())).unwrap()
    }
}

/// The JSON of an answer of Loupe. An error gives its text, so errors
/// compare too.
fn json<T: serde::Serialize>(answer: zoe_loupe::Result<T>) -> Json {
    match answer {
        Ok(value) => serde_json::to_value(value).unwrap(),
        Err(error) => json!({ "error": error.to_string() }),
    }
}

/// A progress function that never stops the walk.
fn go_on(_: zoe_loupe::Progress) -> ControlFlow<()> {
    ControlFlow::Continue(())
}

#[test]
fn the_screens_of_a_server_equal_the_screens_of_its_folder() {
    let both = Both::new("same-screens");
    let loupe = both.connect();
    let (server, folder): (&dyn Source, &dyn Source) = (&loupe, &both.folder);
    let generated = &both.generated;
    let last = *generated.tids.last().unwrap();
    assert_eq!(server.last_transaction().unwrap(), last);
    assert_eq!(folder.last_transaction().unwrap(), last);

    // The view of the last tid.
    let (latest_server, latest_folder) = (server.latest().unwrap(), folder.latest().unwrap());
    assert_eq!(latest_server.tid(), last);
    assert_eq!(json(latest_server.root()), json(latest_folder.root()));
    assert!(latest_server.root().is_ok());

    // Each view as of a tid, an old tid and the tid before the first
    // transaction too: the root, every object and every path.
    let mut views = vec![Tid(generated.tids[0].0 - 1)];
    views.extend(&generated.tids);
    for tid in views {
        let (s, f) = (server.as_of(tid), folder.as_of(tid));
        assert_eq!(json(s.root()), json(f.root()), "the root as of {tid:?}");
        for oid in &generated.oids {
            assert_eq!(
                json(s.object(*oid)),
                json(f.object(*oid)),
                "{oid:?} as of {tid:?}"
            );
        }
        for path in &generated.paths {
            assert_eq!(
                json(s.resolve(path)),
                json(f.resolve(path)),
                "{path} as of {tid:?}"
            );
        }
    }

    // An object with its state and its references, an older revision of
    // it, and a deletion.
    let doc = latest_folder.resolve("/plone/folder/doc").unwrap();
    assert!(!doc.references.is_empty());
    assert_eq!(
        json(latest_server.resolve("/plone/folder/doc")),
        serde_json::to_value(&doc).unwrap()
    );
    let deleted = json(latest_server.object(generated.deleted));
    assert!(deleted.get("error").is_some(), "{deleted}");

    // Each history, and the diffs between its revisions, a deletion
    // included.
    for oid in generated.oids.iter().chain([&Oid(0xffff)]) {
        assert_eq!(
            json(server.history(*oid)),
            json(folder.history(*oid)),
            "{oid:?}"
        );
        let Ok(revisions) = folder.history(*oid) else {
            continue;
        };
        let tids: Vec<Tid> = revisions.iter().map(|r| r.tid).collect();
        let mut pairs: Vec<(Tid, Tid)> = tids.windows(2).map(|w| (w[1], w[0])).collect();
        pairs.push((*tids.last().unwrap(), tids[0]));
        pairs.push((tids[0], *tids.last().unwrap()));
        pairs.push((generated.tids[0], last));
        for (before, after) in pairs {
            assert_eq!(
                json(server.diff(*oid, before, after)),
                json(folder.diff(*oid, before, after)),
                "the diff of {oid:?} from {before:?} to {after:?}"
            );
        }
    }
    let history = server.history(generated.deleted).unwrap();
    assert_eq!(history[0].size, 0, "the deletion is the newest revision");
    let whole = server
        .diff(generated.deleted, history[1].tid, history[0].tid)
        .unwrap();
    assert_eq!(whole.len(), 1);
    assert_eq!(whole[0].path, "");
    assert!(whole[0].after.is_none());

    // The server mode sent no write: the store holds the same transactions.
    assert_eq!(server.last_transaction().unwrap(), last);
}

#[test]
fn the_space_of_a_server_equals_the_space_of_its_folder() {
    let both = Both::new("same-space");
    let loupe = both.connect();
    let (server, folder): (&dyn Source, &dyn Source) = (&loupe, &both.folder);

    let space = json(server.space(10));
    assert_eq!(space, json(folder.space(10)));
    assert_eq!(space["blobs"], json!({"count": 1, "bytes": 21}), "{space}");
    assert_eq!(
        space["growth"].as_array().unwrap().len(),
        both.generated.tids.len()
    );

    for path in [
        "/",
        "/plone",
        "/plone/folder",
        "/plone/big",
        "/plone/missing",
    ] {
        assert_eq!(
            json(server.path_space(path, go_on)),
            json(folder.path_space(path, go_on)),
            "{path}"
        );
        assert_eq!(
            json(server.path_size(path)),
            json(folder.path_size(path)),
            "{path}"
        );
    }

    // The walk over the wire shows its progress and can stop.
    let mut steps = Vec::new();
    let stopped = server.space_with(10, |progress| {
        steps.push(progress);
        if steps.len() == 3 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    assert!(matches!(stopped, Err(Error::Stopped)), "{stopped:?}");
    assert_eq!(steps.len(), 3);
    assert_eq!(steps[2].done, 3);
    // A walk of the transactions stops too, and the connection goes on.
    let mut transactions = 0;
    let stopped = server.space_with(10, |progress| {
        if progress.walk == zoe_loupe::Walk::Transactions {
            transactions += 1;
            if transactions == 2 {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    assert!(matches!(stopped, Err(Error::Stopped)), "{stopped:?}");
    assert_eq!(space, json(server.space(10)));
}

#[test]
fn a_commit_of_another_client_shows_at_the_last_tid_and_never_as_of_an_older_tid() {
    let both = Both::new("other-client");
    let loupe = both.connect();
    let server: &dyn Source = &loupe;
    let folder: &dyn Source = &both.folder;
    let old = server.last_transaction().unwrap();
    let doc = server
        .latest()
        .unwrap()
        .resolve("/plone/folder/doc")
        .unwrap();

    // Another client writes a new revision of the document.
    let mut other = both.serve.client("1");
    let tid = Tid(commit(&mut other, 1, &[(doc.oid.0, doc.serial.0, record(b"new"))]).unwrap());
    assert!(tid > old);

    // The next read at the last tid shows it.
    assert_eq!(server.last_transaction().unwrap(), tid);
    let latest = server.latest().unwrap();
    let new = latest.object(doc.oid).unwrap();
    assert_eq!(new.serial, tid);
    assert_eq!(
        new.class.as_deref(),
        Some("persistent.mapping.PersistentMapping")
    );
    assert_eq!(latest.resolve("/plone/folder/doc").unwrap().serial, tid);
    let history = server.history(doc.oid).unwrap();
    assert_eq!(history[0].tid, tid);
    assert_eq!(history[0].user, "user");
    assert_eq!(history[1].tid, doc.serial);
    assert!(!server.diff(doc.oid, old, tid).unwrap().is_empty());
    assert!(server.diff(doc.oid, tid, tid).unwrap().is_empty());

    // A view as of an older tid never shows it: it still equals the
    // folder, which holds the store before the commit.
    for tid in &both.generated.tids {
        let (s, f) = (server.as_of(*tid), folder.as_of(*tid));
        assert_eq!(json(s.object(doc.oid)), json(f.object(doc.oid)), "{tid:?}");
        assert_eq!(
            json(s.resolve("/plone/folder/doc")),
            json(f.resolve("/plone/folder/doc")),
            "{tid:?}"
        );
    }
    assert_eq!(
        json(server.as_of(old).object(doc.oid)),
        serde_json::to_value(&doc).unwrap()
    );
}

#[test]
fn a_stop_of_the_server_gives_the_connection_error_and_a_new_connect_works() {
    let mut both = Both::new("stop");
    let loupe = both.connect();
    let server: &dyn Source = &loupe;
    let root = json(server.latest().unwrap().root());
    let settings = Settings::new(both.serve.addr.to_string());

    both.serve.kill();
    let lost = server.latest().and_then(|view| view.root());
    assert!(
        matches!(&lost, Err(Error::Disconnected { address }) if *address == settings.address),
        "{lost:?}"
    );
    assert!(!loupe.is_connected());
    // Each later read fails the same way, and so does a connect.
    assert!(matches!(
        server.history(Oid(0)),
        Err(Error::Disconnected { .. })
    ));
    let refused = Server::connect(&settings);
    assert!(
        matches!(&refused, Err(Error::Connect { address, .. }) if *address == settings.address),
        "{:?}",
        refused.err()
    );

    // A new connect to the server, once it runs again, reads as before.
    both.serve.restart();
    let again = Server::connect(&settings).unwrap();
    assert!(again.is_connected());
    let again: &dyn Source = &again;
    assert_eq!(json(again.latest().unwrap().root()), root);
}

/// Run `openssl` with `args` in `dir`. Fail the test when it fails.
fn openssl(dir: &Path, args: &[&str]) {
    let mut command = Command::new("openssl");
    command
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = {
        let _spawn = spawn_lock();
        command.output().unwrap()
    };
    assert!(
        output.status.success(),
        "openssl {args:?}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The arguments of a new P-256 key without a password.
const NEW_KEY: &[&str] = &[
    "-newkey",
    "ec",
    "-pkeyopt",
    "ec_paramgen_curve:prime256v1",
    "-nodes",
];

/// Make a self-signed CA certificate `NAME.pem` with its key `NAME.key`.
fn self_signed(dir: &Path, name: &str) {
    let subject = format!("/CN={name}");
    let (key, cert) = (format!("{name}.key"), format!("{name}.pem"));
    let mut args = vec!["req", "-x509", "-days", "2", "-subj", &subject];
    args.extend_from_slice(NEW_KEY);
    args.extend_from_slice(&["-keyout", &key, "-out", &cert]);
    args.extend_from_slice(&[
        "-addext",
        "basicConstraints = critical, CA:TRUE",
        "-addext",
        "keyUsage = critical, keyCertSign, cRLSign, digitalSignature",
    ]);
    openssl(dir, &args);
}

/// Make the certificate `NAME.pem` with the extensions `extensions` and
/// its key `NAME.key`, signed by the key of the CA `ca`.
fn signed(dir: &Path, name: &str, ca: &str, extensions: &str) {
    let subject = format!("/CN={name}");
    let (key, request) = (format!("{name}.key"), format!("{name}.csr"));
    let (ext, cert) = (format!("{name}.ext"), format!("{name}.pem"));
    let (ca_cert, ca_key, serial) = (
        format!("{ca}.pem"),
        format!("{ca}.key"),
        format!("{ca}.srl"),
    );
    let mut args = vec!["req", "-subj", &subject];
    args.extend_from_slice(NEW_KEY);
    args.extend_from_slice(&["-keyout", &key, "-out", &request]);
    openssl(dir, &args);
    std::fs::write(dir.join(&ext), extensions).unwrap();
    openssl(
        dir,
        &[
            "x509",
            "-req",
            "-in",
            &request,
            "-CA",
            &ca_cert,
            "-CAkey",
            &ca_key,
            "-CAserial",
            &serial,
            "-CAcreateserial",
            "-days",
            "2",
            "-extfile",
            &ext,
            "-out",
            &cert,
        ],
    );
}

/// Return the directory of the certificates of the test. The first call
/// makes them.
///
/// - `server-ca` signs `server`, valid for 127.0.0.1.
/// - `client-ca` signs `writer`, a read-write client certificate.
/// - `read-only-ca` signs `reader`, a read-only client certificate.
fn certs() -> &'static Path {
    static CERTS: OnceLock<PathBuf> = OnceLock::new();
    CERTS.get_or_init(|| {
        let dir = fresh_dir("loupe-certs");
        for name in ["server-ca", "client-ca", "read-only-ca"] {
            self_signed(&dir, name);
        }
        signed(
            &dir,
            "server",
            "server-ca",
            "basicConstraints = critical, CA:FALSE\n\
             extendedKeyUsage = serverAuth\n\
             subjectAltName = IP:127.0.0.1\n",
        );
        let client = "basicConstraints = critical, CA:FALSE\n\
                      extendedKeyUsage = clientAuth\n";
        signed(&dir, "writer", "client-ca", client);
        signed(&dir, "reader", "read-only-ca", client);
        // Each test of this binary can use the certificates. So the
        // directory stays after the tests.
        dir.keep()
    })
}

/// The settings of a connection to `addr` over TLS with the client
/// certificate `NAME.pem` and its key `NAME.key`.
fn tls_settings(addr: SocketAddr, name: &str) -> Settings {
    let certs = certs();
    let mut settings = Settings::new(addr.to_string());
    settings.tls = Some(TlsSettings {
        certificate: Some(certs.join(format!("{name}.pem"))),
        key: Some(certs.join(format!("{name}.key"))),
        authenticate: Some(certs.join("server-ca.pem")),
        ..TlsSettings::default()
    });
    settings
}

#[test]
fn a_read_only_client_certificate_gives_a_read_only_source() {
    let certs = certs();
    let dir = fresh_dir("read-only");
    let store = dir.join("store");
    generate(&store);
    let serve = Serve::start(
        &[
            "--path",
            s(&store),
            "--tls-cert",
            s(&certs.join("server.pem")),
            "--tls-key",
            s(&certs.join("server.key")),
            "--tls-client-ca",
            s(&certs.join("client-ca.pem")),
            "--tls-read-only-client-ca",
            s(&certs.join("read-only-ca.pem")),
        ],
        &[],
    );

    let writer = Server::connect(&tls_settings(serve.addr, "writer")).unwrap();
    assert!(!writer.read_only());
    let reader = Server::connect(&tls_settings(serve.addr, "reader")).unwrap();
    assert!(reader.read_only());

    // Both read the same objects.
    let (writer, reader): (&dyn Source, &dyn Source) = (&writer, &reader);
    assert_eq!(
        json(writer.latest().unwrap().resolve("/plone/folder/doc")),
        json(reader.latest().unwrap().resolve("/plone/folder/doc"))
    );

    // A client certificate that the server does not know fails the
    // connect, and so does a server that the client CA does not sign.
    let mut unknown = tls_settings(serve.addr, "server");
    assert!(matches!(
        Server::connect(&unknown),
        Err(Error::Connect { .. })
    ));
    unknown = tls_settings(serve.addr, "writer");
    unknown.tls.as_mut().unwrap().authenticate = Some(certs.join("client-ca.pem"));
    assert!(matches!(
        Server::connect(&unknown),
        Err(Error::Connect { .. })
    ));
}
