//! TLS of the client against `zoe serve` in the test process, with real
//! certificates.
//!
//! The client always checks the chain of the server certificate against
//! `authenticate`: a file, a directory, or the CA certificates of the
//! system when it has none. With `check_hostname`, it also checks the name.
//! A failed check fails the open, and the client never speaks without TLS.
//!
//! The test makes its certificates with the `openssl` command, as the TLS
//! tests of `zoe-server` do, so the repository holds no key.

mod common;

use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use common::{Fresh, Started, bin8, fresh_dir, start, start_with};
use rmpv::Value;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;
use zoe_client::runtime::{BoxFuture, Stream};
use zoe_client::{Client, Endpoint, Error, Options, Runtime, Tls, TlsOptions, Tokio};
use zoe_core::{Oid, Tid};
use zoe_server::serve::{ServeOptions, Server};

/// The extensions of a self-signed CA certificate, without spaces.
const CA: &str = "-addext basicConstraints=critical,CA:TRUE \
                  -addext keyUsage=critical,keyCertSign,cRLSign,digitalSignature";

/// Run `openssl` with the arguments `args`, split at the spaces, in `dir`.
/// Fail the test when it fails.
fn openssl(dir: &Path, args: &str) {
    let args: Vec<&str> = args.split_whitespace().collect();
    let output = Command::new("openssl")
        .args(&args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "openssl {args:?}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The arguments of a new P-256 key without a password.
const NEW_KEY: &str = "-newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes";

/// Make a self-signed CA certificate `NAME.pem` with its key `NAME.key`.
fn self_signed(dir: &Path, name: &str) {
    openssl(
        dir,
        &format!(
            "req -x509 {NEW_KEY} -days 2 -subj /CN={name} -keyout {name}.key -out {name}.pem {CA}"
        ),
    );
}

/// Make the certificate `NAME.pem` with the extensions `extensions` and
/// its key `NAME.key`, signed by the key of the CA `ca`.
fn signed(dir: &Path, name: &str, ca: &str, extensions: &str) {
    std::fs::write(dir.join(format!("{name}.ext")), extensions).unwrap();
    openssl(
        dir,
        &format!("req {NEW_KEY} -subj /CN={name} -keyout {name}.key -out {name}.csr"),
    );
    openssl(
        dir,
        &format!(
            "x509 -req -in {name}.csr -CA {ca}.pem -CAkey {ca}.key -CAserial {ca}.srl \
             -CAcreateserial -days 2 -extfile {name}.ext -out {name}.pem"
        ),
    );
}

/// Return the directory of the certificates of the test. The first call
/// makes them.
///
/// - `server-ca` signs `server`, valid for `localhost` and `127.0.0.1`.
/// - `client-ca` signs `client`.
/// - `other-ca` signs nothing that the test uses.
/// - `pinned-san` is self-signed, a CA, valid for `localhost`.
/// - `pinned-cn` is self-signed, a CA, without a SAN: its CN is
///   `zodb.example`.
fn certs() -> &'static Path {
    // The directory lives as long as the process: a static never drops.
    static CERTS: OnceLock<Fresh> = OnceLock::new();
    CERTS.get_or_init(|| {
        let dir = fresh_dir("certs");
        for name in ["server-ca", "client-ca", "other-ca"] {
            self_signed(&dir, name);
        }
        signed(
            &dir,
            "server",
            "server-ca",
            "basicConstraints = critical, CA:FALSE\n\
             extendedKeyUsage = serverAuth\n\
             subjectAltName = DNS:localhost, IP:127.0.0.1\n",
        );
        signed(
            &dir,
            "client",
            "client-ca",
            "basicConstraints = critical, CA:FALSE\n\
             extendedKeyUsage = clientAuth\n",
        );
        openssl(
            &dir,
            &format!(
                "req -x509 {NEW_KEY} -days 2 -subj /CN=pinned-san -keyout pinned-san.key \
                 -out pinned-san.pem {CA} -addext subjectAltName=DNS:localhost"
            ),
        );
        // No SAN: the name is only in the CN.
        openssl(
            &dir,
            &format!(
                "req -x509 {NEW_KEY} -days 2 -subj /CN=zodb.example -keyout pinned-cn.key \
                 -out pinned-cn.pem {CA}"
            ),
        );
        dir
    })
}

/// Start a server with TLS that requires a certificate of `client-ca`.
fn serve(name: &str) -> Started {
    let certs = certs();
    let tls =
        zoe_server::serve::TlsOptions::new(certs.join("server.pem"), certs.join("server.key"))
            .client_ca(certs.join("client-ca.pem"));
    start_with(name, |store| ServeOptions::new(store).tls(tls))
}

/// Open a client of `server` with the certificate `client`, the CA file
/// `authenticate`, the name check `check` and the server name `name`.
async fn open(
    server: &Server,
    authenticate: &str,
    check: bool,
    name: &str,
) -> Result<Client, Error> {
    let certs = certs();
    let options = TlsOptions::new(
        certs.join("client.pem"),
        certs.join(format!("{authenticate}.pem")),
    )
    .key(certs.join("client.key"))
    .check_hostname(check);
    open_with(server.addr(), options, name).await
}

/// Open a client of `addr` with the TLS of `options` and the server name
/// `name`.
async fn open_with(addr: SocketAddr, options: TlsOptions, name: &str) -> Result<Client, Error> {
    let tls = Tls::load(&options).unwrap();
    let endpoint = Endpoint::new(addr).tls(tls, name).unwrap();
    Client::open_endpoint(Arc::new(Tokio), &endpoint, "1", &Options::default()).await
}

#[tokio::test]
async fn the_client_opens_when_the_server_and_its_name_check() {
    let server = serve("good");
    let client = open(&server, "server-ca", true, "localhost").await.unwrap();
    assert!(client.is_connected());
    client.close().await;
}

#[tokio::test]
async fn a_wrong_name_fails_the_open_only_with_the_name_check() {
    let server = serve("name");
    let refused = open(&server, "server-ca", true, "example.org").await;
    assert!(matches!(refused, Err(Error::Io(_))), "{refused:?}");
    // Without the name check, the chain of the server is enough.
    let client = open(&server, "server-ca", false, "example.org")
        .await
        .unwrap();
    client.close().await;
}

#[tokio::test]
async fn without_the_name_check_a_ca_that_does_not_sign_the_server_fails_the_open() {
    let server = serve("chain");
    for name in ["localhost", "example.org"] {
        let refused = open(&server, "other-ca", false, name).await;
        assert!(matches!(refused, Err(Error::Io(_))), "{name}: {refused:?}");
        let refused = open(&server, "other-ca", true, name).await;
        assert!(matches!(refused, Err(Error::Io(_))), "{name}: {refused:?}");
    }
}

#[tokio::test]
async fn a_tls_client_never_speaks_to_a_server_without_tls() {
    let server = start("plain");
    let opened = open(&server, "server-ca", false, "localhost").await;
    assert!(opened.is_err(), "{opened:?}");
}

#[tokio::test]
async fn a_client_without_a_certificate_opens_when_the_server_asks_for_none() {
    let certs = certs();
    let tls =
        zoe_server::serve::TlsOptions::new(certs.join("server.pem"), certs.join("server.key"));
    let server = start_with("anonymous", |store| ServeOptions::new(store).tls(tls));
    let authenticate = certs.join("server-ca.pem");
    let options = TlsOptions::without_certificate(Some(&authenticate));
    let client = open_with(server.addr(), options, "localhost")
        .await
        .unwrap();
    assert!(client.is_connected());
    client.close().await;
    // A wrong name still fails the open.
    let options = TlsOptions::without_certificate(Some(&authenticate));
    let refused = open_with(server.addr(), options, "example.org").await;
    assert!(matches!(refused, Err(Error::Io(_))), "{refused:?}");
}

#[tokio::test]
async fn a_client_without_a_certificate_fails_the_open_when_the_server_asks_for_one() {
    let server = serve("anonymous-refused");
    let authenticate = certs().join("server-ca.pem");
    let options = TlsOptions::without_certificate(Some(&authenticate));
    let refused = open_with(server.addr(), options, "localhost").await;
    assert!(refused.is_err(), "{refused:?}");
}

/// Start a server with TLS that sends the self-signed certificate `name`
/// and asks for no client certificate.
fn serve_self_signed(name: &str) -> Started {
    let certs = certs();
    let tls = zoe_server::serve::TlsOptions::new(
        certs.join(format!("{name}.pem")),
        certs.join(format!("{name}.key")),
    );
    start_with(&format!("pinned-{name}"), |store| {
        ServeOptions::new(store).tls(tls)
    })
}

/// Open a client of `server` without a certificate, with the file
/// `authenticate`, the name check `check` and the server name `name`.
async fn open_pinned(
    server: &Server,
    authenticate: &str,
    check: bool,
    name: &str,
) -> Result<Client, Error> {
    let file = certs().join(format!("{authenticate}.pem"));
    let options = TlsOptions::without_certificate(Some(&file)).check_hostname(check);
    open_with(server.addr(), options, name).await
}

#[tokio::test]
async fn a_self_signed_server_certificate_given_as_authenticate_opens() {
    // `pinned-san` is a self-signed CA certificate, valid for `localhost`.
    let server = serve_self_signed("pinned-san");
    for check in [true, false] {
        let client = open_pinned(&server, "pinned-san", check, "localhost")
            .await
            .unwrap();
        client.close().await;
    }
    // The name check stays: a wrong name fails with it, and opens without.
    let refused = open_pinned(&server, "pinned-san", true, "example.org").await;
    assert!(matches!(refused, Err(Error::Io(_))), "{refused:?}");
    let client = open_pinned(&server, "pinned-san", false, "example.org")
        .await
        .unwrap();
    client.close().await;
    // Another self-signed certificate never matches.
    for check in [true, false] {
        let refused = open_pinned(&server, "pinned-cn", check, "localhost").await;
        assert!(matches!(refused, Err(Error::Io(_))), "{check}: {refused:?}");
    }
}

#[tokio::test]
async fn a_pinned_certificate_without_a_san_matches_the_name_of_its_cn() {
    // `pinned-cn` has its name only in its CN, as the server.pem of ZEO's
    // tests. OpenSSL then checks the CN, as Python's ssl does by default.
    let server = serve_self_signed("pinned-cn");
    let client = open_pinned(&server, "pinned-cn", true, "zodb.example")
        .await
        .unwrap();
    client.close().await;
    for name in ["example.org", "other.zodb.example", "localhost"] {
        let refused = open_pinned(&server, "pinned-cn", true, name).await;
        assert!(matches!(refused, Err(Error::Io(_))), "{name}: {refused:?}");
    }
}

#[tokio::test]
async fn a_certificate_signed_by_a_pinned_certificate_still_needs_its_chain() {
    // The server sends a certificate that `server-ca` signed. With
    // `server-ca` pinned, the chain check of webpki runs as before: the
    // name check of `example.org` fails, and `other-ca` fails.
    let server = serve("chain-of-pinned");
    let refused = open(&server, "server-ca", true, "example.org").await;
    assert!(matches!(refused, Err(Error::Io(_))), "{refused:?}");
    let refused = open(&server, "other-ca", false, "localhost").await;
    assert!(matches!(refused, Err(Error::Io(_))), "{refused:?}");
}

/// Return a new directory `name` with a copy of the CA certificate of each
/// of `cas`.
fn ca_dir(name: &str, cas: &[&str]) -> Fresh {
    let dir = fresh_dir(name);
    for ca in cas {
        let file = format!("{ca}.pem");
        std::fs::copy(certs().join(&file), dir.join(&file)).unwrap();
    }
    dir
}

#[tokio::test]
async fn a_directory_of_ca_files_as_authenticate_checks_the_chain() {
    let server = serve("dir");
    let (cert, key) = (certs().join("client.pem"), certs().join("client.key"));
    let dir = ca_dir("dir-good", &["other-ca", "server-ca"]);
    let options = TlsOptions::new(&cert, &dir).key(&key);
    let client = open_with(server.addr(), options, "localhost")
        .await
        .unwrap();
    client.close().await;
    let dir = ca_dir("dir-other", &["other-ca"]);
    for check in [true, false] {
        let options = TlsOptions::new(&cert, &dir).key(&key).check_hostname(check);
        let refused = open_with(server.addr(), options, "localhost").await;
        assert!(matches!(refused, Err(Error::Io(_))), "{check}: {refused:?}");
    }
}

/// The variable that starts the open of [`child_opens_with_the_system_store`]:
/// the address of the server, `open` or `refused`, and the directory of
/// the certificates.
const CHILD: &str = "ZOE_CLIENT_TLS_TEST_CHILD";

/// The line that the child prints when it ran.
const CHILD_RAN: &str = "the child opened with the system store";

/// Run [`child_opens_with_the_system_store`] in a new process of this test
/// binary, with `SSL_CERT_FILE` set to the CA certificate `ca` and without
/// `SSL_CERT_DIR`. So the store of the system holds `ca` only. The child
/// expects `outcome`. Fail when the child fails or does not run.
fn in_child(name: &str, ca: &str, outcome: &str) {
    let server = serve(name);
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_opens_with_the_system_store",
            "--nocapture",
            "--test-threads=1",
        ])
        .env_remove("SSL_CERT_DIR")
        .env("SSL_CERT_FILE", certs().join(format!("{ca}.pem")))
        .env(
            CHILD,
            format!("{} {outcome} {}", server.addr(), certs().display()),
        )
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains(CHILD_RAN), "{stdout}\n{stderr}");
}

/// Open a client without `authenticate` when [`CHILD`] is set, else do
/// nothing. [`in_child`] runs it with the system store that it sets.
#[tokio::test]
async fn child_opens_with_the_system_store() {
    let Some(spec) = std::env::var_os(CHILD) else {
        return;
    };
    let spec = spec.into_string().unwrap();
    let mut parts = spec.splitn(3, ' ');
    let (addr, outcome) = (parts.next().unwrap(), parts.next().unwrap());
    let certs = Path::new(parts.next().unwrap());
    let options = TlsOptions::system(certs.join("client.pem")).key(certs.join("client.key"));
    let opened = open_with(addr.parse().unwrap(), options, "localhost").await;
    match outcome {
        "open" => opened.unwrap().close().await,
        _ => assert!(matches!(opened, Err(Error::Io(_))), "{opened:?}"),
    }
    println!("{CHILD_RAN}");
}

#[test]
fn without_authenticate_a_ca_of_the_system_store_checks_the_chain() {
    in_child("system", "server-ca", "open");
}

#[test]
fn without_authenticate_a_ca_that_the_system_store_does_not_hold_fails_the_open() {
    in_child("system-other", "other-ca", "refused");
}

/// The bytes that the stream under TLS holds in each direction, as a
/// socket with small buffers.
const SOCKET: usize = 4 * 1024;

/// The stream of the client under TLS. `full` is true while the last write
/// waits for the server to read.
struct Socket {
    stream: DuplexStream,
    full: watch::Sender<bool>,
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(cx, bytes);
        self.full.send_replace(written.is_pending());
        written
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// A runtime whose one connection is a `Socket`. Its sleeps never end, so
/// the client sends no heartbeat.
struct OneSocket(Mutex<Option<Socket>>);

impl Runtime for OneSocket {
    fn connect(&self, _addr: SocketAddr) -> BoxFuture<io::Result<Box<dyn Stream>>> {
        let socket = self.0.lock().unwrap().take();
        Box::pin(async move {
            let socket = socket.ok_or(io::ErrorKind::ConnectionRefused)?;
            Ok(Box::new(socket) as Box<dyn Stream>)
        })
    }

    fn spawn(&self, task: BoxFuture<()>) {
        tokio::spawn(task);
    }

    fn sleep(&self, _duration: Duration) -> BoxFuture<()> {
        Box::pin(std::future::pending())
    }
}

/// The server side of a connection over TLS, one frame at a time.
struct Peer(TlsStream<DuplexStream>);

impl Peer {
    /// Run the TLS handshake of the server on `stream`.
    async fn accept(stream: DuplexStream) -> Self {
        let certs = certs();
        // rustls marks the ring provider as deprecated. The client uses it.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let chain = vec![CertificateDer::from_pem_file(certs.join("server.pem")).unwrap()];
        let key = PrivateKeyDer::from_pem_file(certs.join("server.key")).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(config));
        Self(acceptor.accept(stream).await.unwrap())
    }

    async fn write(&mut self, payload: &[u8]) {
        let len = u32::try_from(payload.len()).unwrap();
        self.0.write_all(&len.to_be_bytes()).await.unwrap();
        self.0.write_all(payload).await.unwrap();
        self.0.flush().await.unwrap();
    }

    async fn read(&mut self) -> Vec<u8> {
        let len = self.0.read_u32().await.unwrap();
        let mut payload = vec![0; len as usize];
        self.0.read_exact(&mut payload).await.unwrap();
        payload
    }

    /// Read a call of `method`. Return its id and its args.
    async fn call(&mut self, method: &str) -> (Value, Vec<Value>) {
        let payload = self.read().await;
        let message = rmpv::decode::read_value(&mut payload.as_slice()).unwrap();
        let Value::Array(parts) = message else {
            panic!("not a message");
        };
        let [id, _, name, args] = <[Value; 4]>::try_from(parts).unwrap();
        assert_eq!(name.as_str(), Some(method));
        let Value::Array(args) = args else {
            panic!("the args of {method} are not an array");
        };
        (id, args)
    }

    /// Read a call of `method`, and reply with `value`.
    async fn answer(&mut self, method: &str, value: Value) {
        let (id, _) = self.call(method).await;
        let reply = Value::Array(vec![id, 0.into(), ".reply".into(), value]);
        let mut payload = Vec::new();
        rmpv::encode::write_value(&mut payload, &reply).unwrap();
        self.write(&payload).await;
    }
}

/// The client stores a record of 4 MiB, and sends nothing after it. The
/// server reads only when the client can write no more bytes, and gets the
/// whole store. The stream under TLS holds `SOCKET` bytes, and rustls holds
/// up to 64 KiB more. The test runs its tasks on one thread, so the server
/// reads nothing while the client writes. So the last bytes of the store
/// never fit in the stream when the client gives them to rustls, on each
/// run.
#[tokio::test]
async fn a_server_that_reads_late_gets_a_large_store_whole() {
    let ca = certs().join("server-ca.pem");
    let tls = Tls::load(&TlsOptions::without_certificate(Some(&ca))).unwrap();
    let (near, far) = tokio::io::duplex(SOCKET);
    let (full, mut watched) = watch::channel(false);
    let socket = Socket { stream: near, full };
    let runtime = Arc::new(OneSocket(Mutex::new(Some(socket))));
    let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let endpoint = Endpoint::new(addr).tls(tls, "localhost").unwrap();
    let record: Vec<u8> = (0..4 << 20).map(|i: u32| (i % 253) as u8).collect();

    let server = async {
        let mut peer = Peer::accept(far).await;
        peer.write(b"M5").await;
        assert_eq!(peer.read().await, b"M5");
        peer.answer("register", bin8(0)).await;
        peer.answer("get_info", Value::Map(vec![])).await;
        peer.call("tpc_begin").await;
        watched.wait_for(|full| *full).await.unwrap();
        let (_, args) = peer.call("storea").await;
        // The connection stays open until the test ends.
        (peer, args)
    };
    let client = async {
        let client = Client::open_endpoint(runtime, &endpoint, "1", &Options::default())
            .await
            .unwrap();
        let mut txn = client.begin(b"", b"", b"").await.unwrap();
        txn.store(Oid(1), Tid(0), &record).await.unwrap();
        // The drop of the transaction sends its abort.
        (client, txn)
    };
    let both = async { tokio::join!(server, client) };
    let ended = tokio::time::timeout(Duration::from_secs(30), both).await;
    let Ok(((_peer, args), _client)) = ended else {
        panic!("the end of the store did not reach the server");
    };
    assert!(args[2] == Value::Binary(record), "another record");
}

/// A runtime whose one connection is a `Socket`, with the timers of tokio.
struct Timed(OneSocket);

impl Runtime for Timed {
    fn connect(&self, addr: SocketAddr) -> BoxFuture<io::Result<Box<dyn Stream>>> {
        self.0.connect(addr)
    }

    fn spawn(&self, task: BoxFuture<()>) {
        self.0.spawn(task);
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Open a client over TLS on a stream in memory. Return its server, the
/// client, and the mark of a client that waits for the server to read.
async fn opened() -> (Peer, Client, watch::Receiver<bool>) {
    let ca = certs().join("server-ca.pem");
    let tls = Tls::load(&TlsOptions::without_certificate(Some(&ca))).unwrap();
    let (near, far) = tokio::io::duplex(SOCKET);
    let (full, watched) = watch::channel(false);
    let socket = Socket { stream: near, full };
    let runtime = Arc::new(Timed(OneSocket(Mutex::new(Some(socket)))));
    let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let endpoint = Endpoint::new(addr).tls(tls, "localhost").unwrap();
    let server = async {
        let mut peer = Peer::accept(far).await;
        peer.write(b"M5").await;
        assert_eq!(peer.read().await, b"M5");
        peer.answer("register", bin8(0)).await;
        peer.answer("get_info", Value::Map(vec![])).await;
        peer
    };
    let options = Options::default();
    let client = Client::open_endpoint(runtime, &endpoint, "1", &options);
    let (peer, client) = tokio::join!(server, client);
    (peer, client.unwrap(), watched)
}

/// The client stores a record of 4 MiB to a server that reads nothing. So
/// rustls holds bytes that the stream does not take when the client closes.
#[tokio::test]
async fn a_close_does_not_wait_for_a_server_that_reads_nothing() {
    let (_peer, client, mut watched) = opened().await;
    let mut txn = client.begin(b"", b"", b"").await.unwrap();
    txn.store(Oid(1), Tid(0), &vec![7; 4 << 20]).await.unwrap();
    watched.wait_for(|full| *full).await.unwrap();
    drop(txn);
    let closed = tokio::time::timeout(Duration::from_secs(30), client.close()).await;
    assert!(
        closed.is_ok(),
        "the close waits for a server that reads nothing"
    );
}

/// The end of the TLS session goes out before the end of the stream, so
/// the read of the server ends without an error.
#[tokio::test]
async fn a_close_ends_the_tls_session_of_a_server_that_reads() {
    let (mut peer, client, _watched) = opened().await;
    let mut rest = Vec::new();
    let both = async { tokio::join!(client.close(), peer.0.read_to_end(&mut rest)) };
    let ((), read) = tokio::time::timeout(Duration::from_secs(30), both)
        .await
        .expect("the close did not reach the server");
    assert_eq!(read.unwrap(), 0);
}
