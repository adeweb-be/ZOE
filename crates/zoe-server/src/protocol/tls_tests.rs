//! The tests of a client over TLS that reads late: it gets each reply
//! whole, with no other frame on the connection after it.
//!
//! The TLS session is real: rustls encrypts on both sides, through
//! tokio-rustls, as on the ZEO port. Under it, a stream in memory holds
//! `SOCKET` bytes in each direction, as a socket with small buffers.
//! rustls holds up to 64 KiB more. Each test runs its tasks on one thread,
//! so the client reads nothing while the writer of the server writes. So
//! the last bytes of a large reply never fit in the stream when the writer
//! gives them to rustls, on each run.
//!
//! The client does not check the identity of the server. So the tests need
//! no certificate and start no `openssl` command: a child process keeps the
//! lock of the stores of the other tests for a moment.

use std::io::{self, Write};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use rmpv::Value;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::sign::{CertifiedKey, Signer, SigningKey, SingleCertAndKey};
use rustls::{
    ClientConfig, DigitallySignedStruct, ServerConfig, SignatureAlgorithm, SignatureScheme,
};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::sync::watch;
use tokio_rustls::client::TlsStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use zoe_core::{Oid, Store, Tid};
use zoe_wire::p64;

use super::testing::{TIMEOUT, bytes, call_bytes, decode, fresh_dir, never_stops};
use super::{Connection, NamedStorage, PROTOCOL, Queues, Storages, frame, serve_stream};
use crate::runtime::Tokio;

/// The bytes that the stream under TLS holds in each direction.
const SOCKET: usize = 4 * 1024;

/// The size of the record and of the blob: more than the server lets wait
/// for one client.
const LARGE: usize = 4 << 20;

/// The identity of the server of the tests. Its signature is empty, and
/// the client accepts any certificate and any signature.
#[derive(Debug)]
struct Unchecked;

impl SigningKey for Unchecked {
    fn choose_scheme(&self, _offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
        Some(Box::new(Self))
    }

    fn algorithm(&self) -> SignatureAlgorithm {
        SignatureAlgorithm::ED25519
    }
}

impl Signer for Unchecked {
    fn sign(&self, _message: &[u8]) -> Result<Vec<u8>, rustls::Error> {
        Ok(Vec::new())
    }

    fn scheme(&self) -> SignatureScheme {
        SignatureScheme::ED25519
    }
}

impl ServerCertVerifier for Unchecked {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }
}

/// Return the two sides of TLS.
fn tls() -> (TlsAcceptor, TlsConnector) {
    // rustls marks the ring provider as deprecated. The server uses it.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    // The client does not read the certificate, so it holds one byte.
    let certificate = CertifiedKey::new(vec![CertificateDer::from(vec![0])], Arc::new(Unchecked));
    let server = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(SingleCertAndKey::from(certificate)));
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Unchecked))
        .with_no_client_auth();
    (
        TlsAcceptor::from(Arc::new(server)),
        TlsConnector::from(Arc::new(client)),
    )
}

/// The stream of the server under TLS. `full` is true while the last write
/// waits for the client to read.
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

/// A client over TLS that is registered with the storage `1`.
struct Client {
    stream: TlsStream<DuplexStream>,
    /// True while the server waits for the client to read.
    full: watch::Receiver<bool>,
}

impl Client {
    /// Serve `storages` to a new client, on the current runtime.
    async fn connect(storages: Arc<Storages>) -> Self {
        let (near, far) = tokio::io::duplex(SOCKET);
        let (full, watched) = watch::channel(false);
        let (acceptor, connector) = tls();
        tokio::spawn(async move {
            let socket = Socket { stream: far, full };
            let stream = acceptor.accept(socket).await.unwrap();
            let (reader, writer) = tokio::io::split(stream);
            let connection = Connection {
                peer: "test".to_owned(),
                runtime: Arc::new(Tokio),
                max_frame_size: crate::serve::DEFAULT_MAX_FRAME_SIZE.get(),
                idle_timeout: None,
                read_only: false,
                socket: None,
            };
            serve_stream(reader, writer, connection, storages, never_stops()).await;
        });
        let name = ServerName::try_from("localhost").unwrap();
        let mut client = Self {
            stream: connector.connect(name, near).await.unwrap(),
            full: watched,
        };
        assert_eq!(client.read().await, PROTOCOL);
        frame::write(&mut client.stream, PROTOCOL).await.unwrap();
        let register = vec![Value::from("1"), Value::Boolean(false)];
        client.send(1, "register", register).await;
        client.read().await;
        client
    }

    async fn send(&mut self, id: i64, method: &str, args: Vec<Value>) {
        let call = call_bytes(id, method, args);
        frame::write(&mut self.stream, &call).await.unwrap();
    }

    async fn read(&mut self) -> Vec<u8> {
        let frame = frame::read(&mut self.stream, u32::MAX).await;
        frame.unwrap().expect("the server closed the connection")
    }

    /// Wait until the server wrote all that it can while the client reads
    /// nothing.
    async fn wait_until_full(&mut self) {
        self.full.wait_for(|full| *full).await.unwrap();
    }
}

/// Serve `store`, the store in `dir`, to a client over TLS, and run `test`
/// with the client, on one thread. Fail when `test` does not end within
/// `TIMEOUT`.
fn run(dir: &Path, store: Store, test: impl AsyncFnOnce(Client)) {
    let storage = NamedStorage::new("1", dir, Arc::new(store), Queues::DEFAULT);
    let storages = Arc::new(Storages::new(
        vec![Arc::new(storage)],
        Queues::DEFAULT.client,
    ));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let ended = runtime.block_on(async {
        let test = async { test(Client::connect(storages).await).await };
        tokio::time::timeout(TIMEOUT, test).await
    });
    assert!(ended.is_ok(), "the end of a frame did not reach the client");
}

/// Bytes that differ from one place to the next.
fn large() -> Vec<u8> {
    (0..LARGE).map(|i| (i % 253) as u8).collect()
}

#[test]
fn a_client_over_tls_that_reads_late_gets_a_large_record_whole() {
    let dir = fresh_dir("late-load");
    let store = Store::open(&dir).unwrap();
    let record = large();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(1), Tid::ZERO, &record).unwrap();
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();

    run(&dir, store, async |mut client: Client| {
        let args = vec![p64(1), p64(u64::MAX >> 1)];
        client.send(2, "loadBefore", args).await;
        client.wait_until_full().await;
        let (id, flags, method, args) = decode(&client.read().await);
        assert_eq!((id, flags, method.as_str()), (2.into(), 0.into(), ".reply"));
        assert!(bytes(&args[0]) == record, "another record");
        assert_eq!((&args[1], &args[2]), (&p64(tid.0), &Value::Nil));
    });
}

#[test]
fn a_client_over_tls_that_reads_late_gets_a_large_blob_whole() {
    let dir = fresh_dir("late-blob");
    let store = Store::open(&dir).unwrap();
    let blob = large();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&blob).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store_blob(Oid(1), Tid::ZERO, b"pickle", file).unwrap();
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();

    run(&dir, store, async |mut client: Client| {
        client.send(2, "sendBlob", vec![p64(1), p64(tid.0)]).await;
        client.wait_until_full().await;
        let mut got = Vec::new();
        loop {
            let (id, flags, method, args) = decode(&client.read().await);
            match method.as_str() {
                "receiveBlobChunk" => got.extend_from_slice(bytes(&args[2])),
                ".reply" => {
                    assert_eq!((id, flags, args), (2.into(), 0.into(), Value::Nil));
                    break;
                }
                _ => {}
            }
        }
        assert!(got == blob, "another blob of {} bytes", got.len());
    });
}
