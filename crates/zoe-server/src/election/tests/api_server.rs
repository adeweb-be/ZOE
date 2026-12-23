//! The API server of Kubernetes that the tests play: one Lease, over HTTP
//! and TLS on a stream in memory. It follows the rules of the real one on
//! versions, on the `uid` and on the fields of a Lease.

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::header::AUTHORIZATION;
use hyper::service::service_fn;
use hyper::{Method, Response, StatusCode};
use hyper_util::rt::TokioIo;
use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair};
use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{Value as Json, json};
use tokio::io::DuplexStream;
use tokio_rustls::TlsAcceptor;
use zoe_client::runtime::Stream;

use super::super::Answer;
use super::super::kubernetes::REQUEST_TIMEOUT;
use crate::conflicts::base64;
use crate::protocol::testing::Clock;
use crate::runtime::{BoxFuture, Runtime as _};

/// The address of the API server.
pub(super) const HOST: &str = "10.96.0.1";
pub(super) const PORT: u16 = 443;

/// The path of the Lease of the tests.
const LEASES: &str = "/apis/coordination.k8s.io/v1/namespaces/sites/leases";
const LEASE: &str = "/apis/coordination.k8s.io/v1/namespaces/sites/leases/zoe";

/// How the API server answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    /// As it must.
    Up,
    /// It refuses each connection.
    Away,
    /// It takes a connection and says nothing on it.
    Deaf,
    /// It takes a request and does not answer. `land` does the request.
    Silent,
    /// It answers this status with a `Status` object, and does nothing.
    Fails(u16),
    /// It answers this status with a body that is no object of the API.
    Page(u16),
    /// It answers with a body of this size.
    Large(usize),
}

pub(super) struct ApiServer {
    state: Mutex<State>,
    tls: TlsAcceptor,
}

struct State {
    lease: Option<Json>,
    /// The count of the changes. It gives the versions and the uids.
    changes: u64,
    mode: Mode,
    token: String,
    /// The count of the writes that arrived.
    writes: usize,
    /// The count of the connections and of the requests that got no answer.
    stuck: usize,
    /// The requests that wait for `land`.
    held: Vec<(Method, String, Bytes)>,
}

impl ApiServer {
    /// Return an API server without a Lease, which takes the token
    /// `token` and has the certificate of `identity`.
    pub(super) fn new(identity: &Identity, token: &str) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                lease: None,
                changes: 0,
                mode: Mode::Up,
                token: token.to_owned(),
                writes: 0,
                stuck: 0,
                held: Vec::new(),
            }),
            tls: identity.acceptor(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    pub(super) fn mode(&self) -> Mode {
        self.state().mode
    }

    pub(super) fn set_mode(&self, mode: Mode) {
        self.state().mode = mode;
    }

    pub(super) fn set_token(&self, token: &str) {
        self.state().token = token.to_owned();
    }

    /// Return the Lease, as JSON.
    pub(super) fn lease(&self) -> Option<Json> {
        self.state().lease.clone()
    }

    /// Return the count of the writes that arrived.
    pub(super) fn writes(&self) -> usize {
        self.state().writes
    }

    /// Change the Lease as a person does.
    pub(super) fn edit(&self, change: impl FnOnce(&mut Json)) {
        let mut state = self.state();
        let mut lease = state.lease.clone().unwrap();
        change(&mut lease);
        state.put(lease);
    }

    /// Delete the Lease as a person does.
    pub(super) fn delete(&self) {
        self.state().lease = None;
    }

    /// Do the requests that got no answer. Return their statuses.
    pub(super) fn land(&self) -> Vec<StatusCode> {
        let mut state = self.state();
        let held = std::mem::take(&mut state.held);
        held.into_iter()
            .map(|(method, path, body)| state.apply(&method, &path, &body).0)
            .collect()
    }

    async fn serve(self: Arc<Self>, stream: DuplexStream) {
        if self.mode() == Mode::Deaf {
            self.state().stuck += 1;
            // The stream stays open until the end of the test.
            std::future::pending::<()>().await;
        }
        let Ok(stream) = self.tls.accept(stream).await else {
            return;
        };
        let service = service_fn(move |request| {
            let api = Arc::clone(&self);
            async move { api.answer(request).await }
        });
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(stream), service)
            .await;
    }

    async fn answer(
        &self,
        request: hyper::Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        let (head, body) = request.into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        let path = head.uri.path().to_owned();
        let bearer = head.headers.get(AUTHORIZATION).cloned();
        let answered = {
            let mut state = self.state();
            let expected = format!("Bearer {}", state.token);
            match state.mode {
                Mode::Silent => {
                    state.held.push((head.method, path, body));
                    state.stuck += 1;
                    None
                }
                Mode::Fails(code) => Some(refusal(code, "InternalError")),
                Mode::Page(code) => {
                    let status = StatusCode::from_u16(code).unwrap();
                    Some((status, json!("404 page not found")))
                }
                Mode::Large(size) => Some((StatusCode::OK, "x".repeat(size).into())),
                _ if bearer.is_none_or(|bearer| bearer != expected.as_str()) => {
                    Some(refusal(401, "Unauthorized"))
                }
                _ => Some(state.apply(&head.method, &path, &body)),
            }
        };
        let Some((status, object)) = answered else {
            return std::future::pending().await;
        };
        let mut response = Response::new(Full::new(object.to_string().into()));
        *response.status_mut() = status;
        Ok(response)
    }
}

impl State {
    /// Do a request, as the registry of the real API server does.
    fn apply(&mut self, method: &Method, path: &str, body: &[u8]) -> (StatusCode, Json) {
        if *method == Method::GET {
            assert_eq!(path, LEASE);
            return match &self.lease {
                Some(lease) => (StatusCode::OK, lease.clone()),
                None => refusal(404, "NotFound"),
            };
        }
        self.writes += 1;
        let object: Json = serde_json::from_slice(body).unwrap();
        check(&object);
        let metadata = &object["metadata"];
        if *method == Method::POST {
            assert_eq!(path, LEASES);
            assert_eq!(metadata["resourceVersion"], Json::Null);
            if self.lease.is_some() {
                return refusal(409, "AlreadyExists");
            }
            return (StatusCode::CREATED, self.put(object));
        }
        assert_eq!((method, path), (&Method::PUT, LEASE));
        assert!(metadata["resourceVersion"].is_string());
        match &self.lease {
            Some(lease) => {
                let old = &lease["metadata"];
                let same = metadata["resourceVersion"] == old["resourceVersion"]
                    && [&Json::Null, &old["uid"]].contains(&&metadata["uid"]);
                if !same {
                    return refusal(409, "Conflict");
                }
                (StatusCode::OK, self.put(object))
            }
            // A write that names the uid of a deleted Lease fails. Another
            // one makes a new Lease.
            None if metadata["uid"].is_string() => refusal(409, "Conflict"),
            None => (StatusCode::CREATED, self.put(object)),
        }
    }

    /// Store `lease` with the metadata of the server. Return it.
    fn put(&mut self, mut lease: Json) -> Json {
        self.changes += 1;
        let uid = match &self.lease {
            Some(old) => old["metadata"]["uid"].clone(),
            None => format!("uid-{}", self.changes).into(),
        };
        let metadata = &mut lease["metadata"];
        metadata["namespace"] = "sites".into();
        metadata["uid"] = uid;
        metadata["resourceVersion"] = self.changes.to_string().into();
        self.lease = Some(lease.clone());
        lease
    }
}

/// Fail when a field of a Lease has a value that the real API server
/// refuses.
fn check(object: &Json) {
    assert_eq!(object["apiVersion"], "coordination.k8s.io/v1");
    assert_eq!(object["kind"], "Lease");
    assert_eq!(object["metadata"]["name"], "zoe");
    let spec = &object["spec"];
    assert!(spec["holderIdentity"].is_string());
    for number in ["leaseDurationSeconds", "leaseTransitions"] {
        let number = spec[number].as_i64().unwrap();
        assert!(i32::try_from(number).is_ok());
    }
    assert!(spec["leaseDurationSeconds"].as_i64().unwrap() > 0);
    for time in ["acquireTime", "renewTime"] {
        // The layout of `MicroTime`: exactly 6 digits after the point.
        let time = spec[time].as_str().unwrap();
        assert_eq!(time.len(), "2006-01-02T15:04:05.000000Z".len(), "{time}");
        assert!(time.ends_with('Z') && time.as_bytes()[19] == b'.', "{time}");
    }
    for value in object["metadata"]["annotations"]
        .as_object()
        .unwrap()
        .values()
    {
        assert!(value.is_string());
    }
}

/// Return a failure as the API server gives it.
fn refusal(code: u16, reason: &str) -> (StatusCode, Json) {
    let status = json!({
        "kind": "Status",
        "apiVersion": "v1",
        "status": "Failure",
        "message": format!("the test gives {reason}"),
        "reason": reason,
        "code": code,
    });
    (StatusCode::from_u16(code).unwrap(), status)
}

/// The network of one server: its connections go to the API server. The
/// time goes forward only when the test moves `clock`.
pub(super) struct Network {
    pub(super) api: Arc<ApiServer>,
    pub(super) clock: Clock,
    /// This server does not reach the API server.
    pub(super) cut: AtomicBool,
}

impl Network {
    /// Wait for `answer`. When the API server gives none, the time goes
    /// forward to the timeout of the request.
    pub(super) async fn answer(&self, mut answer: BoxFuture<Answer>) -> Answer {
        let stuck = self.api.state().stuck;
        let late = async {
            while self.api.state().stuck == stuck {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            biased;
            answer = &mut answer => return answer,
            () = late => self.clock.advance(REQUEST_TIMEOUT),
        }
        answer.await
    }
}

impl zoe_client::Runtime for Network {
    fn connect(&self, addr: SocketAddr) -> BoxFuture<io::Result<Box<dyn Stream>>> {
        assert_eq!(addr.to_string(), format!("{HOST}:{PORT}"));
        let api = Arc::clone(&self.api);
        let away = self.cut.load(Ordering::SeqCst) || api.mode() == Mode::Away;
        Box::pin(async move {
            if away {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            let (client, server) = tokio::io::duplex(16 * 1024);
            tokio::spawn(api.serve(server));
            Ok(Box::new(client) as Box<dyn Stream>)
        })
    }

    fn spawn(&self, task: BoxFuture<()>) {
        tokio::spawn(task);
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<()> {
        self.clock.sleep(duration)
    }
}

/// The key and the certificates of an API server: a CA, and a certificate
/// for [`HOST`] that the CA signs. The tests start no `openssl` command: a
/// child process keeps the lock of the stores of the other tests for a
/// moment.
pub(super) struct Identity {
    key: Vec<u8>,
    ca: Vec<u8>,
    server: Vec<u8>,
}

impl Identity {
    /// Return the identity that the tests share.
    pub(super) fn shared() -> &'static Self {
        static IDENTITY: OnceLock<Identity> = OnceLock::new();
        IDENTITY.get_or_init(Self::new)
    }

    /// Make a new key and its certificates.
    pub(super) fn new() -> Self {
        let random = SystemRandom::new();
        let algorithm = &ECDSA_P256_SHA256_ASN1_SIGNING;
        let key = EcdsaKeyPair::generate_pkcs8(algorithm, &random).unwrap();
        let pair = EcdsaKeyPair::from_pkcs8(algorithm, key.as_ref(), &random).unwrap();
        let sign = |subject: &str, extension: &[u8]| {
            let ecdsa_with_sha256 = der(0x30, &[&oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 4, 3, 2])]);
            let curve = der(
                0x30,
                &[
                    &oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 2, 1]),
                    &oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 3, 1, 7]),
                ],
            );
            let point = der(0x03, &[&[0], pair.public_key().as_ref()]);
            let certificate = der(
                0x30,
                &[
                    // Version 3, and the serial number 1.
                    &der(0xa0, &[&der(0x02, &[&[2]])]),
                    &der(0x02, &[&[1]]),
                    &ecdsa_with_sha256,
                    &name("ca"),
                    &der(
                        0x30,
                        &[
                            &der(0x17, &[b"000101000000Z"]),
                            &der(0x17, &[b"491231235959Z"]),
                        ],
                    ),
                    &name(subject),
                    &der(0x30, &[&curve, &point]),
                    &der(0xa3, &[&der(0x30, &[extension])]),
                ],
            );
            let signature = pair.sign(&random, &certificate).unwrap();
            let signature = der(0x03, &[&[0], signature.as_ref()]);
            der(0x30, &[&certificate, &ecdsa_with_sha256, &signature])
        };
        // basicConstraints, critical: a CA.
        let ca = der(
            0x30,
            &[
                &oid(&[0x55, 0x1d, 0x13]),
                &der(0x01, &[&[0xff]]),
                &der(0x04, &[&der(0x30, &[&der(0x01, &[&[0xff]])])]),
            ],
        );
        // subjectAltName: the address of the API server.
        let std::net::IpAddr::V4(host) = HOST.parse().unwrap() else {
            unreachable!()
        };
        let names = der(0x30, &[&der(0x87, &[&host.octets()])]);
        let server = der(0x30, &[&oid(&[0x55, 0x1d, 0x11]), &der(0x04, &[&names])]);
        Self {
            ca: sign("ca", &ca),
            server: sign("server", &server),
            key: key.as_ref().to_vec(),
        }
    }

    /// Write the CA certificate to `path`, as PEM.
    pub(super) fn write_ca(&self, path: &Path) {
        let text = base64(&self.ca);
        let pem = format!("-----BEGIN CERTIFICATE-----\n{text}\n-----END CERTIFICATE-----\n");
        std::fs::write(path, pem).unwrap();
    }

    fn acceptor(&self) -> TlsAcceptor {
        // rustls marks the ring provider as deprecated. The server uses it.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let certificate = CertificateDer::from(self.server.clone());
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key.clone()));
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate], key)
            .unwrap();
        TlsAcceptor::from(Arc::new(config))
    }
}

/// Return the DER value of the tag `tag` whose content is `parts`.
fn der(tag: u8, parts: &[&[u8]]) -> Vec<u8> {
    let content = parts.concat();
    let len = u16::try_from(content.len()).unwrap();
    let [high, low] = len.to_be_bytes();
    let mut value = vec![tag];
    match len {
        0..=0x7f => value.push(low),
        0x80..=0xff => value.extend([0x81, low]),
        _ => value.extend([0x82, high, low]),
    }
    value.extend(content);
    value
}

fn oid(bytes: &[u8]) -> Vec<u8> {
    der(0x06, &[bytes])
}

/// Return the distinguished name with the common name `text`.
fn name(text: &str) -> Vec<u8> {
    let common = der(
        0x30,
        &[&oid(&[0x55, 0x04, 0x03]), &der(0x0c, &[text.as_bytes()])],
    );
    der(0x30, &[&der(0x31, &[&common])])
}
