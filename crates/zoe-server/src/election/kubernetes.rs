//! The Lease over the API of Kubernetes, with the service account of the
//! pod.
//!
//! Each request opens its own connection and reads the files of the
//! service account again: the kubelet replaces the token before it expires,
//! and an address of the API server that no longer answers costs one
//! request only. The kubelet keeps these files in memory, so the read waits
//! for no disk.
//!
//! **The fields.** The standard fields of the Lease hold the leader, the
//! times and the count of the leaders, so `kubectl get lease` shows them.
//! Two annotations hold the rest: [`TERM`] and [`IN_SYNC`]. The spec of a
//! Lease has no field for them, and the API server removes a field that it
//! does not know. `leaseTransitions` cannot be the term: it has 32 bits,
//! and it starts again at 0 when a person deletes the Lease.
//!
//! **The writes.** A write sends back the whole object of the last read,
//! with its `resourceVersion` and its `uid`. The API server refuses it with
//! 409 when the Lease has another version. The `uid` matters too: without
//! it, a write of a Lease that a person deleted makes a new one.
//!
//! No error text holds the token.

use std::convert::Infallible;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HOST, HeaderValue, USER_AGENT};
use hyper::{Method, StatusCode};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde_json::{Value as Json, json};
use tokio_rustls::TlsConnector;
use zoe_client::runtime::Stream;
use zoe_core::{Clock, civil_from_days};
use zoe_wire::tls::certificates;

use super::rules::LEASE_DURATION;
use super::{Answer, Failure, Lease, LeaseStore, Record, Request};
use crate::runtime::BoxFuture;

/// The directory of the service account, from the root of a container.
const SERVICE_ACCOUNT: &str = "var/run/secrets/kubernetes.io/serviceaccount";

/// The annotation that holds the term, as a decimal number.
const TERM: &str = "zoe.dev/term";

/// The annotation that holds the name of the standby in sync. It is absent
/// when no standby is in sync.
const IN_SYNC: &str = "zoe.dev/in-sync";

/// The longest time of a request, from the connection to the end of the
/// answer.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

/// The most bytes that the head of an answer can have.
const MAX_HEAD: usize = 64 * 1024;

/// The most bytes that the body of an answer can have. The annotations of
/// an object take at most 256 KiB.
const MAX_BODY: usize = 1024 * 1024;

/// The most bytes of an answer that an error text holds.
const MAX_MESSAGE: usize = 200;

/// Where the Lease of a pod is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Place {
    /// The address of the API server.
    host: String,
    port: u16,
    namespace: String,
    /// The name of the pod. It is the name of the server in the Lease.
    pub(crate) pod: String,
    /// The name of the Lease.
    lease: String,
    /// The directory of the service account.
    account: PathBuf,
}

impl Place {
    /// Return the place for the pod of this process. `variable` gives the
    /// value of an environment variable, and `root` is the root of the file
    /// system.
    ///
    /// The kubelet sets the address of the API server. The manifest gives
    /// the name of the pod in `POD_NAME`. The Lease has the name of the
    /// StatefulSet: the name of the pod without its ordinal.
    pub(crate) fn of_pod(
        variable: impl Fn(&str) -> Option<String>,
        root: &Path,
    ) -> Result<Self, String> {
        let account = root.join(SERVICE_ACCOUNT);
        let get = |name: &str| variable(name).ok_or_else(|| format!("{name} is not set"));
        let port = get("KUBERNETES_SERVICE_PORT")?;
        let port = port
            .parse()
            .map_err(|_| format!("KUBERNETES_SERVICE_PORT is not a port: {port}"))?;
        let pod = get("POD_NAME")?;
        let lease = match pod.rsplit_once('-') {
            Some((set, ordinal)) if !set.is_empty() && ordinal.parse::<u32>().is_ok() => set,
            _ => return Err(format!("POD_NAME is not a pod of a StatefulSet: {pod}")),
        };
        Ok(Self {
            host: get("KUBERNETES_SERVICE_HOST")?,
            port,
            namespace: read(&account, "namespace")?,
            lease: lease.to_owned(),
            pod,
            account,
        })
    }

    /// Return the name of the other pod of the pair, whose replication port
    /// is on `address`: the first label of its host. An address of another
    /// form names no pod, so the Lease could not hold it.
    pub(crate) fn other(&self, address: &str) -> Result<String, String> {
        let label = address.split(['.', ':']).next().unwrap_or_default();
        let ordinal = label
            .strip_prefix(&self.lease)
            .and_then(|rest| rest.strip_prefix('-'));
        if label == self.pod || ordinal.is_none_or(|ordinal| ordinal.parse::<u32>().is_err()) {
            return Err(format!(
                "the first label of the host of --peer is the name of the other pod of {}, not \
                 {label:?}",
                self.lease
            ));
        }
        Ok(label.to_owned())
    }
}

/// Return the text of the file `name` of the service account.
fn read(account: &Path, name: &str) -> Result<String, String> {
    let path = account.join(name);
    let text =
        std::fs::read_to_string(&path).map_err(|error| format!("{}: {error}", path.display()))?;
    match text.trim() {
        "" => Err(format!("{}: the file is empty", path.display())),
        text => Ok(text.to_owned()),
    }
}

/// The Lease of a [`Place`].
pub(crate) struct Api(Arc<Inner>);

struct Inner {
    place: Place,
    runtime: Arc<dyn zoe_client::Runtime>,
    clock: Arc<dyn Clock>,
}

impl Api {
    /// `runtime` gives the network and the timers. `clock` gives the times
    /// that people read in the Lease.
    pub(crate) fn new(
        place: Place,
        runtime: Arc<dyn zoe_client::Runtime>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self(Arc::new(Inner {
            place,
            runtime,
            clock,
        }))
    }
}

impl LeaseStore for Api {
    fn send(&self, request: Request) -> BoxFuture<Answer> {
        let api = Arc::clone(&self.0);
        Box::pin(async move { api.send(&request).await })
    }
}

/// A connection to the API server.
type Connection = tokio_rustls::client::TlsStream<Box<dyn Stream>>;

impl Inner {
    async fn send(&self, request: &Request) -> Answer {
        let mut timeout = self.runtime.sleep(REQUEST_TIMEOUT);
        let (connection, token) = tokio::select! {
            biased;
            connection = self.connect() => connection.map_err(Failure::NotDone)?,
            () = &mut timeout => return Err(Failure::NotDone(self.late("no connection to"))),
        };
        let message = self.message(request, &token).map_err(Failure::NotDone)?;
        // From here on, the API server can have the request.
        let (status, body) = tokio::select! {
            biased;
            answer = exchange(connection, message) => answer
                .map_err(|error| Failure::Unknown(format!("{}: {error}", self.address())))?,
            () = &mut timeout => return Err(Failure::Unknown(self.late("no answer of"))),
        };
        answer(request, status, &body)
    }

    /// Return the host and the port of the API server, as a URL has them.
    fn address(&self) -> String {
        let Place { host, port, .. } = &self.place;
        if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        }
    }

    fn late(&self, what: &str) -> String {
        let seconds = REQUEST_TIMEOUT.as_secs();
        format!("{what} {} within {seconds} seconds", self.address())
    }

    /// Open a connection. Return it with the token of now.
    async fn connect(&self) -> Result<(Connection, String), String> {
        let Place {
            host,
            port,
            account,
            ..
        } = &self.place;
        let token = read(account, "token")?;
        let connector = connector(&account.join("ca.crt"))?;
        let name = ServerName::try_from(host.clone())
            .map_err(|error| format!("KUBERNETES_SERVICE_HOST: {host}: {error}"))?;
        let failed = |error: io::Error| format!("{}: {error}", self.address());
        let mut addresses = tokio::net::lookup_host((host.as_str(), *port))
            .await
            .map_err(failed)?;
        let address = addresses
            .next()
            .ok_or_else(|| format!("{host} has no address"))?;
        let stream = self.runtime.connect(address).await.map_err(failed)?;
        let connection = connector.connect(name, stream).await.map_err(failed)?;
        Ok((connection, token))
    }

    /// Return the HTTP request of `request`.
    fn message(
        &self,
        request: &Request,
        token: &str,
    ) -> Result<hyper::Request<Full<Bytes>>, String> {
        let Place {
            namespace, lease, ..
        } = &self.place;
        let leases = format!("/apis/coordination.k8s.io/v1/namespaces/{namespace}/leases");
        let (method, path, object) = match request {
            Request::Read => (Method::GET, format!("{leases}/{lease}"), None),
            Request::Create(record) => {
                let new = json!({
                    "apiVersion": "coordination.k8s.io/v1",
                    "kind": "Lease",
                    "metadata": {
                        "name": lease,
                        "labels": { "app.kubernetes.io/name": "zoe" },
                    },
                    "spec": { "leaseTransitions": 0 },
                });
                (Method::POST, leases, Some(self.fill(new, None, record)))
            }
            Request::Replace(old, record) => {
                let object = self.fill(old.object.clone(), Some(old), record);
                (Method::PUT, format!("{leases}/{lease}"), Some(object))
            }
        };
        let mut bearer = HeaderValue::try_from(format!("Bearer {token}"))
            .map_err(|_| "the token of the service account is not a token".to_owned())?;
        bearer.set_sensitive(true);
        let body = object.map_or_else(Bytes::new, |object| object.to_string().into());
        hyper::Request::builder()
            .method(method)
            .uri(path)
            .header(HOST, self.address())
            .header(AUTHORIZATION, bearer)
            .header(USER_AGENT, "zoe")
            .header(ACCEPT, "application/json")
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(body))
            .map_err(|error| error.to_string())
    }

    /// Return `object` with the fields of `record`. `old` is the Lease that
    /// the write replaces.
    fn fill(&self, mut object: Json, old: Option<&Lease>, record: &Record) -> Json {
        let now = Json::from(micro_time(self.clock.now()));
        let spec = &mut object["spec"];
        if old.is_none_or(|old| old.record.leader != record.leader) {
            spec["acquireTime"] = now.clone();
            if old.is_some() {
                let count = spec["leaseTransitions"].as_i64().unwrap_or_default();
                spec["leaseTransitions"] = (count + 1).min(i64::from(i32::MAX)).into();
            }
        }
        spec["renewTime"] = now;
        spec["holderIdentity"] = record.leader.as_str().into();
        spec["leaseDurationSeconds"] = LEASE_DURATION.as_secs().into();
        let metadata = &mut object["metadata"];
        if let Some(old) = old {
            metadata["resourceVersion"] = old.version.as_str().into();
        }
        let annotations = &mut metadata["annotations"];
        annotations[TERM] = record.term.to_string().into();
        match &record.in_sync {
            Some(standby) => annotations[IN_SYNC] = standby.as_str().into(),
            None => {
                if let Some(annotations) = annotations.as_object_mut() {
                    annotations.remove(IN_SYNC);
                }
            }
        }
        object
    }
}

/// Return the TLS client that trusts the CA certificates of `ca` only.
fn connector(ca: &Path) -> Result<TlsConnector, String> {
    let mut roots = RootCertStore::empty();
    for cert in certificates(ca)? {
        roots
            .add(cert)
            .map_err(|error| format!("{}: {error}", ca.display()))?;
    }
    // rustls marks the ring provider as deprecated, because ring has no
    // post-quantum key exchange. The static musl build needs ring.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| format!("the ring provider: {error}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

/// Send `message` on `connection`. Return the status and the body of the
/// answer.
async fn exchange(
    connection: Connection,
    message: hyper::Request<Full<Bytes>>,
) -> Result<(StatusCode, Bytes), Box<dyn std::error::Error + Send + Sync>> {
    let (mut sender, connection) = http1::Builder::new()
        .max_buf_size(MAX_HEAD)
        .handshake(TokioIo::new(connection))
        .await?;
    let answer = async {
        let answer = sender.send_request(message).await?;
        let status = answer.status();
        let body = Limited::new(answer.into_body(), MAX_BODY).collect().await?;
        Ok((status, body.to_bytes()))
    };
    // The connection carries the bytes of the answer. An error of it
    // reaches the answer too.
    let connection = async {
        let _ = connection.await;
        std::future::pending::<Infallible>().await
    };
    let (answer, connection) = (pin!(answer), pin!(connection));
    tokio::select! {
        biased;
        answer = answer => answer,
        never = connection => match never {},
    }
}

/// Return the result of `request` from the status and the body of its
/// answer.
fn answer(request: &Request, status: StatusCode, body: &[u8]) -> Answer {
    let write = *request != Request::Read;
    let object = serde_json::from_slice::<Json>(body).unwrap_or_default();
    // Only a `Status` of the API says that the Lease does not exist. The
    // 404 of a proxy does not.
    let not_found = status == StatusCode::NOT_FOUND && object["reason"] == "NotFound";
    match status {
        _ if status.is_success() => match lease(object) {
            Ok(lease) => Ok(Some(lease)),
            Err(reason) if write => Err(Failure::Unknown(reason)),
            Err(reason) => Err(Failure::NotDone(reason)),
        },
        StatusCode::CONFLICT => Err(Failure::Conflict),
        _ if not_found && !write => Ok(None),
        _ if not_found && matches!(request, Request::Replace(..)) => Err(Failure::Conflict),
        _ => {
            let text = object["message"].as_str().unwrap_or("no message");
            let text: String = text.chars().take(MAX_MESSAGE).collect();
            let reason = format!("the API server answered {status}: {text}");
            // After an error of the server, the write can still be done.
            if write && status.is_server_error() {
                Err(Failure::Unknown(reason))
            } else {
                Err(Failure::NotDone(reason))
            }
        }
    }
}

/// Read a Lease. Fail when a field that the rules need is missing: then a
/// person or another program changed it.
fn lease(object: Json) -> Result<Lease, String> {
    let text = |value: &Json| {
        value
            .as_str()
            .filter(|text| !text.is_empty())
            .map(str::to_owned)
    };
    let (metadata, spec) = (&object["metadata"], &object["spec"]);
    let annotations = &metadata["annotations"];
    let leader = text(&spec["holderIdentity"]).ok_or("the Lease names no leader")?;
    let term = annotations[TERM]
        .as_str()
        .and_then(|term| term.parse().ok())
        .filter(|term| *term > 0)
        .ok_or_else(|| format!("the Lease has no term in {TERM}"))?;
    let seconds = spec["leaseDurationSeconds"]
        .as_u64()
        .filter(|seconds| *seconds > 0)
        .ok_or("the Lease has no duration")?;
    let version = text(&metadata["resourceVersion"]).ok_or("the Lease has no version")?;
    Ok(Lease {
        record: Record {
            leader,
            term,
            in_sync: text(&annotations[IN_SYNC]),
        },
        duration: Duration::from_secs(seconds),
        renewed: text(&spec["renewTime"]).unwrap_or_default(),
        version,
        object,
    })
}

/// Return `time` as the type `MicroTime` of the API: UTC, with exactly 6
/// digits for the microseconds.
fn micro_time(time: SystemTime) -> String {
    let time = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let (days, seconds) = (time.as_secs() / 86_400, time.as_secs() % 86_400);
    let (year, month, day) = civil_from_days(days as i64);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:06}Z",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60,
        time.subsec_micros(),
    )
}
