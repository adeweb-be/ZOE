//! The embedding providers (ADR 0072): the endpoint against an HTTP server
//! of the test on the loopback, the rule of a remote host, and the stub.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use zoe_vectors::endpoint::{Endpoint, EndpointConfig};
use zoe_vectors::provider::cosine;
use zoe_vectors::stub::Stub;
use zoe_vectors::{EmbedError, Provider, Refused, Role, Settings, Stop};

/// What the server of the test does with the next requests.
#[derive(Default)]
struct Script {
    /// Answer this status to this many requests first.
    status: Option<(u16, u32)>,
    /// The `retry-after` of such an answer, in seconds.
    retry_after: Option<u64>,
    /// Answer 400 to a request with an input that holds this word.
    refuse_word: Option<String>,
    /// Answer 307 to every request, to this location.
    redirect: Option<String>,
    /// Answer vectors of this dimension, in place of the dimension of the
    /// server.
    dimension: Option<usize>,
    /// Give the entries of an answer in the reverse order.
    reverse: bool,
    /// Wait this long before each answer.
    delay: Option<Duration>,
}

/// What the server saw.
#[derive(Default)]
struct Seen {
    /// The value of the `authorization` header of each request.
    authorizations: Vec<String>,
    /// The inputs of each request.
    batches: Vec<Vec<String>>,
    /// The bytes of each body.
    bodies: Vec<usize>,
}

/// A server of the embeddings API on the loopback. Its vectors are those
/// of the stub, times 3, so the provider must make them unit length. An
/// answer that is not 200 repeats the headers of its request.
struct Server {
    address: SocketAddr,
    script: Arc<Mutex<Script>>,
    seen: Arc<Mutex<Seen>>,
    requests: Arc<AtomicU64>,
}

impl Server {
    fn start(dimension: usize) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server {
            address,
            script: Arc::default(),
            seen: Arc::default(),
            requests: Arc::default(),
        };
        let (script, seen, requests) = (
            Arc::clone(&server.script),
            Arc::clone(&server.seen),
            Arc::clone(&server.requests),
        );
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (script, seen, requests) = (
                    Arc::clone(&script),
                    Arc::clone(&seen),
                    Arc::clone(&requests),
                );
                thread::spawn(move || serve(stream, dimension, &script, &seen, &requests));
            }
        });
        server
    }

    fn url(&self) -> String {
        format!("http://{}/v1/embeddings", self.address)
    }

    fn requests(&self) -> u64 {
        self.requests.load(Ordering::Relaxed)
    }

    fn script(&self) -> std::sync::MutexGuard<'_, Script> {
        self.script.lock().unwrap()
    }

    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        self.seen.lock().unwrap()
    }
}

/// Answer the requests of one connection.
fn serve(
    stream: TcpStream,
    dimension: usize,
    script: &Mutex<Script>,
    seen: &Mutex<Seen>,
    requests: &AtomicU64,
) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut writer = stream;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let (mut length, mut headers, mut authorization) = (0, String::new(), String::new());
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                return;
            }
            if header == "\r\n" {
                break;
            }
            headers.push_str(&header);
            let lower = header.to_ascii_lowercase();
            if let Some(value) = lower.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap_or(0);
            }
            if lower.starts_with("authorization:") {
                authorization = header["authorization:".len()..].trim().to_owned();
            }
        }
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        requests.fetch_add(1, Ordering::Relaxed);
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let inputs: Vec<String> = request["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        {
            let mut seen = seen.lock().unwrap();
            seen.authorizations.push(authorization);
            seen.batches.push(inputs.clone());
            seen.bodies.push(length);
        }
        let (status, extra, answer) = {
            let mut script = script.lock().unwrap();
            if let Some(delay) = script.delay {
                thread::sleep(delay);
            }
            let echo = serde_json::json!({"error": "no", "headers": headers}).to_string();
            if let Some(location) = &script.redirect {
                (307, format!("location: {location}\r\n"), echo)
            } else if let Some((status, left)) = script.status.filter(|(_, left)| *left > 0) {
                script.status = Some((status, left - 1));
                let extra = script
                    .retry_after
                    .map(|s| format!("retry-after: {s}\r\n"))
                    .unwrap_or_default();
                (status, extra, echo)
            } else if script
                .refuse_word
                .as_ref()
                .is_some_and(|word| inputs.iter().any(|i| i.contains(word.as_str())))
            {
                (400, String::new(), echo)
            } else {
                let size = script.dimension.unwrap_or(dimension);
                let stub = Stub::new(size);
                let mut data: Vec<_> = inputs
                    .iter()
                    .enumerate()
                    .map(|(index, input)| {
                        let vector: Vec<f32> = stub
                            .vector(input)
                            .unwrap_or_else(|_| vec![1.0; size])
                            .iter()
                            .map(|v| v * 3.0)
                            .collect();
                        serde_json::json!({"object": "embedding", "index": index, "embedding": vector})
                    })
                    .collect();
                if script.reverse {
                    data.reverse();
                }
                let answer = serde_json::json!({"object": "list", "data": data});
                (200, String::new(), answer.to_string())
            }
        };
        let head = format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n{extra}\r\n",
            answer.len()
        );
        if writer.write_all(head.as_bytes()).is_err()
            || writer.write_all(answer.as_bytes()).is_err()
        {
            return;
        }
    }
}

/// The settings of an endpoint on `server`, with short waits.
fn config(server: &Server) -> EndpointConfig {
    let mut config = EndpointConfig::new("model-a", &server.url());
    config.backoff = Duration::from_millis(10);
    config
}

fn passages(endpoint: &Endpoint, texts: &[&str]) -> Result<Vec<zoe_vectors::Outcome>, EmbedError> {
    endpoint.embed(Role::Passage, texts, &Stop::never())
}

/// A new file of the test in the temporary directory.
fn temp_file(name: &str, text: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("zoe-vectors-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join(name);
    std::fs::write(&file, text).unwrap();
    file
}

#[test]
fn a_batch_gives_its_vectors_in_the_order_of_the_texts() {
    let server = Server::start(48);
    server.script().reverse = true;
    let endpoint = Endpoint::new(config(&server)).unwrap();
    assert_eq!(endpoint.dimension(), None);
    let texts = [
        "first text here",
        "second text there",
        "third one",
        "a fourth",
    ];
    let outcomes = passages(&endpoint, &texts).unwrap();
    let stub = Stub::new(48);
    assert_eq!(outcomes.len(), texts.len());
    for (outcome, text) in outcomes.iter().zip(texts) {
        let vector = outcome.as_ref().unwrap();
        assert!((cosine(vector, vector) - 1.0).abs() < 1e-5);
        assert!((cosine(vector, &stub.vector(text).unwrap()) - 1.0).abs() < 1e-5);
    }
    assert_eq!(endpoint.dimension(), Some(48));
    assert_eq!(server.requests(), 1);
    assert!(!endpoint.is_remote());
    assert!(endpoint.start_line().contains("loopback"));
}

#[test]
fn a_call_is_cut_by_the_count_and_by_the_bytes_of_a_request() {
    let server = Server::start(8);
    let mut config = config(&server);
    config.batch = 4;
    config.request_bytes = 300;
    let endpoint = Endpoint::new(config).unwrap();
    let long = "word ".repeat(20);
    let mut texts: Vec<&str> = (0..10).map(|_| long.as_str()).collect();
    let longest = "x".repeat(400);
    texts.push(&longest);
    let outcomes = passages(&endpoint, &texts).unwrap();
    assert_eq!(outcomes.len(), 11);
    assert!(outcomes[..10].iter().all(Result::is_ok));
    let refusal = outcomes[10].as_ref().unwrap_err();
    assert!(
        refusal.reason.contains("embed-request-bytes"),
        "{refusal:?}"
    );
    let seen = server.seen();
    assert!(seen.batches.iter().all(|b| b.len() <= 4));
    assert!(seen.bodies.iter().all(|&b| b <= 300), "{:?}", seen.bodies);
    assert!(seen.batches.len() >= 5);
}

#[test]
fn a_reply_503_is_tried_again_then_gives_its_error() {
    let server = Server::start(8);
    server.script().status = Some((503, 2));
    let endpoint = Endpoint::new(config(&server)).unwrap();
    assert!(passages(&endpoint, &["a text"]).unwrap()[0].is_ok());
    assert_eq!(server.requests(), 3);

    let server = Server::start(8);
    server.script().status = Some((503, 100));
    let mut config = config(&server);
    config.retries = 2;
    let endpoint = Endpoint::new(config).unwrap();
    let error = passages(&endpoint, &["a text"]).unwrap_err();
    assert!(
        matches!(&error, EmbedError::Unavailable(r) if r.contains("503") && r.contains("3 attempts")),
        "{error}"
    );
    assert_eq!(server.requests(), 3);
}

#[test]
fn a_retry_waits_for_the_retry_after_of_the_answer() {
    let server = Server::start(8);
    server.script().status = Some((429, 1));
    server.script().retry_after = Some(1);
    let endpoint = Endpoint::new(config(&server)).unwrap();
    let start = Instant::now();
    assert!(passages(&endpoint, &["a text"]).unwrap()[0].is_ok());
    assert!(start.elapsed() >= Duration::from_secs(1));
    assert_eq!(server.requests(), 2);
}

#[test]
fn a_timeout_is_tried_again_then_gives_its_error() {
    let server = Server::start(8);
    server.script().delay = Some(Duration::from_millis(500));
    let mut config = config(&server);
    config.timeout = Duration::from_millis(100);
    config.retries = 1;
    let endpoint = Endpoint::new(config).unwrap();
    let error = passages(&endpoint, &["a text"]).unwrap_err();
    assert!(
        matches!(&error, EmbedError::Unavailable(r) if r.contains("time-out") && r.contains("2 attempts")),
        "{error}"
    );
    // The server reads each request before its delay.
    thread::sleep(Duration::from_millis(100));
    assert_eq!(server.requests(), 2);
}

#[test]
fn a_query_gets_no_retry() {
    let server = Server::start(8);
    server.script().status = Some((503, 100));
    let endpoint = Endpoint::new(config(&server)).unwrap();
    let error = endpoint
        .embed(Role::Query, &["a query"], &Stop::never())
        .unwrap_err();
    assert!(matches!(error, EmbedError::Unavailable(_)), "{error}");
    assert_eq!(server.requests(), 1);
}

#[test]
fn a_reply_500_that_stays_refuses_the_text_and_the_probe_makes_it_an_error() {
    let server = Server::start(8);
    server.script().status = Some((500, 100));
    let mut config = config(&server);
    config.retries = 1;
    let endpoint = Endpoint::new(config).unwrap();
    let error = passages(&endpoint, &["a text"]).unwrap_err();
    assert!(
        matches!(&error, EmbedError::Invalid(r) if r.contains("probe") && r.contains("500")),
        "{error}"
    );
    // Two attempts for the text, two for the probe.
    assert_eq!(server.requests(), 4);
    assert_eq!(server.seen().batches[3], ["zoe"]);
}

#[test]
fn a_refused_text_is_cut_out_of_its_batch_and_the_probe_lets_it_stand() {
    let server = Server::start(8);
    server.script().refuse_word = Some("poison".into());
    let endpoint = Endpoint::new(config(&server)).unwrap();
    let texts = [
        "one",
        "two",
        "three poison",
        "four",
        "five",
        "six",
        "seven",
        "eight",
    ];
    let outcomes = passages(&endpoint, &texts).unwrap();
    for (i, outcome) in outcomes.iter().enumerate() {
        assert_eq!(outcome.is_err(), i == 2, "{i}");
    }
    // 1 + 2 + 2 + 2: the halves down to the one text.
    assert_eq!(server.requests(), 7);

    // A call whose every text is refused sends the probe, which gets a
    // vector: the refusals stand.
    let outcomes = passages(&endpoint, &["poison one", "poison two"]).unwrap();
    assert!(outcomes.iter().all(Result::is_err));
    assert_eq!(server.seen().batches.last().unwrap(), &["zoe"]);
}

#[test]
fn a_vector_of_another_dimension_is_an_error() {
    let server = Server::start(8);
    let mut config = config(&server);
    config.dimension = Some(16);
    let endpoint = Endpoint::new(config).unwrap();
    let error = passages(&endpoint, &["a text", "another text"]).unwrap_err();
    assert!(
        matches!(&error, EmbedError::Invalid(r) if r.contains("8 components, not 16")),
        "{error}"
    );

    // Without embed-dimension, the first answer gives the dimension.
    let server = Server::start(8);
    let endpoint = Endpoint::new(self::config(&server)).unwrap();
    assert!(passages(&endpoint, &["a text"]).unwrap()[0].is_ok());
    server.script().dimension = Some(12);
    let error = passages(&endpoint, &["a text"]).unwrap_err();
    assert!(matches!(error, EmbedError::Invalid(_)), "{error}");
    assert_eq!(endpoint.dimension(), Some(8));
}

/// A logger of the test that keeps each record, at every level.
struct Capture(Mutex<Vec<(log::Level, String, String)>>);

impl log::Log for Capture {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        self.0.lock().unwrap().push((
            record.level(),
            record.target().to_owned(),
            record.args().to_string(),
        ));
    }

    fn flush(&self) {}
}

static CAPTURE: Capture = Capture(Mutex::new(Vec::new()));

#[test]
fn the_token_goes_in_each_request_and_in_no_log_line_error_or_metric() {
    // A filter at TRACE: the guard of the logs holds whatever the filter.
    let _ = log::set_logger(&CAPTURE);
    log::set_max_level(log::LevelFilter::Trace);
    let token = "zoe-test-t0ken-5b1f";
    let file = temp_file("token", &format!("{token}\n"));
    let server = Server::start(8);
    let mut config = config(&server);
    config.token_file = Some(file.clone());
    let endpoint = Endpoint::new(config).unwrap();
    passages(&endpoint, &["a passage"]).unwrap();
    endpoint
        .embed(Role::Query, &["a query"], &Stop::never())
        .unwrap();
    assert_eq!(
        server.seen().authorizations,
        [format!("Bearer {token}"), format!("Bearer {token}")]
    );
    assert!(!format!("{endpoint:?}").contains(token));
    assert!(!endpoint.start_line().contains(token));
    assert!(!format!("{:?}", endpoint.counters()).contains(token));
    // An answer that repeats the headers of the request does not reach the
    // error.
    server.script().status = Some((401, 100));
    let error = passages(&endpoint, &["a passage"]).unwrap_err();
    assert!(!error.to_string().contains(token), "{error}");
    assert!(!format!("{error:?}").contains(token), "{error:?}");

    let records = CAPTURE.0.lock().unwrap();
    for (level, target, text) in records.iter() {
        assert!(!text.contains(token), "{level} {target}: {text}");
        assert!(
            !(target.starts_with("ureq") && *level > log::Level::Debug),
            "{level} {target}: {text}"
        );
    }
    // The logger takes the records of the client at DEBUG.
    assert!(
        records
            .iter()
            .any(|(level, target, _)| target.starts_with("ureq") && *level == log::Level::Debug)
    );
    drop(records);
    let _ = std::fs::remove_dir_all(file.parent().unwrap());
}

#[test]
fn a_token_file_that_does_not_read_fails_the_open_with_its_key() {
    let server = Server::start(8);
    let mut config = config(&server);
    config.token_file = Some(PathBuf::from("/nonexistent/zoe-token"));
    let error = Endpoint::new(config.clone()).unwrap_err();
    assert!(
        matches!(&error, Refused::Open(t) if t.starts_with("embed-token-file")),
        "{error}"
    );
    let file = temp_file("two-lines", "t0ken-a\nt0ken-b\n");
    config.token_file = Some(file.clone());
    let error = Endpoint::new(config).unwrap_err();
    assert!(!error.to_string().contains("t0ken"), "{error}");
    let _ = std::fs::remove_dir_all(file.parent().unwrap());
}

#[test]
fn the_counter_grows_by_the_bytes_of_each_request() {
    let server = Server::start(8);
    server.script().refuse_word = Some("poison".into());
    let mut config = config(&server);
    config.batch = 2;
    let endpoint = Endpoint::new(config).unwrap();
    assert_eq!(endpoint.counters().sent_bytes(), 0);
    passages(&endpoint, &["one", "two \"quoted\" é", "three"]).unwrap();
    let sent = |server: &Server| server.seen().bodies.iter().sum::<usize>() as u64;
    assert_eq!(endpoint.counters().sent_bytes(), sent(&server));
    // The halves of a refused request and the probe count too.
    passages(&endpoint, &["poison", "poison too"]).unwrap();
    assert_eq!(server.requests(), 2 + 4);
    assert_eq!(endpoint.counters().sent_bytes(), sent(&server));
    let latency = endpoint.counters().latency(Role::Passage);
    assert_eq!(latency.count, 2);
}

#[test]
fn an_endpoint_off_the_loopback_without_the_opt_in_is_refused_before_any_request() {
    let server = Server::start(8);
    let port = server.address.port();
    // 0.0.0.0 reaches the server of the test, but it is not a loopback
    // address.
    for url in [
        format!("http://0.0.0.0:{port}/v1/embeddings"),
        format!("https://embed.example.org:{port}/v1/embeddings"),
    ] {
        let error = Endpoint::new(EndpointConfig::new("model-a", &url)).unwrap_err();
        assert!(
            matches!(&error, Refused::Remote(t) if t.contains("embed-remote")),
            "{error}"
        );
        let mut settings = Settings::default();
        settings.set("embed-endpoint", &url).unwrap();
        settings.set("embed-model", "model-a").unwrap();
        assert!(matches!(settings.open(), Err(Refused::Remote(_))));
    }
    // The opt-in does not send texts in clear.
    let mut config = EndpointConfig::new("model-a", &format!("http://0.0.0.0:{port}/v1"));
    config.remote = true;
    let error = Endpoint::new(config).unwrap_err();
    assert!(error.to_string().contains("https"), "{error}");
    assert_eq!(server.requests(), 0);
    // A loopback name stays on the loopback.
    let endpoint = Endpoint::new(EndpointConfig::new(
        "model-a",
        &format!("http://localhost:{port}/v1/embeddings"),
    ))
    .unwrap();
    assert!(passages(&endpoint, &["a text"]).unwrap()[0].is_ok());
    assert_eq!(server.requests(), 1);
}

#[test]
fn an_https_endpoint_with_no_certificate_names_embed_tls_ca() {
    let empty = temp_file("empty.pem", "");
    let mut config = EndpointConfig::new("model-a", "https://127.0.0.1:1/v1/embeddings");
    config.tls_ca = Some(empty.clone());
    let error = Endpoint::new(config).unwrap_err();
    assert!(error.to_string().starts_with("embed-tls-ca"), "{error}");
    // The system gives no certificate in the child.
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["no_system_certificate_child", "--exact", "--nocapture"])
        .env("ZOE_VECTORS_CHILD", "1")
        .env("SSL_CERT_FILE", &empty)
        .env("SSL_CERT_DIR", empty.parent().unwrap())
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let _ = std::fs::remove_dir_all(empty.parent().unwrap());
}

#[test]
fn no_system_certificate_child() {
    if std::env::var_os("ZOE_VECTORS_CHILD").is_none() {
        return;
    }
    let config = EndpointConfig::new("model-a", "https://localhost:1/v1/embeddings");
    let error = Endpoint::new(config).unwrap_err();
    assert!(error.to_string().contains("embed-tls-ca"), "{error}");
}

#[test]
fn a_redirect_is_not_followed() {
    let other = Server::start(8);
    let server = Server::start(8);
    server.script().redirect = Some(other.url());
    let endpoint = Endpoint::new(config(&server)).unwrap();
    let error = passages(&endpoint, &["a text"]).unwrap_err();
    assert!(error.to_string().contains("307"), "{error}");
    assert_eq!(other.requests(), 0);
}

#[test]
fn a_proxy_of_the_environment_is_not_used() {
    let proxy = Server::start(8);
    let server = Server::start(8);
    let proxy_url = format!("http://{}", proxy.address);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["proxy_child", "--exact", "--nocapture"])
        .env("ZOE_VECTORS_CHILD_URL", server.url())
        .env("HTTP_PROXY", &proxy_url)
        .env("http_proxy", &proxy_url)
        .env("ALL_PROXY", &proxy_url)
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(proxy.requests(), 0);
    assert_eq!(server.requests(), 1);
}

#[test]
fn proxy_child() {
    let Ok(url) = std::env::var("ZOE_VECTORS_CHILD_URL") else {
        return;
    };
    let endpoint = Endpoint::new(EndpointConfig::new("model-a", &url)).unwrap();
    passages(&endpoint, &["a text"]).unwrap();
}

#[test]
fn a_stop_ends_a_call_and_its_waits() {
    let server = Server::start(8);
    server.script().status = Some((503, 100));
    let mut config = config(&server);
    config.backoff = Duration::from_secs(30);
    let endpoint = Endpoint::new(config).unwrap();
    let flag = Arc::new(AtomicBool::new(false));
    let stop = Stop::on(Arc::clone(&flag));
    let raise = {
        let flag = Arc::clone(&flag);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(200));
            flag.store(true, Ordering::Relaxed);
        })
    };
    let start = Instant::now();
    let error = endpoint
        .embed(Role::Passage, &["a text"], &stop)
        .unwrap_err();
    raise.join().unwrap();
    assert_eq!(error, EmbedError::Stopped);
    assert!(start.elapsed() < Duration::from_secs(10));
    let error = endpoint
        .embed(Role::Passage, &["a text"], &Stop::at(Instant::now()))
        .unwrap_err();
    assert_eq!(error, EmbedError::Stopped);
}

#[test]
fn a_dead_endpoint_is_unavailable() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut config = EndpointConfig::new("model-a", &format!("http://{address}/v1/embeddings"));
    config.retries = 1;
    config.backoff = Duration::from_millis(5);
    let endpoint = Endpoint::new(config).unwrap();
    let error = passages(&endpoint, &["a text"]).unwrap_err();
    assert!(matches!(error, EmbedError::Unavailable(_)), "{error}");
}

#[test]
fn the_stub_gives_the_same_vector_for_a_text_and_nearer_vectors_for_shared_words() {
    let stub = Stub::new(256);
    assert_eq!(stub.model(), "stub-256");
    assert_eq!(stub.dimension(), Some(256));
    let texts = [
        "opening hours of the library",
        "the library opening hours change in summer",
        "council minutes about new roads",
    ];
    let first = stub.embed(Role::Passage, &texts, &Stop::never()).unwrap();
    let again = stub.embed(Role::Query, &texts, &Stop::never()).unwrap();
    assert_eq!(first, again);
    let v: Vec<&Vec<f32>> = first.iter().map(|o| o.as_ref().unwrap()).collect();
    assert!((cosine(v[0], v[0]) - 1.0).abs() < 1e-6);
    assert!(cosine(v[0], v[1]) > cosine(v[0], v[2]) + 0.3);
    // The bits do not depend on the machine or the build.
    let bits: Vec<u32> = Stub::new(4)
        .vector("alpha beta gamma")
        .unwrap()
        .iter()
        .map(|x| x.to_bits())
        .collect();
    let again: Vec<u32> = Stub::new(4)
        .vector("gamma beta alpha")
        .unwrap()
        .iter()
        .map(|x| x.to_bits())
        .collect();
    assert_eq!(bits, again);
    assert!(stub.vector("...").is_err());
}
