//! The endpoint provider against the test server.

use std::fs;
use std::time::Duration;

use zoe_vectors::endpoint::{Endpoint, EndpointConfig};
use zoe_vectors::provider::{EmbedError, Provider, Role};
use zoe_vectors::stub::{Stub, cosine};
use zoe_vectors::testing::TestServer;

fn config(server: &TestServer) -> EndpointConfig {
    let mut config = EndpointConfig::new("model-a", &server.url());
    config.backoff = Duration::from_millis(10);
    config
}

#[test]
fn a_batch_gives_unit_vectors_in_order() {
    let server = TestServer::start(48);
    let endpoint = Endpoint::new(config(&server)).unwrap();
    assert_eq!(endpoint.dimension(), None);
    let texts = ["first text here", "second text there", "third one"];
    let outcomes = endpoint.embed(Role::Passage, &texts).unwrap();
    let stub = Stub::new(48);
    for (outcome, text) in outcomes.iter().zip(texts) {
        let vector = outcome.as_ref().unwrap();
        assert!((cosine(vector, vector) - 1.0).abs() < 1e-5);
        assert!((cosine(vector, &stub.vector(text).unwrap()) - 1.0).abs() < 1e-5);
    }
    assert_eq!(endpoint.dimension(), Some(48));
    assert_eq!(server.requests(), 1);
    assert!(!endpoint.is_remote());
    assert_eq!(endpoint.remote_bytes(), 0);
    assert!(endpoint.start_line().contains("loopback"));
}

#[test]
fn batches_are_cut_by_count_and_by_bytes() {
    let server = TestServer::start(8);
    let mut config = config(&server);
    config.batch = 4;
    config.request_bytes = 300;
    let endpoint = Endpoint::new(config).unwrap();
    let long = "word ".repeat(20);
    let texts: Vec<&str> = (0..10).map(|_| long.as_str()).collect();
    let outcomes = endpoint.embed(Role::Passage, &texts).unwrap();
    assert_eq!(outcomes.len(), 10);
    let seen = server.seen.lock().unwrap();
    assert!(seen.batches.iter().all(|b| b.len() <= 4));
    assert!(
        seen.body_bytes.iter().all(|&b| b <= 300),
        "{:?}",
        seen.body_bytes
    );
    assert!(seen.batches.len() >= 5);
}

#[test]
fn a_busy_endpoint_is_tried_again() {
    let server = TestServer::start(8);
    server.script.lock().unwrap().unavailable = 2;
    let endpoint = Endpoint::new(config(&server)).unwrap();
    let outcomes = endpoint.embed(Role::Passage, &["a text"]).unwrap();
    assert!(outcomes[0].is_ok());
    assert_eq!(server.requests(), 3);
}

#[test]
fn an_endpoint_that_stays_busy_is_unavailable() {
    let server = TestServer::start(8);
    server.script.lock().unwrap().unavailable = 100;
    let mut config = config(&server);
    config.retries = 2;
    let endpoint = Endpoint::new(config).unwrap();
    let error = endpoint.embed(Role::Passage, &["a text"]).unwrap_err();
    assert!(
        matches!(&error, EmbedError::Unavailable(r) if r.contains("503") && r.contains("3 attempts")),
        "{error}"
    );
    assert_eq!(server.requests(), 3);
}

#[test]
fn a_refused_batch_is_cut_down_to_the_refused_text() {
    let server = TestServer::start(8);
    server.script.lock().unwrap().refuse_word = Some("poison".into());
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
    let outcomes = endpoint.embed(Role::Passage, &texts).unwrap();
    for (i, outcome) in outcomes.iter().enumerate() {
        assert_eq!(outcome.is_err(), i == 2, "{i}");
    }
    // 1 + 2 + 2 + 2: the halves down to the one text.
    assert_eq!(server.requests(), 7);
}

#[test]
fn the_token_goes_in_the_header_and_never_in_an_error() {
    let dir = std::env::temp_dir().join(format!("zoe-vectors-token-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let file = dir.join("token");
    fs::write(&file, "s3cr3t-t0ken\n").unwrap();
    let server = TestServer::start(8);
    let mut config = config(&server);
    config.token_file = Some(file);
    let endpoint = Endpoint::new(config).unwrap();
    endpoint.embed(Role::Query, &["a query"]).unwrap();
    assert_eq!(
        server.seen.lock().unwrap().authorizations[0],
        "Bearer s3cr3t-t0ken"
    );
    assert!(!format!("{endpoint:?}").contains("s3cr3t"));
    assert!(!endpoint.start_line().contains("s3cr3t"));
    // An answer that repeats the headers of the request does not reach the error.
    server.script.lock().unwrap().unavailable = 100;
    let error = endpoint.embed(Role::Query, &["a query"]).unwrap_err();
    assert!(!error.to_string().contains("s3cr3t"), "{error}");
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_redirect_is_not_followed() {
    let other = TestServer::start(8);
    let server = TestServer::start(8);
    server.script.lock().unwrap().redirect = Some(other.url());
    let endpoint = Endpoint::new(config(&server)).unwrap();
    let error = endpoint.embed(Role::Passage, &["a text"]).unwrap_err();
    assert!(error.to_string().contains("307"), "{error}");
    assert_eq!(other.requests(), 0);
}

#[test]
fn a_proxy_of_the_environment_is_not_used() {
    // A proxy that would take the request. The child process gets the
    // proxy variables, and the provider must still go to its own URL.
    let proxy = TestServer::start(8);
    let server = TestServer::start(8);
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
    endpoint.embed(Role::Passage, &["a text"]).unwrap();
}

#[test]
fn a_short_answer_is_not_valid() {
    let server = TestServer::start(8);
    server.script.lock().unwrap().short = true;
    let endpoint = Endpoint::new(config(&server)).unwrap();
    let error = endpoint.embed(Role::Passage, &["a", "b"]).unwrap_err();
    assert!(matches!(error, EmbedError::Invalid(_)), "{error}");
}

#[test]
fn a_slow_endpoint_times_out() {
    let server = TestServer::start(8);
    server.script.lock().unwrap().delay = Some(Duration::from_millis(400));
    let mut config = config(&server);
    config.timeout = Duration::from_millis(100);
    config.retries = 0;
    let endpoint = Endpoint::new(config).unwrap();
    let error = endpoint.embed(Role::Passage, &["a text"]).unwrap_err();
    assert!(error.to_string().contains("time-out"), "{error}");
}

#[test]
fn a_dead_endpoint_is_unavailable() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut config = EndpointConfig::new("model-a", &format!("http://{address}/v1/embeddings"));
    config.retries = 1;
    config.backoff = Duration::from_millis(5);
    let endpoint = Endpoint::new(config).unwrap();
    let error = endpoint.embed(Role::Passage, &["a text"]).unwrap_err();
    assert!(matches!(error, EmbedError::Unavailable(_)), "{error}");
}
