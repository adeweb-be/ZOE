//! A test server of the embeddings API, on the loopback, for the tests
//! and the measures of the prototype. It answers with the vectors of the
//! stub, times 3, so the client must make them unit length.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use crate::stub::Stub;

/// What the server does with the next requests.
#[derive(Default)]
pub struct Script {
    /// Answer 503 to this many requests first.
    pub unavailable: u32,
    /// The `retry-after` of a 503, in seconds.
    pub retry_after: Option<u64>,
    /// Answer 400 to any request with an input that holds this word. The
    /// body of the 400 repeats the headers of the request.
    pub refuse_word: Option<String>,
    /// Answer 307 to every request, to this location.
    pub redirect: Option<String>,
    /// Answer with one vector less than the inputs.
    pub short: bool,
    /// Wait this long before each answer.
    pub delay: Option<Duration>,
}

/// The state that the tests read.
#[derive(Default)]
pub struct Seen {
    /// The value of each `authorization` header.
    pub authorizations: Vec<String>,
    /// The inputs of each request.
    pub batches: Vec<Vec<String>>,
    /// The bytes of each body.
    pub body_bytes: Vec<usize>,
}

/// A running test server.
pub struct TestServer {
    /// Its address.
    pub address: SocketAddr,
    /// What it does.
    pub script: Arc<Mutex<Script>>,
    /// What it saw.
    pub seen: Arc<Mutex<Seen>>,
    requests: Arc<AtomicU64>,
}

impl TestServer {
    /// Start a server whose vectors have `dimension` components.
    pub fn start(dimension: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a port on the loopback");
        let address = listener.local_addr().expect("the address of the listener");
        let script = Arc::new(Mutex::new(Script::default()));
        let seen = Arc::new(Mutex::new(Seen::default()));
        let requests = Arc::new(AtomicU64::new(0));
        let stub = Arc::new(Stub::new(dimension));
        {
            let (script, seen, requests) = (script.clone(), seen.clone(), requests.clone());
            thread::spawn(move || {
                for stream in listener.incoming().flatten() {
                    let (script, seen, requests, stub) =
                        (script.clone(), seen.clone(), requests.clone(), stub.clone());
                    thread::spawn(move || serve(stream, &script, &seen, &requests, &stub));
                }
            });
        }
        Self {
            address,
            script,
            seen,
            requests,
        }
    }

    /// The URL of the embeddings route.
    pub fn url(&self) -> String {
        format!("http://{}/v1/embeddings", self.address)
    }

    /// The requests so far.
    pub fn requests(&self) -> u64 {
        self.requests.load(Ordering::Relaxed)
    }
}

fn serve(
    stream: TcpStream,
    script: &Mutex<Script>,
    seen: &Mutex<Seen>,
    requests: &AtomicU64,
    stub: &Stub,
) {
    let mut reader = BufReader::new(stream.try_clone().expect("a clone of the stream"));
    let mut writer = stream;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut length = 0usize;
        let mut headers = String::new();
        let mut authorization = None;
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
            if let Some(v) = lower.strip_prefix("content-length:") {
                length = v.trim().parse().unwrap_or(0);
            }
            if lower.starts_with("authorization:") {
                authorization = Some(header["authorization:".len()..].trim().to_string());
            }
        }
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        requests.fetch_add(1, Ordering::Relaxed);
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        let inputs: Vec<String> = request["input"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        {
            let mut seen = seen.lock().unwrap();
            seen.authorizations.push(authorization.unwrap_or_default());
            seen.batches.push(inputs.clone());
            seen.body_bytes.push(length);
        }
        let (status, extra, answer) = {
            let mut script = script.lock().unwrap();
            if let Some(delay) = script.delay {
                thread::sleep(delay);
            }
            if let Some(location) = &script.redirect {
                (307, format!("location: {location}\r\n"), String::new())
            } else if script.unavailable > 0 {
                script.unavailable -= 1;
                let extra = script
                    .retry_after
                    .map(|s| format!("retry-after: {s}\r\n"))
                    .unwrap_or_default();
                (503, extra, "{\"error\":\"busy\"}".to_string())
            } else if script
                .refuse_word
                .as_ref()
                .is_some_and(|w| inputs.iter().any(|i| i.contains(w.as_str())))
            {
                (
                    400,
                    String::new(),
                    format!("{{\"error\":\"bad input\",\"headers\":{:?}}}", headers),
                )
            } else {
                let mut data = Vec::new();
                let count = if script.short {
                    inputs.len().saturating_sub(1)
                } else {
                    inputs.len()
                };
                for (index, input) in inputs.iter().take(count).enumerate() {
                    let vector: Vec<f32> = stub
                        .vector(input)
                        .unwrap_or_else(|_| vec![1.0; stub.size()])
                        .iter()
                        .map(|v| v * 3.0)
                        .collect();
                    data.push(serde_json::json!({"object": "embedding", "index": index, "embedding": vector}));
                }
                let answer =
                    serde_json::json!({"object": "list", "data": data, "model": request["model"]});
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
