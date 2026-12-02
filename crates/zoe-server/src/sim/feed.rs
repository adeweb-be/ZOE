//! The consumer of the feed of a run (`Simulation::feed`).
//!
//! The consumer sends `GET /feed` to the admin port of the server, from
//! tid 0, and keeps the tid of each message that it gets. When its stream
//! ends, as at a crash of the server or at a loss of the network, it
//! connects again with the tid of the last message that it got. It never
//! stops: the driver drops it at the end of the run.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zoe_core::Tid;

use super::net::{self, SimStream};
use super::world::{Shared, sleep};
use crate::protocol::STORAGE_NAME;

/// The wait of the consumer before it connects again.
const RECONNECT: Duration = Duration::from_millis(20);

/// The consumer of the feed.
pub(crate) struct SimFeed {
    pub(crate) shared: Arc<Shared>,
    /// The id of the consumer among the clients of the network.
    pub(crate) id: usize,
}

impl SimFeed {
    /// Read the feed, and connect again after each end of a stream.
    pub(crate) async fn run(self) {
        let mut after = Tid::ZERO;
        loop {
            if self.shared.lock().server.halted {
                return;
            }
            if let Ok(stream) = net::connect_admin(&self.shared, self.id).await {
                self.stream(stream, &mut after).await;
            }
            sleep(&self.shared, RECONNECT).await;
        }
    }

    fn trace(&self, text: &str) {
        self.shared.lock().trace(format!("c{} {text}", self.id));
    }

    /// Read one stream from `after` on, and move `after` to the tid of
    /// each message.
    async fn stream(&self, mut stream: SimStream, after: &mut Tid) {
        let request = format!(
            "GET /feed?storage={STORAGE_NAME}&from={} HTTP/1.1\r\nHost: zoe\r\n\r\n",
            after.repr()
        );
        if stream.write_all(request.as_bytes()).await.is_err() {
            return;
        }
        let mut bytes = Vec::new();
        let mut buffer = [0; 4096];
        let end = loop {
            match stream.read(&mut buffer).await {
                Ok(0) | Err(_) => return,
                Ok(n) => bytes.extend_from_slice(&buffer[..n]),
            }
            if let Some(at) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                break at + 4;
            }
        };
        let status = String::from_utf8_lossy(&bytes[..end])
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse::<u16>().ok());
        if status != Some(200) {
            self.trace(&format!("feed refused: {status:?}"));
            return;
        }
        self.shared.lock().feed_streams += 1;
        self.trace(&format!("feed starts after {}", after.repr()));
        let mut pending = bytes.split_off(end);
        loop {
            while let Some(at) = pending.iter().position(|&byte| byte == b'\n') {
                let line: Vec<u8> = pending.drain(..=at).collect();
                if line == b"\n" {
                    continue;
                }
                let Some(tid) = tid_of(&line) else {
                    self.trace(&format!(
                        "feed gets a line that is not a message: {}",
                        String::from_utf8_lossy(&line)
                    ));
                    return;
                };
                let mut state = self.shared.lock();
                state.trace(format!("c{} feed gets {}", self.id, tid.repr()));
                state.feed_tids.push(tid.0);
                *after = tid;
            }
            match stream.read(&mut buffer).await {
                Ok(0) | Err(_) => return,
                Ok(n) => pending.extend_from_slice(&buffer[..n]),
            }
        }
    }
}

/// Return the tid of a message line.
fn tid_of(line: &[u8]) -> Option<Tid> {
    let message: serde_json::Value = serde_json::from_slice(line).ok()?;
    Tid::parse(message.get("tid")?.as_str()?)
}
