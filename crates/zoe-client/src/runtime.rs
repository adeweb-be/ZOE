//! The network and the time of the client.
//!
//! The client reaches the network, its tasks and the time only through
//! the trait `Runtime`. `Tokio` is the runtime of production. A simulator
//! gives its own runtime, with its own streams and its own clock, so the
//! same client code runs on a simulated network and time.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

use crate::liveness;

/// A future that a runtime gives or runs.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// A byte stream to the server.
pub trait Stream: AsyncRead + AsyncWrite + Send + Unpin + 'static {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin + 'static> Stream for T {}

/// The network, the tasks and the time of a client.
pub trait Runtime: Send + Sync + 'static {
    /// Open a stream to `addr`.
    fn connect(&self, addr: SocketAddr) -> BoxFuture<io::Result<Box<dyn Stream>>>;

    /// Open a stream to the unix domain socket at `path`. A runtime without
    /// unix sockets fails with `io::ErrorKind::Unsupported`.
    fn connect_unix(&self, path: PathBuf) -> BoxFuture<io::Result<Box<dyn Stream>>> {
        Box::pin(async move {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("this runtime has no unix socket: {}", path.display()),
            ))
        })
    }

    /// Run `task` until it ends. The client does not wait for the task.
    fn spawn(&self, task: BoxFuture<()>);

    /// Return a future that ends after `duration`.
    fn sleep(&self, duration: Duration) -> BoxFuture<()>;
}

/// The runtime of production: TCP, unix domain sockets, and the tasks and
/// timers of the current tokio runtime.
///
/// A TCP connection ends within `liveness::BOUND` after its peer is gone,
/// and a connect to an address that does not answer fails after that time.
#[derive(Clone, Copy, Debug, Default)]
pub struct Tokio;

/// Connect to `addr`, and set the options of the socket.
async fn connect(addr: SocketAddr) -> io::Result<TcpStream> {
    // The system sends the first packet again for about two minutes when
    // nothing answers.
    let connected = tokio::time::timeout(liveness::BOUND, TcpStream::connect(addr)).await;
    let stream = connected.map_err(|_| {
        let text = format!("no answer from {addr} within {:?}", liveness::BOUND);
        io::Error::new(io::ErrorKind::TimedOut, text)
    })??;
    // A call is a small frame. Send it at once.
    stream.set_nodelay(true)?;
    liveness::keep_alive(&stream)?;
    Ok(stream)
}

impl Runtime for Tokio {
    fn connect(&self, addr: SocketAddr) -> BoxFuture<io::Result<Box<dyn Stream>>> {
        Box::pin(async move {
            let (reader, writer) = liveness::split(connect(addr).await?);
            Ok(Box::new(tokio::io::join(reader, writer)) as Box<dyn Stream>)
        })
    }

    fn connect_unix(&self, path: PathBuf) -> BoxFuture<io::Result<Box<dyn Stream>>> {
        Box::pin(async move {
            let stream = tokio::net::UnixStream::connect(path).await?;
            Ok(Box::new(stream) as Box<dyn Stream>)
        })
    }

    fn spawn(&self, task: BoxFuture<()>) {
        tokio::spawn(task);
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

#[cfg(test)]
mod tests {
    use socket2::SockRef;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn a_connection_has_keepalive() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream = connect(listener.local_addr().unwrap()).await.unwrap();
        liveness::tests::assert_keep_alive(&stream);
        assert!(SockRef::from(&stream).tcp_nodelay().unwrap());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_connect_to_an_address_that_never_answers_ends() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        liveness::tests::stop_packets(&listener);
        let connecting = connect(listener.local_addr().unwrap());
        let connected = tokio::time::timeout(liveness::tests::LIMIT, connecting).await;
        let error = connected.expect("the connect goes on").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    }
}
