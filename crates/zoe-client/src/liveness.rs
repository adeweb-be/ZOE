//! The end of a TCP connection whose peer is gone.
//!
//! A host that loses its power closes no connection, and no error comes
//! from it. This module ends the connection within `BOUND`, idle or busy.
//! The client and the ZEO port of `zoe serve` both use it: `keep_alive`
//! sets the options of the socket, and `split` gives halves that watch the
//! peer. A peer that answers keeps its connection, however slowly it reads.
//! A unix domain socket needs nothing: its peer is on the same host.
//!
//! **An idle connection.** TCP keepalive sends a probe after `IDLE` without
//! a packet of the peer, then one every `INTERVAL`. After `PROBES` probes
//! without an answer, the kernel ends the connection with `ETIMEDOUT`.
//!
//! **A busy connection on macOS.** Keepalive also runs while sent bytes
//! wait for their acknowledgement and while the window of the peer is
//! closed (the timer `TCPT_KEEP` in `tcp_timer.c` of xnu). So it is enough.
//!
//! **A busy connection on Linux.** Keepalive does not run while bytes wait
//! (`tcp_keepalive_timer` in `tcp_timer.c`). The kernel sends them again for
//! about 15 minutes (`tcp_retries2`). The option `TCP_USER_TIMEOUT` makes
//! this time shorter, but it also ends the connection of a live peer. It
//! bounds the time that bytes stay unsent because of a closed window, also
//! when the peer answers each window probe (`tcp(7)`, and `tcp_probe_timer`
//! in `tcp_timer.c`). So a client that stops reading for some seconds would
//! lose its connection. This module does not set that option. A half that
//! waits reads `TCP_INFO` every `CHECK` in its place, and fails with
//! `TimedOut` when the peer is gone (`Unanswered::is_gone`).
//!
//! **Known limit.** On Linux, a peer can close its window and then die. The
//! kernel sends its window probes at longer and longer intervals, up to two
//! minutes. The connection ends after two probes without an answer, so the
//! end can come later than `BOUND`.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

/// The longest time that a connection stays open after its peer is gone,
/// and the longest time that a connect waits for an answer.
pub const BOUND: Duration = Duration::from_secs(5);

/// The time without a packet of the peer before the first keepalive probe.
const IDLE: Duration = Duration::from_secs(1);

/// The time between two keepalive probes.
const INTERVAL: Duration = Duration::from_secs(1);

/// The keepalive probes without an answer that end the connection.
const PROBES: u32 = 3;

/// The time between two checks of a half that waits.
const CHECK: Duration = Duration::from_millis(500);

/// The time without an acknowledgement after which a peer can be gone.
const SILENCE: Duration = Duration::from_millis(3500);

/// The time that a peer has to answer the last segment.
const ANSWER: Duration = Duration::from_millis(500);

// Both ways to find the loss end within `BOUND`. A check can come just
// before the end of `SILENCE`, and the next one just before the end of
// `ANSWER`.
const _: () = {
    assert!(IDLE.as_millis() + INTERVAL.as_millis() * (PROBES as u128) < BOUND.as_millis());
    assert!(SILENCE.as_millis() + CHECK.as_millis() + ANSWER.as_millis() < BOUND.as_millis());
};

/// Turn TCP keepalive on for `stream`, with the times of this module.
pub fn keep_alive(stream: &TcpStream) -> io::Result<()> {
    let keepalive = TcpKeepalive::new()
        .with_time(IDLE)
        .with_interval(INTERVAL)
        .with_retries(PROBES);
    SockRef::from(stream).set_tcp_keepalive(&keepalive)
}

/// Split `stream` into two halves that watch the peer. Call `keep_alive`
/// too: the halves find only a peer that is gone while bytes wait for it.
pub fn split(stream: TcpStream) -> (Watched<OwnedReadHalf>, Watched<OwnedWriteHalf>) {
    let (reader, writer) = stream.into_split();
    (Watched::new(reader), Watched::new(writer))
}

/// A half of a TCP stream that fails with `TimedOut` when it waits and the
/// peer is gone.
pub struct Watched<H> {
    half: H,
    /// The timer of the checks, from the first wait on. Each half has its
    /// own, because a timer wakes one task only.
    checks: Option<Interval>,
}

impl<H: AsRef<TcpStream>> Watched<H> {
    fn new(half: H) -> Self {
        Self { half, checks: None }
    }

    /// Return `polled`. When the half waits, check the peer first, at most
    /// every `CHECK`.
    fn watch<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        // Elsewhere, keepalive is enough.
        if polled.is_ready() || cfg!(not(target_os = "linux")) {
            return polled;
        }
        let checks = self.checks.get_or_insert_with(|| {
            let mut checks = interval_at(Instant::now() + CHECK, CHECK);
            checks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            checks
        });
        while checks.poll_tick(cx).is_ready() {
            if unanswered(self.half.as_ref()).is_ok_and(|unanswered| unanswered.is_gone()) {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the peer does not answer",
                )));
            }
        }
        Poll::Pending
    }
}

impl<H: AsRef<TcpStream> + AsyncRead + Unpin> AsyncRead for Watched<H> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let read = Pin::new(&mut self.half).poll_read(cx, buf);
        self.watch(cx, read)
    }
}

impl<H: AsRef<TcpStream> + AsyncWrite + Unpin> AsyncWrite for Watched<H> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.half).poll_write(cx, bytes);
        self.watch(cx, written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        parts: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.half).poll_write_vectored(cx, parts);
        self.watch(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.half.is_write_vectored()
    }

    // The flush and the shutdown of a socket never wait.

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.half).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.half).poll_shutdown(cx)
    }
}

/// What the peer did not answer yet, from `TCP_INFO`.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
struct Unanswered {
    /// The segments with data that wait for their acknowledgement. 0 while
    /// the window of the peer is closed, unless the peer took back a part
    /// of the window.
    segments: u32,
    /// The window probes and the keepalive probes since the last
    /// acknowledgement.
    probes: u8,
    /// The time since the last segment with data went out, for the first
    /// time or again.
    sent: Duration,
    /// The time since the last acknowledgement. Each packet of a live peer
    /// carries one, the answer to a probe too.
    acknowledged: Duration,
}

impl Unanswered {
    /// Tell if the peer is gone: it was silent for `SILENCE`, and it did not
    /// answer the last segment, or the last two probes.
    ///
    /// The silence alone proves nothing. The kernel waits longer and longer
    /// between two segments and between two probes, so a live peer is also
    /// silent between them. One lost probe proves nothing either: a live
    /// peer answers at most one in half a second.
    fn is_gone(self) -> bool {
        let segment = self.segments > 0 && self.sent >= ANSWER && self.sent < self.acknowledged;
        self.acknowledged >= SILENCE && (segment || self.probes >= 2)
    }
}

/// Read what the peer of `stream` did not answer yet.
#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
fn unanswered(stream: &TcpStream) -> io::Result<Unanswered> {
    use std::os::fd::AsRawFd;

    // SAFETY: `tcp_info` holds only integers, so zeros are a valid value. An
    // old kernel fills only the start of it.
    let mut info: libc::tcp_info = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::tcp_info>() as libc::socklen_t;
    // SAFETY: `stream` holds its descriptor open for the whole call. The
    // call writes at most `len` bytes through its fourth argument, and the
    // count of these bytes through the fifth. Both point to locals that
    // live until the call returns.
    let result = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            (&raw mut info).cast(),
            &raw mut len,
        )
    };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(Unanswered {
        segments: info.tcpi_unacked,
        probes: info.tcpi_probes,
        sent: Duration::from_millis(info.tcpi_last_data_sent.into()),
        acknowledged: Duration::from_millis(info.tcpi_last_ack_recv.into()),
    })
}

/// Keepalive finds each peer that is gone, so no half reads this.
#[cfg(not(target_os = "linux"))]
fn unanswered(_stream: &TcpStream) -> io::Result<Unanswered> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(test)]
pub(crate) mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpSocket;

    use super::*;

    /// The longest time of a test for the end of a connection. The rest
    /// over `BOUND` is for a slow machine.
    pub(crate) const LIMIT: Duration = Duration::from_secs(8);

    /// Stop the packets that arrive at `socket`, as the loss of its host
    /// does: no answer goes out, and no reset. The socket drops each packet
    /// whose time to live is below 255, and a packet leaves with 64.
    #[cfg(target_os = "linux")]
    #[allow(unsafe_code)]
    pub(crate) fn stop_packets(socket: &impl std::os::fd::AsRawFd) {
        let ttl: libc::c_int = 255;
        // SAFETY: `socket` holds its descriptor open for the whole call. The
        // call reads one `c_int` through its fourth argument, a local.
        let result = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::IPPROTO_IP,
                libc::IP_MINTTL,
                (&raw const ttl).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        assert_eq!(result, 0, "{}", io::Error::last_os_error());
    }

    /// Check the options of `keep_alive`, as the system gives them back.
    pub(crate) fn assert_keep_alive(stream: &TcpStream) {
        let socket = SockRef::from(stream);
        assert!(socket.keepalive().unwrap());
        assert_eq!(socket.tcp_keepalive_time().unwrap(), IDLE);
        assert_eq!(socket.tcp_keepalive_interval().unwrap(), INTERVAL);
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), PROBES);
    }

    /// The size of the buffers of the sockets of `pair`.
    const BUFFER: u32 = 64 * 1024;

    /// More bytes than the sockets of `pair` hold.
    const MANY: usize = 4 << 20;

    /// Return a connection with keepalive, and its peer.
    async fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpSocket::new_v4().unwrap();
        listener.set_recv_buffer_size(BUFFER).unwrap();
        listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = listener.listen(1).unwrap();
        let near = TcpSocket::new_v4().unwrap();
        near.set_send_buffer_size(BUFFER).unwrap();
        let near = near.connect(listener.local_addr().unwrap()).await.unwrap();
        keep_alive(&near).unwrap();
        let (far, _) = listener.accept().await.unwrap();
        // The packets of the handshake pass.
        tokio::time::sleep(Duration::from_millis(200)).await;
        (near, far)
    }

    /// Wait at most `LIMIT` until a read of `reader` fails with `TimedOut`.
    #[cfg(target_os = "linux")]
    async fn times_out(reader: &mut Watched<OwnedReadHalf>) {
        let read = tokio::time::timeout(LIMIT, reader.read_u8()).await;
        let error = read.expect("the connection stays open").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_idle_connection_ends_when_its_peer_is_gone() {
        let (near, far) = pair().await;
        stop_packets(&far);
        let (mut reader, _writer) = split(near);
        times_out(&mut reader).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_connection_with_sent_bytes_ends_when_its_peer_is_gone() {
        let (near, far) = pair().await;
        stop_packets(&far);
        let (mut reader, mut writer) = split(near);
        writer.write_all(b"call").await.unwrap();
        times_out(&mut reader).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_write_that_waits_ends_when_its_peer_is_gone() {
        let (near, far) = pair().await;
        stop_packets(&far);
        let (_reader, mut writer) = split(near);
        let bytes = vec![7; MANY];
        let written = tokio::time::timeout(LIMIT, writer.write_all(&bytes)).await;
        let error = written.expect("the connection stays open").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    }

    #[tokio::test]
    async fn a_peer_that_reads_nothing_for_longer_than_the_bound_keeps_its_connection() {
        let (near, mut far) = pair().await;
        let (mut reader, mut writer) = split(near);
        // The peer does not read, so its window closes.
        let writing = tokio::spawn(async move {
            writer.write_all(&vec![7; MANY]).await?;
            writer.shutdown().await
        });
        let silent = tokio::time::timeout(LIMIT, reader.read_u8()).await;
        assert!(silent.is_err(), "the read ended: {silent:?}");
        assert!(!writing.is_finished(), "the write ended");
        let mut read = Vec::new();
        far.read_to_end(&mut read).await.unwrap();
        assert_eq!(read.len(), MANY);
        writing.await.unwrap().unwrap();
    }

    #[test]
    fn a_peer_is_gone_only_after_a_silence_without_an_answer() {
        let ms = Duration::from_millis;
        let gone = |segments, probes, sent, acknowledged| {
            Unanswered {
                segments,
                probes,
                sent: ms(sent),
                acknowledged: ms(acknowledged),
            }
            .is_gone()
        };
        // A segment without an answer, after the silence.
        assert!(gone(1, 0, 1000, 3500));
        // The silence is too short.
        assert!(!gone(1, 0, 1000, 3499));
        // The segment just went out again: the peer can still answer.
        assert!(!gone(1, 0, 499, 9000));
        // The peer answered the last segment. The kernel waits to send it
        // again.
        assert!(!gone(1, 0, 9000, 9000));
        assert!(!gone(1, 0, 9001, 9000));
        // Nothing waits for an answer.
        assert!(!gone(0, 0, 9000, 9000));
        // The window is closed. The peer answered the last probe, or did not
        // answer one, or two.
        assert!(!gone(0, 0, 60_000, 50_000));
        assert!(!gone(0, 1, 60_000, 50_000));
        assert!(gone(0, 2, 60_000, 50_000));
        assert!(!gone(0, 2, 60_000, 1000));
    }
}
