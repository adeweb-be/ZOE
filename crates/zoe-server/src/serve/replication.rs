//! The accept loop of the replication port (ADR 0075): its TLS handshake,
//! then `replication::serve` for each connection.
//!
//! The port takes the TLS options of the ZEO port, and speaks TLS only when
//! the server has them. A connection counts as a task of the stop, as a
//! connection of the ZEO port does. The bounds of `protocol::newcomer`
//! hold until its `hello`, in a table of its own.

use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::{TcpListener, TcpStream};
use zoe_client::liveness;

use super::failures::AcceptFailures;
use super::listener::{Tasks, spawn_counted};
use crate::protocol::Stopping;
use crate::protocol::newcomer::{self, Newcomer, Newcomers};
use crate::replication::{self, Leader, Security};
use crate::runtime::{Runtime, Tokio};
use crate::tls::Tls;

/// Accept readers until `stopping` tells that the server stops. Then drop
/// the listener.
pub(super) async fn accept(
    listener: TcpListener,
    leader: Arc<Leader>,
    tls: Option<Arc<Tls>>,
    mut stopping: Stopping,
    tasks: Arc<Tasks>,
) {
    let newcomers = Arc::new(Newcomers::default());
    let mut failures = AcceptFailures::new("replication");
    loop {
        let accepted = tokio::select! {
            biased;
            () = stopping.wait() => break,
            accepted = listener.accept() => accepted,
        };
        let (stream, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                tokio::select! {
                    biased;
                    () = stopping.wait() => break,
                    () = failures.failed(&error) => {}
                }
                continue;
            }
        };
        failures.passed();
        // They fail only when the reader is gone already.
        let _ = stream.set_nodelay(true);
        let _ = liveness::keep_alive(&stream);
        let stopping = stopping.connection();
        let newcomer = newcomers.accept(Tokio.now(), stopping.clone());
        let connection = serve(
            stream,
            peer,
            Arc::clone(&leader),
            tls.clone(),
            newcomer,
            stopping.clone(),
        );
        spawn_counted(&tasks, stopping, connection);
    }
}

/// Run the TLS handshake of `tls` on `stream`, when the server has TLS,
/// then serve the reader `peer`.
async fn serve(
    stream: TcpStream,
    peer: SocketAddr,
    leader: Arc<Leader>,
    tls: Option<Arc<Tls>>,
    newcomer: Newcomer,
    mut stopping: Stopping,
) {
    let peer = peer.to_string();
    let (reader, writer) = liveness::split(stream);
    let stream = tokio::io::join(reader, writer);
    let Some(tls) = tls else {
        replication::serve(
            stream,
            peer,
            Security::Plain,
            leader,
            newcomer,
            stopping,
            Arc::new(Tokio),
        )
        .await;
        return;
    };
    let handshake = tokio::select! {
        biased;
        () = stopping.wait() => return,
        handshake = tls.accept(stream) => handshake,
        () = newcomer.late(&Tokio) => {
            newcomer::log_late(&peer);
            return;
        }
    };
    match handshake {
        // A read-only client certificate is enough for a backup, but not
        // for a standby.
        Ok((stream, read_only)) => {
            replication::serve(
                stream,
                peer,
                Security::Tls { read_only },
                leader,
                newcomer,
                stopping,
                Arc::new(Tokio),
            )
            .await;
        }
        Err(error) => tracing::warn!(
            client = peer.as_str(),
            "the TLS handshake on the replication port failed: {error}"
        ),
    }
}
