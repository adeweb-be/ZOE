//! A native client of a server: `zoe-client` on tokio.

// Each test binary uses a part of the helpers.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;

use zoe_client::{Client, Error, Options, Tokio};
use zoe_core::{Oid, Tid};

use crate::common::record;

/// Open a native client of the storage `1` of `addr` that declares
/// `extensions`, read-only when `read_only` is true.
pub async fn open(addr: SocketAddr, extensions: &[&str], read_only: bool) -> Client {
    let options = Options {
        read_only,
        extensions: extensions.iter().map(|name| name.to_string()).collect(),
        ..Options::default()
    };
    Client::open(Arc::new(Tokio), addr, "1", &options)
        .await
        .unwrap()
}

/// Commit `value` for `oid` over `serial` through `client`, and return the
/// tid of the commit.
pub async fn commit(client: &Client, oid: Oid, serial: Tid, value: &[u8]) -> Tid {
    let mut txn = client.begin(b"", b"", b"").await.unwrap();
    txn.store(oid, serial, &record(value)).await.unwrap();
    txn.vote().await.unwrap();
    txn.finish().await.unwrap()
}

/// Return the class of the exception of an error of the server. Fail the
/// test on another result.
pub fn class_of<T: std::fmt::Debug>(result: Result<T, Error>) -> String {
    match result {
        Err(Error::Server { class, .. }) => class,
        other => panic!("not an error of the server: {other:?}"),
    }
}
