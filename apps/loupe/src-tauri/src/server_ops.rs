//! The commands of the operations screen of a server. Each one calls a
//! function of `zoe_loupe::admin` and gives its reply unchanged. A folder
//! fails with `notOnFolder`.
//!
//! The reads go to the admin port of the server, for the storage of the
//! connection: the connected clients, the lock table, the maintenance
//! mode and the gauges of the store. They need the admin address of the
//! connect, else `noAdmin`.
//!
//! The pack, the drain and the resume write. Each one checks the
//! connection, expert mode and the word that the operator typed before it
//! sends anything (`zoe_loupe::admin::check`): a read-only connection
//! fails with `readOnly`, then `notExpert`, then `notConfirmed`. The pack
//! is the ZEO call `pack` on the connection of Loupe, so it needs no admin
//! address. The drain and the resume go to the admin port. The drain
//! closes the connection of Loupe, and the resume runs on that closed
//! connection: the window then connects again.

use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;
use tauri::State;
use zoe_loupe::Server;
use zoe_loupe::admin::{self, Admin, Client, Lock, Maintenance, StoreMetrics};

use crate::failure::Failure;
use crate::{Loupe, Open, Opened};

/// The maintenance mode and the gauges of the store.
#[derive(Serialize)]
pub(crate) struct ServerState {
    maintenance: Maintenance,
    metrics: StoreMetrics,
}

/// Return the connection to the open server. A folder fails with
/// `notOnFolder`.
fn server(loupe: &Loupe) -> Result<Arc<Server>, Failure> {
    match &*loupe.open() {
        Some(Open {
            opened: Opened::Server { server, .. },
            ..
        }) => Ok(Arc::clone(server)),
        Some(_) => Err(Failure::NotOnFolder),
        None => Err(Failure::NotOpen),
    }
}

/// Return the connection to the open server and its admin port. A server
/// without the admin address fails with `noAdmin`.
fn with_admin(loupe: &Loupe) -> Result<(Arc<Server>, Admin), Failure> {
    let server = server(loupe)?;
    let admin = server.admin().cloned().ok_or(Failure::NoAdmin)?;
    Ok((server, admin))
}

/// Run `call` in a thread of the blocking pool.
async fn blocking<T: Send + 'static>(
    call: impl FnOnce() -> zoe_loupe::Result<T> + Send + 'static,
) -> Result<T, Failure> {
    let result = tauri::async_runtime::spawn_blocking(call)
        .await
        .map_err(Failure::other)?;
    Ok(result?)
}

/// Return the connected clients of the storage, as `GET /admin/clients`
/// gives them.
#[tauri::command]
pub(crate) async fn server_clients(loupe: State<'_, Loupe>) -> Result<Vec<Client>, Failure> {
    let (_, admin) = with_admin(&loupe)?;
    blocking(move || admin.clients()).await
}

/// Return the lock table of the storage, as `GET /admin/locks` gives it.
#[tauri::command]
pub(crate) async fn server_locks(loupe: State<'_, Loupe>) -> Result<Vec<Lock>, Failure> {
    let (_, admin) = with_admin(&loupe)?;
    blocking(move || admin.locks()).await
}

/// Return the maintenance mode of the storage, from `/readyz`, and the
/// gauges of its store, from `/metrics`.
#[tauri::command]
pub(crate) async fn server_state(loupe: State<'_, Loupe>) -> Result<ServerState, Failure> {
    let (_, admin) = with_admin(&loupe)?;
    blocking(move || {
        Ok(ServerState {
            maintenance: admin.maintenance()?,
            metrics: admin.metrics()?,
        })
    })
    .await
}

/// Pack the store of the server at `days` days before now with the ZEO
/// call `pack`, after the checks of `zoe_loupe::admin::pack`. Return after
/// the pack.
#[tauri::command]
pub(crate) async fn server_pack(
    loupe: State<'_, Loupe>,
    confirm: String,
    days: f64,
) -> Result<(), Failure> {
    let server = server(&loupe)?;
    blocking(move || admin::pack(&server, &confirm, days)).await
}

/// Drain the storage through the admin port, after the checks of
/// `zoe_loupe::admin::drain`. Return the reply of the server.
#[tauri::command]
pub(crate) async fn server_drain(
    loupe: State<'_, Loupe>,
    confirm: String,
) -> Result<Value, Failure> {
    let (server, admin) = with_admin(&loupe)?;
    blocking(move || admin::drain(&server, &admin, &confirm)).await
}

/// Resume the storage through the admin port, after the checks of
/// `zoe_loupe::admin::resume`. Return the reply of the server.
#[tauri::command]
pub(crate) async fn server_resume(
    loupe: State<'_, Loupe>,
    confirm: String,
) -> Result<Value, Failure> {
    let (server, admin) = with_admin(&loupe)?;
    blocking(move || admin::resume(&server, &admin, &confirm)).await
}
