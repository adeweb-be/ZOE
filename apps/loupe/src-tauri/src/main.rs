//! Loupe, the desktop inspector of ZOE stores.
//!
//! The window calls the IPC commands of this file. Each command returns an
//! object of `zoe-loupe`, with oids and tids as ZODB-form strings, or a
//! `Failure`.
//!
//! Loupe reads one source at a time: the store folder of `open_folder`, or
//! the server of `connect`. The same commands read both. Each read runs in
//! a thread of the blocking pool, and holds no lock of the state, so a slow
//! server does not stop the other commands.
//!
//! The "as of" switch holds a tid or nothing. `root`, `object` and
//! `resolve` read the source as of that tid, or as of the last
//! transaction when the switch holds nothing.
//!
//! The commands of the space screen walk the whole store or a large part
//! of it. Each one runs as a background job, and sends its progress to the
//! window as `job-progress` events. Each job has the stop flag of its
//! name, so `stop_jobs` stops only the jobs that it names: a stop of one
//! screen or panel stops no job of another. When the source closes, or a
//! folder opens for writes, every job stops at its next step. The close of
//! a folder waits for them, so that the store lock goes.
//!
//! The open of a folder also starts the job of the reverse-reference
//! index, which `inbound` reads. The module `inbound` gives its rules.
//! Only the close of the folder stops this job: `stop_jobs` does not.
//!
//! Loupe writes only in expert mode, off at each open. The module `write`
//! gives the switch, the dry run and the commit, and the open of a folder
//! for writes at its first commit.
//!
//! The module `operations` gives the commands of the operations screen:
//! one for each panel, on a store folder. The module `server_ops` gives
//! the commands of the operations screen of a server: the reads of its
//! admin port, the pack, the drain and the resume.
//!
//! When the connection to a server closes and nothing closed it on
//! purpose, the window gets the event `connection-lost`. The switch keeps
//! its tid.
//!
//! A connect with the admin address of the server also starts the live
//! tail of the storage. A connect to the same admin address and storage,
//! such as a reconnect after a lost connection, keeps the tail and its
//! commits, unless the server is before the last tid of the tail. The
//! module `tail` gives its rules, and the writes-on-GET report.

mod failure;
mod inbound;
mod operations;
mod server_ops;
mod tail;
mod write;

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter, Manager, State};
use tauri_plugin_dialog::DialogExt;
use tauri_plugin_store::StoreExt;
use zoe_core::Tid;
use zoe_loupe::admin::Admin;
use zoe_loupe::{
    Change, Folder, Object, PathSpace, Progress, Reclaim, Revision, Server, Settings, Snapshot,
    Source, Space, Walk,
};

use crate::failure::Failure;
use crate::inbound::Indexes;
use crate::tail::Following;

/// The event that carries the progress of a background job.
const PROGRESS_EVENT: &str = "job-progress";

/// The event of a connection to a server that closed.
const LOST_EVENT: &str = "connection-lost";

/// The shortest time between two progress events of one job.
const PROGRESS_INTERVAL: Duration = Duration::from_millis(100);

/// How often a close checks that the jobs of the folder have stopped.
const CLOSE_POLL: Duration = Duration::from_millis(10);

/// The file of the store plugin, in the data directory of the app.
const STORE_FILE: &str = "loupe.json";

/// The key of the settings of the last connection in that file.
const CONNECTION_KEY: &str = "connection";

/// The source that the window reads.
enum Opened {
    /// A store folder.
    Folder(Arc<Folder>),
    /// A connection to a server and its settings.
    Server {
        server: Arc<Server>,
        settings: Settings,
    },
}

/// The stop flags of the background jobs of an open source, one for each
/// name of a job. The jobs of one name share a flag.
#[derive(Default)]
struct Stops(HashMap<&'static str, Arc<AtomicBool>>);

impl Stops {
    /// Return the stop flag of the jobs `name`.
    fn of(&mut self, name: &'static str) -> Arc<AtomicBool> {
        Arc::clone(self.0.entry(name).or_default())
    }

    /// Stop the jobs `names` that run. The next jobs of these names get a
    /// new flag, so they run.
    fn stop<'a>(&mut self, names: impl IntoIterator<Item = &'a str>) {
        for name in names {
            if let Some(flag) = self.0.remove(name) {
                flag.store(true, Ordering::Relaxed);
            }
        }
    }

    /// Stop every job that runs.
    fn stop_all(&self) {
        for flag in self.0.values() {
            flag.store(true, Ordering::Relaxed);
        }
    }
}

/// An open source and the tid of the "as of" switch.
struct Open {
    opened: Opened,
    /// The tid of the switch. `None` reads as of the last transaction.
    as_of: Option<Tid>,
    /// The stop flags of the jobs. A close and a switch to a writer set
    /// each one. `stop_jobs` sets the flags of the jobs that it names, and
    /// puts new flags in their place for the next jobs.
    stops: Stops,
    /// Set by the close only. The job of the reverse-reference index of a
    /// folder stops on it.
    closed: Arc<AtomicBool>,
    /// The number of the open. A `connection-lost` event goes out only
    /// for the source that is open.
    number: u64,
}

impl Open {
    /// Return the source. Each read and each job holds a clone of it.
    fn source(&self) -> Arc<dyn Source> {
        match &self.opened {
            Opened::Folder(folder) => Arc::clone(folder) as Arc<dyn Source>,
            Opened::Server { server, .. } => Arc::clone(server) as Arc<dyn Source>,
        }
    }
}

/// The state of the app: the open source, if any, and the live tail.
#[derive(Default)]
struct Loupe {
    open: Mutex<Option<Open>>,
    /// The number of the last open or tail.
    opens: AtomicU64,
    /// The live tail of the last connect with an admin address. It lives
    /// beside the open source, so a reconnect to the same admin address
    /// and storage keeps it.
    tail: Mutex<Option<Following>>,
}

impl Loupe {
    fn open(&self) -> MutexGuard<'_, Option<Open>> {
        self.open.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Return the number of a new open.
    fn next_number(&self) -> u64 {
        self.opens.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Return the source and the tid of the switch.
    fn source(&self) -> Result<(Arc<dyn Source>, Option<Tid>), Failure> {
        match &*self.open() {
            Some(open) => Ok((open.source(), open.as_of)),
            None => Err(Failure::NotOpen),
        }
    }

    /// Return the source and the stop flag of its jobs `name`.
    fn job_source(
        &self,
        name: &'static str,
    ) -> Result<(Arc<dyn Source>, Arc<AtomicBool>), Failure> {
        match &mut *self.open() {
            Some(open) => Ok((open.source(), open.stops.of(name))),
            None => Err(Failure::NotOpen),
        }
    }

    /// Return the open store folder. A server fails with `notOnServer`.
    fn folder(&self) -> Result<Arc<Folder>, Failure> {
        match &*self.open() {
            Some(Open {
                opened: Opened::Folder(folder),
                ..
            }) => Ok(Arc::clone(folder)),
            Some(_) => Err(Failure::NotOnServer),
            None => Err(Failure::NotOpen),
        }
    }
}

/// Run `read` on the open source in a thread of the blocking pool. Give it
/// the tid of the switch.
async fn read<T: Send + 'static>(
    loupe: &Loupe,
    read: impl FnOnce(&dyn Source, Option<Tid>) -> zoe_loupe::Result<T> + Send + 'static,
) -> Result<T, Failure> {
    let (source, as_of) = loupe.source()?;
    let result = tauri::async_runtime::spawn_blocking(move || read(source.as_ref(), as_of))
        .await
        .map_err(Failure::other)?;
    Ok(result?)
}

/// Run `read` on the view of the open source as of the tid of the switch.
/// Without a tid, the view is as of the last transaction at the read.
async fn read_view<T: Send + 'static>(
    loupe: &Loupe,
    read_in: impl FnOnce(&Snapshot<'_>) -> zoe_loupe::Result<T> + Send + 'static,
) -> Result<T, Failure> {
    read(loupe, move |source, as_of| {
        let view = match as_of {
            Some(tid) => source.as_of(tid),
            None => source.latest()?,
        };
        read_in(&view)
    })
    .await
}

/// What the window shows of an open folder.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FolderInfo {
    /// The path of the folder.
    path: String,
    /// The tid of the last transaction, in ZODB form.
    last_tid: String,
    /// True when the open repaired the store: a writer left it open, and
    /// Loupe wrote its database file once.
    repaired: bool,
    /// The base of a fork: its folder and the fork tid. `None` for a store
    /// that is not a fork.
    base: Option<zoe_loupe::Base>,
}

/// What the window shows of a connection to a server.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerInfo {
    /// The address of the settings.
    address: String,
    /// The name of the storage.
    storage: String,
    /// True when the connection uses TLS.
    tls: bool,
    /// True when the server registered the connection read-only.
    read_only: bool,
    /// True when the server is `zoe serve`. Loupe only reads a classic ZEO
    /// server, so the window shows no expert switch for it.
    zoe: bool,
    /// The tid of the last transaction at the connect, in ZODB form.
    last_tid: String,
    /// The admin address of the live tail, or `None` without a tail.
    admin: Option<String>,
    /// The number of the live tail, or `None` without a tail. A connect
    /// to the same admin address and storage keeps the tail and its
    /// number, unless the server is before the last tid of the tail.
    tail: Option<u64>,
}

/// The settings of the last connect, as the store plugin keeps them: the
/// settings of the client and the admin address. In JSON, one object with
/// the keys of `Settings` and `admin`.
#[derive(Serialize, Deserialize)]
struct Saved {
    #[serde(flatten)]
    settings: Settings,
    #[serde(default)]
    admin: Option<String>,
}

/// The state of the connection to a server.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Connection {
    /// The address of the settings.
    address: String,
    /// The name of the storage.
    storage: String,
    /// True when the connection uses TLS.
    tls: bool,
    /// True when the server registered the connection read-only.
    read_only: bool,
    /// False when the connection is lost.
    connected: bool,
}

/// The payload of a `connection-lost` event.
#[derive(Clone, Serialize)]
struct Lost {
    /// The address of the settings.
    address: String,
}

/// The progress of a background job, as a `job-progress` event gives it.
#[derive(Clone, Serialize)]
struct JobProgress {
    /// The command that runs the job.
    job: &'static str,
    /// The walk that runs.
    walk: Walk,
    /// The number of items that the walk has read.
    done: u64,
}

/// Run `job` on the open source as a background job, in a thread of the
/// blocking pool. Send its progress as `job-progress` events with the name
/// `name`, at most one each `PROGRESS_INTERVAL`. Stop the job at its next
/// step when the operator stops the jobs `name` or the source closes: it
/// then fails with `stopped`.
async fn run_job<T: Send + 'static>(
    app: AppHandle,
    loupe: &Loupe,
    name: &'static str,
    job: impl FnOnce(&dyn Source, &mut dyn FnMut(Progress) -> ControlFlow<()>) -> zoe_loupe::Result<T>
    + Send
    + 'static,
) -> Result<T, Failure> {
    let (source, stop) = loupe.job_source(name)?;
    run_job_on(app, source, stop, name, move |source, progress| {
        job(source, progress)
    })
    .await
}

/// Run `job` on `source` as [`run_job`] does, with the stop flag `stop`.
async fn run_job_on<S: ?Sized + Send + Sync + 'static, T: Send + 'static>(
    app: AppHandle,
    source: Arc<S>,
    stop: Arc<AtomicBool>,
    name: &'static str,
    job: impl FnOnce(&S, &mut dyn FnMut(Progress) -> ControlFlow<()>) -> zoe_loupe::Result<T>
    + Send
    + 'static,
) -> Result<T, Failure> {
    let result = tauri::async_runtime::spawn_blocking(move || {
        job(source.as_ref(), &mut job_progress(app, name, stop))
    })
    .await
    .map_err(Failure::other)?;
    Ok(result?)
}

/// Return the progress function of the job `name`. It sends the progress
/// as `job-progress` events, at most one each `PROGRESS_INTERVAL`, and
/// gives `Break` once `stop` is set.
fn job_progress(
    app: AppHandle,
    name: &'static str,
    stop: Arc<AtomicBool>,
) -> impl FnMut(Progress) -> ControlFlow<()> {
    let mut last: Option<Instant> = None;
    move |progress: Progress| {
        if stop.load(Ordering::Relaxed) {
            return ControlFlow::Break(());
        }
        let now = Instant::now();
        if last.is_none_or(|last| now - last >= PROGRESS_INTERVAL) {
            last = Some(now);
            let event = JobProgress {
                job: name,
                walk: progress.walk,
                done: progress.done,
            };
            // A window that does not listen loses nothing.
            let _ = app.emit(PROGRESS_EVENT, event);
        }
        ControlFlow::Continue(())
    }
}

/// Close the source `open` and stop its jobs. For a folder, wait until the
/// jobs and the reads have dropped it. Then the store is closed and its
/// lock is free. For a server, close the connection: the reads that wait
/// fail at once.
async fn close(open: Open) -> Result<(), Failure> {
    open.stops.stop_all();
    open.closed.store(true, Ordering::Relaxed);
    match open.opened {
        Opened::Folder(folder) => {
            let folder = Arc::downgrade(&folder);
            tauri::async_runtime::spawn_blocking(move || {
                // A pack dry run has no steps, so a close waits for its end.
                while folder.strong_count() > 0 {
                    std::thread::sleep(CLOSE_POLL);
                }
            })
            .await
            .map_err(Failure::other)
        }
        Opened::Server { server, .. } => {
            server.disconnect();
            Ok(())
        }
    }
}

/// Close the source that is open, if any.
async fn close_open(loupe: &Loupe) -> Result<(), Failure> {
    let previous = loupe.open().take();
    match previous {
        Some(previous) => close(previous).await,
        None => Ok(()),
    }
}

/// Open the store folder `path` for reads only. Close the source that is
/// open first, so that a lock goes. The "as of" switch holds nothing
/// after the open. The open repairs a store that a writer left open, and
/// `FolderInfo::repaired` tells the window. Then start the job of the
/// reverse-reference index of the folder.
#[tauri::command]
async fn open_folder(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    path: String,
) -> Result<FolderInfo, Failure> {
    close_open(&loupe).await?;
    loupe.stop_tail();
    let open = indexes.begin();
    let opening = path.clone();
    let folder = tauri::async_runtime::spawn_blocking(move || Folder::open(&opening))
        .await
        .map_err(Failure::other)??;
    let info = FolderInfo {
        path,
        last_tid: zoe_loupe::tid_repr(folder.last_tid()),
        repaired: folder.store().repaired(),
        base: folder.base(),
    };
    let folder = Arc::new(folder);
    let closed = Arc::new(AtomicBool::new(false));
    *loupe.open() = Some(Open {
        opened: Opened::Folder(Arc::clone(&folder)),
        as_of: None,
        stops: Stops::default(),
        closed: Arc::clone(&closed),
        number: loupe.next_number(),
    });
    inbound::start(&app, open, folder, closed, &info.path);
    Ok(info)
}

/// Ask for a folder in the native dialog. Return `None` when the user
/// cancels.
#[tauri::command]
async fn pick_folder(app: AppHandle) -> Result<Option<String>, Failure> {
    let picked =
        tauri::async_runtime::spawn_blocking(move || app.dialog().file().blocking_pick_folder())
            .await
            .map_err(Failure::other)?;
    Ok(picked.map(|path| path.to_string()))
}

/// Ask for a file in the native dialog, such as a TLS file. Return `None`
/// when the user cancels.
#[tauri::command]
async fn pick_file(app: AppHandle) -> Result<Option<String>, Failure> {
    let picked =
        tauri::async_runtime::spawn_blocking(move || app.dialog().file().blocking_pick_file())
            .await
            .map_err(Failure::other)?;
    Ok(picked.map(|path| path.to_string()))
}

/// Connect to the server of `settings`. The connection writes only in
/// expert mode, and only to `zoe serve`. Close the source that is open
/// first. The connection registers read-write, and read-only when the
/// server refuses read-write. The "as of" switch holds nothing after the
/// connect.
///
/// With the admin address `admin`, `HOST:PORT` of the admin port of `zoe
/// serve`, start the live tail of the storage after the last tid of the
/// connect. An empty address starts no tail. A tail of the same admin
/// address and storage goes on, with its commits, also through a connect
/// that fails. The connect stops a tail of another admin address or
/// storage before it connects. The connection also reads the lock table
/// of the admin port in the dry run of an edit, and the operations screen
/// of the server reads the admin port.
///
/// Keep the settings and the admin address for the next connect with the
/// store plugin. They hold the addresses, the storage and the paths of
/// the TLS files: no key material and no password.
#[tauri::command]
async fn connect(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    settings: Settings,
    admin: Option<String>,
) -> Result<ServerInfo, Failure> {
    close_open(&loupe).await?;
    // A server has no reverse-reference index. Drop the index of the
    // folder.
    indexes.begin();
    let admin = admin
        .map(|admin| admin.trim().to_owned())
        .filter(|admin| !admin.is_empty());
    // Read the last tid of a kept tail before the last tid of the server.
    let kept = loupe.keep_tail(admin.as_deref(), &settings.storage);
    let connecting = settings.clone();
    let admin_port = admin
        .as_deref()
        .map(|admin| Admin::new(admin, connecting.storage.as_str()));
    let (server, last) = tauri::async_runtime::spawn_blocking(move || {
        let mut server = Server::connect(&connecting)?;
        if let Some(admin_port) = admin_port {
            server = server.with_admin(admin_port);
        }
        let last = server.last_transaction()?;
        Ok::<_, zoe_loupe::Error>((Arc::new(server), last))
    })
    .await
    .map_err(Failure::other)??;
    let tail = admin
        .as_deref()
        .map(|admin| tail::follow(app.clone(), &loupe, admin, &settings.storage, last, kept))
        .transpose()?;
    let number = loupe.next_number();
    keep_settings(&app, &settings, admin.as_deref());
    let info = ServerInfo {
        address: settings.address.clone(),
        storage: settings.storage.clone(),
        tls: settings.tls.is_some(),
        read_only: server.read_only(),
        zoe: server.is_zoe(),
        last_tid: zoe_loupe::tid_repr(last),
        admin,
        tail,
    };
    let watched = Arc::clone(&server);
    *loupe.open() = Some(Open {
        opened: Opened::Server { server, settings },
        as_of: None,
        stops: Stops::default(),
        closed: Arc::new(AtomicBool::new(false)),
        number,
    });
    watch(app, &watched, number);
    Ok(info)
}

/// Close the source that is open: the connection to a server, or a
/// folder. The jobs stop, and the index of a folder goes.
#[tauri::command]
async fn disconnect(loupe: State<'_, Loupe>, indexes: State<'_, Indexes>) -> Result<(), Failure> {
    close_open(&loupe).await?;
    loupe.stop_tail();
    indexes.begin();
    Ok(())
}

/// Return the state of the connection to a server, or `None` when no
/// server is connected.
#[tauri::command]
async fn connection(loupe: State<'_, Loupe>) -> Result<Option<Connection>, Failure> {
    Ok(match &*loupe.open() {
        Some(Open {
            opened: Opened::Server {
                server, settings, ..
            },
            ..
        }) => Some(Connection {
            address: settings.address.clone(),
            storage: settings.storage.clone(),
            tls: settings.tls.is_some(),
            read_only: server.read_only(),
            connected: server.is_connected(),
        }),
        _ => None,
    })
}

/// Return the settings and the admin address of the last connect that
/// succeeded, or `None`.
#[tauri::command]
async fn saved_connection(app: AppHandle) -> Result<Option<Saved>, Failure> {
    let store = app.store(STORE_FILE).map_err(Failure::other)?;
    Ok(store
        .get(CONNECTION_KEY)
        .and_then(|value| serde_json::from_value(value).ok()))
}

/// Keep `settings` and the admin address `admin` as the settings of the
/// last connect. A failure only loses them, so the connect still
/// succeeds.
fn keep_settings(app: &AppHandle, settings: &Settings, admin: Option<&str>) {
    let saved = Saved {
        settings: settings.clone(),
        admin: admin.map(str::to_owned),
    };
    let Ok(value) = serde_json::to_value(saved) else {
        return;
    };
    if let Ok(store) = app.store(STORE_FILE) {
        store.set(CONNECTION_KEY, value);
        let _ = store.save();
    }
}

/// Send `connection-lost` when the connection of `server` closes, while
/// the open `number` is still the open source.
fn watch(app: AppHandle, server: &Server, number: u64) {
    let closed = server.closed();
    let address = server.address().to_owned();
    tauri::async_runtime::spawn(async move {
        closed.await;
        let open = app
            .state::<Loupe>()
            .open()
            .as_ref()
            .is_some_and(|open| open.number == number);
        if open {
            // A window that does not listen loses nothing.
            let _ = app.emit(LOST_EVENT, Lost { address });
        }
    });
}

/// Return the root object.
#[tauri::command]
async fn root(loupe: State<'_, Loupe>) -> Result<Object, Failure> {
    read_view(&loupe, |view| view.root()).await
}

/// Return the object `oid`, an oid in ZODB form.
#[tauri::command]
async fn object(loupe: State<'_, Loupe>, oid: String) -> Result<Object, Failure> {
    let oid = zoe_loupe::parse_oid(&oid)?;
    read_view(&loupe, move |view| view.object(oid)).await
}

/// Return the object that the Plone path `path` leads to.
#[tauri::command]
async fn resolve(loupe: State<'_, Loupe>, path: String) -> Result<Object, Failure> {
    read_view(&loupe, move |view| view.resolve(&path)).await
}

/// Return the revisions of the object `oid`, newest first.
#[tauri::command]
async fn history(loupe: State<'_, Loupe>, oid: String) -> Result<Vec<Revision>, Failure> {
    let oid = zoe_loupe::parse_oid(&oid)?;
    read(&loupe, move |source, _| source.history(oid)).await
}

/// Set the "as of" switch to the tid `tid`, or to nothing for the last
/// transaction. The tid is in ZODB form. The view includes the
/// transaction `tid`.
#[tauri::command]
async fn set_as_of(loupe: State<'_, Loupe>, tid: Option<String>) -> Result<(), Failure> {
    let tid = tid.as_deref().map(zoe_loupe::parse_tid).transpose()?;
    match &mut *loupe.open() {
        Some(open) => {
            open.as_of = tid;
            Ok(())
        }
        None => Err(Failure::NotOpen),
    }
}

/// Return the changes of the object `oid` from its state as of `tid_a`
/// to its state as of `tid_b`.
#[tauri::command]
async fn diff(
    loupe: State<'_, Loupe>,
    oid: String,
    tid_a: String,
    tid_b: String,
) -> Result<Vec<Change>, Failure> {
    let oid = zoe_loupe::parse_oid(&oid)?;
    let (before, after) = (zoe_loupe::parse_tid(&tid_a)?, zoe_loupe::parse_tid(&tid_b)?);
    read(&loupe, move |source, _| source.diff(oid, before, after)).await
}

/// Measure the space of the open source as of its last transaction at
/// the start: each class, the blobs, the `largest` largest records and the
/// growth. A background job, `space`.
#[tauri::command]
async fn space(app: AppHandle, loupe: State<'_, Loupe>, largest: usize) -> Result<Space, Failure> {
    run_job(app, &loupe, "space", move |source, progress| {
        source.space_with(largest, progress)
    })
    .await
}

/// Measure the Plone path `path` and its items as of the last transaction.
/// A background job, `pathSpace`.
#[tauri::command]
async fn path_space(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    path: String,
) -> Result<PathSpace, Failure> {
    run_job(app, &loupe, "pathSpace", move |source, progress| {
        source.path_space(&path, progress)
    })
    .await
}

/// Stop the background jobs that run with a name of `jobs`, such as
/// `space` or `pack`. Each one fails with `stopped` at its next step. The
/// jobs of other names go on, and the jobs that start later run.
#[tauri::command]
async fn stop_jobs(loupe: State<'_, Loupe>, jobs: Vec<String>) -> Result<(), Failure> {
    match &mut *loupe.open() {
        Some(open) => {
            open.stops.stop(jobs.iter().map(String::as_str));
            Ok(())
        }
        None => Err(Failure::NotOpen),
    }
}

/// Return what a pack at `tid` would remove, by the dry run of the core. A
/// tid of null, or after the last transaction, packs at the last
/// transaction. A background job, `reclaimable`, without progress steps.
/// It needs a store folder: on a server it fails with `notOnServer`.
#[tauri::command]
async fn reclaimable(loupe: State<'_, Loupe>, tid: Option<String>) -> Result<Reclaim, Failure> {
    let at = tid.as_deref().map(zoe_loupe::parse_tid).transpose()?;
    let folder = loupe.folder()?;
    let result = tauri::async_runtime::spawn_blocking(move || {
        let last = folder.last_tid();
        let at = at.map_or(last, |at| at.min(last));
        Ok::<_, zoe_loupe::Error>(Reclaim::new(at, &folder.reclaimable(at)?))
    })
    .await
    .map_err(Failure::other)?;
    Ok(result?)
}

fn main() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_store::Builder::default().build())
        .manage(Loupe::default())
        .manage(Indexes::default())
        .invoke_handler(tauri::generate_handler![
            open_folder,
            pick_folder,
            pick_file,
            connect,
            disconnect,
            connection,
            saved_connection,
            root,
            object,
            resolve,
            history,
            set_as_of,
            diff,
            space,
            path_space,
            stop_jobs,
            reclaimable,
            tail::tail_since,
            tail::tail_pause,
            tail::tail_resume,
            tail::tail_report,
            tail::writes_on_get,
            tail::path_reach,
            inbound::inbound,
            write::set_expert,
            write::field,
            write::dry_run,
            write::commit,
            write::plan_dry_run,
            write::plan_commit,
            write::undo_floor,
            write::undo_preview,
            write::undo,
            operations::integrity,
            operations::folder_state,
            operations::classes,
            operations::save_report,
            operations::pick_save_file,
            operations::scrub,
            operations::pack_dry_run,
            operations::pack,
            operations::windows,
            operations::revert,
            operations::dumps,
            operations::dump,
            operations::verify_backup,
            operations::fork,
            operations::rename_preview,
            operations::rename,
            operations::export,
            server_ops::server_clients,
            server_ops::server_locks,
            server_ops::server_state,
            server_ops::server_pack,
            server_ops::server_drain,
            server_ops::server_resume
        ])
        .run(tauri::generate_context!())
        .expect("Loupe failed to start");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_progress_event_names_the_job_the_walk_and_the_count() {
        let event = JobProgress {
            job: "space",
            walk: Walk::Records,
            done: 3,
        };
        assert_eq!(
            serde_json::to_value(event).unwrap(),
            serde_json::json!({"job": "space", "walk": "records", "done": 3})
        );
    }

    #[test]
    fn a_stop_of_one_job_stops_no_job_of_another_name() {
        let mut stops = Stops::default();
        let (integrity, pack, space) = (stops.of("integrity"), stops.of("pack"), stops.of("space"));
        stops.stop(["integrity", "classes"]);
        assert!(integrity.load(Ordering::Relaxed));
        assert!(!pack.load(Ordering::Relaxed));
        assert!(!space.load(Ordering::Relaxed));
        // The next job of a stopped name runs.
        assert!(!stops.of("integrity").load(Ordering::Relaxed));

        // A close or a switch to a writer stops every job.
        stops.stop_all();
        assert!(pack.load(Ordering::Relaxed));
        assert!(space.load(Ordering::Relaxed));
    }
}
