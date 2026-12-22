//! `zoe catalog`: the tools of the catalogs of a store.
//!
//! `zoe catalog rebuild-text` rebuilds the text index of each registered
//! catalog from the live texts of the deltas (ADR 0060, section 15). The
//! command runs on a store folder that no process holds. It opens the
//! store read-only, which takes the lock of the store, so a held store
//! fails. It refuses an encrypted store, with or without a key, and writes
//! nothing: an encrypted store has no text index (ADR 0065, section 10).
//! It writes nothing in the tables: on a store that was closed cleanly, it
//! changes no byte outside `text/`. `zoe_catalog::text::rebuild` does the
//! work. The report gives the documents and the time of each catalog,
//! never a text.
//!
//! `zoe catalog rebuild-vectors` embeds the live texts of each catalog
//! with retrieval again, with the provider of its `embed-*` options, and
//! puts their vectors (ADR 0071). With `--index-only`, it makes the vector
//! indexes of the backend of its `vector-*` options again from the vectors
//! of the store, with no provider (ADR 0073, section 3). It runs on a store
//! folder that no process holds: a read-only open without a key takes the
//! lock first, and refuses an encrypted store before any write. Then the
//! command opens the store as its writer. It reads no blob file, but the
//! open of a writer checks the blob directory, so the command takes it.
//! `zoe_vectors::rebuild` does the work. The report gives counts and
//! times, never a text or a vector.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use clap::{Args, Subcommand};
use zoe_catalog::build::{self, BuildError};
use zoe_catalog::change::{Slot, base_value};
use zoe_catalog::text::rebuild;
use zoe_catalog::value::Val;
use zoe_core::{Oid, Options, Store, Tid};
use zoe_vectors::follower::{Model, Types};
use zoe_vectors::index::{Backend, Face, HolderConfig};
use zoe_vectors::rebuild::{self as vectors, Catalog};
use zoe_vectors::{Embedder, Provider};

use super::pack::open_existing;
use super::serve::{EmbedArgs, VectorArgs};
use super::{Boolish, Failure, open_read_only};

/// The options of `zoe catalog`.
#[derive(Debug, Args)]
pub(super) struct CatalogArgs {
    #[command(subcommand)]
    command: CatalogCommand,
}

/// The commands of `zoe catalog`.
#[derive(Debug, Subcommand)]
enum CatalogCommand {
    /// Rebuild the text index of each registered catalog of a store that
    /// no process holds, from the live texts of the deltas at the last
    /// tid. The tables do not change.
    RebuildText(RebuildTextArgs),

    /// Embed the live texts of each catalog with retrieval of a store that
    /// no process holds again, at the last tid, with the provider of the
    /// embed-* options, and put their vectors. With --index-only, make the
    /// vector indexes again from the vectors of the store, with no call to
    /// a provider.
    RebuildVectors(Box<RebuildVectorsArgs>),
}

/// The options of `zoe catalog rebuild-text`.
#[derive(Debug, Args)]
struct RebuildTextArgs {
    /// The directory of the store. No process may hold it.
    #[arg(env = "ZOE_PATH", value_name = "STORE")]
    store: PathBuf,

    /// Rebuild the text index of this catalog only: the oid of its Catalog
    /// object, as 0x and 1 to 16 hexadecimal digits. The other text indexes
    /// stay as they are.
    #[arg(long, env = "ZOE_CATALOG", value_name = "OID", value_parser = parse_oid)]
    catalog: Option<Oid>,
}

/// The options of `zoe catalog rebuild-vectors`.
#[derive(Debug, Args)]
struct RebuildVectorsArgs {
    /// The directory of the store. No process may hold it.
    #[arg(env = "ZOE_PATH", value_name = "STORE")]
    store: PathBuf,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    ///
    /// The store does not record its blob directory. A store with blobs whose
    /// blob directory has no layout file, or is the one of another store,
    /// fails the command before it changes the store.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

    /// Rebuild the vectors or the vector indexes of this catalog only: the
    /// oid of its Catalog object, as 0x and 1 to 16 hexadecimal digits.
    /// The other catalogs stay as they are.
    #[arg(long, env = "ZOE_CATALOG", value_name = "OID", value_parser = parse_oid)]
    catalog: Option<Oid>,

    /// Make the vector indexes of the backend of --vector-backend again
    /// from the vectors of the store, and call no provider: the files of
    /// builtin in vectors/, with their graphs, or the collections of
    /// qdrant. The embed-* options do not apply. Without it, the vector-*
    /// and qdrant-* options do not apply.
    #[arg(long, env = "ZOE_INDEX_ONLY", boolish = false)]
    index_only: bool,

    /// The embedding provider of the store (ADR 0072).
    #[command(flatten)]
    embed: EmbedArgs,

    /// The vector indexes of the store (ADR 0073).
    #[command(flatten)]
    vector: VectorArgs,
}

/// Check the options of `args` that clap cannot check: the keys of the
/// provider without `--index-only`, those of the backend with it. A
/// failure is a usage error that names the key.
pub(super) fn check(args: &CatalogArgs) -> Result<(), String> {
    let CatalogCommand::RebuildVectors(args) = &args.command else {
        return Ok(());
    };
    if args.index_only {
        let keys = args.vector.keys();
        keys.check(Face::Server)?;
        return args.vector.qdrant().check(keys.backend.unwrap_or_default());
    }
    match args.embed.settings().check() {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(
            "the rebuild of the vectors needs a provider: give its embed-* options, or \
             --index-only"
                .to_owned(),
        ),
        Err(refused) => Err(refused.to_string()),
    }
}

/// Read an oid in ZODB form.
fn parse_oid(text: &str) -> Result<Oid, String> {
    Oid::parse(text).ok_or_else(|| "an oid is 0x and 1 to 16 hexadecimal digits".to_owned())
}

/// Run `zoe catalog` and write its report to `out`.
pub(super) fn run(args: &CatalogArgs, out: &mut dyn Write) -> Result<(), Failure> {
    match &args.command {
        CatalogCommand::RebuildText(args) => rebuild_text(args, out),
        CatalogCommand::RebuildVectors(args) => rebuild_vectors(args, out),
    }
}

/// Run `zoe catalog rebuild-text` and write its report to `out`.
fn rebuild_text(args: &RebuildTextArgs, out: &mut dyn Write) -> Result<(), Failure> {
    let path = &args.store;
    // An encrypted store opens without its key, so the command can refuse
    // it before it writes anything (ADR 0065, section 10).
    let options = Options {
        without_key: true,
        ..Options::default()
    };
    let store = open_read_only(path, options)?;
    if store.is_encrypted() {
        return Err(Failure::Message(format!(
            "{}: the store is encrypted, and an encrypted store has no text index: its text/ \
             would hold the words in plain bytes",
            path.display()
        )));
    }
    let fail = |why: String| Failure::Message(format!("{}: {why}", path.display()));
    let catalogs = rebuild::catalogs(&store, args.catalog.map(|o| o.0)).map_err(fail)?;
    if catalogs.is_empty() {
        writeln!(
            out,
            "No catalog of the store {} has a text index: nothing changed",
            path.display()
        )?;
        return Ok(());
    }
    writeln!(
        out,
        "The text indexes of the store {} at tid {}:",
        path.display(),
        store.last_transaction().hex()
    )?;
    for (catalog, settings) in &catalogs {
        let done = rebuild::rebuild(&store, path, *catalog, settings, &|_| {}).map_err(fail)?;
        let seconds = done.time.as_secs_f64();
        let documents = if done.docs == 1 {
            "document"
        } else {
            "documents"
        };
        writeln!(
            out,
            "  catalog {}  rebuilt  {} {documents}  {seconds:.2} s",
            Oid(done.catalog).hex(),
            done.docs
        )?;
    }
    Ok(())
}

/// Run `zoe catalog rebuild-vectors` and write its report to `out`.
fn rebuild_vectors(args: &RebuildVectorsArgs, out: &mut dyn Write) -> Result<(), Failure> {
    let path = &args.store;
    // The provider or the backend comes before the open of the store, so a
    // key file that does not read changes nothing.
    let work = if args.index_only {
        Work::Index(Box::new(indexes(args)?))
    } else {
        Work::Embed(provider(args)?)
    };
    // An encrypted store opens without its key, so the command can refuse
    // it before it writes anything (ADR 0065, section 10).
    let options = Options {
        without_key: true,
        blob_dir: args.blob_dir.clone(),
        ..Options::default()
    };
    let store = open_read_only(path, options)?;
    if store.is_encrypted() {
        return Err(Failure::Message(format!(
            "{}: the store is encrypted, and {}",
            path.display(),
            vectors::ENCRYPTED
        )));
    }
    drop(store);
    let options = Options {
        blob_dir: args.blob_dir.clone(),
        ..Options::default()
    };
    let store = open_existing(path, options)?;
    let fail = |why: String| Failure::Message(format!("{}: {why}", path.display()));
    let catalogs = vectors::catalogs(&store, args.catalog.map(|o| o.0)).map_err(fail)?;
    if catalogs.is_empty() {
        writeln!(
            out,
            "No catalog of the store {} has retrieval on: nothing changed",
            path.display()
        )?;
        return Ok(());
    }
    let last = store.last_transaction();
    match work {
        Work::Embed(embedder) => embed(args, &embedder, &store, &catalogs, last, out),
        Work::Index(indexes) => index(args, *indexes, &store, &catalogs, last, out),
    }
}

/// What `zoe catalog rebuild-vectors` does.
enum Work {
    /// Embed the texts again with this provider.
    Embed(Arc<Embedder>),
    /// Make the vector indexes again in this backend.
    Index(Box<Indexes>),
}

/// The backend of `--index-only`.
struct Indexes {
    /// The backend.
    backend: Backend,
    /// The settings of the loads, with the indexes of `qdrant` when the
    /// backend is `qdrant`.
    config: HolderConfig,
    /// The runtime of the calls of the client of Qdrant. It ends after the
    /// last call.
    #[cfg(feature = "serve")]
    _runtime: Option<tokio::runtime::Runtime>,
}

/// The provider of the options of `args`.
fn provider(args: &RebuildVectorsArgs) -> Result<Arc<Embedder>, Failure> {
    match args.embed.settings().open() {
        Ok(Some(embedder)) => Ok(Arc::new(embedder)),
        Ok(None) => Err(Failure::Message("no embedding provider".to_owned())),
        Err(refused) => Err(Failure::Message(refused.to_string())),
    }
}

/// The backend of the options of `args`, and the client of its Qdrant for
/// the backend `qdrant`. Only a build with the feature `serve` has that
/// client.
fn indexes(args: &RebuildVectorsArgs) -> Result<Indexes, Failure> {
    let keys = args.vector.keys();
    let backend = keys.backend.unwrap_or_default();
    let config = HolderConfig {
        dir: Some(args.store.clone()),
        ..keys.holder()
    };
    match backend {
        Backend::Builtin => Ok(Indexes {
            backend,
            config,
            #[cfg(feature = "serve")]
            _runtime: None,
        }),
        #[cfg(feature = "serve")]
        Backend::Qdrant => {
            let (runtime, external) = qdrant(&args.vector.qdrant())?;
            Ok(Indexes {
                backend,
                config: HolderConfig {
                    external: Some(external),
                    ..config
                },
                _runtime: Some(runtime),
            })
        }
        #[cfg(not(feature = "serve"))]
        Backend::Qdrant => Err(Failure::Message(
            "vector-backend qdrant needs the zoe binary: this build has no client of Qdrant"
                .to_owned(),
        )),
    }
}

/// Embed the live texts of `catalogs` again with `embedder`, and write the
/// report to `out`. A catalog whose policy does not list the model of the
/// provider stays as it is.
fn embed(
    args: &RebuildVectorsArgs,
    embedder: &Arc<Embedder>,
    store: &Store,
    catalogs: &[Catalog],
    last: Tid,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    let path = &args.store;
    let fail = |why: String| Failure::Message(format!("{}: {why}", path.display()));
    let model = embedder.model().to_owned();
    let lists = |catalog: &Catalog| catalog.policy.models.contains(&model);
    if let Some(oid) = args.catalog
        && !catalogs.iter().all(lists)
    {
        return Err(fail(format!(
            "the policy of the catalog {} does not list the model {model}",
            oid.hex()
        )));
    }
    writeln!(
        out,
        "The vectors of the store {} at tid {}, with the model {model}:",
        path.display(),
        last.hex()
    )?;
    for catalog in catalogs {
        let oid = Oid(catalog.catalog).hex();
        if !lists(catalog) {
            writeln!(
                out,
                "  catalog {oid}  skipped: its policy does not list the model"
            )?;
            continue;
        }
        let started = Instant::now();
        let sent = embedder.counters().sent_bytes();
        let mut types: Option<Types> = None;
        if catalog.policy.has_types() {
            let of = types_of(store, catalog.catalog, last).map_err(fail)?;
            types = Some(Arc::new(move |_: u64, rids: &[i32], _: u64| {
                Ok(rids.iter().map(|r| of(*r)).collect())
            }));
        }
        let model = Model::of(embedder);
        let done = vectors::embed(store, path, catalog, model, types, last).map_err(|why| {
            fail(format!(
                "the catalog {oid}: {why}; the catalogs before it hold their new vectors"
            ))
        })?;
        let bytes = embedder.counters().sent_bytes().saturating_sub(sent);
        let seconds = started.elapsed().as_secs_f64();
        writeln!(
            out,
            "  catalog {oid}  embedded  {}  {}  {bytes} bytes sent  {seconds:.2} s",
            count(done.documents, "document"),
            count(done.passages, "passage"),
        )?;
        if done.refused > 0 || done.miss > 0 {
            writeln!(
                out,
                "    {} refused, {} missed: those texts have no vector",
                count(done.refused, "text"),
                done.miss
            )?;
        }
    }
    Ok(())
}

/// Make the vector indexes of `catalogs` again in the backend of
/// `indexes`, from the vectors of the store, and write the report to
/// `out`.
fn index(
    args: &RebuildVectorsArgs,
    mut indexes: Indexes,
    store: &Store,
    catalogs: &[Catalog],
    last: Tid,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    let path = &args.store;
    let fail = |why: String| Failure::Message(format!("{}: {why}", path.display()));
    writeln!(
        out,
        "The vector indexes of the store {} at tid {}, in the backend {}:",
        path.display(),
        last.hex(),
        indexes.backend.name()
    )?;
    for catalog in catalogs {
        let oid = Oid(catalog.catalog).hex();
        let started = Instant::now();
        indexes.config.type_of = None;
        if catalog.policy.has_types() {
            let of = types_of(store, catalog.catalog, last).map_err(fail)?;
            indexes.config.type_of = Some(Arc::new(move |_: u64, rid: i32, _: u64| of(rid)));
        }
        let config = &indexes.config;
        let indexed = match indexes.backend {
            Backend::Builtin => vectors::index_builtin(store, config, catalog, last),
            Backend::Qdrant => vectors::index_external(store, config, catalog, last),
        }
        .map_err(|why| {
            fail(format!(
                "the catalog {oid}: {why}; the catalogs before it hold their new indexes"
            ))
        })?;
        let seconds = started.elapsed().as_secs_f64();
        writeln!(
            out,
            "  catalog {oid}  rebuilt  {}  {seconds:.2} s",
            count(indexed.len() as u64, "index")
        )?;
        for one in &indexed {
            let graph = match one.graph {
                Some(true) => "  graph",
                Some(false) => "  no graph",
                None => "",
            };
            writeln!(
                out,
                "    {}  {}  {}  {}{graph}",
                one.index,
                one.model,
                count(one.texts as u64, "document"),
                count(one.passages as u64, "passage"),
            )?;
        }
    }
    Ok(())
}

/// The client of the Qdrant of `keys`, on a runtime of its own, and the
/// way to make the index of each catalog, text index and model in it.
#[cfg(feature = "serve")]
fn qdrant(
    keys: &crate::qdrant::QdrantKeys,
) -> Result<(tokio::runtime::Runtime, zoe_vectors::index::Externals), Failure> {
    let (Some(url), Some(prefix)) = (&keys.url, &keys.prefix) else {
        return Err(Failure::Message(
            "vector-backend qdrant needs qdrant-url and qdrant-prefix".to_owned(),
        ));
    };
    let api_key = keys.api_key().map_err(Failure::Message)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| Failure::Message(format!("the runtime of the client of Qdrant: {e}")))?;
    let client = crate::qdrant::Client::new(url, api_key, prefix, runtime.handle().clone())
        .map_err(Failure::Message)?;
    Ok((runtime, client.externals()))
}

/// The `portal_type` of each rid of the catalog `catalog` at `last`: the
/// value of its index `portal_type` in a base of the catalog that the
/// command builds. A rid with no value, and a catalog with no such index,
/// give `None`.
fn types_of(
    store: &Store,
    catalog: u64,
    last: Tid,
) -> Result<Arc<dyn Fn(i32) -> Option<String> + Send + Sync>, String> {
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let built = build::build(store, catalog, last.0, threads, &|_| true).map_err(|e| {
        let why = match e {
            BuildError::Refused(why) => why,
            BuildError::Dropped => "the memory bound dropped the build".to_owned(),
        };
        format!(
            "the catalog {}: its policy has types, and the portal_type of its rows does not \
             read: {why}",
            Oid(catalog).hex()
        )
    })?;
    let base = Arc::new(built.base);
    let index = base.by_name.get("portal_type").copied();
    Ok(Arc::new(move |rid| {
        match base_value(&base, Slot::Index(index?), rid)? {
            Val::Str(name) => Some(name.into()),
            _ => None,
        }
    }))
}

/// `n` and `noun`, with an s after a count other than 1.
fn count(n: u64, noun: &str) -> String {
    match (n, noun) {
        (1, _) => format!("1 {noun}"),
        (_, "index") => format!("{n} indexes"),
        _ => format!("{n} {noun}s"),
    }
}
