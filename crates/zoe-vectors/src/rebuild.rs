//! The rebuild of the vectors of a store and of its vector indexes, as
//! `zoe catalog rebuild-vectors` runs it (ADR 0071; ADR 0073, section 3).
//!
//! The caller opens the store as its writer, so no follower and no index
//! holder run on it. [`catalogs`] reads the catalogs with retrieval and
//! their policies before the first write.
//!
//! - [`embed`] embeds the live texts of a catalog again with one provider,
//!   as a pass of the follower does, with no skip. The new vectors are
//!   durable before the drop of the vectors of the models that the policy
//!   does not list. It removes the files of `vectors/` of the catalog
//!   first, so the next open of the index holder loads the indexes from the
//!   store.
//! - [`index_builtin`] writes the files of the backend `builtin` of a
//!   catalog again from the vectors of the store, with their graphs.
//!   [`index_external`] makes the indexes of a backend outside the process
//!   again from the vectors of the store. Neither calls a provider.
//!
//! The counts that they give hold no text and no vector.

use std::io;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use zoe_core::{Flavour, Store, Tid};

use crate::builtin::{Builtin, file};
use crate::follower::{self, Config, Engine, Model, Types};
use crate::index::holder::{self, Failed};
use crate::index::{HolderConfig, IndexId};
use crate::policy::{NAMESPACE, Policy};

/// Why an encrypted store gets no rebuild of its vectors.
pub const ENCRYPTED: &str = "an encrypted store has no vector (ADR 0071, section 9)";

/// A catalog with retrieval on: registered in `zoe.catalog`, with its
/// policy in `zoe.vectors`.
#[derive(Clone, Debug)]
pub struct Catalog {
    /// The oid of the catalog.
    pub catalog: u64,
    /// The policy of the catalog.
    pub policy: Policy,
}

/// What [`embed`] gives for a catalog.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Embedded {
    /// The texts whose vectors the store took.
    pub documents: u64,
    /// The passages that the provider embedded.
    pub passages: u64,
    /// The texts that the provider or the store refused.
    pub refused: u64,
    /// The texts whose delta a pack removed before the put.
    pub miss: u64,
}

/// What a rebuild of one index gives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Indexed {
    /// The text index.
    pub index: String,
    /// The model id.
    pub model: String,
    /// The texts of the index.
    pub texts: usize,
    /// The passages of the index.
    pub passages: usize,
    /// Tell if the index has a graph: `None` for a backend outside the
    /// process.
    pub graph: Option<bool>,
}

/// The catalogs with retrieval of `store`, in the order of their oids, or
/// the catalog `only` alone.
///
/// A policy that does not parse fails the call, as does an `only` that
/// names no such catalog. So a rebuild writes nothing when a catalog fails
/// here. An encrypted store fails it too.
pub fn catalogs(store: &Store, only: Option<u64>) -> Result<Vec<Catalog>, String> {
    if store.is_encrypted() {
        return Err(ENCRYPTED.to_owned());
    }
    let read = |e: zoe_core::ZoeError| format!("the read of the policies fails: {e}");
    let mut out = Vec::new();
    for (key, value) in follower::scan(store, NAMESPACE).map_err(read)? {
        let Ok(bytes) = <[u8; 8]>::try_from(key.as_slice()) else {
            continue;
        };
        let catalog = u64::from_be_bytes(bytes);
        if only.is_some_and(|o| o != catalog) {
            continue;
        }
        let registered = store
            .kv_get(Flavour::Durable, follower::CATALOGS, &key)
            .map_err(read)?
            .is_some();
        if !registered {
            continue;
        }
        let policy = Policy::parse(&value).map_err(|why| {
            format!("the catalog {catalog:#018x}: the policy of zoe.vectors is invalid: {why}")
        })?;
        out.push(Catalog { catalog, policy });
    }
    if let Some(catalog) = only
        && out.is_empty()
    {
        return Err(format!(
            "the catalog {catalog:#018x} is not registered, or has no policy in zoe.vectors"
        ));
    }
    Ok(out)
}

/// Embed the live texts of `catalog` at `last` again with the provider of
/// `model`, and put their vectors. The store in `dir` is open as its
/// writer, and the policy lists the model. `types` gives the `portal_type`
/// of each rid when the policy has types.
///
/// The call removes the files of `vectors/` of the catalog first. At the
/// end, the follower of the store steps from `last`.
pub fn embed(
    store: &Store,
    dir: &Path,
    catalog: &Catalog,
    model: Model,
    types: Option<Types>,
    last: Tid,
) -> Result<Embedded, String> {
    let id = model.provider.model().to_owned();
    remove(&file::folder(dir, catalog.catalog))
        .map_err(|e| format!("the files of {} do not go: {e}", file::DIRECTORY))?;
    let config = Config {
        models: vec![model],
        types,
        // The command reports the counts, and logs no line.
        log: Some(Arc::new(|_, _| {})),
        ..Config::default()
    };
    let mut engine = Engine::new(config, Arc::new(AtomicBool::new(false)));
    let counts = engine.rebuild(store, catalog.catalog, &catalog.policy, &id, last)?;
    Ok(Embedded {
        documents: counts.put,
        passages: counts.embedded,
        refused: counts.refused,
        miss: counts.miss,
    })
}

/// Write the files of the backend `builtin` of `catalog` again from the
/// vectors of the store at `last`: one index at a time, each with its graph
/// when the rows pass `vector-graph-rows` and the graph fits in
/// `vector-memory`. `config` gives the directory of the store, the bound
/// and the settings, and `type_of` when the policy has types.
///
/// The call removes the files of the catalog first, so no file of an index
/// that the policy does not list stays.
pub fn index_builtin(
    store: &Store,
    config: &HolderConfig,
    catalog: &Catalog,
    last: Tid,
) -> Result<Vec<Indexed>, String> {
    let Some(dir) = &config.dir else {
        return Err("the files of the backend builtin need the directory of the store".into());
    };
    remove(&file::folder(dir, catalog.catalog))
        .map_err(|e| format!("the files of {} do not go: {e}", file::DIRECTORY))?;
    let consumers = store.outbox_consumers().unwrap_or_default();
    let mut out = Vec::new();
    for id in ids(catalog) {
        let index = Builtin::new(config.settings);
        let fingerprint = holder::fingerprint(&consumers, &id, &catalog.policy);
        holder::load_builtin(store, &id, &index, last.0, fingerprint, config.memory)
            .map_err(|failed| refused(&id, failed))?;
        if let Some(job) = index.plan(false)
            && index.bytes() + job.bytes() <= config.memory
            && let Some(built) = job.run(&AtomicBool::new(false))
        {
            index.swap(built);
        }
        let holds = |rid| index.tid_of(rid).is_some();
        let pending = holder::pending_keys(config, store, &id, &holds, &catalog.policy, last.0)
            .map_err(|e| e.to_string())?;
        let path = file::path(dir, id.catalog, &id.index, &id.model);
        file::save(&path, &index.image(), &pending)
            .map_err(|e| format!("the file {} does not write: {e}", path.display()))?;
        let (passages, _, _) = index.rows();
        out.push(Indexed {
            texts: index.rids().len(),
            passages,
            graph: Some(index.has_graph()),
            index: id.index,
            model: id.model,
        });
    }
    Ok(out)
}

/// Make each index of `catalog` again in the backend outside the process
/// of `config` from the vectors of the store at `last`. The load writes
/// the labels of each row that `config` gives.
pub fn index_external(
    store: &Store,
    config: &HolderConfig,
    catalog: &Catalog,
    last: Tid,
) -> Result<Vec<Indexed>, String> {
    let Some(externals) = &config.external else {
        return Err("no backend outside the process".into());
    };
    let consumers = store.outbox_consumers().unwrap_or_default();
    let mut out = Vec::new();
    for id in ids(catalog) {
        let labels = holder::labels_of(config, Arc::new(Mutex::default()));
        let index = externals(&id, labels);
        let fingerprint = holder::fingerprint(&consumers, &id, &catalog.policy);
        let (texts, passages) =
            holder::load_external(store, &id, index.as_ref(), last.0, fingerprint)
                .map_err(|failed| refused(&id, failed))?;
        out.push(Indexed {
            texts,
            passages,
            graph: None,
            index: id.index,
            model: id.model,
        });
    }
    Ok(out)
}

/// The id of each index of `catalog`: each text index and each model of
/// its policy.
fn ids(catalog: &Catalog) -> Vec<IndexId> {
    let models = catalog.policy.distinct_models();
    let mut out = Vec::new();
    for index in catalog.policy.distinct_indexes() {
        for model in &models {
            out.push(IndexId {
                catalog: catalog.catalog,
                index: index.to_owned(),
                model: (*model).to_owned(),
            });
        }
    }
    out
}

/// Why the index `id` does not load.
fn refused(id: &IndexId, failed: Failed) -> String {
    format!(
        "the index {} of the model {} does not load: {}",
        id.index,
        id.model,
        failed.why()
    )
}

/// Remove the directory `path`. A missing one is no error.
fn remove(path: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}
