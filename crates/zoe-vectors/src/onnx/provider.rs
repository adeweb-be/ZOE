//! The ONNX provider: the tokenizer and the graph of a model directory,
//! in the process.
//!
//! The directory holds `model.onnx` and `tokenizer.json`, and can hold
//! `config.json` and `1_Pooling/config.json`, as sentence-transformers
//! writes them. The provider reads only this directory and fetches
//! nothing. The open checks the files and loads nothing. The first call
//! loads the tokenizer and the graph. A call runs its groups on at most
//! `threads` threads, the calling thread included, which end with the
//! call.

use std::fs;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::Instant;

use ring::digest::{SHA256, digest};
use serde_json::Value;
use tokenizers::utils::truncation::{TruncationDirection, TruncationParams, TruncationStrategy};
use tokenizers::{Encoding, PostProcessor, Tokenizer};

use super::graph::{self, Batch, Graph};
use super::{BATCH, MAX_TOKENS, Pooling};
use crate::endpoint::PROBE;
use crate::metrics::Counters;
use crate::provider::{EmbedError, Outcome, Provider, Refusal, Role, Stop, normalise};
use crate::settings::Refused;

/// The graph of a model directory.
const MODEL: &str = "model.onnx";

/// The tokenizer of a model directory.
const TOKENIZER: &str = "tokenizer.json";

/// The settings of an ONNX provider.
#[derive(Clone, Debug)]
pub struct OnnxConfig {
    /// The model id of the policy.
    pub model: String,
    /// The model directory.
    pub dir: PathBuf,
    /// The most texts of one run of the graph, 1 or more.
    pub batch: usize,
    /// The most threads of one call, 1 or more.
    pub threads: usize,
    /// The pooling. `None` reads `1_Pooling/config.json`, else takes the
    /// mean.
    pub pooling: Option<Pooling>,
    /// The most tokens of one text. The tokenizer cuts the rest.
    pub max_tokens: usize,
    /// The text before each query.
    pub query_prefix: String,
    /// The text before each passage.
    pub passage_prefix: String,
    /// The dimension of each vector, when the operator gives it. A graph
    /// that gives another dimension is not valid.
    pub dimension: Option<usize>,
}

impl OnnxConfig {
    /// The settings of the model id `model` in `dir`, with the defaults.
    pub fn new(model: &str, dir: impl Into<PathBuf>) -> Self {
        Self {
            model: model.into(),
            dir: dir.into(),
            batch: BATCH,
            threads: super::threads(),
            pooling: None,
            max_tokens: MAX_TOKENS,
            query_prefix: String::new(),
            passage_prefix: String::new(),
            dimension: None,
        }
    }
}

/// The tokenizer and the graph, after the first call.
struct Loaded {
    tokenizer: Tokenizer,
    pad: i64,
    graph: Arc<Graph>,
}

/// The ONNX provider.
pub struct Onnx {
    config: OnnxConfig,
    pooling: Pooling,
    loaded: OnceLock<Arc<Loaded>>,
    load: Mutex<()>,
    dimension: OnceLock<usize>,
    counters: Arc<Counters>,
}

/// The vector or the refusal of each text of a group, with the place of
/// the text in the call.
type Placed = Vec<(usize, Outcome)>;

fn refusal(reason: &str) -> Refusal {
    Refusal {
        reason: reason.into(),
    }
}

impl Onnx {
    /// Check the model directory and the settings. Read `config.json` and
    /// `1_Pooling/config.json` when they exist; load nothing. A file that
    /// is missing or does not read names `embed-model-dir`.
    pub fn new(config: OnnxConfig) -> Result<Self, Refused> {
        let dir = &config.dir;
        let open = |text: String| Refused::Open(format!("embed-model-dir: {text}"));
        let meta = fs::metadata(dir).map_err(|e| open(format!("{}: {e}", dir.display())))?;
        if !meta.is_dir() {
            return Err(open(format!("{} is not a directory", dir.display())));
        }
        for name in [MODEL, TOKENIZER] {
            let path = dir.join(name);
            match fs::File::open(&path).and_then(|file| file.metadata()) {
                Ok(meta) if meta.is_file() => {}
                Ok(_) => return Err(open(format!("{} is not a file", path.display()))),
                Err(e) => return Err(open(format!("{}: {e}", path.display()))),
            }
        }
        if let Some(positions) = positions(dir)?
            && config.max_tokens > positions
        {
            return Err(Refused::Key(format!(
                "embed-max-tokens: {} is more than the {positions} positions of the model, \
                 which config.json gives",
                config.max_tokens
            )));
        }
        let pooling = match config.pooling {
            Some(pooling) => pooling,
            None => pooling_of(dir)?,
        };
        Ok(Self {
            config,
            pooling,
            loaded: OnceLock::new(),
            load: Mutex::new(()),
            dimension: OnceLock::new(),
            counters: Arc::default(),
        })
    }

    /// The line that the open logs: the provider, the model id, the
    /// threads, the texts of a run and the pooling. It holds no path.
    pub fn start_line(&self) -> String {
        format!(
            "embedding provider onnx for the model {}: {} threads, {} texts a run, pooling {}",
            self.config.model,
            self.config.threads,
            self.config.batch,
            self.pooling.name()
        )
    }

    /// The counters of the provider. It sends no byte.
    pub fn counters(&self) -> &Arc<Counters> {
        &self.counters
    }

    /// The identity of the model behind the model id (ADR 0072, section
    /// 5): the sha256 of `model.onnx` and of `tokenizer.json`, the pooling,
    /// `embed-max-tokens` and the prefix of a passage, as a compact JSON
    /// object with sorted keys. It reads both files and loads nothing.
    pub fn identity(&self) -> Result<String, String> {
        let dir = &self.config.dir;
        let sha = |name: &str| {
            graph::sha256(&dir.join(name))
                .map(|sha| hex(&sha))
                .map_err(|e| format!("{name}: {e}"))
        };
        let keys = std::collections::BTreeMap::from([
            ("max-tokens", self.config.max_tokens.to_string()),
            ("model-sha256", sha(MODEL)?),
            ("passage-prefix", self.config.passage_prefix.clone()),
            ("pooling", self.pooling.name().to_owned()),
            ("tokenizer-sha256", sha(TOKENIZER)?),
        ]);
        serde_json::to_string(&keys).map_err(|e| e.to_string())
    }

    /// Give the tokenizer and the graph. The first call loads them; a load
    /// that fails is tried again at the next call.
    fn load(&self) -> Result<Arc<Loaded>, EmbedError> {
        if let Some(loaded) = self.loaded.get() {
            return Ok(Arc::clone(loaded));
        }
        let _guard = self.load.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(loaded) = self.loaded.get() {
            return Ok(Arc::clone(loaded));
        }
        let loaded = Arc::new(self.load_now().map_err(EmbedError::Unavailable)?);
        let _ = self.loaded.set(Arc::clone(&loaded));
        Ok(loaded)
    }

    fn load_now(&self) -> Result<Loaded, String> {
        let start = Instant::now();
        let dir = &self.config.dir;
        let bytes = fs::read(dir.join(TOKENIZER)).map_err(|e| format!("{TOKENIZER}: {e}"))?;
        let tokenizer_sha = hex(digest(&SHA256, &bytes).as_ref());
        let mut tokenizer =
            Tokenizer::from_bytes(&bytes).map_err(|e| format!("{TOKENIZER}: {e}"))?;
        drop(bytes);
        let special = tokenizer
            .get_post_processor()
            .map_or(0, |post| post.added_tokens(false));
        if self.config.max_tokens <= special {
            return Err(format!(
                "embed-max-tokens: {} leaves no token beside the {special} special tokens of \
                 the tokenizer",
                self.config.max_tokens
            ));
        }
        tokenizer
            .with_truncation(Some(TruncationParams {
                direction: TruncationDirection::Right,
                max_length: self.config.max_tokens,
                strategy: TruncationStrategy::LongestFirst,
                stride: 0,
            }))
            .map_err(|e| format!("{TOKENIZER}: {e}"))?;
        // The provider pads each group itself.
        tokenizer.with_padding(None);
        let pad = ["<pad>", "[PAD]"]
            .iter()
            .find_map(|token| tokenizer.token_to_id(token))
            .unwrap_or(0);
        let path = dir.join(MODEL);
        let model_sha = graph::sha256(&path).map_err(|e| format!("{MODEL}: {e}"))?;
        let graph = graph::shared(&path, model_sha)?;
        tracing::info!(
            model = %self.config.model,
            "embedding model {} loaded in {} ms: {MODEL} sha256 {}, {TOKENIZER} sha256 {}",
            self.config.model,
            start.elapsed().as_millis(),
            hex(&model_sha),
            tokenizer_sha
        );
        Ok(Loaded {
            tokenizer,
            pad: i64::from(pad),
            graph,
        })
    }

    /// The outcome of each text of `texts`, each with `prefix` before it.
    fn outcomes(
        &self,
        loaded: &Loaded,
        prefix: &str,
        texts: &[&str],
        stop: &Stop,
    ) -> Result<Vec<Outcome>, EmbedError> {
        let mut outcomes: Vec<Option<Outcome>> = vec![None; texts.len()];
        let mut encoded = Vec::with_capacity(texts.len());
        for (i, text) in texts.iter().enumerate() {
            match loaded.tokenizer.encode(format!("{prefix}{text}"), true) {
                Ok(encoding) if encoding.get_ids().is_empty() => {
                    outcomes[i] = Some(Err(refusal("the text gives no token")));
                }
                Ok(encoding) => encoded.push((i, encoding)),
                // The error of the tokenizer can quote the text.
                Err(_) => outcomes[i] = Some(Err(refusal("the tokenizer does not take the text"))),
            }
        }
        // Texts of near counts of tokens share a group, so a group pads
        // little.
        encoded.sort_by_key(|(_, encoding)| encoding.get_ids().len());
        let groups: Vec<&[(usize, Encoding)]> = encoded.chunks(self.config.batch.max(1)).collect();
        for (i, outcome) in self.run_groups(loaded, &groups, stop)? {
            outcomes[i] = Some(outcome);
        }
        Ok(outcomes
            .into_iter()
            .map(|outcome| outcome.expect("each text has an outcome"))
            .collect())
    }

    /// Run `groups` on at most `threads` threads, the calling thread
    /// included. Each thread takes the next group until none is left. No
    /// thread outlives the call.
    fn run_groups(
        &self,
        loaded: &Loaded,
        groups: &[&[(usize, Encoding)]],
        stop: &Stop,
    ) -> Result<Placed, EmbedError> {
        let next = AtomicUsize::new(0);
        let stopped = AtomicBool::new(false);
        let placed = Mutex::new(Vec::new());
        let work = || {
            let mut mine = Vec::new();
            while let Some(group) = groups.get(next.fetch_add(1, Ordering::Relaxed)) {
                if stop.is_stopped() {
                    stopped.store(true, Ordering::Relaxed);
                    break;
                }
                mine.extend(self.group(loaded, group));
            }
            placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(mine);
        };
        let helpers = self.config.threads.min(groups.len()).saturating_sub(1);
        thread::scope(|scope| {
            for _ in 0..helpers {
                // A thread that does not start leaves its groups to the
                // others.
                let _ = thread::Builder::new()
                    .name("zoe-onnx".into())
                    .spawn_scoped(scope, work);
            }
            work();
        });
        if stopped.into_inner() {
            return Err(EmbedError::Stopped);
        }
        Ok(placed.into_inner().unwrap_or_else(|e| e.into_inner()))
    }

    /// Run one group. When the run of a group of several texts fails, run
    /// each text alone, so the refusal falls on the text.
    fn group(&self, loaded: &Loaded, group: &[(usize, Encoding)]) -> Placed {
        match self.run(loaded, group) {
            Ok(placed) => placed,
            Err(_) if group.len() > 1 => group
                .iter()
                .flat_map(|one| self.group(loaded, std::slice::from_ref(one)))
                .collect(),
            Err(reason) => group
                .iter()
                .map(|(i, _)| {
                    (
                        *i,
                        Err(Refusal {
                            reason: reason.clone(),
                        }),
                    )
                })
                .collect(),
        }
    }

    /// Run the graph on one group, then pool and normalise the vector of
    /// each text.
    fn run(&self, loaded: &Loaded, group: &[(usize, Encoding)]) -> Result<Placed, String> {
        let rows = group.len();
        let columns = group
            .iter()
            .map(|(_, encoding)| encoding.get_ids().len())
            .max()
            .unwrap_or(1);
        let cells = rows * columns;
        let mut batch = Batch {
            rows,
            columns,
            ids: vec![loaded.pad; cells],
            mask: vec![0; cells],
            types: vec![0; cells],
        };
        for (row, (_, encoding)) in group.iter().enumerate() {
            let tokens = encoding
                .get_ids()
                .iter()
                .zip(encoding.get_attention_mask())
                .zip(encoding.get_type_ids());
            for (column, ((&id, &mask), &kind)) in tokens.enumerate() {
                let cell = row * columns + column;
                batch.ids[cell] = i64::from(id);
                batch.mask[cell] = i64::from(mask);
                batch.types[cell] = i64::from(kind);
            }
        }
        // A token id out of the range of the graph can panic in tract. The
        // panic fails the run, not the process.
        let (hidden, width) = panic::catch_unwind(AssertUnwindSafe(|| loaded.graph.run(&batch)))
            .map_err(|_| "the run of the graph panicked".to_owned())?
            .map_err(|_| "the run of the graph failed".to_owned())?;
        if let Some(dimension) = self.dimension()
            && dimension != width
        {
            return Err(format!("a vector of {width} components, not {dimension}"));
        }
        let mut placed = Vec::with_capacity(rows);
        for (row, (i, _)) in group.iter().enumerate() {
            let tokens = &hidden[row * columns * width..][..columns * width];
            let mut vector = match self.pooling {
                Pooling::Cls => tokens[..width].to_vec(),
                Pooling::Mean => {
                    let mask = &batch.mask[row * columns..][..columns];
                    mean(tokens, mask, width)
                }
            };
            let outcome = normalise(&mut vector)
                .map(|()| vector)
                .map_err(|reason| Refusal { reason });
            placed.push((*i, outcome));
        }
        let _ = self.dimension.set(width);
        Ok(placed)
    }

    /// Embed the probe text. A vector lets the refusals of the call stand.
    fn probe(&self, loaded: &Loaded, prefix: &str, stop: &Stop) -> Result<(), EmbedError> {
        match self.outcomes(loaded, prefix, &[PROBE], stop)?.pop() {
            Some(Ok(_)) => Ok(()),
            Some(Err(refused)) => Err(EmbedError::Invalid(format!(
                "every text and the probe refused: {}",
                refused.reason
            ))),
            None => Err(EmbedError::Invalid("the probe got no outcome".into())),
        }
    }

    fn embed_all(
        &self,
        role: Role,
        texts: &[&str],
        stop: &Stop,
    ) -> Result<Vec<Outcome>, EmbedError> {
        if stop.is_stopped() {
            return Err(EmbedError::Stopped);
        }
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let loaded = self.load()?;
        let prefix = match role {
            Role::Query => &self.config.query_prefix,
            Role::Passage => &self.config.passage_prefix,
        };
        let outcomes = self.outcomes(&loaded, prefix, texts, stop)?;
        if outcomes.iter().all(Result::is_err) {
            self.probe(&loaded, prefix, stop)?;
        }
        Ok(outcomes)
    }
}

impl Provider for Onnx {
    fn model(&self) -> &str {
        &self.config.model
    }

    fn dimension(&self) -> Option<usize> {
        self.config
            .dimension
            .or_else(|| self.dimension.get().copied())
    }

    fn max_batch(&self) -> usize {
        self.config.batch * self.config.threads
    }

    fn embed(&self, role: Role, texts: &[&str], stop: &Stop) -> Result<Vec<Outcome>, EmbedError> {
        let start = Instant::now();
        let outcomes = self.embed_all(role, texts, stop);
        self.counters.observe(role, start.elapsed());
        outcomes
    }
}

/// The mean of the vectors of the tokens that `mask` keeps.
fn mean(tokens: &[f32], mask: &[i64], width: usize) -> Vec<f32> {
    let mut sum = vec![0f64; width];
    let mut kept = 0usize;
    for (token, _) in tokens
        .chunks_exact(width)
        .zip(mask)
        .filter(|(_, mask)| **mask != 0)
    {
        kept += 1;
        sum.iter_mut()
            .zip(token)
            .for_each(|(s, t)| *s += f64::from(*t));
    }
    let kept = kept.max(1) as f64;
    sum.into_iter().map(|s| (s / kept) as f32).collect()
}

/// The positions of the model that `config.json` gives, when it exists: its
/// `max_position_embeddings`, less 2 for a model of the RoBERTa kind, XLM-R
/// included, whose positions start after the padding.
fn positions(dir: &Path) -> Result<Option<usize>, Refused> {
    let Some(value) = json_of(&dir.join("config.json"))? else {
        return Ok(None);
    };
    let Some(max) = value.get("max_position_embeddings").and_then(Value::as_u64) else {
        return Ok(None);
    };
    let max = usize::try_from(max).unwrap_or(usize::MAX);
    let roberta = value
        .get("model_type")
        .and_then(Value::as_str)
        .is_some_and(|kind| kind.contains("roberta"));
    Ok(Some(if roberta { max.saturating_sub(2) } else { max }))
}

/// The pooling that `1_Pooling/config.json` gives, or the mean without the
/// file.
fn pooling_of(dir: &Path) -> Result<Pooling, Refused> {
    let Some(value) = json_of(&dir.join("1_Pooling").join("config.json"))? else {
        return Ok(Pooling::Mean);
    };
    let flag = |key: &str| value.get(key).and_then(Value::as_bool).unwrap_or(false);
    match (
        flag("pooling_mode_cls_token"),
        flag("pooling_mode_mean_tokens"),
    ) {
        (true, false) => Ok(Pooling::Cls),
        (false, true) => Ok(Pooling::Mean),
        _ => Err(Refused::Key(
            "embed-pooling: 1_Pooling/config.json gives neither cls nor mean alone; give \
             embed-pooling cls or mean"
                .into(),
        )),
    }
}

/// The JSON of the file `path`, or `None` when it does not exist.
fn json_of(path: &Path) -> Result<Option<Value>, Refused> {
    let open = |e: &dyn std::fmt::Display| {
        Refused::Open(format!("embed-model-dir: {}: {e}", path.display()))
    };
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(open(&e)),
    };
    serde_json::from_str(&text).map(Some).map_err(|e| open(&e))
}

/// The bytes of `bytes` in lower case hexadecimal.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_mean_keeps_the_tokens_of_the_mask() {
        let tokens = [1.0, 2.0, 3.0, 4.0, 100.0, 100.0];
        assert_eq!(mean(&tokens, &[1, 1, 0], 2), vec![2.0, 3.0]);
        assert_eq!(mean(&tokens, &[0, 0, 0], 2), vec![0.0, 0.0]);
    }

    #[test]
    fn the_positions_of_a_roberta_model_leave_out_the_padding() {
        let dir = std::env::temp_dir().join(format!("zoe-onnx-positions-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        assert_eq!(positions(&dir), Ok(None));
        let config = dir.join("config.json");
        fs::write(
            &config,
            r#"{"model_type": "xlm-roberta", "max_position_embeddings": 514}"#,
        )
        .unwrap();
        assert_eq!(positions(&dir), Ok(Some(512)));
        fs::write(
            &config,
            r#"{"model_type": "bert", "max_position_embeddings": 512}"#,
        )
        .unwrap();
        assert_eq!(positions(&dir), Ok(Some(512)));
        fs::write(&config, "{").unwrap();
        assert!(
            matches!(positions(&dir), Err(Refused::Open(text)) if text.starts_with("embed-model-dir"))
        );
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_identity_holds_the_sha256_of_the_files_and_the_keys_that_change_a_vector() {
        let dir = std::env::temp_dir().join(format!("zoe-onnx-identity-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(MODEL), b"graph").unwrap();
        fs::write(dir.join(TOKENIZER), b"{}").unwrap();
        let identity = |change: &dyn Fn(&mut OnnxConfig)| {
            let mut config = OnnxConfig::new("m", &dir);
            config.pooling = Some(Pooling::Mean);
            change(&mut config);
            Onnx::new(config).unwrap().identity().unwrap()
        };
        let plain = identity(&|_| {});
        assert!(plain.contains(&hex(&graph::sha256(&dir.join(MODEL)).unwrap())));
        assert_eq!(plain, identity(&|c| c.query_prefix = "query: ".into()));
        assert_eq!(plain, identity(&|c| c.threads = 1));
        assert_ne!(plain, identity(&|c| c.passage_prefix = "passage: ".into()));
        assert_ne!(plain, identity(&|c| c.pooling = Some(Pooling::Cls)));
        assert_ne!(plain, identity(&|c| c.max_tokens = 128));
        fs::write(dir.join(TOKENIZER), b"{ }").unwrap();
        assert_ne!(plain, identity(&|_| {}));
        fs::remove_dir_all(&dir).unwrap();
    }
}
