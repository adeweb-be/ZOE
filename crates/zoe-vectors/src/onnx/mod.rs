//! The local ONNX provider: a model directory, a tokenizer, a runtime in
//! the process.
//!
//! The directory holds `model.onnx` and `tokenizer.json`, and can hold
//! `1_Pooling/config.json` as sentence-transformers writes it. The
//! provider fetches nothing. It loads the model at the first call, so an
//! import and a start load nothing and start no thread.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

use tokenizers::Tokenizer;
use tokenizers::utils::truncation::{TruncationDirection, TruncationParams, TruncationStrategy};

use crate::provider::{EmbedError, Outcome, Provider, Role, check, normalise};

/// The vectors of one group, each with the position of its text in the call.
type Placed = Vec<(usize, Vec<f32>)>;

#[cfg(feature = "onnx-ort")]
mod ort_engine;
#[cfg(feature = "onnx-rten")]
mod rten_engine;
#[cfg(feature = "onnx-tract")]
mod tract_engine;

/// How the vectors of the tokens become one vector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pooling {
    /// The mean of the vectors of the tokens that the mask keeps.
    Mean,
    /// The vector of the first token.
    Cls,
}

/// The runtime that runs the graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Runtime {
    /// tract, in Rust.
    Tract,
    /// rten, in Rust.
    Rten,
    /// ONNX Runtime, a C++ library.
    Ort,
}

/// The settings of the provider.
#[derive(Clone, Debug)]
pub struct OnnxConfig {
    /// The model id of the policy.
    pub model: String,
    /// The model directory.
    pub dir: PathBuf,
    /// The runtime.
    pub runtime: Runtime,
    /// The most threads of the provider.
    pub threads: usize,
    /// The most texts of one run of the graph.
    pub batch: usize,
    /// The pooling. `None` reads `1_Pooling/config.json`, else takes the
    /// mean.
    pub pooling: Option<Pooling>,
    /// The text before each query.
    pub query_prefix: String,
    /// The text before each passage.
    pub passage_prefix: String,
    /// The most tokens of one text. The tokenizer cuts the rest.
    pub max_tokens: usize,
}

impl OnnxConfig {
    /// The defaults for the model id `model` in `dir`.
    pub fn new(model: &str, dir: impl Into<PathBuf>, runtime: Runtime) -> Self {
        Self {
            model: model.into(),
            dir: dir.into(),
            runtime,
            threads: 4,
            batch: 8,
            pooling: None,
            query_prefix: String::new(),
            passage_prefix: String::new(),
            max_tokens: 512,
        }
    }
}

/// One batch of tokens, row by row, padded to the longest row.
pub(crate) struct Batch {
    pub rows: usize,
    pub columns: usize,
    pub ids: Vec<i64>,
    pub mask: Vec<i64>,
    pub types: Vec<i64>,
}

/// A runtime with the graph loaded.
pub(crate) trait Engine: Send + Sync {
    /// Run the graph. Return the vectors of the tokens, `[rows, columns,
    /// width]`, and the width.
    fn run(&self, batch: &Batch) -> Result<(Vec<f32>, usize), String>;

    /// Tell if the provider runs several batches at once on its threads.
    /// A runtime with threads of its own runs one batch at a time.
    fn parallel_batches(&self) -> bool;
}

struct Loaded {
    tokenizer: Tokenizer,
    pad: u32,
    pooling: Pooling,
    engine: Box<dyn Engine>,
}

/// The ONNX provider.
pub struct Onnx {
    config: OnnxConfig,
    loaded: OnceLock<Result<Loaded, String>>,
    load: Mutex<()>,
    dimension: OnceLock<usize>,
    runs: AtomicUsize,
}

impl Onnx {
    /// Check the settings and the files. It loads nothing.
    pub fn new(config: OnnxConfig) -> Result<Self, String> {
        for name in ["model.onnx", "tokenizer.json"] {
            let path = config.dir.join(name);
            if !path.is_file() {
                return Err(format!("embed-onnx-dir: no file {}", path.display()));
            }
        }
        if config.threads == 0 || config.batch == 0 || config.max_tokens == 0 {
            return Err("embed-threads, embed-batch and embed-max-tokens need 1 or more".into());
        }
        Ok(Self {
            config,
            loaded: OnceLock::new(),
            load: Mutex::new(()),
            dimension: OnceLock::new(),
            runs: AtomicUsize::new(0),
        })
    }

    /// The runs of the graph so far.
    pub fn runs(&self) -> usize {
        self.runs.load(Ordering::Relaxed)
    }

    /// Load the tokenizer and the graph, once.
    pub fn load(&self) -> Result<(), EmbedError> {
        let _guard = self.load.lock().unwrap_or_else(|e| e.into_inner());
        self.loaded
            .get_or_init(|| self.load_now())
            .as_ref()
            .map(|_| ())
            .map_err(|e| EmbedError::Unavailable(e.clone()))
    }

    fn load_now(&self) -> Result<Loaded, String> {
        let dir = &self.config.dir;
        let mut tokenizer = Tokenizer::from_file(dir.join("tokenizer.json"))
            .map_err(|e| format!("tokenizer.json: {e}"))?;
        tokenizer
            .with_truncation(Some(TruncationParams {
                direction: TruncationDirection::Right,
                max_length: self.config.max_tokens,
                strategy: TruncationStrategy::LongestFirst,
                stride: 0,
            }))
            .map_err(|e| format!("tokenizer.json: {e}"))?;
        tokenizer.with_padding(None);
        let pad = ["<pad>", "[PAD]"]
            .iter()
            .find_map(|t| tokenizer.token_to_id(t))
            .unwrap_or(0);
        let pooling = match self.config.pooling {
            Some(pooling) => pooling,
            None => read_pooling(dir)?,
        };
        let path = dir.join("model.onnx");
        let engine: Box<dyn Engine> = match self.config.runtime {
            #[cfg(feature = "onnx-tract")]
            Runtime::Tract => Box::new(tract_engine::TractEngine::load(&path)?),
            #[cfg(feature = "onnx-rten")]
            Runtime::Rten => Box::new(rten_engine::RtenEngine::load(&path, self.config.threads)?),
            #[cfg(feature = "onnx-ort")]
            Runtime::Ort => Box::new(ort_engine::OrtEngine::load(&path, self.config.threads)?),
            #[allow(unreachable_patterns)]
            other => return Err(format!("the runtime {other:?} is not in this build")),
        };
        Ok(Loaded {
            tokenizer,
            pad,
            pooling,
            engine,
        })
    }

    fn embed_loaded(
        &self,
        loaded: &Loaded,
        role: Role,
        texts: &[&str],
    ) -> Result<Vec<Outcome>, EmbedError> {
        let prefix = match role {
            Role::Query => &self.config.query_prefix,
            Role::Passage => &self.config.passage_prefix,
        };
        let mut encoded = Vec::with_capacity(texts.len());
        for text in texts {
            let input = format!("{prefix}{text}");
            let encoding = loaded
                .tokenizer
                .encode(input, true)
                .map_err(|e| EmbedError::Invalid(format!("tokenizer: {e}")))?;
            encoded.push(encoding);
        }
        // Sort by length, so a batch pads little.
        let mut order: Vec<usize> = (0..texts.len()).collect();
        order.sort_by_key(|&i| encoded[i].get_ids().len());
        let groups: Vec<&[usize]> = order.chunks(self.config.batch).collect();
        let mut vectors: Vec<Option<Vec<f32>>> = vec![None; texts.len()];
        let run = |group: &[usize]| -> Result<Vec<(usize, Vec<f32>)>, EmbedError> {
            let columns = group
                .iter()
                .map(|&i| encoded[i].get_ids().len())
                .max()
                .unwrap_or(1);
            let rows = group.len();
            let mut batch = Batch {
                rows,
                columns,
                ids: vec![loaded.pad as i64; rows * columns],
                mask: vec![0; rows * columns],
                types: vec![0; rows * columns],
            };
            for (row, &i) in group.iter().enumerate() {
                let e = &encoded[i];
                for (column, ((&id, &mask), &kind)) in e
                    .get_ids()
                    .iter()
                    .zip(e.get_attention_mask())
                    .zip(e.get_type_ids())
                    .enumerate()
                {
                    batch.ids[row * columns + column] = id as i64;
                    batch.mask[row * columns + column] = mask as i64;
                    batch.types[row * columns + column] = kind as i64;
                }
            }
            self.runs.fetch_add(1, Ordering::Relaxed);
            let (hidden, width) = loaded.engine.run(&batch).map_err(EmbedError::Unavailable)?;
            if hidden.len() != rows * columns * width {
                return Err(EmbedError::Invalid(format!(
                    "the graph gave {} values, not {rows} x {columns} x {width}",
                    hidden.len()
                )));
            }
            let mut out = Vec::with_capacity(rows);
            for (row, &i) in group.iter().enumerate() {
                let mut vector = vec![0f32; width];
                match loaded.pooling {
                    Pooling::Cls => {
                        vector.copy_from_slice(&hidden[row * columns * width..][..width])
                    }
                    Pooling::Mean => {
                        let mut kept = 0f32;
                        for column in 0..columns {
                            if batch.mask[row * columns + column] == 0 {
                                continue;
                            }
                            kept += 1.0;
                            let token = &hidden[(row * columns + column) * width..][..width];
                            vector.iter_mut().zip(token).for_each(|(v, t)| *v += t);
                        }
                        vector.iter_mut().for_each(|v| *v /= kept.max(1.0));
                    }
                }
                normalise(&mut vector).map_err(EmbedError::Invalid)?;
                out.push((i, vector));
            }
            Ok(out)
        };
        if loaded.engine.parallel_batches() && self.config.threads > 1 && groups.len() > 1 {
            // A bounded set of threads for this call: each takes the next
            // group until none is left. No thread outlives the call.
            let next = AtomicUsize::new(0);
            let results: Mutex<Vec<Result<Placed, EmbedError>>> = Mutex::new(Vec::new());
            std::thread::scope(|scope| {
                for _ in 0..self.config.threads.min(groups.len()) {
                    scope.spawn(|| {
                        loop {
                            let index = next.fetch_add(1, Ordering::Relaxed);
                            let Some(group) = groups.get(index) else {
                                break;
                            };
                            let result = run(group);
                            results
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push(result);
                        }
                    });
                }
            });
            for result in results.into_inner().unwrap_or_else(|e| e.into_inner()) {
                for (i, vector) in result? {
                    vectors[i] = Some(vector);
                }
            }
        } else {
            for group in &groups {
                for (i, vector) in run(group)? {
                    vectors[i] = Some(vector);
                }
            }
        }
        let out: Vec<Outcome> = vectors
            .into_iter()
            .map(|v| Ok(v.expect("each text is in one group")))
            .collect();
        Ok(out)
    }
}

fn read_pooling(dir: &std::path::Path) -> Result<Pooling, String> {
    let path = dir.join("1_Pooling").join("config.json");
    let Ok(text) = fs::read_to_string(&path) else {
        return Ok(Pooling::Mean);
    };
    let value: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
    let flag = |key: &str| value.get(key).and_then(|v| v.as_bool()).unwrap_or(false);
    match (
        flag("pooling_mode_cls_token"),
        flag("pooling_mode_mean_tokens"),
    ) {
        (true, false) => Ok(Pooling::Cls),
        (false, true) => Ok(Pooling::Mean),
        _ => Err(format!(
            "{}: one pooling of cls and mean, or the key embed-pooling",
            path.display()
        )),
    }
}

impl Provider for Onnx {
    fn model(&self) -> &str {
        &self.config.model
    }

    fn dimension(&self) -> Option<usize> {
        self.dimension.get().copied()
    }

    fn max_batch(&self) -> usize {
        self.config.batch * self.config.threads
    }

    fn embed(&self, role: Role, texts: &[&str]) -> Result<Vec<Outcome>, EmbedError> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        self.load()?;
        let loaded = match self.loaded.get() {
            Some(Ok(loaded)) => loaded,
            _ => return Err(EmbedError::Unavailable("the model did not load".into())),
        };
        let out = self.embed_loaded(loaded, role, texts)?;
        if let Some(Ok(vector)) = out.first() {
            let dimension = *self.dimension.get_or_init(|| vector.len());
            check(&out, texts.len(), dimension)?;
        }
        Ok(out)
    }
}
