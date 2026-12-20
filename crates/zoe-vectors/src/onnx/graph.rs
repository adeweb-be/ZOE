//! The graph of a model on tract, and the graphs that the process keeps.
//!
//! One run of the graph uses the thread that calls it: tract starts no
//! thread. The process keeps one loaded graph for each path and sha256 of
//! `model.onnx`, while a provider holds it, so the stores that name the
//! same file share it.

use std::fs::File;
use std::io::{self, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use ring::digest::{Context, SHA256};
use tract_onnx::prelude::*;

/// The sha256 of a file.
pub(super) type Sha256 = [u8; 32];

/// One group of texts as tokens, row by row, each row padded to the
/// longest row.
pub(super) struct Batch {
    pub rows: usize,
    pub columns: usize,
    pub ids: Vec<i64>,
    pub mask: Vec<i64>,
    pub types: Vec<i64>,
}

/// An input of the graph.
#[derive(Clone, Copy)]
enum Input {
    Ids,
    Mask,
    Types,
}

/// A graph, loaded and optimised for any count of rows and of tokens.
pub(super) struct Graph {
    plan: Arc<TypedRunnableModel>,
    inputs: Vec<Input>,
}

/// The graphs that the providers of the process hold.
static GRAPHS: Mutex<Vec<(PathBuf, Sha256, Weak<Graph>)>> = Mutex::new(Vec::new());

/// Give the sha256 of the file `path`.
pub(super) fn sha256(path: &Path) -> io::Result<Sha256> {
    let mut reader = BufReader::with_capacity(1 << 20, File::open(path)?);
    let mut context = Context::new(&SHA256);
    let mut buffer = vec![0; 1 << 20];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        context.update(&buffer[..read]);
    }
    let mut out = [0; 32];
    out.copy_from_slice(context.finish().as_ref());
    Ok(out)
}

/// Give the graph of `path`, whose sha256 is `sha`: the graph that the
/// process holds, or a new load.
pub(super) fn shared(path: &Path, sha: Sha256) -> Result<Arc<Graph>, String> {
    let key = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let mut graphs = GRAPHS.lock().unwrap_or_else(|e| e.into_inner());
    graphs.retain(|(_, _, graph)| graph.strong_count() > 0);
    let held = graphs
        .iter()
        .find(|(p, s, _)| *p == key && *s == sha)
        .and_then(|(_, _, graph)| graph.upgrade());
    if let Some(graph) = held {
        return Ok(graph);
    }
    // The load holds the lock, so two stores do not load the same file at
    // once.
    let graph = Arc::new(Graph::load(path)?);
    graphs.push((key, sha, Arc::downgrade(&graph)));
    Ok(graph)
}

fn input_of(name: &str) -> Result<Input, String> {
    match name {
        "input_ids" => Ok(Input::Ids),
        "attention_mask" => Ok(Input::Mask),
        "token_type_ids" => Ok(Input::Types),
        other => Err(format!(
            "model.onnx: the input {other} is not input_ids, attention_mask or token_type_ids"
        )),
    }
}

impl Graph {
    /// Load `model.onnx` at `path`. The rows and the tokens of each input
    /// are free.
    fn load(path: &Path) -> Result<Self, String> {
        let e = |e: TractError| format!("model.onnx: {e}");
        let mut model = tract_onnx::onnx().model_for_path(path).map_err(e)?;
        let rows = model.sym("rows");
        let tokens = model.sym("tokens");
        let outlets = model.input_outlets().map_err(e)?.to_vec();
        let mut inputs = Vec::with_capacity(outlets.len());
        for (i, outlet) in outlets.iter().enumerate() {
            inputs.push(input_of(&model.node(outlet.node).name)?);
            let fact =
                InferenceFact::dt_shape(i64::datum_type(), tvec![rows.to_dim(), tokens.to_dim()]);
            model.set_input_fact(i, fact).map_err(e)?;
        }
        if !inputs.iter().any(|input| matches!(input, Input::Ids)) {
            return Err("model.onnx: the graph has no input input_ids".into());
        }
        let outputs = model.output_outlets().map_err(e)?.to_vec();
        let first = *outputs
            .first()
            .ok_or_else(|| "model.onnx: the graph has no output".to_owned())?;
        let hidden = outputs
            .iter()
            .find(|o| {
                model.outlet_label(**o) == Some("last_hidden_state")
                    || model.node(o.node).name == "last_hidden_state"
            })
            .copied()
            .unwrap_or(first);
        model.select_output_outlets(&[hidden]).map_err(e)?;
        let plan = model
            .into_optimized()
            .map_err(e)?
            .into_runnable()
            .map_err(e)?;
        Ok(Self { plan, inputs })
    }

    /// Run the graph on `batch`, on the calling thread. Give the vectors
    /// of the tokens, row by row and token by token, and their width.
    pub(super) fn run(&self, batch: &Batch) -> Result<(Vec<f32>, usize), String> {
        let shape = [batch.rows, batch.columns];
        let mut values = TVec::new();
        for input in &self.inputs {
            let data = match input {
                Input::Ids => &batch.ids,
                Input::Mask => &batch.mask,
                Input::Types => &batch.types,
            };
            let tensor = Tensor::from_shape(&shape, data).map_err(|e| e.to_string())?;
            values.push(tensor.into_tvalue());
        }
        let out = self.plan.run(values).map_err(|e| e.to_string())?;
        let tensor = out.first().ok_or("the graph gave no output")?;
        let &[rows, columns, width] = tensor.shape() else {
            return Err(format!("an output of shape {:?}", tensor.shape()));
        };
        if rows != batch.rows || columns != batch.columns || width == 0 {
            return Err(format!(
                "an output of shape {:?} for {} rows of {} tokens",
                tensor.shape(),
                batch.rows,
                batch.columns
            ));
        }
        let view = tensor
            .to_plain_array_view::<f32>()
            .map_err(|e| e.to_string())?;
        Ok((view.iter().copied().collect(), width))
    }
}
