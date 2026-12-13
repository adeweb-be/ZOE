//! The graph on rten, a runtime in Rust with a thread pool of its own.

use std::path::Path;
use std::sync::Arc;

use rten::{Model, NodeId, RunOptions, ThreadPool, Value};
use rten_tensor::prelude::*;
use rten_tensor::{NdTensor, Tensor};

use super::{Batch, Engine};

#[derive(Clone, Copy)]
enum Input {
    Ids,
    Mask,
    Types,
}

pub(crate) struct RtenEngine {
    model: Model,
    inputs: Vec<(NodeId, Input)>,
    output: NodeId,
    pool: Arc<ThreadPool>,
}

impl RtenEngine {
    pub(crate) fn load(path: &Path, threads: usize) -> Result<Self, String> {
        let model = Model::load_file(path).map_err(|e| format!("model.onnx: {e}"))?;
        let mut inputs = Vec::new();
        for &id in model.input_ids() {
            let name = model.node_info(id).and_then(|n| n.name()).unwrap_or("");
            let input = match name {
                "input_ids" => Input::Ids,
                "attention_mask" => Input::Mask,
                "token_type_ids" => Input::Types,
                other => {
                    return Err(format!(
                        "model.onnx: an input {other} that the provider does not give"
                    ));
                }
            };
            inputs.push((id, input));
        }
        let outputs = model.output_ids();
        let output = outputs
            .iter()
            .copied()
            .find(|&id| model.node_info(id).and_then(|n| n.name()) == Some("last_hidden_state"))
            .unwrap_or(outputs[0]);
        // The pool starts here, at the first call, with a bounded size.
        let pool = Arc::new(ThreadPool::with_num_threads(threads));
        Ok(Self {
            model,
            inputs,
            output,
            pool,
        })
    }
}

impl Engine for RtenEngine {
    fn run(&self, batch: &Batch) -> Result<(Vec<f32>, usize), String> {
        let shape = [batch.rows, batch.columns];
        let values = self
            .inputs
            .iter()
            .map(|&(id, input)| {
                let data = match input {
                    Input::Ids => &batch.ids,
                    Input::Mask => &batch.mask,
                    Input::Types => &batch.types,
                };
                let data: Vec<i32> = data.iter().map(|&v| v as i32).collect();
                (id, NdTensor::from_data(shape, data).into())
            })
            .collect();
        let options = RunOptions::default().with_thread_pool(Some(self.pool.clone()));
        let mut out = self
            .model
            .run(values, &[self.output], Some(options))
            .map_err(|e| e.to_string())?;
        let value: Value = out.remove(0);
        let tensor: Tensor<f32> = value.try_into().map_err(|e| format!("{e:?}"))?;
        let width = *tensor.shape().last().ok_or("an output of rank 0")?;
        Ok((tensor.to_vec(), width))
    }

    fn parallel_batches(&self) -> bool {
        false
    }
}
