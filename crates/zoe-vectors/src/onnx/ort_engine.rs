//! The graph on ONNX Runtime, a C++ library, with a thread pool of its own.

use std::path::Path;
use std::sync::Mutex;

use ort::session::Session;
use ort::session::builder::{AutoDevicePolicy, GraphOptimizationLevel};
use ort::value::Tensor;

use super::{Batch, Engine};

pub(crate) struct OrtEngine {
    session: Mutex<Session>,
    inputs: Vec<String>,
    output: String,
}

impl OrtEngine {
    pub(crate) fn load(path: &Path, threads: usize) -> Result<Self, String> {
        let e = |e: ort::Error| format!("model.onnx: {e}");
        let environment = ort::init().build().map_err(e)?;
        // The pool of the session starts here, at the first call, with a
        // bounded size.
        let session = Session::builder(&environment)
            .map_err(e)?
            // The CPU only. On macOS the default policy adds CoreML.
            .with_auto_device(AutoDevicePolicy::PreferCPU)
            .map_err(|x| format!("model.onnx: {x}"))?
            .with_optimization_level(GraphOptimizationLevel::Level3)
            .map_err(|x| format!("model.onnx: {x}"))?
            .with_intra_threads(threads)
            .map_err(|x| format!("model.onnx: {x}"))?
            .with_inter_threads(1)
            .map_err(|x| format!("model.onnx: {x}"))?
            .commit_from_file(path)
            .map_err(e)?;
        let inputs: Vec<String> = session
            .inputs()
            .iter()
            .map(|i| i.name().to_string())
            .collect();
        for name in &inputs {
            if !matches!(
                name.as_str(),
                "input_ids" | "attention_mask" | "token_type_ids"
            ) {
                return Err(format!(
                    "model.onnx: an input {name} that the provider does not give"
                ));
            }
        }
        let outputs: Vec<String> = session
            .outputs()
            .iter()
            .map(|o| o.name().to_string())
            .collect();
        let output = outputs
            .iter()
            .find(|n| *n == "last_hidden_state")
            .unwrap_or(&outputs[0])
            .clone();
        Ok(Self {
            session: Mutex::new(session),
            inputs,
            output,
        })
    }
}

impl Engine for OrtEngine {
    fn run(&self, batch: &Batch) -> Result<(Vec<f32>, usize), String> {
        let shape = [batch.rows as i64, batch.columns as i64];
        let mut values = Vec::new();
        for name in &self.inputs {
            let data = match name.as_str() {
                "input_ids" => &batch.ids,
                "attention_mask" => &batch.mask,
                _ => &batch.types,
            };
            let tensor = Tensor::from_array((shape, data.clone())).map_err(|e| e.to_string())?;
            values.push((name.clone(), ort::session::SessionInputValue::from(tensor)));
        }
        let mut session = self.session.lock().unwrap_or_else(|e| e.into_inner());
        let out = session.run(values).map_err(|e| e.to_string())?;
        let (shape, data) = out[self.output.as_str()]
            .try_extract_tensor::<f32>()
            .map_err(|e| e.to_string())?;
        let width = *shape.last().ok_or("an output of rank 0")? as usize;
        Ok((data.to_vec(), width))
    }

    fn parallel_batches(&self) -> bool {
        false
    }
}
