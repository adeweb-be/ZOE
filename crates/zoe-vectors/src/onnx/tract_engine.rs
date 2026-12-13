//! The graph on tract, a runtime in Rust. One run uses one thread.

use std::path::Path;
use std::sync::Arc;

use tract_onnx::prelude::*;

use super::{Batch, Engine};

#[derive(Clone, Copy)]
enum Input {
    Ids,
    Mask,
    Types,
}

pub(crate) struct TractEngine {
    plan: Arc<TypedRunnableModel>,
    inputs: Vec<Input>,
}

fn input_of(name: &str) -> Result<Input, String> {
    match name {
        "input_ids" => Ok(Input::Ids),
        "attention_mask" => Ok(Input::Mask),
        "token_type_ids" => Ok(Input::Types),
        other => Err(format!(
            "model.onnx: an input {other} that the provider does not give"
        )),
    }
}

impl TractEngine {
    pub(crate) fn load(path: &Path) -> Result<Self, String> {
        let e = |e: TractError| format!("model.onnx: {e}");
        let mut model = tract_onnx::onnx().model_for_path(path).map_err(e)?;
        let b = model.sym("B");
        let s = model.sym("S");
        let outlets = model.input_outlets().map_err(e)?.to_vec();
        let mut inputs = Vec::new();
        for (i, outlet) in outlets.iter().enumerate() {
            inputs.push(input_of(&model.node(outlet.node).name)?);
            model
                .set_input_fact(
                    i,
                    InferenceFact::dt_shape(i64::datum_type(), tvec![b.to_dim(), s.to_dim()]),
                )
                .map_err(e)?;
        }
        let outputs = model.output_outlets().map_err(e)?.to_vec();
        let hidden = outputs
            .iter()
            .find(|o| {
                model.outlet_label(**o) == Some("last_hidden_state")
                    || model.node(o.node).name == "last_hidden_state"
            })
            .copied()
            .unwrap_or(outputs[0]);
        model.select_output_outlets(&[hidden]).map_err(e)?;
        let plan = model
            .into_optimized()
            .map_err(e)?
            .into_runnable()
            .map_err(e)?;
        Ok(Self { plan, inputs })
    }
}

impl Engine for TractEngine {
    fn run(&self, batch: &Batch) -> Result<(Vec<f32>, usize), String> {
        let shape = [batch.rows, batch.columns];
        let mut values = TVec::new();
        for input in &self.inputs {
            let data = match input {
                Input::Ids => &batch.ids,
                Input::Mask => &batch.mask,
                Input::Types => &batch.types,
            };
            values.push(
                Tensor::from_shape(&shape, data)
                    .map_err(|e| e.to_string())?
                    .into_tvalue(),
            );
        }
        let out = self.plan.run(values).map_err(|e| e.to_string())?;
        let tensor = &out[0];
        let width = *tensor.shape().last().ok_or("an output of rank 0")?;
        let view = tensor
            .to_plain_array_view::<f32>()
            .map_err(|e| e.to_string())?;
        Ok((view.iter().copied().collect(), width))
    }

    fn parallel_batches(&self) -> bool {
        true
    }
}
