//! What a client of rmcp needs: a runtime, and the arguments of a call.

// Each test binary uses a part of the helpers.
#![allow(dead_code)]

use rmcp::model::JsonObject;
use serde_json::Value;
use tokio::runtime::Runtime;

/// Return a runtime for the client of rmcp. Its threads run the session
/// while the test waits for other things.
pub fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// Return `value`, a JSON object, as the arguments of a call.
pub fn object(value: Value) -> JsonObject {
    match value {
        Value::Object(map) => map,
        other => panic!("not an object: {other}"),
    }
}
