//! Handles Cursor 3.35+ `local_loop` inference via `aiserver.v1.InferenceService/RunInference`.
pub mod codec;
mod metadata;
mod service;
pub mod translate;

pub use codec::{is_run_inference_path, RUN_INFERENCE_PATH};
pub use service::{BidiAppendRoute, OfficialSseTrace, RunInferenceService, SseRoute};
