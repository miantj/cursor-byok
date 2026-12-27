//! Wire codec for Cursor's `aiserver.v1.InferenceService/RunInference` Connect bidi RPC.
//! Field numbers match `protocols/cursor/inference_v1.proto` (extracted from Cursor 3.35.11).
use std::{collections::BTreeMap, io::Read};

use bytes::{Bytes, BytesMut};
use flate2::read::GzDecoder;
use prost::{Message, Oneof};
use prost_types::{
    value::Kind as ProtoKind, ListValue, Struct as ProtoStruct, Value as ProtoValue,
};
use serde_json::{Map as JsonMap, Value as JsonValue};

use crate::{Error, Result};

pub use crate::cursor::protocol::connect::{
    encode_end_stream, encode_message as encode_connect_frame,
    encode_raw_frame as encode_raw_connect_frame, END_STREAM_FLAG,
};

pub const RUN_INFERENCE_PATH: &str = "/aiserver.v1.InferenceService/RunInference";
pub const INVOCATION_PURPOSE_CONTEXT_SUMMARIZATION: i32 = 1;
pub const CURSOR_ERROR_DETAILS_TYPE_NAME: &str = "aiserver.v1.ErrorDetails";
pub const CURSOR_ERROR_CUSTOM_MESSAGE: i32 = 29;
const COMPRESSED_FLAG: u8 = 0x01;

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum InferenceMessageRole {
    Unspecified = 0,
    User = 1,
    Assistant = 2,
    Tool = 3,
    System = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum InferenceStreamErrorType {
    Unspecified = 0,
    Unknown = 1,
    InputTokenLimit = 2,
    OutputTokenLimit = 3,
    RateLimit = 4,
    Authentication = 5,
    Permission = 6,
    Overloaded = 7,
    ContentFilter = 8,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceClientMessage {
    #[prost(
        oneof = "run_inference_client_message::Message",
        tags = "1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12"
    )]
    pub message: Option<run_inference_client_message::Message>,
    #[prost(uint64, tag = "100")]
    pub append_seq: u64,
}

pub mod run_inference_client_message {
    use super::*;

    #[derive(Clone, PartialEq, Oneof)]
    pub enum Message {
        #[prost(message, tag = "1")]
        RunRequest(RunInferenceRunRequest),
        #[prost(message, tag = "2")]
        InvokeModel(RunInferenceInvokeModel),
        #[prost(message, tag = "3")]
        CancelInvocation(RunInferenceCancelInvocation),
        #[prost(message, tag = "4")]
        FinishRun(RunInferenceFinishRun),
        #[prost(message, tag = "5")]
        ClientHeartbeat(RunInferenceClientHeartbeat),
        #[prost(message, tag = "6")]
        AgentEvent(RunInferenceAgentEvent),
        #[prost(message, tag = "7")]
        RunRequestLog(RunInferenceRunRequestLog),
        #[prost(message, tag = "9")]
        ResolveSubagentModels(RunInferenceResolveSubagentModels),
        #[prost(message, tag = "10")]
        ClientFirstCallTimings(RunInferenceClientFirstCallTimings),
        #[prost(message, tag = "11")]
        DeltaBaseSeed(RunInferenceDeltaBaseSeed),
        #[prost(message, tag = "12")]
        Resume(RunInferenceResume),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceServerMessage {
    #[prost(
        oneof = "run_inference_server_message::Message",
        tags = "1, 2, 3, 4, 5"
    )]
    pub message: Option<run_inference_server_message::Message>,
    #[prost(uint64, tag = "100")]
    pub seq: u64,
}

pub mod run_inference_server_message {
    use super::*;

    #[derive(Clone, PartialEq, Oneof)]
    pub enum Message {
        #[prost(message, tag = "1")]
        Heartbeat(RunInferenceHeartbeat),
        #[prost(message, tag = "2")]
        RunReady(RunInferenceRunReady),
        #[prost(message, tag = "3")]
        InvocationResponse(RunInferenceInvocationResponse),
        #[prost(message, tag = "4")]
        InvocationEnd(RunInferenceInvocationEnd),
        #[prost(message, tag = "5")]
        SubagentModelsResolved(RunInferenceSubagentModelsResolved),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceRunRequest {
    #[prost(string, tag = "1")]
    pub conversation_id: String,
    #[prost(string, optional, tag = "2")]
    pub conversation_group_id: Option<String>,
    #[prost(message, optional, tag = "3")]
    pub requested_model: Option<InferenceRequestedModel>,
    #[prost(string, optional, tag = "5")]
    pub agent_mode: Option<String>,
    #[prost(string, optional, tag = "6")]
    pub subagent_type_name: Option<String>,
    #[prost(bool, optional, tag = "9")]
    pub is_summarize_action: Option<bool>,
    #[prost(string, optional, tag = "16")]
    pub turn_agent_mode: Option<String>,
    #[prost(bool, tag = "22")]
    pub prewarm: bool,
    #[prost(string, optional, tag = "28")]
    pub prompt_cache_key: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceInvokeModel {
    #[prost(string, tag = "1")]
    pub invocation_id: String,
    #[prost(message, optional, tag = "2")]
    pub request: Option<InferenceStreamRequest>,
    #[prost(int32, tag = "3")]
    pub purpose: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceCancelInvocation {
    #[prost(string, tag = "1")]
    pub invocation_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceFinishRun {
    #[prost(bool, tag = "1")]
    pub aborted: bool,
    #[prost(bool, optional, tag = "2")]
    pub turn_completed: Option<bool>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceClientHeartbeat {
    #[prost(uint64, tag = "2")]
    pub server_seq_acked: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceAgentEvent {
    #[prost(string, tag = "1")]
    pub method_name: String,
    #[prost(string, tag = "2")]
    pub options_json: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceRunRequestLog {
    #[prost(bytes = "vec", tag = "1")]
    pub agent_run_request: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceResolveSubagentModels {
    #[prost(string, tag = "1")]
    pub resolution_id: String,
    #[prost(string, repeated, tag = "2")]
    pub requested_models: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceClientFirstCallTimings {
    #[prost(string, tag = "1")]
    pub invocation_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceDeltaBaseSeed {
    #[prost(string, tag = "1")]
    pub invocation_id: String,
    #[prost(message, optional, tag = "2")]
    pub request: Option<InferenceStreamRequest>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceResume {
    #[prost(bytes = "vec", tag = "1")]
    pub resume_token: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub last_server_seq: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceHeartbeat {
    #[prost(bool, tag = "1")]
    pub accepts_speculative_invocations: bool,
    #[prost(bool, tag = "2")]
    pub accepts_compressed_speculative_invocations: bool,
    #[prost(uint64, tag = "3")]
    pub client_seq_acked: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceRunReady {
    #[prost(message, optional, tag = "1")]
    pub resolved_model: Option<InferenceRequestedModel>,
    #[prost(bool, tag = "2")]
    pub supports_self_summary: bool,
    #[prost(string, optional, tag = "3")]
    pub routed_model_display_name: Option<String>,
    #[prost(message, optional, tag = "4")]
    pub prompt_model_metadata: Option<RunInferencePromptModelMetadata>,
    #[prost(bool, tag = "7")]
    pub accepts_client_heartbeat: bool,
    #[prost(bool, tag = "8")]
    pub accepts_agent_events: bool,
    #[prost(bool, tag = "9")]
    pub kv_blob_telemetry_enabled: bool,
    #[prost(bool, tag = "10")]
    pub agent_run_request_log_requested: bool,
    #[prost(bool, tag = "13")]
    pub accepts_aborted_finish: bool,
    #[prost(bool, tag = "14")]
    pub accepts_subagent_model_resolution: bool,
    #[prost(bool, tag = "15")]
    pub accepts_tool_call_events: bool,
    #[prost(bool, tag = "16")]
    pub accepts_client_first_call_timings: bool,
    #[prost(bytes = "vec", tag = "17")]
    pub config_fingerprint: Vec<u8>,
    #[prost(bool, tag = "18")]
    pub accepts_delta_invocations: bool,
    #[prost(bool, tag = "23")]
    pub accepts_client_first_call_timings_on_heartbeat: bool,
    #[prost(bool, tag = "24")]
    pub routing_conversation_unread: bool,
    #[prost(bool, tag = "27")]
    pub accepts_delta_base_seeds: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferencePromptModelMetadata {
    #[prost(string, tag = "1")]
    pub vendor: String,
    #[prost(string, tag = "2")]
    pub prompt_version: String,
    #[prost(int32, optional, tag = "32")]
    pub agent_token_limit: Option<i32>,
    #[prost(string, tag = "35")]
    pub persona: String,
    #[prost(btree_map = "string, message", tag = "36")]
    pub feature_flags: BTreeMap<String, RunInferenceFlagValue>,
    #[prost(string, optional, tag = "39")]
    pub effort_level: Option<String>,
    #[prost(bool, tag = "40")]
    pub supports_assistant_message_prefill: bool,
    #[prost(bool, tag = "41")]
    pub enable_line_numbers: bool,
    #[prost(string, tag = "44")]
    pub self_identity_name: String,
    #[prost(message, repeated, tag = "46")]
    pub agent_mode_configs: Vec<RunInferenceAgentModeConfig>,
    #[prost(bool, optional, tag = "47")]
    pub use_new_plan_mode_prompts: Option<bool>,
    #[prost(message, optional, tag = "48")]
    pub ask_question_config: Option<RunInferenceAskQuestionConfig>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceFlagValue {
    #[prost(oneof = "run_inference_flag_value::Value", tags = "1, 2, 3")]
    pub value: Option<run_inference_flag_value::Value>,
}

pub mod run_inference_flag_value {
    use super::*;

    #[derive(Clone, PartialEq, Oneof)]
    pub enum Value {
        #[prost(bool, tag = "1")]
        BoolValue(bool),
        #[prost(double, tag = "2")]
        NumberValue(f64),
        #[prost(string, tag = "3")]
        StringValue(String),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceAgentModeConfig {
    #[prost(string, tag = "1")]
    pub mode_id: String,
    #[prost(bool, tag = "2")]
    pub enable_ask_question_tool: bool,
    #[prost(message, optional, tag = "3")]
    pub switch_mode_tool_config: Option<RunInferenceSwitchModeToolConfig>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceSwitchModeToolConfig {
    #[prost(string, repeated, tag = "1")]
    pub target_modes: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceAskQuestionConfig {
    #[prost(string, tag = "1")]
    pub tool_name: String,
    #[prost(bool, tag = "2")]
    pub auto_reject_first: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceInvocationResponse {
    #[prost(string, tag = "1")]
    pub invocation_id: String,
    #[prost(message, optional, tag = "2")]
    pub response: Option<InferenceStreamResponse>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceInvocationEnd {
    #[prost(string, tag = "1")]
    pub invocation_id: String,
    #[prost(message, optional, tag = "2")]
    pub error: Option<RunInferenceInvocationError>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceInvocationError {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
    #[prost(message, repeated, tag = "3")]
    pub details: Vec<RunInferenceErrorDetail>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceErrorDetail {
    #[prost(string, tag = "1")]
    pub r#type: String,
    #[prost(bytes = "vec", tag = "2")]
    pub value: Vec<u8>,
}

/// Wire-compatible subset of `aiserver.v1.ErrorDetails` used by Cursor's
/// `classifyConnectError` (`details.details.isRetryable === false` / `CUSTOM_MESSAGE`).
#[derive(Clone, PartialEq, Message)]
pub struct CursorErrorDetails {
    #[prost(int32, tag = "1")]
    pub error: i32,
    #[prost(message, optional, tag = "2")]
    pub details: Option<CursorCustomErrorDetails>,
}

#[derive(Clone, PartialEq, Message)]
pub struct CursorCustomErrorDetails {
    #[prost(string, tag = "1")]
    pub title: String,
    #[prost(string, tag = "2")]
    pub detail: String,
    #[prost(bool, optional, tag = "4")]
    pub is_retryable: Option<bool>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RunInferenceSubagentModelsResolved {
    #[prost(string, tag = "1")]
    pub resolution_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceRequestedModel {
    #[prost(string, tag = "1")]
    pub model_id: String,
    #[prost(bool, tag = "2")]
    pub max_mode: bool,
    #[prost(message, repeated, tag = "3")]
    pub parameters: Vec<InferenceModelParameterValue>,
    #[prost(bool, tag = "4")]
    pub built_in_model: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceModelParameterValue {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceStreamRequest {
    #[prost(message, repeated, tag = "1")]
    pub messages: Vec<InferenceCoreMessage>,
    #[prost(message, repeated, tag = "2")]
    pub tools: Vec<InferenceAgentTool>,
    #[prost(message, optional, tag = "4")]
    pub model_config: Option<InferenceModelConfig>,
    #[prost(string, optional, tag = "5")]
    pub model_id: Option<String>,
    #[prost(string, optional, tag = "6")]
    pub invocation_id: Option<String>,
    #[prost(message, optional, tag = "7")]
    pub requested_model: Option<InferenceRequestedModel>,
    #[prost(string, optional, tag = "8")]
    pub conversation_id: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceCoreMessage {
    #[prost(int32, tag = "1")]
    pub role: i32,
    #[prost(oneof = "inference_core_message::Content", tags = "2, 3, 6")]
    pub content: Option<inference_core_message::Content>,
    #[prost(message, repeated, tag = "4")]
    pub tool_calls: Vec<InferenceToolCall>,
    #[prost(message, repeated, tag = "7")]
    pub reasoning_parts: Vec<InferenceReasoningPart>,
    #[prost(string, optional, tag = "8")]
    pub model_provider_message_id: Option<String>,
    #[prost(string, repeated, tag = "17")]
    pub assistant_text_parts: Vec<String>,
    #[prost(string, optional, tag = "20")]
    pub cursor_request_id: Option<String>,
    #[prost(string, optional, tag = "22")]
    pub cursor_output_effort: Option<String>,
}

pub mod inference_core_message {
    use super::*;

    #[derive(Clone, PartialEq, Oneof)]
    pub enum Content {
        #[prost(string, tag = "2")]
        Text(String),
        #[prost(message, tag = "3")]
        Parts(InferenceContentParts),
        #[prost(message, tag = "6")]
        ToolContent(InferenceToolResultContent),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceContentParts {
    #[prost(message, repeated, tag = "1")]
    pub parts: Vec<InferenceContentPart>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceContentPart {
    #[prost(oneof = "inference_content_part::Part", tags = "1, 2, 3")]
    pub part: Option<inference_content_part::Part>,
}

pub mod inference_content_part {
    use super::*;

    #[derive(Clone, PartialEq, Oneof)]
    pub enum Part {
        #[prost(message, tag = "1")]
        Text(InferenceTextPart),
        #[prost(message, tag = "2")]
        Image(InferenceImagePart),
        #[prost(message, tag = "3")]
        File(InferenceFilePart),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceTextPart {
    #[prost(string, tag = "1")]
    pub text: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceImagePart {
    #[prost(string, tag = "1")]
    pub data: String,
    #[prost(string, optional, tag = "2")]
    pub mime_type: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceFilePart {
    #[prost(string, tag = "1")]
    pub data: String,
    #[prost(string, tag = "2")]
    pub media_type: String,
    #[prost(string, optional, tag = "3")]
    pub filename: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceToolResultContent {
    #[prost(message, repeated, tag = "1")]
    pub parts: Vec<InferenceToolResultPart>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceToolResultPart {
    #[prost(string, tag = "1")]
    pub tool_call_id: String,
    #[prost(string, tag = "2")]
    pub tool_name: String,
    #[prost(message, optional, tag = "3")]
    pub result: Option<ProtoValue>,
    #[prost(bool, tag = "4")]
    pub is_error: bool,
    #[prost(message, repeated, tag = "5")]
    pub experimental_content: Vec<InferenceContentPart>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceToolCall {
    #[prost(string, tag = "1")]
    pub tool_call_id: String,
    #[prost(string, tag = "2")]
    pub tool_name: String,
    #[prost(message, optional, tag = "3")]
    pub args: Option<ProtoStruct>,
    #[prost(string, optional, tag = "4")]
    pub raw_tool_call_args: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceReasoningPart {
    #[prost(bool, tag = "1")]
    pub is_redacted: bool,
    #[prost(string, tag = "2")]
    pub text: String,
    #[prost(string, optional, tag = "3")]
    pub signature: Option<String>,
    #[prost(string, optional, tag = "4")]
    pub redacted_data: Option<String>,
    #[prost(string, optional, tag = "5")]
    pub model_name: Option<String>,
    #[prost(string, optional, tag = "6")]
    pub lineage_tag: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceAgentTool {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub description: String,
    #[prost(message, optional, tag = "3")]
    pub parameters: Option<ProtoStruct>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceModelConfig {
    #[prost(int32, optional, tag = "1")]
    pub max_tokens: Option<i32>,
    #[prost(float, optional, tag = "2")]
    pub temperature: Option<f32>,
    #[prost(float, optional, tag = "3")]
    pub top_p: Option<f32>,
    #[prost(string, repeated, tag = "4")]
    pub stop_sequences: Vec<String>,
    #[prost(int32, optional, tag = "5")]
    pub top_k: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceStreamResponse {
    #[prost(
        oneof = "inference_stream_response::Response",
        tags = "1, 2, 3, 4, 5, 7, 8, 9"
    )]
    pub response: Option<inference_stream_response::Response>,
}

pub mod inference_stream_response {
    use super::*;

    #[derive(Clone, PartialEq, Oneof)]
    pub enum Response {
        #[prost(message, tag = "1")]
        TextPart(InferenceTextStreamPart),
        #[prost(message, tag = "2")]
        ToolCallPart(InferenceToolCallStreamPart),
        #[prost(message, tag = "3")]
        Usage(InferenceUsageInfo),
        #[prost(message, tag = "4")]
        ResponseInfo(InferenceResponseInfo),
        #[prost(message, tag = "5")]
        ExtendedUsage(InferenceExtendedUsageInfo),
        #[prost(message, tag = "7")]
        InvocationId(InferenceInvocationIdInfo),
        #[prost(message, tag = "8")]
        Error(InferenceStreamError),
        #[prost(message, tag = "9")]
        ThinkingPart(InferenceThinkingStreamPart),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceTextStreamPart {
    #[prost(string, tag = "1")]
    pub text: String,
    #[prost(bool, tag = "2")]
    pub is_final: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceToolCallStreamPart {
    #[prost(string, tag = "1")]
    pub tool_call_id: String,
    #[prost(string, tag = "2")]
    pub tool_name: String,
    #[prost(string, tag = "3")]
    pub args: String,
    #[prost(bool, tag = "4")]
    pub is_complete: bool,
    #[prost(int32, optional, tag = "5")]
    pub tool_index: Option<i32>,
    #[prost(string, optional, tag = "6")]
    pub call_signature: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceUsageInfo {
    #[prost(int32, tag = "1")]
    pub prompt_tokens: i32,
    #[prost(int32, tag = "2")]
    pub completion_tokens: i32,
    #[prost(int32, optional, tag = "3")]
    pub total_tokens: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceResponseInfo {
    #[prost(string, tag = "1")]
    pub model_name: String,
    #[prost(string, optional, tag = "2")]
    pub provider_id: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceExtendedUsageInfo {
    #[prost(int32, tag = "1")]
    pub input_tokens: i32,
    #[prost(int32, tag = "2")]
    pub output_tokens: i32,
    #[prost(int32, tag = "3")]
    pub cache_read_tokens: i32,
    #[prost(int32, tag = "4")]
    pub cache_write_tokens: i32,
    #[prost(int32, tag = "5")]
    pub max_tokens: i32,
    #[prost(int32, optional, tag = "6")]
    pub reasoning_tokens: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceInvocationIdInfo {
    #[prost(string, tag = "1")]
    pub invocation_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceStreamError {
    #[prost(string, tag = "1")]
    pub message: String,
    #[prost(string, tag = "2")]
    pub code: String,
    #[prost(bool, tag = "3")]
    pub is_input_token_limit_error: bool,
    #[prost(bool, tag = "4")]
    pub is_output_token_limit_error: bool,
    #[prost(int32, tag = "5")]
    pub error_type: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct InferenceThinkingStreamPart {
    #[prost(string, tag = "1")]
    pub text: String,
    #[prost(string, optional, tag = "2")]
    pub signature: Option<String>,
    #[prost(bool, tag = "3")]
    pub is_final: bool,
    #[prost(bool, optional, tag = "4")]
    pub is_already_summarized: Option<bool>,
    #[prost(string, optional, tag = "5")]
    pub model_name: Option<String>,
    #[prost(string, optional, tag = "6")]
    pub redacted_data: Option<String>,
}

pub fn is_run_inference_path(path: &str) -> bool {
    path.split('?').next().unwrap_or(path) == RUN_INFERENCE_PATH
}

/// Incremental Connect envelope decoder for full-duplex HTTP/2 streams.
#[derive(Default)]
pub struct ConnectFrameDecoder {
    buffer: BytesMut,
}

impl ConnectFrameDecoder {
    pub fn push(&mut self, chunk: &[u8]) {
        self.buffer.extend_from_slice(chunk);
    }

    pub fn next_frame(&mut self) -> Result<Option<(u8, Bytes)>> {
        if self.buffer.len() < 5 {
            return Ok(None);
        }
        let flags = self.buffer[0];
        let length = u32::from_be_bytes([
            self.buffer[1],
            self.buffer[2],
            self.buffer[3],
            self.buffer[4],
        ]) as usize;
        if self.buffer.len() < 5 + length {
            return Ok(None);
        }
        let raw = self.buffer.split_to(5 + length).freeze();
        Ok(Some((flags, raw.slice(5..))))
    }

    pub fn buffered_bytes(&self) -> Bytes {
        Bytes::copy_from_slice(&self.buffer)
    }

    pub fn into_remaining_bytes(self) -> Bytes {
        self.buffer.freeze()
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }
}

pub fn proto_struct_to_json(value: &ProtoStruct) -> JsonValue {
    let map: JsonMap<String, JsonValue> = value
        .fields
        .iter()
        .map(|(key, val)| (key.clone(), proto_value_to_json(val)))
        .collect();
    JsonValue::Object(map)
}

pub fn proto_value_to_json(value: &ProtoValue) -> JsonValue {
    match value.kind.as_ref() {
        Some(ProtoKind::NullValue(_)) | None => JsonValue::Null,
        Some(ProtoKind::NumberValue(number)) => serde_json::Number::from_f64(*number)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Some(ProtoKind::StringValue(text)) => JsonValue::String(text.clone()),
        Some(ProtoKind::BoolValue(flag)) => JsonValue::Bool(*flag),
        Some(ProtoKind::StructValue(map)) => proto_struct_to_json(map),
        Some(ProtoKind::ListValue(ListValue { values })) => {
            JsonValue::Array(values.iter().map(proto_value_to_json).collect())
        }
    }
}

pub fn decode_client_message(
    flags: u8,
    payload: &[u8],
) -> Result<Option<RunInferenceClientMessage>> {
    if (flags & END_STREAM_FLAG) != 0 {
        return Ok(None);
    }
    if flags == 0 {
        return Ok(Some(RunInferenceClientMessage::decode(payload)?));
    }
    if flags == COMPRESSED_FLAG {
        let mut decoder = GzDecoder::new(payload);
        let mut decompressed = Vec::new();
        decoder.read_to_end(&mut decompressed).map_err(|error| {
            Error::Protocol(format!(
                "failed decompressing RunInference Connect frame: {error}"
            ))
        })?;
        return Ok(Some(RunInferenceClientMessage::decode(
            decompressed.as_slice(),
        )?));
    }
    Err(Error::Protocol(format!(
        "unsupported RunInference Connect frame flags={flags}"
    )))
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::{write::GzEncoder, Compression};

    use super::*;

    #[test]
    fn prompt_metadata_matches_cursor_wire_tags_and_presence() {
        // Independent wire fixture from the Cursor 3.35.11 message descriptors.
        // Map entries contain oneof values (including false), not JSON or scalar values.
        let wire = hex::decode(concat!(
            "a202070a016212020800",                     // tag 36, map["b"] = bool false
            "a2020e0a016e1209110000000000408f40",       // tag 36, map["n"] = double 1000
            "a202110a0173120c1a0a616c6c2d737461746963", // tag 36, map["s"] = "all-static"
            "f202170a056167656e7410011a0c0a04636861740a04706c616e", // tag 46, agent + switch targets
            "f202060a0463686174", // tag 46, chat, AskQuestion disabled
            "f80200",             // tag 47, explicitly false (optional)
            "82030f0a0b41736b5175657374696f6e1001", // tag 48, AskQuestion + auto reject true
        ))
        .unwrap();
        use run_inference_flag_value::Value;

        let expected = RunInferencePromptModelMetadata {
            feature_flags: [
                ("b", Value::BoolValue(false)),
                ("n", Value::NumberValue(1000.0)),
                ("s", Value::StringValue("all-static".into())),
            ]
            .into_iter()
            .map(|(key, value)| (key.into(), RunInferenceFlagValue { value: Some(value) }))
            .collect(),
            agent_mode_configs: vec![
                RunInferenceAgentModeConfig {
                    mode_id: "agent".into(),
                    enable_ask_question_tool: true,
                    switch_mode_tool_config: Some(RunInferenceSwitchModeToolConfig {
                        target_modes: vec!["chat".into(), "plan".into()],
                    }),
                },
                RunInferenceAgentModeConfig {
                    mode_id: "chat".into(),
                    ..Default::default()
                },
            ],
            use_new_plan_mode_prompts: Some(false),
            ask_question_config: Some(RunInferenceAskQuestionConfig {
                tool_name: "AskQuestion".into(),
                auto_reject_first: true,
            }),
            ..Default::default()
        };
        assert_eq!(
            RunInferencePromptModelMetadata::decode(wire.as_slice()).unwrap(),
            expected
        );
        assert_eq!(expected.encode_to_vec(), wire);
        let absent = RunInferencePromptModelMetadata::decode(&[][..]).unwrap();
        assert_eq!(absent.use_new_plan_mode_prompts, None);
        assert_eq!(absent.ask_question_config, None);
    }

    #[test]
    fn decodes_gzip_compressed_connect_frame() {
        let original = RunInferenceClientMessage {
            message: Some(run_inference_client_message::Message::RunRequest(
                RunInferenceRunRequest {
                    conversation_id: "conv-gz".into(),
                    requested_model: Some(InferenceRequestedModel {
                        model_id: "model-gz".into(),
                        max_mode: false,
                        parameters: vec![],
                        built_in_model: false,
                    }),
                    ..Default::default()
                },
            )),
            append_seq: 1,
        };
        let raw = original.encode_to_vec();
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&raw).unwrap();
        let compressed = encoder.finish().unwrap();

        let decoded = decode_client_message(COMPRESSED_FLAG, &compressed)
            .unwrap()
            .expect("client message");
        assert_eq!(decoded, original);
    }
}
