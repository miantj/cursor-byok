//! Translates between Cursor's `InferenceStreamRequest`/`Response` and `provider::ModelEvent`.
use std::collections::BTreeMap;

use base64::{engine::general_purpose::STANDARD, Engine};
use prost::Message as _;
use serde_json::Value as JsonValue;

use crate::{
    model::{
        ContentPart, ModelConfig, ModelInvocation, ModelRequest, ModelSpec, ProjectedContent,
        ProjectedMessage, PromptSpec, Role, ToolCallContent, ToolDefinition, ToolResultContent,
        Usage,
    },
    provider::{FinishReason, ModelEvent},
};

use super::codec::{
    inference_content_part::Part as WirePart, inference_core_message::Content as WireContent,
    inference_stream_response::Response as WireResponse, proto_struct_to_json, proto_value_to_json,
    CursorCustomErrorDetails, CursorErrorDetails, InferenceAgentTool, InferenceCoreMessage,
    InferenceExtendedUsageInfo, InferenceInvocationIdInfo, InferenceMessageRole,
    InferenceStreamError, InferenceStreamErrorType, InferenceStreamRequest,
    InferenceStreamResponse, InferenceTextStreamPart, InferenceThinkingStreamPart,
    InferenceToolCallStreamPart, InferenceUsageInfo, RunInferenceErrorDetail,
    RunInferenceInvocationError, CURSOR_ERROR_CUSTOM_MESSAGE, CURSOR_ERROR_DETAILS_TYPE_NAME,
    INVOCATION_PURPOSE_CONTEXT_SUMMARIZATION,
};

pub const DEFAULT_CONTEXT_WINDOW_TOKENS: i32 = 200_000;

pub fn resolved_context_window_tokens(configured: Option<u64>) -> i32 {
    configured
        .and_then(|value| i32::try_from(value).ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_CONTEXT_WINDOW_TOKENS)
}

#[allow(clippy::too_many_arguments)]
pub fn to_model_invocation(
    run_id: &str,
    conversation_id: &str,
    invocation_id: &str,
    provider_call_index: u64,
    purpose: i32,
    prompt_cache_key: Option<&str>,
    model: &ModelConfig,
    request: &InferenceStreamRequest,
) -> ModelInvocation {
    let mut instructions = Vec::new();
    let mut history = Vec::new();

    for (index, message) in request.messages.iter().enumerate() {
        let message_id = message
            .cursor_request_id
            .clone()
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| format!("{invocation_id}:msg:{index}"));
        let role = InferenceMessageRole::try_from(message.role)
            .unwrap_or(InferenceMessageRole::Unspecified);
        match role {
            InferenceMessageRole::System => {
                let text = extract_plain_text(message);
                if !text.is_empty() {
                    instructions.push(text);
                }
            }
            InferenceMessageRole::User => {
                history.push(ProjectedMessage {
                    message_id,
                    role: Role::User,
                    content: ProjectedContent::Parts(extract_parts(message)),
                });
            }
            InferenceMessageRole::Assistant => {
                let text = extract_assistant_text(message);
                let thinking = message
                    .reasoning_parts
                    .iter()
                    .filter(|part| !part.is_redacted)
                    .map(|part| part.text.as_str())
                    .collect::<Vec<_>>()
                    .join("");
                let calls = message
                    .tool_calls
                    .iter()
                    .enumerate()
                    .map(|(call_idx, call)| ToolCallContent {
                        index: call_idx,
                        call_id: call.tool_call_id.clone(),
                        name: call.tool_name.clone(),
                        arguments: parse_tool_args(call),
                    })
                    .collect();
                history.push(ProjectedMessage {
                    message_id,
                    role: Role::Assistant,
                    content: ProjectedContent::Assistant {
                        text,
                        thinking,
                        replay_state: None,
                        calls,
                    },
                });
            }
            InferenceMessageRole::Tool => {
                for result in extract_tool_results(&message_id, message) {
                    history.push(result);
                }
            }
            InferenceMessageRole::Unspecified => {}
        }
    }

    let tools = request.tools.iter().map(convert_tool).collect();
    // ProviderRouter looks up persisted configuration by `model_hash`, then swaps in `model.model_id`.
    let mut spec = ModelSpec::new(model.model_hash.clone());
    if let Some(config) = &request.model_config {
        if let Some(max_tokens) = config.max_tokens.filter(|value| *value > 0) {
            spec.max_output_tokens = Some(max_tokens as u64);
        }
    }
    if spec.max_output_tokens.is_none() {
        spec.max_output_tokens = model.max_output_tokens();
    }
    spec.extra_params = model.extra_params().clone();
    model.configure(&mut spec);

    ModelInvocation {
        call_id: invocation_id.to_owned(),
        run_id: run_id.to_owned(),
        conversation_id: conversation_id.to_owned(),
        provider_call_index,
        compaction: purpose == INVOCATION_PURPOSE_CONTEXT_SUMMARIZATION,
        prompt_cache_key: prompt_cache_key
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned),
        request: ModelRequest {
            prompt: PromptSpec {
                instructions: instructions.join("\n\n"),
                tools,
            },
            model: spec,
            history,
        },
    }
}

struct ToolCallBuffer {
    call_id: String,
    name: String,
    args: String,
}

/// Converts a normalized `ModelEvent` stream item into zero or more Cursor `InferenceStreamResponse` messages.
#[derive(Default)]
pub struct ResponseTranslator {
    tool_calls: BTreeMap<usize, ToolCallBuffer>,
    max_context_tokens: i32,
}

impl ResponseTranslator {
    pub fn new(max_context_tokens: Option<u64>) -> Self {
        Self {
            tool_calls: BTreeMap::new(),
            max_context_tokens: resolved_context_window_tokens(max_context_tokens),
        }
    }

    pub fn invocation_id_response(invocation_id: String) -> InferenceStreamResponse {
        wrap(WireResponse::InvocationId(InferenceInvocationIdInfo {
            invocation_id,
        }))
    }

    pub fn translate(&mut self, event: ModelEvent) -> Vec<InferenceStreamResponse> {
        let mut out = Vec::new();
        match event {
            ModelEvent::TextDelta(text) => {
                out.push(wrap(WireResponse::TextPart(InferenceTextStreamPart {
                    text,
                    is_final: false,
                })));
            }
            ModelEvent::ThinkingDelta(text) => {
                out.push(wrap(WireResponse::ThinkingPart(
                    InferenceThinkingStreamPart {
                        text,
                        signature: None,
                        is_final: false,
                        is_already_summarized: None,
                        model_name: None,
                        redacted_data: None,
                    },
                )));
            }
            ModelEvent::ToolCallStart {
                index,
                call_id,
                name,
            } => {
                self.tool_calls.insert(
                    index,
                    ToolCallBuffer {
                        call_id: call_id.clone(),
                        name: name.clone(),
                        args: String::new(),
                    },
                );
                out.push(wrap(WireResponse::ToolCallPart(
                    InferenceToolCallStreamPart {
                        tool_call_id: call_id,
                        tool_name: name,
                        args: String::new(),
                        is_complete: false,
                        tool_index: Some(index as i32),
                        call_signature: None,
                    },
                )));
            }
            ModelEvent::ToolCallArgumentsDelta { index, delta } => {
                let Some(entry) = self.tool_calls.get_mut(&index) else {
                    return out;
                };
                entry.args.push_str(&delta);
                // Cursor classifies `toolName == ""` as `tool-call-delta` and non-empty as `start`.
                out.push(wrap(WireResponse::ToolCallPart(
                    InferenceToolCallStreamPart {
                        tool_call_id: entry.call_id.clone(),
                        tool_name: String::new(),
                        args: delta,
                        is_complete: false,
                        tool_index: Some(index as i32),
                        call_signature: None,
                    },
                )));
            }
            ModelEvent::ToolCallEnd { index } => {
                let Some(entry) = self.tool_calls.remove(&index) else {
                    return out;
                };
                out.push(finish_tool_call(index, entry));
            }
            ModelEvent::Usage(usage) => {
                out.extend(translate_usage(usage, self.max_context_tokens));
            }
            // Flush any tool call left open before signalling turn end; Cursor treats
            // `textPart.isFinal` as ending the entire step with `finishReason: "stop"`.
            ModelEvent::Done(reason) => {
                let pending = std::mem::take(&mut self.tool_calls);
                for (index, entry) in pending {
                    out.push(finish_tool_call(index, entry));
                }
                if reason == FinishReason::Stop {
                    out.push(wrap(WireResponse::TextPart(InferenceTextStreamPart {
                        text: String::new(),
                        is_final: true,
                    })));
                }
            }
            ModelEvent::Start { .. }
            | ModelEvent::TextStart
            | ModelEvent::TextEnd
            | ModelEvent::ThinkingStart
            | ModelEvent::ThinkingEnd
            | ModelEvent::ProviderReplayState(_) => {}
        }
        out
    }

    /// Translates a provider failure into the in-stream `InferenceStreamError` and an
    /// optional `RunInferenceInvocationError` for `InvocationEnd`.
    ///
    /// Cursor's `createFullStream` stores `protoStreamErrorToError(InferenceStreamError)` into
    /// `streamError`, then overwrites `streamError` if `InvocationEnd.error` throws a
    /// `ConnectError`. Leaving `InvocationEnd.error = None` for token-limit errors preserves
    /// `InputTokenLimitError` / `OutputTokensLimitExceededError` so blocking summarization and
    /// output-token recovery run. Non-retryable provider errors attach `aiserver.v1.ErrorDetails`
    /// (`CUSTOM_MESSAGE`, `is_retryable: false`) so Cursor stops retrying immediately and never
    /// misroutes BYOK key failures to its Cursor login modal (`Code.Unauthenticated`).
    pub fn classify_error(
        error: &crate::Error,
    ) -> (InferenceStreamResponse, Option<RunInferenceInvocationError>) {
        use crate::error::ProviderErrorKind;

        let message = error.to_string();
        let (code, error_type, is_input_token_limit_error, is_output_token_limit_error, invocation_error) =
            match error.provider_error_kind() {
                ProviderErrorKind::RateLimit => (
                    "rate_limit",
                    InferenceStreamErrorType::RateLimit,
                    false,
                    false,
                    Some(RunInferenceInvocationError {
                        code: 8, // Connect Code.ResourceExhausted
                        message: message.clone(),
                        details: Vec::new(),
                    }),
                ),
                ProviderErrorKind::Overloaded => (
                    "overloaded",
                    InferenceStreamErrorType::Overloaded,
                    false,
                    false,
                    Some(RunInferenceInvocationError {
                        code: 14, // Connect Code.Unavailable
                        message: message.clone(),
                        details: Vec::new(),
                    }),
                ),
                ProviderErrorKind::Transient => (
                    "unavailable",
                    InferenceStreamErrorType::Unknown,
                    false,
                    false,
                    Some(RunInferenceInvocationError {
                        code: 14, // Connect Code.Unavailable
                        message: message.clone(),
                        details: Vec::new(),
                    }),
                ),
                ProviderErrorKind::InputTokenLimit => (
                    "input_token_limit",
                    InferenceStreamErrorType::InputTokenLimit,
                    true,
                    false,
                    None,
                ),
                ProviderErrorKind::OutputTokenLimit => (
                    "output_token_limit",
                    InferenceStreamErrorType::OutputTokenLimit,
                    false,
                    true,
                    None,
                ),
                ProviderErrorKind::Authentication => (
                    "authentication",
                    InferenceStreamErrorType::Authentication,
                    false,
                    false,
                    Some(RunInferenceInvocationError {
                        // Do not use Code.Unauthenticated (16), which triggers Cursor's own login modal.
                        code: 7, // Connect Code.PermissionDenied
                        message: message.clone(),
                        details: vec![non_retryable_error_detail(
                            "Provider authentication failed",
                            &message,
                        )],
                    }),
                ),
                ProviderErrorKind::Permission => (
                    "permission",
                    InferenceStreamErrorType::Permission,
                    false,
                    false,
                    Some(RunInferenceInvocationError {
                        code: 7, // Connect Code.PermissionDenied
                        message: message.clone(),
                        details: vec![non_retryable_error_detail(
                            "Provider permission denied",
                            &message,
                        )],
                    }),
                ),
                ProviderErrorKind::ContentFilter => (
                    "content_filter",
                    InferenceStreamErrorType::ContentFilter,
                    false,
                    false,
                    Some(RunInferenceInvocationError {
                        code: 3, // Connect Code.InvalidArgument
                        message: message.clone(),
                        details: vec![non_retryable_error_detail(
                            "Content filtered by provider",
                            &message,
                        )],
                    }),
                ),
                ProviderErrorKind::Unknown => (
                    "provider_error",
                    InferenceStreamErrorType::Unknown,
                    false,
                    false,
                    Some(RunInferenceInvocationError {
                        code: 13, // Connect Code.Internal
                        message: message.clone(),
                        details: if error.is_retryable() {
                            Vec::new()
                        } else {
                            vec![non_retryable_error_detail(
                                "Provider request failed",
                                &message,
                            )]
                        },
                    }),
                ),
            };
        (
            wrap(WireResponse::Error(InferenceStreamError {
                message,
                code: code.into(),
                is_input_token_limit_error,
                is_output_token_limit_error,
                error_type: error_type as i32,
            })),
            invocation_error,
        )
    }
}

fn non_retryable_error_detail(title: &str, detail: &str) -> RunInferenceErrorDetail {
    let payload = CursorErrorDetails {
        error: CURSOR_ERROR_CUSTOM_MESSAGE,
        details: Some(CursorCustomErrorDetails {
            title: title.into(),
            detail: detail.into(),
            is_retryable: Some(false),
        }),
    };
    RunInferenceErrorDetail {
        r#type: CURSOR_ERROR_DETAILS_TYPE_NAME.into(),
        value: payload.encode_to_vec(),
    }
}

fn finish_tool_call(index: usize, entry: ToolCallBuffer) -> InferenceStreamResponse {
    let args = if entry.args.is_empty() {
        "{}".into()
    } else {
        entry.args
    };
    wrap(WireResponse::ToolCallPart(InferenceToolCallStreamPart {
        tool_call_id: entry.call_id,
        tool_name: entry.name,
        args,
        is_complete: true,
        tool_index: Some(index as i32),
        call_signature: None,
    }))
}

fn wrap(response: WireResponse) -> InferenceStreamResponse {
    InferenceStreamResponse {
        response: Some(response),
    }
}

fn u64_to_i32(value: u64) -> i32 {
    value.min(i32::MAX as u64) as i32
}

fn translate_usage(usage: Usage, max_tokens: i32) -> Vec<InferenceStreamResponse> {
    let input = u64_to_i32(usage.input_tokens.unwrap_or(0));
    let output = u64_to_i32(usage.output_tokens.unwrap_or(0));
    let total = usage.total_tokens.map(u64_to_i32);
    vec![
        wrap(WireResponse::Usage(InferenceUsageInfo {
            prompt_tokens: input,
            completion_tokens: output,
            total_tokens: total,
        })),
        wrap(WireResponse::ExtendedUsage(InferenceExtendedUsageInfo {
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: u64_to_i32(usage.cache_read_tokens.unwrap_or(0)),
            cache_write_tokens: u64_to_i32(usage.cache_write_tokens.unwrap_or(0)),
            max_tokens,
            reasoning_tokens: usage.reasoning_tokens.map(u64_to_i32),
        })),
    ]
}

fn extract_plain_text(message: &InferenceCoreMessage) -> String {
    match &message.content {
        Some(WireContent::Text(text)) => text.clone(),
        Some(WireContent::Parts(parts)) => parts
            .parts
            .iter()
            .filter_map(|part| match &part.part {
                Some(WirePart::Text(text)) => Some(text.text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

fn extract_assistant_text(message: &InferenceCoreMessage) -> String {
    let text = extract_plain_text(message);
    if !text.is_empty() {
        return text;
    }
    message.assistant_text_parts.join("")
}

fn extract_parts(message: &InferenceCoreMessage) -> Vec<ContentPart> {
    match &message.content {
        Some(WireContent::Text(text)) => vec![ContentPart::Text { text: text.clone() }],
        Some(WireContent::Parts(parts)) => parts
            .parts
            .iter()
            .filter_map(|part| match &part.part {
                Some(WirePart::Text(text)) => Some(ContentPart::Text {
                    text: text.text.clone(),
                }),
                Some(WirePart::Image(image)) => {
                    let data = decode_data_or_base64(&image.data)?;
                    Some(ContentPart::Image {
                        mime_type: image
                            .mime_type
                            .clone()
                            .unwrap_or_else(|| "image/png".into()),
                        data,
                    })
                }
                Some(WirePart::File(file)) => Some(ContentPart::Text {
                    text: format!(
                        "[attached file: {} ({})]",
                        file.filename.as_deref().unwrap_or("unnamed"),
                        file.media_type
                    ),
                }),
                None => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn extract_tool_results(message_id: &str, message: &InferenceCoreMessage) -> Vec<ProjectedMessage> {
    let Some(WireContent::ToolContent(content)) = &message.content else {
        return Vec::new();
    };
    content
        .parts
        .iter()
        .enumerate()
        .map(|(idx, part)| {
            let text = part
                .result
                .as_ref()
                .map(proto_value_to_json)
                .map(|value| match value {
                    JsonValue::String(text) => text,
                    other => serde_json::to_string(&other).unwrap_or_default(),
                })
                .unwrap_or_default();
            let provider_parts = part
                .experimental_content
                .iter()
                .filter_map(|item| match &item.part {
                    Some(WirePart::Text(t)) => Some(ContentPart::Text {
                        text: t.text.clone(),
                    }),
                    Some(WirePart::Image(img)) => {
                        let data = decode_data_or_base64(&img.data)?;
                        Some(ContentPart::Image {
                            mime_type: img.mime_type.clone().unwrap_or_else(|| "image/png".into()),
                            data,
                        })
                    }
                    _ => None,
                })
                .collect();
            ProjectedMessage {
                message_id: format!("{message_id}:tool:{idx}"),
                role: Role::Tool,
                content: ProjectedContent::ToolResult(ToolResultContent {
                    call_id: part.tool_call_id.clone(),
                    name: part.tool_name.clone(),
                    content: text,
                    is_error: part.is_error,
                    image: None,
                    provider_parts,
                }),
            }
        })
        .collect()
}

fn parse_tool_args(call: &super::codec::InferenceToolCall) -> JsonValue {
    if let Some(raw) = &call.raw_tool_call_args {
        if let Ok(parsed) = serde_json::from_str::<JsonValue>(raw) {
            return parsed;
        }
    }
    call.args
        .as_ref()
        .map(proto_struct_to_json)
        .unwrap_or_else(|| JsonValue::Object(serde_json::Map::new()))
}

fn convert_tool(tool: &InferenceAgentTool) -> ToolDefinition {
    let parameters = tool
        .parameters
        .as_ref()
        .map(proto_struct_to_json)
        .unwrap_or_else(|| serde_json::json!({ "type": "object", "properties": {} }));
    ToolDefinition {
        name: tool.name.clone(),
        description: tool.description.clone(),
        parameters,
    }
}

fn decode_data_or_base64(input: &str) -> Option<Vec<u8>> {
    let raw = input
        .strip_prefix("data:")
        .and_then(|rest| rest.split_once(',').map(|(_, data)| data))
        .unwrap_or(input);
    STANDARD.decode(raw).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cursor::inference::codec::{
        InferenceContentPart, InferenceContentParts, InferenceTextPart, InferenceToolResultContent,
        InferenceToolResultPart,
    };

    #[test]
    fn translates_messages_tools_and_streaming_events() {
        let model = ModelConfig {
            model_hash: "byok-hash".into(),
            sort_order: 0,
            display_name: "BYOK Test".into(),
            group_name: Some("Test".into()),
            model_id: "gpt-test".into(),
            model_type: crate::model::ModelType::OpenAi,
            openai_endpoint: "/v1/responses".into(),
            base_url: "https://example.com".into(),
            use_full_url: false,
            api_key: "secret".into(),
            tooltip_data: String::new(),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            reasoning_effort: None,
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: Some(128_000),
            max_completion_tokens: Some(4096),
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
            created_at_ms: 0,
            updated_at_ms: 0,
        };
        let req = InferenceStreamRequest {
            messages: vec![
                InferenceCoreMessage {
                    role: InferenceMessageRole::System as i32,
                    content: Some(WireContent::Text("be concise".into())),
                    ..Default::default()
                },
                InferenceCoreMessage {
                    role: InferenceMessageRole::User as i32,
                    content: Some(WireContent::Parts(InferenceContentParts {
                        parts: vec![InferenceContentPart {
                            part: Some(WirePart::Text(InferenceTextPart { text: "hi".into() })),
                        }],
                    })),
                    ..Default::default()
                },
                InferenceCoreMessage {
                    role: InferenceMessageRole::Tool as i32,
                    content: Some(WireContent::ToolContent(InferenceToolResultContent {
                        parts: vec![InferenceToolResultPart {
                            tool_call_id: "call_1".into(),
                            tool_name: "Read".into(),
                            result: Some(prost_types::Value {
                                kind: Some(prost_types::value::Kind::StringValue("ok".into())),
                            }),
                            is_error: false,
                            experimental_content: vec![],
                        }],
                    })),
                    ..Default::default()
                },
            ],
            tools: vec![InferenceAgentTool {
                name: "Read".into(),
                description: "read file".into(),
                parameters: None,
            }],
            model_config: None,
            model_id: Some("byok-hash".into()),
            invocation_id: Some("inv-1".into()),
            requested_model: None,
            conversation_id: Some("conv-1".into()),
        };

        let invocation = to_model_invocation(
            "run-1",
            "conv-1",
            "inv-1",
            0,
            0,
            Some("cache-key-1"),
            &model,
            &req,
        );
        assert_eq!(invocation.prompt_cache_key.as_deref(), Some("cache-key-1"));
        assert!(!invocation.compaction);
        assert_eq!(invocation.request.prompt.instructions, "be concise");
        assert_eq!(invocation.request.prompt.tools.len(), 1);
        assert_eq!(invocation.request.history.len(), 2);
        assert_eq!(invocation.request.model.model_id, "byok-hash");
        assert_eq!(invocation.request.model.max_output_tokens, Some(4096));

        let mut translator = ResponseTranslator::new(Some(128_000));
        assert_eq!(
            translator
                .translate(ModelEvent::TextDelta("hello".into()))
                .len(),
            1
        );
        // TextEnd and ThinkingEnd must not emit premature finish or empty reasoning frames.
        assert!(translator.translate(ModelEvent::TextEnd).is_empty());
        assert!(translator.translate(ModelEvent::ThinkingEnd).is_empty());

        let start = translator.translate(ModelEvent::ToolCallStart {
            index: 0,
            call_id: "call_1".into(),
            name: "Read".into(),
        });
        assert!(matches!(
            start[0].response.as_ref(),
            Some(WireResponse::ToolCallPart(p)) if p.tool_name == "Read" && !p.is_complete
        ));

        let delta = translator.translate(ModelEvent::ToolCallArgumentsDelta {
            index: 0,
            delta: "{\"path\":\"a.rs\"}".into(),
        });
        assert!(matches!(
            delta[0].response.as_ref(),
            Some(WireResponse::ToolCallPart(p)) if p.tool_name.is_empty() && !p.is_complete && p.args == "{\"path\":\"a.rs\"}"
        ));

        let end = translator.translate(ModelEvent::ToolCallEnd { index: 0 });
        assert!(matches!(
            end[0].response.as_ref(),
            Some(WireResponse::ToolCallPart(p)) if p.tool_name == "Read" && p.is_complete && p.args == "{\"path\":\"a.rs\"}"
        ));

        assert!(translator
            .translate(ModelEvent::Done(FinishReason::ToolUse))
            .is_empty());
        let stop = translator.translate(ModelEvent::Done(FinishReason::Stop));
        assert!(matches!(
            stop[0].response.as_ref(),
            Some(WireResponse::TextPart(p)) if p.is_final
        ));

        assert_eq!(
            translator
                .translate(ModelEvent::Usage(Usage {
                    input_tokens: Some(10),
                    output_tokens: Some(5),
                    total_tokens: Some(15),
                    ..Default::default()
                }))
                .len(),
            2
        );
    }

    #[test]
    fn flushes_unclosed_tool_calls_on_done() {
        let mut translator = ResponseTranslator::default();
        let _ = translator.translate(ModelEvent::ToolCallStart {
            index: 1,
            call_id: "call_open".into(),
            name: "Shell".into(),
        });
        let flushed = translator.translate(ModelEvent::Done(FinishReason::ToolUse));
        assert_eq!(flushed.len(), 1);
        assert!(matches!(
            flushed[0].response.as_ref(),
            Some(WireResponse::ToolCallPart(p))
                if p.tool_call_id == "call_open"
                    && p.tool_name == "Shell"
                    && p.is_complete
                    && p.args == "{}"
                    && p.tool_index == Some(1)
        ));
    }

    #[test]
    fn classifies_provider_errors_into_typed_stream_and_connect_errors() {
        use crate::error::ProviderErrorKind;

        for (
            kind,
            expected_stream_type,
            expected_connect_code,
            expected_input_limit,
            expected_output_limit,
            expect_terminal_detail,
        ) in [
            (
                ProviderErrorKind::RateLimit,
                InferenceStreamErrorType::RateLimit,
                Some(8),
                false,
                false,
                false,
            ),
            (
                ProviderErrorKind::Overloaded,
                InferenceStreamErrorType::Overloaded,
                Some(14),
                false,
                false,
                false,
            ),
            (
                ProviderErrorKind::Transient,
                InferenceStreamErrorType::Unknown,
                Some(14),
                false,
                false,
                false,
            ),
            (
                ProviderErrorKind::InputTokenLimit,
                InferenceStreamErrorType::InputTokenLimit,
                None,
                true,
                false,
                false,
            ),
            (
                ProviderErrorKind::OutputTokenLimit,
                InferenceStreamErrorType::OutputTokenLimit,
                None,
                false,
                true,
                false,
            ),
            (
                ProviderErrorKind::Authentication,
                InferenceStreamErrorType::Authentication,
                Some(7),
                false,
                false,
                true,
            ),
            (
                ProviderErrorKind::Permission,
                InferenceStreamErrorType::Permission,
                Some(7),
                false,
                false,
                true,
            ),
            (
                ProviderErrorKind::ContentFilter,
                InferenceStreamErrorType::ContentFilter,
                Some(3),
                false,
                false,
                true,
            ),
            (
                ProviderErrorKind::Unknown,
                InferenceStreamErrorType::Unknown,
                Some(13),
                false,
                false,
                true,
            ),
        ] {
            let error = crate::Error::ProviderResponse {
                message: "boom".into(),
                kind,
                retryable: matches!(
                    kind,
                    ProviderErrorKind::RateLimit
                        | ProviderErrorKind::Overloaded
                        | ProviderErrorKind::Transient
                ),
                retry_after: None,
            };
            let (stream_resp, inv_err) = ResponseTranslator::classify_error(&error);
            assert_eq!(
                inv_err.as_ref().map(|err| err.code),
                expected_connect_code,
                "{kind:?}"
            );
            if expect_terminal_detail {
                let details = &inv_err.as_ref().unwrap().details;
                assert_eq!(details.len(), 1, "{kind:?}");
                assert_eq!(details[0].r#type, CURSOR_ERROR_DETAILS_TYPE_NAME);
                let decoded = CursorErrorDetails::decode(details[0].value.as_slice()).unwrap();
                assert_eq!(decoded.error, CURSOR_ERROR_CUSTOM_MESSAGE);
                let custom = decoded.details.expect("custom error details");
                assert_eq!(custom.is_retryable, Some(false));
                assert!(!custom.title.is_empty());
            } else if let Some(inv_err) = inv_err {
                assert!(inv_err.details.is_empty(), "{kind:?}");
            }
            let Some(WireResponse::Error(err)) = stream_resp.response else {
                panic!("expected InferenceStreamError");
            };
            assert_eq!(err.error_type, expected_stream_type as i32, "{kind:?}");
            assert_eq!(
                err.is_input_token_limit_error, expected_input_limit,
                "{kind:?}"
            );
            assert_eq!(
                err.is_output_token_limit_error, expected_output_limit,
                "{kind:?}"
            );
        }
        assert_eq!(
            resolved_context_window_tokens(None),
            DEFAULT_CONTEXT_WINDOW_TOKENS
        );
        assert_eq!(resolved_context_window_tokens(Some(128_000)), 128_000);
    }
}
