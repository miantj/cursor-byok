//! Implements the OpenAI Responses provider adapter.
use async_stream::try_stream;
use base64::{engine::general_purpose::STANDARD, Engine};
use eventsource_stream::Eventsource;
use futures_util::StreamExt;
use serde_json::{json, Map, Value};

use crate::{
    config::ProviderConfig,
    model::{
        ContentPart, ModelInvocation, ModelLatency, ProjectedContent, ProjectedMessage, Role, Usage,
    },
    Error, Result,
};

use super::{
    apply_openai_prompt_cache_key,
    attempt::{send_once, Attempt},
    map_sse_error, merge_extra_params, provider_event_error,
    recorder::recorded_headers,
    CallRecorder, FinishReason, ModelEvent, Provider, ProviderStream,
};

#[derive(Default)]
struct ResponseThinkingState {
    open: bool,
    has_text: bool,
    needs_separator: bool,
}

impl ResponseThinkingState {
    fn start(&mut self) -> Option<ModelEvent> {
        if self.open {
            return None;
        }
        self.open = true;
        self.has_text = false;
        self.needs_separator = false;
        Some(ModelEvent::ThinkingStart)
    }

    fn delta(&mut self, text: &str) -> Vec<ModelEvent> {
        if text.is_empty() {
            return Vec::new();
        }
        let mut events = Vec::new();
        if let Some(start) = self.start() {
            events.push(start);
        }
        if self.needs_separator && self.has_text {
            self.needs_separator = false;
            events.push(ModelEvent::ThinkingDelta("\n\n".into()));
        }
        self.has_text = true;
        events.push(ModelEvent::ThinkingDelta(text.into()));
        events
    }

    fn mark_segment_done(&mut self) {
        if self.has_text {
            self.needs_separator = true;
        }
    }

    fn close(&mut self) -> Option<ModelEvent> {
        if !self.open {
            return None;
        }
        self.open = false;
        self.has_text = false;
        self.needs_separator = false;
        Some(ModelEvent::ThinkingEnd)
    }
}

#[derive(Default)]
struct ResponseToolState {
    call_id: Option<String>,
    name: Option<String>,
    arguments: String,
    emitted_arguments: usize,
    started: bool,
    ended: bool,
}

enum ResponseToolArguments<'a> {
    None,
    Delta(&'a str),
    Snapshot(&'a str),
}

pub struct OpenAiResponsesProvider {
    client: reqwest::Client,
    config: ProviderConfig,
    recorder: Option<CallRecorder>,
}

impl OpenAiResponsesProvider {
    pub fn new(client: reqwest::Client, config: ProviderConfig) -> Self {
        Self {
            client,
            config,
            recorder: None,
        }
    }

    pub fn with_recorder(mut self, recorder: Option<CallRecorder>) -> Self {
        self.recorder = recorder;
        self
    }
}

impl Provider for OpenAiResponsesProvider {
    fn stream(
        &self,
        invocation: ModelInvocation,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> ProviderStream {
        let client = self.client.clone();
        let config = self.config.clone();
        let recorder = self.recorder.clone();
        Box::pin(try_stream! {
            let ModelInvocation {
                call_id,
                conversation_id,
                prompt_cache_key,
                request,
                ..
            } = invocation;
            let input = responses_input(&request.history)?;
            let mut body = json!({
                "model": request.model.model_id, "input": input, "stream": true,
                "instructions": request.prompt.instructions,
            });
            if !request.prompt.tools.is_empty() {
                body["tools"] = json!(request.prompt.tools.iter().map(|tool| json!({
                    "type":"function", "name":tool.name, "description":tool.description,
                    "parameters":tool.parameters, "strict":false
                })).collect::<Vec<_>>());
            }
            apply_model(&mut body, &request.model, config.max_output_tokens)?;
            merge_extra_params(&mut body, &request.model.extra_params)?;
            super::sampling::openai(&mut body);
            if request.model.reasoning.enabled || request.model.reasoning.effort.is_some() {
                ensure_reasoning_include(&mut body);
            }
            apply_openai_prompt_cache_key(
                &mut body,
                &request.model.model_id,
                prompt_cache_key.as_deref(),
                &conversation_id,
            )?;
            let request_headers = recorded_headers(&config, &[("content-type", "application/json")]);
            if let Some(recorder) = &recorder {
                recorder.request(request_headers.clone(), &body).await?;
            }
            let attempt = send_once(
                "OpenAI Responses",
                || client.post(&config.request_url)
                    .bearer_auth(&config.api_key).headers(config.custom_headers.clone()).json(&body),
                &cancellation,
                recorder.as_ref(),
            ).await?;
            let Attempt::Response(response) = attempt else { return };
            yield ModelEvent::Start { model_call_id: call_id };
            let chunk_recorder = recorder.clone();
            let chunks = response.bytes_stream()
                .map(|chunk| chunk.map_err(Error::from))
                .then(move |chunk| {
                    let recorder = chunk_recorder.clone();
                    async move {
                        let chunk = chunk?;
                        if let Some(recorder) = recorder { recorder.response_chunk(&chunk).await?; }
                        Ok::<_, Error>(chunk)
                    }
                });
            let source = chunks.eventsource();
            futures_util::pin_mut!(source);
            let mut text_open = false;
            let mut text = String::new();
            let mut thinking = ResponseThinkingState::default();
            let mut tools = std::collections::BTreeMap::<usize, ResponseToolState>::new();
            let mut reasoning_items = Vec::new();
            let mut saw_tool = false;
            let mut saw_completed_item = false;
            let mut saw_done_marker = false;
            let mut terminal = false;
            loop {
                let event = tokio::select! {
                    _ = cancellation.cancelled() => { return; }
                    event = source.next() => event,
                };
                let Some(event) = event else { break };
                let event = event.map_err(|error| map_sse_error("OpenAI Responses", error))?;
                if event.data == "[DONE]" { saw_done_marker = true; break; }
                let value: Value = serde_json::from_str(&event.data)?;
                if let Some(error) = provider_event_error("OpenAI Responses", &value) {
                    Err(error)?;
                }
                let kind = value.get("type").and_then(Value::as_str).unwrap_or(&event.event);
                match kind {
                    "response.output_text.delta" => {
                        if let Some(event) = thinking.close() { yield event; }
                        if !text_open { text_open = true; yield ModelEvent::TextStart; }
                        if let Some(delta) = value.get("delta").and_then(Value::as_str) {
                            text.push_str(delta);
                            yield ModelEvent::TextDelta(delta.into());
                        }
                    }
                    "response.output_text.done" => {
                        if let Some(event) = thinking.close() { yield event; }
                        if let Some(final_text) = value.get("text").and_then(Value::as_str) {
                            for event in reconcile_response_text(&mut text_open, &mut text, final_text) { yield event; }
                        }
                        if text_open { text_open = false; yield ModelEvent::TextEnd; }
                    }
                    "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                        if let Some(delta) = value.get("delta").and_then(Value::as_str) {
                            for event in thinking.delta(delta) { yield event; }
                        }
                    }
                    "response.reasoning_summary_text.done" | "response.reasoning_text.done" => {
                        thinking.mark_segment_done();
                    }
                    "response.output_item.added" => {
                        let item = value.get("item").unwrap_or(&Value::Null);
                        match item.get("type").and_then(Value::as_str) {
                            Some("reasoning") => {
                                if let Some(event) = thinking.start() { yield event; }
                            }
                            Some("message") => {
                                if let Some(event) = thinking.close() { yield event; }
                            }
                            Some("function_call") => {
                                if let Some(event) = thinking.close() { yield event; }
                                let index = required_u64(&value, "output_index")? as usize;
                                saw_tool = true;
                                for event in update_response_tool(index, item, ResponseToolArguments::None, false, &mut tools)? { yield event; }
                            }
                            _ => {}
                        }
                    }
                    "response.output_item.done" => {
                        let item = value.get("item").unwrap_or(&Value::Null);
                        match item.get("type").and_then(Value::as_str) {
                            Some("reasoning") => {
                                thinking.mark_segment_done();
                                if let Some(event) = record_reasoning_item(item, &mut reasoning_items) {
                                    yield event;
                                }
                            }
                            Some("message") => {
                                if let Some(event) = thinking.close() { yield event; }
                                saw_completed_item = true;
                                if let Some(final_text) = response_item_text(item) {
                                    for event in reconcile_response_text(&mut text_open, &mut text, &final_text) { yield event; }
                                }
                                if text_open { text_open = false; yield ModelEvent::TextEnd; }
                            }
                            Some("function_call") => {
                                if let Some(event) = thinking.close() { yield event; }
                                saw_completed_item = true;
                                let index = required_u64(&value, "output_index")? as usize;
                                saw_tool = true;
                                let arguments = item
                                    .get("arguments")
                                    .and_then(Value::as_str)
                                    .map_or(ResponseToolArguments::None, ResponseToolArguments::Snapshot);
                                for event in update_response_tool(index, item, arguments, true, &mut tools)? { yield event; }
                            }
                            _ => {}
                        }
                    }
                    "response.function_call_arguments.delta" => {
                        if let Some(event) = thinking.close() { yield event; }
                        let index = required_u64(&value, "output_index")? as usize;
                        if let Some(delta) = value.get("delta").and_then(Value::as_str) {
                            saw_tool = true;
                            for event in update_response_tool(index, &Value::Null, ResponseToolArguments::Delta(delta), false, &mut tools)? { yield event; }
                        }
                    }
                    "response.function_call_arguments.done" => {
                        if let Some(event) = thinking.close() { yield event; }
                        let index = required_u64(&value, "output_index")? as usize;
                        match value.get("arguments").and_then(Value::as_str) {
                            Some("") => {
                                for event in update_response_tool(
                                    index,
                                    &Value::Null,
                                    ResponseToolArguments::None,
                                    false,
                                    &mut tools,
                                )? { yield event; }
                            }
                            arguments => {
                                let arguments = arguments.map_or(
                                    ResponseToolArguments::None,
                                    ResponseToolArguments::Snapshot,
                                );
                                for event in update_response_tool(index, &Value::Null, arguments, true, &mut tools)? { yield event; }
                            }
                        }
                    }
                    "response.completed" => {
                        if let Some(usage) = value.pointer("/response/usage") { yield ModelEvent::Usage(responses_usage(usage)); }
                        if let Some(event) = thinking.close() { yield event; }
                        if text_open { text_open = false; yield ModelEvent::TextEnd; }
                        for (index, tool) in tools.iter_mut().filter(|(_, tool)| tool.started && !tool.ended) {
                            tool.ended = true;
                            yield ModelEvent::ToolCallEnd { index: *index };
                        }
                        if tools.values().any(|tool| !tool.started) {
                            Err(Error::Provider("OpenAI Responses completed with incomplete tool metadata".into()))?;
                        }
                        for event in response_reasoning_items(&value, &mut reasoning_items) {
                            yield event;
                        }
                        terminal = true;
                        yield ModelEvent::Done(if saw_tool { FinishReason::ToolUse } else { FinishReason::Stop });
                    }
                    "response.incomplete" => {
                        if let Some(event) = thinking.close() { yield event; }
                        if text_open { text_open = false; yield ModelEvent::TextEnd; }
                        for (index, tool) in tools.iter_mut().filter(|(_, tool)| tool.started && !tool.ended) {
                            tool.ended = true;
                            yield ModelEvent::ToolCallEnd { index: *index };
                        }
                        for event in response_reasoning_items(&value, &mut reasoning_items) {
                            yield event;
                        }
                        terminal = true;
                        yield ModelEvent::Done(FinishReason::Length);
                    }
                    _ => {}
                }
            }
            if !terminal && saw_done_marker && saw_completed_item {
                if let Some(event) = thinking.close() { yield event; }
                if text_open { yield ModelEvent::TextEnd; }
                if tools.values().any(|tool| !tool.ended) {
                    Err(Error::Provider("OpenAI Responses stream ended with an incomplete tool call".into()))?;
                }
                terminal = true;
                yield ModelEvent::Done(if saw_tool { FinishReason::ToolUse } else { FinishReason::Stop });
            }
            if !terminal {
                Err(Error::transient_provider("OpenAI Responses stream ended without response.completed or response.incomplete"))?;
            }
        })
    }
}

fn response_item_text(item: &Value) -> Option<String> {
    let text = item
        .get("content")?
        .as_array()?
        .iter()
        .filter(|part| part.get("type").and_then(Value::as_str) == Some("output_text"))
        .filter_map(|part| part.get("text").and_then(Value::as_str))
        .collect::<String>();
    Some(text)
}

fn ensure_reasoning_include(body: &mut Value) {
    let Some(object) = body.as_object_mut() else {
        return;
    };
    let include = object
        .entry("include")
        .or_insert_with(|| Value::Array(Vec::new()));
    if !include.is_array() {
        *include = Value::Array(Vec::new());
    }
    let values = include
        .as_array_mut()
        .expect("include was normalized to an array");
    if !values
        .iter()
        .any(|value| value.as_str() == Some("reasoning.encrypted_content"))
    {
        values.push(Value::String("reasoning.encrypted_content".into()));
    }
}

fn record_reasoning_item(item: &Value, items: &mut Vec<Value>) -> Option<ModelEvent> {
    let merged = crate::model::merge_reasoning_item(items, item)?;
    Some(ModelEvent::ProviderReplayState(
        crate::model::ProviderReplayState {
            provider_kind: "openai_responses".into(),
            value: json!({"items": [merged]}),
        },
    ))
}

fn response_reasoning_items(value: &Value, items: &mut Vec<Value>) -> Vec<ModelEvent> {
    value
        .pointer("/response/output")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| item.get("type").and_then(Value::as_str) == Some("reasoning"))
        .filter_map(|item| record_reasoning_item(item, items))
        .collect()
}

fn reconcile_response_text(
    open: &mut bool,
    streamed: &mut String,
    final_text: &str,
) -> Vec<ModelEvent> {
    let mut events = Vec::new();
    if final_text.starts_with(streamed.as_str()) && final_text.len() > streamed.len() {
        if !*open {
            *open = true;
            events.push(ModelEvent::TextStart);
        }
        let suffix = &final_text[streamed.len()..];
        streamed.push_str(suffix);
        events.push(ModelEvent::TextDelta(suffix.into()));
    }
    events
}

fn update_response_tool(
    index: usize,
    item: &Value,
    arguments: ResponseToolArguments<'_>,
    done: bool,
    tools: &mut std::collections::BTreeMap<usize, ResponseToolState>,
) -> Result<Vec<ModelEvent>> {
    let tool = tools.entry(index).or_default();
    if let Some(call_id) = item.get("call_id").and_then(Value::as_str) {
        tool.call_id.get_or_insert_with(|| call_id.into());
    }
    if let Some(name) = item.get("name").and_then(Value::as_str) {
        tool.name.get_or_insert_with(|| name.into());
    }
    match arguments {
        ResponseToolArguments::None => {}
        ResponseToolArguments::Delta(delta) => tool.arguments.push_str(delta),
        ResponseToolArguments::Snapshot(snapshot) if snapshot == tool.arguments => {}
        ResponseToolArguments::Snapshot(snapshot) if snapshot.starts_with(&tool.arguments) => {
            tool.arguments.push_str(&snapshot[tool.arguments.len()..]);
        }
        ResponseToolArguments::Snapshot(_) => {
            return Err(Error::Provider(
                "OpenAI Responses final tool arguments do not match streamed arguments".into(),
            ));
        }
    }

    let mut events = Vec::new();
    if !tool.started {
        if let (Some(call_id), Some(name)) = (&tool.call_id, &tool.name) {
            tool.started = true;
            events.push(ModelEvent::ToolCallStart {
                index,
                call_id: call_id.clone(),
                name: name.clone(),
            });
        }
    }
    if tool.started && tool.emitted_arguments < tool.arguments.len() {
        let delta = tool.arguments[tool.emitted_arguments..].to_string();
        tool.emitted_arguments = tool.arguments.len();
        events.push(ModelEvent::ToolCallArgumentsDelta { index, delta });
    }
    if done && !tool.ended {
        if !tool.started {
            return Err(Error::Provider(
                "OpenAI Responses function call is missing call_id or name".into(),
            ));
        }
        tool.ended = true;
        events.push(ModelEvent::ToolCallEnd { index });
    }
    Ok(events)
}

fn apply_model(
    body: &mut Value,
    model: &crate::model::ModelSpec,
    route_max_output_tokens: Option<u64>,
) -> Result<()> {
    let object = body
        .as_object_mut()
        .ok_or_else(|| Error::Provider("OpenAI Responses request body is not an object".into()))?;
    if let Some(max) = model.max_output_tokens.or(route_max_output_tokens) {
        object.insert("max_output_tokens".into(), json!(max));
    }
    if model.reasoning.enabled || model.reasoning.effort.is_some() {
        let mut reasoning = Map::new();
        reasoning.insert("summary".into(), json!("auto"));
        if let Some(effort) = &model.reasoning.effort {
            reasoning.insert("effort".into(), json!(effort));
        }
        object.insert("reasoning".into(), Value::Object(reasoning));
    }
    if model.latency == ModelLatency::Fast {
        object.insert("service_tier".into(), json!("fast"));
    }
    Ok(())
}

fn responses_input(messages: &[ProjectedMessage]) -> Result<Vec<Value>> {
    let mut input = Vec::new();
    for message in messages {
        match &message.content {
            ProjectedContent::Parts(parts) => {
                push_responses_parts(&mut input, &message.role, parts)?
            }
            ProjectedContent::ToolResult(result) => {
                let output = if result.provider_parts.is_empty() {
                    Value::String(result.content.clone())
                } else {
                    Value::Array(responses_content(&result.provider_parts, "input_text")?)
                };
                input.push(json!({
                    "type": "function_call_output",
                    "call_id": result.call_id,
                    "output": output,
                }));
            }
            ProjectedContent::Assistant {
                text,
                replay_state,
                calls,
                ..
            } => {
                if let Some(state) = replay_state
                    .as_ref()
                    .filter(|state| state.provider_kind == "openai_responses")
                {
                    let items = state
                        .value
                        .get("items")
                        .and_then(Value::as_array)
                        .ok_or_else(|| {
                            Error::Protocol("OpenAI Responses replay state is missing items".into())
                        })?;
                    input.extend(
                        items
                            .iter()
                            .map(response_reasoning_input)
                            .collect::<Result<Vec<_>>>()?,
                    );
                }
                push_responses_text(&mut input, &message.role, text);
                for call in calls {
                    input.push(json!({
                        "type": "function_call",
                        "call_id": call.call_id,
                        "name": call.name,
                        "arguments": serde_json::to_string(&call.arguments)?,
                    }));
                }
            }
        }
    }
    Ok(input)
}

fn response_reasoning_input(item: &Value) -> Result<Value> {
    let source = item
        .as_object()
        .filter(|object| object.get("type").and_then(Value::as_str) == Some("reasoning"))
        .ok_or_else(|| {
            Error::Protocol("OpenAI Responses replay state contains a non-reasoning item".into())
        })?;
    let mut projected = Map::new();
    projected.insert("type".into(), json!("reasoning"));
    for field in ["id", "summary", "content", "encrypted_content"] {
        if let Some(value) = source.get(field) {
            projected.insert(field.into(), value.clone());
        }
    }
    Ok(Value::Object(projected))
}

fn push_responses_parts(input: &mut Vec<Value>, role: &Role, parts: &[ContentPart]) -> Result<()> {
    let text_type = if *role == Role::Assistant {
        "output_text"
    } else {
        "input_text"
    };
    let content = responses_content(parts, text_type)?;
    if !content.is_empty() {
        input.push(json!({
            "type":"message",
            "role":role_name(role),
            "content":content,
        }));
    }
    Ok(())
}

fn responses_content(parts: &[ContentPart], text_type: &str) -> Result<Vec<Value>> {
    parts
        .iter()
        .filter_map(|part| match part {
            ContentPart::Text { text } if text.is_empty() => None,
            ContentPart::Text { text } => Some(Ok(json!({"type":text_type, "text":text}))),
            ContentPart::Image { mime_type, data } => Some(Ok(json!({
                "type":"input_image",
                "detail":"auto",
                "image_url":format!("data:{mime_type};base64,{}", STANDARD.encode(data)),
            }))),
        })
        .collect()
}

fn push_responses_text(input: &mut Vec<Value>, role: &Role, text: &str) {
    if text.is_empty() {
        return;
    }
    let content_type = if *role == Role::Assistant {
        "output_text"
    } else {
        "input_text"
    };
    input.push(json!({
        "type": "message",
        "role": role_name(role),
        "content": [{"type": content_type, "text": text}],
    }));
}

fn role_name(role: &Role) -> &'static str {
    match role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    }
}

fn required_u64(value: &Value, name: &str) -> Result<u64> {
    value
        .get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::Provider(format!("OpenAI Responses event is missing {name}")))
}

pub(crate) fn responses_usage(value: &Value) -> Usage {
    let input_tokens = value.get("input_tokens").and_then(Value::as_u64);
    Usage {
        input_tokens,
        context_input_tokens: input_tokens,
        output_tokens: value.get("output_tokens").and_then(Value::as_u64),
        total_tokens: value.get("total_tokens").and_then(Value::as_u64),
        cache_read_tokens: value
            .pointer("/input_tokens_details/cached_tokens")
            .and_then(Value::as_u64),
        cache_write_tokens: None,
        reasoning_tokens: value
            .pointer("/output_tokens_details/reasoning_tokens")
            .and_then(Value::as_u64),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ProviderReplayState;

    #[test]
    fn reasoning_replay_projects_response_items_to_valid_input_items() {
        let messages = [ProjectedMessage {
            message_id: "assistant-1".into(),
            role: Role::Assistant,
            content: ProjectedContent::Assistant {
                text: String::new(),
                thinking: String::new(),
                replay_state: Some(ProviderReplayState {
                    provider_kind: "openai_responses".into(),
                    value: json!({
                        "items": [{
                            "type": "reasoning",
                            "id": "item-1",
                            "status": "completed",
                            "summary": [{"type": "summary_text", "text": "why"}],
                            "content": [],
                            "encrypted_content": "opaque",
                            "output_only": true
                        }]
                    }),
                }),
                calls: Vec::new(),
            },
        }];

        assert_eq!(
            responses_input(&messages).unwrap(),
            vec![json!({
                "type": "reasoning",
                "id": "item-1",
                "summary": [{"type": "summary_text", "text": "why"}],
                "content": [],
                "encrypted_content": "opaque"
            })]
        );
    }

    async fn spawn_sse_server(chunks: Vec<(std::time::Duration, String)>) -> String {
        use axum::{
            body::Body,
            http::{header, Response},
            routing::post,
            Router,
        };
        use std::convert::Infallible;

        let chunks = std::sync::Arc::new(chunks);
        let app = Router::new().route(
            "/v1/responses",
            post(move || {
                let chunks = chunks.clone();
                async move {
                    let body = async_stream::stream! {
                        for (delay, chunk) in chunks.iter() {
                            if !delay.is_zero() {
                                tokio::time::sleep(*delay).await;
                            }
                            yield Ok::<_, Infallible>(chunk.clone());
                        }
                    };
                    Response::builder()
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .body(Body::from_stream(body))
                        .unwrap()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{address}/v1/responses")
    }

    fn sse(event: &str, payload: Value) -> String {
        format!("event: {event}\ndata: {payload}\n\n")
    }

    fn test_invocation() -> ModelInvocation {
        use crate::model::{ModelInvocation, ModelRequest, ModelSpec, PromptSpec, ReasoningSpec};
        let mut model = ModelSpec::new("gpt-test");
        model.reasoning = ReasoningSpec {
            enabled: true,
            effort: Some("high".into()),
        };
        ModelInvocation {
            call_id: "call-1".into(),
            run_id: "run-1".into(),
            conversation_id: "conv-1".into(),
            provider_call_index: 0,
            compaction: false,
            prompt_cache_key: None,
            request: ModelRequest {
                model,
                prompt: PromptSpec {
                    instructions: String::new(),
                    tools: Vec::new(),
                },
                history: Vec::new(),
            },
        }
    }

    fn test_provider(request_url: String) -> OpenAiResponsesProvider {
        use crate::config::ProviderKind;
        OpenAiResponsesProvider::new(
            reqwest::Client::new(),
            ProviderConfig {
                kind: ProviderKind::OpenAiResponses,
                request_url,
                api_key: "test-key".into(),
                custom_headers: reqwest::header::HeaderMap::new(),
                max_output_tokens: None,
                request_timeout: std::time::Duration::from_secs(10),
            },
        )
    }

    #[tokio::test]
    async fn completed_output_items_do_not_make_clean_eof_successful() {
        for (item, item_end) in [
            (
                json!({"type": "message", "id": "msg_1", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": "hello"}]}),
                ModelEvent::TextEnd,
            ),
            (
                json!({"type": "function_call", "id": "fc_1", "call_id": "call_tool", "name": "Glob", "arguments": "{}", "status": "completed"}),
                ModelEvent::ToolCallEnd { index: 0 },
            ),
        ] {
            let payload = format!(
                "{}{}",
                sse("response.created", json!({"type": "response.created"})),
                sse(
                    "response.output_item.done",
                    json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
                ),
            );
            let url = spawn_sse_server(vec![(std::time::Duration::ZERO, payload)]).await;
            let events = test_provider(url)
                .stream(
                    test_invocation(),
                    tokio_util::sync::CancellationToken::new(),
                )
                .collect::<Vec<_>>()
                .await;

            assert!(events
                .iter()
                .any(|event| event.as_ref().is_ok_and(|event| event == &item_end)));
            assert!(
                !events
                    .iter()
                    .any(|event| matches!(event, Ok(ModelEvent::Done(_)))),
                "item completion without a terminal event produced Done: {events:?}"
            );
            let error = events.last().unwrap().as_ref().unwrap_err();
            assert!(error.is_retryable(), "{error}");
            assert!(
                error.to_string().contains("stream ended without"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn completed_output_items_with_terminal_markers_finish_successfully() {
        for (item, finish) in [
            (
                json!({"type": "message", "id": "msg_1", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": "hello"}]}),
                FinishReason::Stop,
            ),
            (
                json!({"type": "function_call", "id": "fc_1", "call_id": "call_tool", "name": "Glob", "arguments": "{}", "status": "completed"}),
                FinishReason::ToolUse,
            ),
        ] {
            let item_done = sse(
                "response.output_item.done",
                json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
            );
            for (terminal, expected_finish) in [
                ("data: [DONE]\n\n".to_string(), finish),
                (
                    sse(
                        "response.completed",
                        json!({"type": "response.completed", "response": {}}),
                    ),
                    finish,
                ),
                (
                    sse(
                        "response.incomplete",
                        json!({"type": "response.incomplete", "response": {}}),
                    ),
                    FinishReason::Length,
                ),
            ] {
                let url = spawn_sse_server(vec![(
                    std::time::Duration::ZERO,
                    format!("{item_done}{terminal}"),
                )])
                .await;
                let events = test_provider(url)
                    .stream(
                        test_invocation(),
                        tokio_util::sync::CancellationToken::new(),
                    )
                    .collect::<Vec<_>>()
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>>>()
                    .unwrap();
                assert_eq!(events.last(), Some(&ModelEvent::Done(expected_finish)));
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| matches!(event, ModelEvent::Done(_)))
                        .count(),
                    1
                );
            }
        }
    }

    #[tokio::test]
    async fn consecutive_reasoning_items_and_summaries_merge_into_one_thinking_block() {
        let mut payload = String::new();
        payload.push_str(&sse(
            "response.created",
            json!({"type": "response.created"}),
        ));
        payload.push_str(&sse(
            "response.output_item.added",
            json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "reasoning", "id": "rs_1", "summary": []}}),
        ));
        for (idx, title) in ["**First summary**", "**Second summary**"]
            .iter()
            .enumerate()
        {
            payload.push_str(&sse(
                "response.reasoning_summary_text.delta",
                json!({"type": "response.reasoning_summary_text.delta", "output_index": 0, "summary_index": idx, "delta": title}),
            ));
            payload.push_str(&sse(
                "response.reasoning_summary_text.done",
                json!({"type": "response.reasoning_summary_text.done", "output_index": 0, "summary_index": idx, "text": title}),
            ));
        }
        payload.push_str(&sse(
            "response.output_item.done",
            json!({"type": "response.output_item.done", "output_index": 0, "item": {"type": "reasoning", "id": "rs_1", "summary": [{"type": "summary_text", "text": "**First summary**"}, {"type": "summary_text", "text": "**Second summary**"}], "encrypted_content": "enc_1"}}),
        ));
        payload.push_str(&sse(
            "response.output_item.added",
            json!({"type": "response.output_item.added", "output_index": 1, "item": {"type": "reasoning", "id": "rs_2", "summary": []}}),
        ));
        payload.push_str(&sse(
            "response.reasoning_summary_text.delta",
            json!({"type": "response.reasoning_summary_text.delta", "output_index": 1, "summary_index": 0, "delta": "**Third summary**"}),
        ));
        payload.push_str(&sse(
            "response.reasoning_summary_text.done",
            json!({"type": "response.reasoning_summary_text.done", "output_index": 1, "summary_index": 0, "text": "**Third summary**"}),
        ));
        payload.push_str(&sse(
            "response.output_item.done",
            json!({"type": "response.output_item.done", "output_index": 1, "item": {"type": "reasoning", "id": "rs_2", "summary": [{"type": "summary_text", "text": "**Third summary**"}], "encrypted_content": "enc_2"}}),
        ));
        payload.push_str(&sse(
            "response.output_item.added",
            json!({"type": "response.output_item.added", "output_index": 2, "item": {"type": "function_call", "call_id": "call_tool", "name": "Glob", "arguments": ""}}),
        ));
        payload.push_str(&sse(
            "response.output_item.done",
            json!({"type": "response.output_item.done", "output_index": 2, "item": {"type": "function_call", "call_id": "call_tool", "name": "Glob", "arguments": "{}"}}),
        ));
        payload.push_str(&sse(
            "response.completed",
            json!({"type": "response.completed", "response": {"usage": {"input_tokens": 10, "output_tokens": 20, "total_tokens": 30}}}),
        ));

        let url = spawn_sse_server(vec![(std::time::Duration::ZERO, payload)]).await;
        let provider = test_provider(url);
        let events = provider
            .stream(
                test_invocation(),
                tokio_util::sync::CancellationToken::new(),
            )
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        let thinking_starts = events
            .iter()
            .filter(|event| matches!(event, ModelEvent::ThinkingStart))
            .count();
        let thinking_ends = events
            .iter()
            .filter(|event| matches!(event, ModelEvent::ThinkingEnd))
            .count();
        assert_eq!(thinking_starts, 1);
        assert_eq!(thinking_ends, 1);

        let thinking_text = events
            .iter()
            .filter_map(|event| match event {
                ModelEvent::ThinkingDelta(delta) => Some(delta.as_str()),
                _ => None,
            })
            .collect::<String>();
        assert_eq!(
            thinking_text,
            "**First summary**\n\n**Second summary**\n\n**Third summary**"
        );

        let thinking_end_pos = events
            .iter()
            .position(|event| matches!(event, ModelEvent::ThinkingEnd))
            .unwrap();
        let tool_start_pos = events
            .iter()
            .position(|event| matches!(event, ModelEvent::ToolCallStart { .. }))
            .unwrap();
        assert!(thinking_end_pos < tool_start_pos);

        let replay_items = events
            .iter()
            .filter_map(|event| match event {
                ModelEvent::ProviderReplayState(state) => state.value.get("items")?.as_array(),
                _ => None,
            })
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(replay_items.len(), 2);
        assert_eq!(replay_items[0]["id"], "rs_1");
        assert_eq!(replay_items[1]["id"], "rs_2");
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, ModelEvent::ProviderReplayState(_)))
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn incomplete_response_replays_reasoning_items_from_terminal_snapshot() {
        let item = json!({
            "type": "reasoning",
            "id": "rs_partial",
            "summary": [{"type": "summary_text", "text": "partial"}],
            "encrypted_content": "opaque-partial"
        });
        let payload = sse(
            "response.incomplete",
            json!({
                "type": "response.incomplete",
                "response": {"output": [item.clone()]}
            }),
        );
        let url = spawn_sse_server(vec![(std::time::Duration::ZERO, payload)]).await;
        let events = test_provider(url)
            .stream(
                test_invocation(),
                tokio_util::sync::CancellationToken::new(),
            )
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        assert_eq!(events.last(), Some(&ModelEvent::Done(FinishReason::Length)));
        let replay = events
            .iter()
            .find_map(|event| match event {
                ModelEvent::ProviderReplayState(state) => state.value["items"].as_array(),
                _ => None,
            })
            .expect("incomplete response must preserve reasoning replay");
        assert_eq!(replay, &[item]);
    }

    #[tokio::test]
    async fn reasoning_timer_starts_when_reasoning_item_is_added_before_summary_delta() {
        let first_chunk = format!(
            "{}{}",
            sse("response.created", json!({"type": "response.created"})),
            sse(
                "response.output_item.added",
                json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "reasoning", "id": "rs_1", "summary": []}}),
            ),
        );
        let second_chunk = format!(
            "{}{}{}{}{}{}{}",
            sse(
                "response.reasoning_summary_text.delta",
                json!({"type": "response.reasoning_summary_text.delta", "output_index": 0, "summary_index": 0, "delta": "**Verifying**"}),
            ),
            sse(
                "response.reasoning_summary_text.done",
                json!({"type": "response.reasoning_summary_text.done", "output_index": 0, "summary_index": 0, "text": "**Verifying**"}),
            ),
            sse(
                "response.output_item.done",
                json!({"type": "response.output_item.done", "output_index": 0, "item": {"type": "reasoning", "id": "rs_1", "summary": [{"type": "summary_text", "text": "**Verifying**"}]}}),
            ),
            sse(
                "response.output_item.added",
                json!({"type": "response.output_item.added", "output_index": 1, "item": {"type": "message", "id": "msg_1", "content": []}}),
            ),
            sse(
                "response.output_text.delta",
                json!({"type": "response.output_text.delta", "output_index": 1, "delta": "42"}),
            ),
            sse(
                "response.output_text.done",
                json!({"type": "response.output_text.done", "output_index": 1, "text": "42"}),
            ),
            sse(
                "response.completed",
                json!({"type": "response.completed", "response": {}}),
            ),
        );

        let url = spawn_sse_server(vec![
            (std::time::Duration::ZERO, first_chunk),
            (std::time::Duration::from_millis(60), second_chunk),
        ])
        .await;
        let provider = test_provider(url);
        let mut stream = provider.stream(
            test_invocation(),
            tokio_util::sync::CancellationToken::new(),
        );
        let mut reasoning = String::new();
        let mut thinking_started: Option<std::time::Instant> = None;
        let mut thinking_duration = None;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ModelEvent::ThinkingStart => thinking_started = Some(std::time::Instant::now()),
                ModelEvent::ThinkingDelta(delta) => reasoning.push_str(&delta),
                ModelEvent::ThinkingEnd => {
                    thinking_duration = thinking_started.take().map(|start| start.elapsed());
                }
                _ => {}
            }
        }
        assert_eq!(reasoning, "**Verifying**");
        assert!(
            thinking_duration.unwrap() >= std::time::Duration::from_millis(50),
            "thinking duration must include the silent reasoning phase after output_item.added(reasoning)"
        );
    }

    #[tokio::test]
    async fn empty_reasoning_item_closes_cleanly_before_message() {
        let payload = format!(
            "{}{}{}{}{}{}",
            sse(
                "response.output_item.added",
                json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "reasoning", "id": "rs_empty", "summary": []}}),
            ),
            sse(
                "response.output_item.done",
                json!({"type": "response.output_item.done", "output_index": 0, "item": {"type": "reasoning", "id": "rs_empty", "summary": [], "encrypted_content": "enc"}}),
            ),
            sse(
                "response.output_item.added",
                json!({"type": "response.output_item.added", "output_index": 1, "item": {"type": "message", "id": "msg_1", "content": []}}),
            ),
            sse(
                "response.output_text.delta",
                json!({"type": "response.output_text.delta", "output_index": 1, "delta": "ok"}),
            ),
            sse(
                "response.output_text.done",
                json!({"type": "response.output_text.done", "output_index": 1, "text": "ok"}),
            ),
            sse(
                "response.completed",
                json!({"type": "response.completed", "response": {}}),
            ),
        );

        let url = spawn_sse_server(vec![(std::time::Duration::ZERO, payload)]).await;
        let provider = test_provider(url);
        let mut stream = provider.stream(
            test_invocation(),
            tokio_util::sync::CancellationToken::new(),
        );
        let mut reasoning = String::new();
        let mut text = String::new();
        let mut replay_state = None;
        while let Some(event) = stream.next().await {
            match event.unwrap() {
                ModelEvent::ThinkingDelta(delta) => reasoning.push_str(&delta),
                ModelEvent::TextDelta(delta) => text.push_str(&delta),
                ModelEvent::ProviderReplayState(state) => replay_state = Some(state),
                _ => {}
            }
        }

        assert_eq!(reasoning, "");
        assert_eq!(text, "ok");
        assert!(replay_state.is_some());
    }

    #[tokio::test]
    async fn request_body_asks_for_encrypted_reasoning_when_thinking_is_enabled() {
        use axum::{
            body::Body,
            http::{header, Response},
            routing::post,
            Json, Router,
        };
        use std::sync::{Arc, Mutex};

        let captured = Arc::new(Mutex::new(None::<Value>));
        let captured_clone = captured.clone();
        let app = Router::new().route(
            "/v1/responses",
            post(move |Json(body): Json<Value>| {
                let captured = captured_clone.clone();
                async move {
                    *captured.lock().unwrap() = Some(body);
                    let payload = sse(
                        "response.completed",
                        json!({"type": "response.completed", "response": {}}),
                    );
                    Response::builder()
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .body(Body::from(payload))
                        .unwrap()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let events = test_provider(format!("http://{address}/v1/responses"))
            .stream(
                test_invocation(),
                tokio_util::sync::CancellationToken::new(),
            )
            .collect::<Vec<_>>()
            .await;
        assert!(events.last().unwrap().is_ok());
        let body = captured.lock().unwrap().clone().expect("request captured");
        assert_eq!(
            body["include"],
            json!(["reasoning.encrypted_content"]),
            "thinking replay needs encrypted reasoning items: {body}"
        );
        assert_eq!(body["prompt_cache_key"], "cursor-byok:conv-1");
    }

    #[test]
    fn complementary_snapshots_keep_order_and_opaque_fields() {
        let mut items = Vec::new();
        let summary = json!([{"type":"summary_text","text":"plan"}]);
        for item in [
            json!({"type":"reasoning","id":"a","summary":summary}),
            json!({"type":"reasoning","id":"b","encrypted_content":"second"}),
            json!({"type":"reasoning","id":"a","summary":[],"encrypted_content":"first"}),
        ] {
            assert!(record_reasoning_item(&item, &mut items).is_some());
        }
        for missing in [Value::Null, json!("")] {
            let partial = json!({"type":"reasoning","id":"a","encrypted_content":missing});
            assert!(record_reasoning_item(&partial, &mut items).is_none());
        }
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["summary"], summary);
        assert_eq!(items[0]["encrypted_content"], "first");
        assert_eq!(items[1]["encrypted_content"], "second");
    }

    #[tokio::test]
    async fn terminal_summary_preserves_encrypted_reasoning() {
        let payload = sse(
            "response.output_item.done",
            json!({"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1","summary":[],"encrypted_content":"secret"}}),
        ) + &sse(
            "response.completed",
            json!({"type":"response.completed","response":{"output":[{"type":"reasoning","id":"rs_1","summary":[]}]}}),
        );
        let url = spawn_sse_server(vec![(std::time::Duration::ZERO, payload)]).await;
        let events = test_provider(url)
            .stream(
                test_invocation(),
                tokio_util::sync::CancellationToken::new(),
            )
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let states = events
            .iter()
            .filter_map(|e| match e {
                ModelEvent::ProviderReplayState(s) => Some(s.value.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(states.len(), 1);
        assert_eq!(
            states.last().unwrap()["items"][0]["encrypted_content"],
            "secret"
        );
    }
}
