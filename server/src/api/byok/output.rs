use std::{
    collections::{BTreeMap, HashSet},
    convert::Infallible,
};

use axum::{
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    Json,
};
use futures_util::StreamExt;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::{
    model::{ProviderReplayState, Usage},
    provider::{FinishReason, ModelEvent, ProviderStream},
    Error, Result,
};

use super::protocol::Protocol;

#[derive(Default)]
struct ToolOutput {
    id: String,
    name: String,
    arguments: String,
}

#[derive(Default)]
struct Output {
    text: String,
    thinking: String,
    replay: Option<ProviderReplayState>,
    tools: BTreeMap<usize, ToolOutput>,
    usage: Option<Usage>,
    finish: Option<FinishReason>,
}

fn anthropic_content_blocks(output: &Output) -> Vec<Value> {
    if let Some(blocks) = output
        .replay
        .as_ref()
        .filter(|state| state.provider_kind == "anthropic")
        .and_then(|state| state.value.get("blocks"))
        .and_then(Value::as_array)
    {
        return blocks.clone();
    }
    if output.thinking.is_empty() {
        Vec::new()
    } else {
        vec![json!({"type":"thinking", "thinking":output.thinking})]
    }
}

impl Output {
    fn update(&mut self, event: &ModelEvent) {
        match event {
            ModelEvent::TextDelta(delta) => self.text.push_str(delta),
            ModelEvent::ThinkingDelta(delta) => self.thinking.push_str(delta),
            ModelEvent::ProviderReplayState(state) => {
                // Providers emit each block when it closes. Terminal snapshots
                // may additionally replace a Responses item with its final data.
                let key = match state.provider_kind.as_str() {
                    "anthropic" => "blocks",
                    "openai_responses" => "items",
                    _ => return,
                };
                let Some(incoming) = state.value[key].as_array() else {
                    return;
                };
                let previous = self.replay.get_or_insert_with(|| ProviderReplayState {
                    provider_kind: state.provider_kind.clone(),
                    value: json!({(key): []}),
                });
                let Some(existing) = previous.value[key].as_array_mut() else {
                    return;
                };
                for item in incoming {
                    if let Some(id) = item["id"].as_str() {
                        if let Some(current) = existing.iter_mut().find(|v| v["id"] == id) {
                            *current = item.clone();
                            continue;
                        }
                    }
                    existing.push(item.clone());
                }
            }
            ModelEvent::ToolCallStart {
                index,
                call_id,
                name,
            } => {
                self.tools.insert(
                    *index,
                    ToolOutput {
                        id: call_id.clone(),
                        name: name.clone(),
                        arguments: String::new(),
                    },
                );
            }
            ModelEvent::ToolCallArgumentsDelta { index, delta } => {
                if let Some(tool) = self.tools.get_mut(index) {
                    tool.arguments.push_str(delta);
                }
            }
            ModelEvent::Usage(usage) => self.usage = Some(*usage),
            ModelEvent::Done(reason) => self.finish = Some(*reason),
            _ => {}
        }
    }

    fn json(&self, protocol: Protocol, id: &str, model: &str) -> Value {
        let usage = self.usage_json(protocol);
        let finish = match self.finish.unwrap_or(FinishReason::Stop) {
            FinishReason::Stop => "stop",
            FinishReason::Length => "length",
            FinishReason::ToolUse => "tool_calls",
        };
        match protocol {
            Protocol::Chat => {
                let mut message = json!({"role":"assistant","content":self.text,
                    "tool_calls":self.tools.values().map(|tool| json!({"id":tool.id,"type":"function",
                        "function":{"name":tool.name,"arguments":tool.arguments}})).collect::<Vec<_>>()});
                if !self.thinking.is_empty() {
                    message["reasoning_content"] = json!(self.thinking);
                }
                json!({"id":id,"object":"chat.completion","created":0,"model":model,
                    "choices":[{"index":0,"message":message,"finish_reason":finish}],
                    "usage":usage})
            }
            Protocol::Responses => {
                let mut items = responses_reasoning_items(self, id);
                if !self.text.is_empty() {
                    items.push(json!({"id":format!("msg_{id}"),"type":"message","status":"completed",
                    "role":"assistant","content":[{"type":"output_text","text":self.text,"annotations":[]}]}));
                }
                items.extend(self.tools.values().map(|tool| json!({"type":"function_call","id":format!("fc_{}",tool.id),
                    "call_id":tool.id,"name":tool.name,"arguments":tool.arguments,"status":"completed"})));
                json!({"id":id,"object":"response","created_at":0,"status":"completed","model":model,
                    "output":items,"output_text":self.text,
                    "usage":usage})
            }
            Protocol::Messages => {
                let mut content = anthropic_content_blocks(self);
                if !self.text.is_empty() {
                    content.push(json!({"type":"text","text":self.text}));
                }
                content.extend(self.tools.values().map(|tool| {
                    json!({"type":"tool_use","id":tool.id,"name":tool.name,
                    "input":serde_json::from_str::<Value>(&tool.arguments).unwrap_or(json!({}))})
                }));
                json!({"id":id,"type":"message","role":"assistant","model":model,"content":content,
                    "stop_reason":if self.tools.is_empty() { match self.finish { Some(FinishReason::Length) => "max_tokens", _ => "end_turn" } } else { "tool_use" },
                    "stop_sequence":null,"usage":usage})
            }
        }
    }

    fn usage_json(&self, protocol: Protocol) -> Value {
        let usage = self.usage.unwrap_or_default();
        let input = usage
            .context_input_tokens
            .or(usage.input_tokens)
            .unwrap_or(0);
        let output = usage.output_tokens.unwrap_or(0);
        match protocol {
            Protocol::Chat => {
                let mut value = json!({"prompt_tokens":input,"completion_tokens":output,
                    "total_tokens":usage.total_tokens.unwrap_or(input.saturating_add(output))});
                if let Some(cached) = usage.cache_read_tokens {
                    value["prompt_tokens_details"] = json!({"cached_tokens":cached});
                }
                if let Some(reasoning) = usage.reasoning_tokens {
                    value["completion_tokens_details"] = json!({"reasoning_tokens":reasoning});
                }
                value
            }
            Protocol::Responses => {
                let mut value = json!({"input_tokens":input,"output_tokens":output,
                    "total_tokens":usage.total_tokens.unwrap_or(input.saturating_add(output))});
                if let Some(cached) = usage.cache_read_tokens {
                    value["input_tokens_details"] = json!({"cached_tokens":cached});
                }
                if let Some(reasoning) = usage.reasoning_tokens {
                    value["output_tokens_details"] = json!({"reasoning_tokens":reasoning});
                }
                value
            }
            Protocol::Messages => {
                let uncached =
                    usage
                        .context_input_tokens
                        .map_or(usage.input_tokens.unwrap_or(0), |total| {
                            total
                                .saturating_sub(usage.cache_read_tokens.unwrap_or(0))
                                .saturating_sub(usage.cache_write_tokens.unwrap_or(0))
                        });
                let mut value = json!({"input_tokens":uncached,"output_tokens":output});
                if let Some(cached) = usage.cache_read_tokens {
                    value["cache_read_input_tokens"] = json!(cached);
                }
                if let Some(written) = usage.cache_write_tokens {
                    value["cache_creation_input_tokens"] = json!(written);
                }
                value
            }
        }
    }
}

pub(super) async fn complete(
    protocol: Protocol,
    mut stream: ProviderStream,
    id: &str,
    model: &str,
) -> Result<Json<Value>> {
    let mut output = Output::default();
    while let Some(event) = stream.next().await {
        output.update(&event?);
    }
    if output.finish.is_none() {
        return Err(Error::Provider(
            "model stream ended without completion".into(),
        ));
    }
    Ok(Json(output.json(protocol, id, model)))
}

struct CancelOnDrop(CancellationToken);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub(super) fn streamed(
    protocol: Protocol,
    mut provider: ProviderStream,
    cancellation: CancellationToken,
    id: String,
    model: String,
) -> Response {
    let events = async_stream::stream! {
        let _cancel = CancelOnDrop(cancellation);
        let mut output = Output::default();
        if matches!(protocol, Protocol::Chat) {
            yield Ok::<Event, Infallible>(Event::default().data(chat_chunk(&id, &model, json!({"role":"assistant"}), Value::Null).to_string()));
        } else if matches!(protocol, Protocol::Responses) {
            yield Ok(Event::default().event("response.created").data(json!({"type":"response.created","response":{"id":id,"status":"in_progress","model":model}}).to_string()));
            yield Ok(Event::default().event("response.in_progress").data(json!({"type":"response.in_progress","response":{"id":id,"status":"in_progress","model":model}}).to_string()));
        } else {
            yield Ok(Event::default().event("message_start").data(json!({"type":"message_start","message":{"id":id,"type":"message","role":"assistant","model":model,"content":[],"usage":{"input_tokens":0,"output_tokens":0}}}).to_string()));
        }
        let mut flags = StreamFlags::default();
        let mut text_closed = false;
        let mut closed_tools = HashSet::new();
        while let Some(result) = provider.next().await {
            match result {
                Ok(event) => {
                    if matches!(event, ModelEvent::TextDelta(_)) && !flags.text_started && !matches!(protocol, Protocol::Chat) {
                        for (name, value) in stream_events(protocol, &ModelEvent::TextStart, &id, &model, &output, &mut flags) {
                            yield Ok(Event::default().event(name).data(value.to_string()));
                        }
                    }
                    if matches!(event, ModelEvent::ToolCallStart { .. } | ModelEvent::Done(_)) {
                        let closing = match protocol {
                            Protocol::Chat => Vec::new(),
                            Protocol::Responses => close_responses_reasoning(&output,&id,&mut flags),
                            Protocol::Messages => flags.close_thinking(),
                        };
                        for (name,value) in closing {
                            yield Ok(Event::default().event(name).data(value.to_string()));
                        }
                        if flags.text_started && !text_closed {
                            text_closed=true;
                            for (name, value) in stream_events(protocol, &ModelEvent::TextEnd, &id, &model, &output, &mut flags) {
                                yield Ok(Event::default().event(name).data(value.to_string()));
                            }
                        }
                    }
                    if matches!(event, ModelEvent::TextEnd) && text_closed {continue;}
                    if matches!(event, ModelEvent::Done(_)) {
                        for index in output.tools.keys().filter(|index| !closed_tools.contains(*index)).copied().collect::<Vec<_>>() {
                            for (name, value) in stream_events(protocol, &ModelEvent::ToolCallEnd { index }, &id, &model, &output, &mut flags) {
                                yield Ok(Event::default().event(name).data(value.to_string()));
                            }
                        }
                    }
                    output.update(&event);
                    for (name, value) in stream_events(protocol, &event, &id, &model, &output, &mut flags) {
                        yield Ok(Event::default().event(name).data(value.to_string()));
                    }
                    if matches!(event, ModelEvent::TextEnd | ModelEvent::Done(_)) {
                        text_closed = true;
                    }
                    if let ModelEvent::ToolCallEnd { index } = event {
                        closed_tools.insert(index);
                    }
                }
                Err(error) => {
                    yield Ok(Event::default().event("error").data(json!({"error":{"message":error.to_string(),"type":"upstream_error"}}).to_string()));
                    return;
                }
            }
        }
        if output.finish.is_some() && matches!(protocol, Protocol::Chat) {
            yield Ok(Event::default().data("[DONE]"));
        }
    };
    Sse::new(events)
        .keep_alive(KeepAlive::default())
        .into_response()
}

fn chat_chunk(id: &str, model: &str, delta: Value, finish: Value) -> Value {
    json!({"id":id,"object":"chat.completion.chunk","created":0,"model":model,
        "choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
}

#[derive(Default)]
struct StreamFlags {
    text_started: bool,
    reasoning_started: bool,
    reasoning_closed: bool,
    thinking_active: bool,
    thinking_block_count: usize,
    text_output_index: usize,
}

impl StreamFlags {
    fn tool_index(&self, output: &Output, index: usize) -> usize {
        // Providers can number tools by their upstream content block index.
        self.text_output_index
            + usize::from(self.text_started)
            + output.tools.range(..index).count()
    }

    fn close_thinking(&mut self) -> Vec<(&'static str, Value)> {
        if !self.thinking_active {
            return Vec::new();
        }
        let index = self.thinking_block_count;
        self.thinking_active = false;
        self.thinking_block_count += 1;
        self.text_output_index = self.thinking_block_count;
        vec![(
            "content_block_stop",
            json!({"type":"content_block_stop","index":index}),
        )]
    }
}

fn responses_reasoning_items(output: &Output, id: &str) -> Vec<Value> {
    if let Some(items) = output
        .replay
        .as_ref()
        .filter(|state| state.provider_kind == "openai_responses")
        .and_then(|state| state.value.get("items"))
        .and_then(Value::as_array)
    {
        return items.clone();
    }
    if output.thinking.is_empty() {
        Vec::new()
    } else {
        vec![
            json!({"id":format!("rs_{id}"),"type":"reasoning","summary":[{"type":"summary_text","text":output.thinking}]}),
        ]
    }
}

fn close_responses_reasoning(
    output: &Output,
    id: &str,
    flags: &mut StreamFlags,
) -> Vec<(&'static str, Value)> {
    if !flags.reasoning_started || flags.reasoning_closed {
        return Vec::new();
    }
    let items = responses_reasoning_items(output, id);
    let item_count = items.len();
    flags.text_output_index = item_count;
    flags.reasoning_closed = true;
    let mut events = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let summary = item
            .get("summary")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<String>();
        let summary = if summary.is_empty() && index == 0 {
            output.thinking.as_str()
        } else {
            summary.as_str()
        };
        events.push((
            "response.reasoning_summary_text.done",
            json!({"type":"response.reasoning_summary_text.done","item_id":item["id"],"summary_index":0,"text":summary,"output_index":index}),
        ));
        events.push((
            "response.output_item.done",
            json!({"type":"response.output_item.done","output_index":index,"item":item}),
        ));
    }
    events
}

fn stream_events(
    protocol: Protocol,
    event: &ModelEvent,
    id: &str,
    model: &str,
    output: &Output,
    flags: &mut StreamFlags,
) -> Vec<(&'static str, Value)> {
    match protocol {
        Protocol::Chat => match event {
            ModelEvent::ThinkingDelta(delta) => vec![(
                "message",
                chat_chunk(id, model, json!({"reasoning_content":delta}), Value::Null),
            )],
            ModelEvent::TextDelta(delta) => vec![(
                "message",
                chat_chunk(id, model, json!({"content":delta}), Value::Null),
            )],
            ModelEvent::ToolCallStart {
                index,
                call_id,
                name,
            } => vec![(
                "message",
                chat_chunk(
                    id,
                    model,
                    json!({"tool_calls":[{"index":index,"id":call_id,"type":"function","function":{"name":name,"arguments":""}}]}),
                    Value::Null,
                ),
            )],
            ModelEvent::ToolCallArgumentsDelta { index, delta } => vec![(
                "message",
                chat_chunk(
                    id,
                    model,
                    json!({"tool_calls":[{"index":index,"function":{"arguments":delta}}]}),
                    Value::Null,
                ),
            )],
            ModelEvent::Done(reason) => {
                let finish = match reason {
                    FinishReason::Stop => "stop",
                    FinishReason::Length => "length",
                    FinishReason::ToolUse => "tool_calls",
                };
                let mut events = vec![("message", chat_chunk(id, model, json!({}), json!(finish)))];
                if output.usage.is_some() {
                    events.push((
                        "message",
                        json!({"id":id,"object":"chat.completion.chunk","created":0,"model":model,
                            "choices":[],"usage":output.usage_json(protocol)}),
                    ));
                }
                events
            }
            _ => Vec::new(),
        },
        Protocol::Responses => match event {
            ModelEvent::TextStart if !flags.text_started => {
                let mut events = close_responses_reasoning(output, id, flags);
                flags.text_started = true;
                events.push((
                    "response.output_item.added",
                    json!({"type":"response.output_item.added","output_index":flags.text_output_index,"item":{"type":"message","id":format!("msg_{id}"),"status":"in_progress","role":"assistant","content":[]}}),
                ));
                events.push((
                    "response.content_part.added",
                    json!({"type":"response.content_part.added","output_index":flags.text_output_index,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}),
                ));
                events
            }
            ModelEvent::ThinkingDelta(delta) if !delta.is_empty() => {
                let mut events = Vec::new();
                if !flags.reasoning_started {
                    flags.reasoning_started = true;
                    events.push((
                        "response.output_item.added",
                        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":format!("rs_{id}"),"summary":[]}}),
                    ));
                }
                events.push((
                    "response.reasoning_summary_text.delta",
                    json!({"type":"response.reasoning_summary_text.delta","item_id":format!("rs_{id}"),"summary_index":0,"delta":delta,"output_index":0}),
                ));
                events
            }

            ModelEvent::TextDelta(delta) => vec![(
                "response.output_text.delta",
                json!({"type":"response.output_text.delta","delta":delta,"output_index":flags.text_output_index,"content_index":0}),
            )],
            ModelEvent::TextEnd if flags.text_started => vec![
                (
                    "response.output_text.done",
                    json!({"type":"response.output_text.done","text":output.text,"output_index":flags.text_output_index,"content_index":0}),
                ),
                (
                    "response.content_part.done",
                    json!({"type":"response.content_part.done","output_index":flags.text_output_index,"content_index":0,"part":{"type":"output_text","text":output.text,"annotations":[]}}),
                ),
                (
                    "response.output_item.done",
                    json!({"type":"response.output_item.done","output_index":flags.text_output_index,"item":{"type":"message","id":format!("msg_{id}"),"status":"completed","role":"assistant","content":[{"type":"output_text","text":output.text,"annotations":[]}]}}),
                ),
            ],
            ModelEvent::ToolCallStart {
                index,
                call_id,
                name,
            } => vec![(
                "response.output_item.added",
                json!({"type":"response.output_item.added","output_index":flags.tool_index(output, *index),"item":{"type":"function_call","id":format!("fc_{call_id}"),"call_id":call_id,"name":name,"arguments":"","status":"in_progress"}}),
            )],
            ModelEvent::ToolCallArgumentsDelta { index, delta } => vec![(
                "response.function_call_arguments.delta",
                json!({"type":"response.function_call_arguments.delta","output_index":flags.tool_index(output, *index),"delta":delta}),
            )],
            ModelEvent::ToolCallEnd { index } => {
                let tool = output.tools.get(index);
                let arguments = tool.map(|tool| tool.arguments.as_str()).unwrap_or_default();
                let call_id = tool.map(|tool| tool.id.as_str()).unwrap_or_default();
                vec![
                    (
                        "response.function_call_arguments.done",
                        json!({"type":"response.function_call_arguments.done","output_index":flags.tool_index(output, *index),"arguments":arguments}),
                    ),
                    (
                        "response.output_item.done",
                        json!({"type":"response.output_item.done","output_index":flags.tool_index(output, *index),"item":{"type":"function_call","id":format!("fc_{call_id}"),"call_id":call_id,"name":tool.map(|tool| tool.name.as_str()).unwrap_or("tool"),"arguments":arguments,"status":"completed"}}),
                    ),
                ]
            }
            ModelEvent::Done(_) => {
                vec![(
                    "response.completed",
                    json!({"type":"response.completed","response":output.json(protocol,id,model)}),
                )]
            }
            _ => Vec::new(),
        },
        Protocol::Messages => match event {
            ModelEvent::ThinkingStart | ModelEvent::ThinkingDelta(_) => {
                let mut events = if matches!(event, ModelEvent::ThinkingStart) {
                    flags.close_thinking()
                } else {
                    Vec::new()
                };
                if !flags.thinking_active {
                    flags.thinking_active = true;
                    let index = flags.thinking_block_count;
                    events.push(("content_block_start", json!({"type":"content_block_start","index":index,"content_block":{"type":"thinking","thinking":""}})));
                }
                if let ModelEvent::ThinkingDelta(delta) = event {
                    events.push(("content_block_delta", json!({"type":"content_block_delta","index":flags.thinking_block_count,"delta":{"type":"thinking_delta","thinking":delta}})));
                }
                events
            }
            ModelEvent::ThinkingEnd => Vec::new(),
            ModelEvent::ProviderReplayState(state) => {
                let blocks = state.value.get("blocks").and_then(Value::as_array);
                let mut events = Vec::new();
                for block in blocks.into_iter().flatten() {
                    let kind = block
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("thinking");
                    if kind == "redacted_thinking" {
                        events.extend(flags.close_thinking());
                        let index = flags.thinking_block_count;
                        events.push(("content_block_start", json!({"type":"content_block_start","index":index,"content_block":block})));
                        events.push((
                            "content_block_stop",
                            json!({"type":"content_block_stop","index":index}),
                        ));
                        flags.thinking_block_count += 1;
                        flags.text_output_index = flags.thinking_block_count;
                        continue;
                    }
                    if !flags.thinking_active {
                        flags.thinking_active = true;
                        let index = flags.thinking_block_count;
                        events.push(("content_block_start", json!({"type":"content_block_start","index":index,"content_block":{"type":"thinking","thinking":""}})));
                    }
                    let index = flags.thinking_block_count;
                    if let Some(signature) = block
                        .get("signature")
                        .and_then(Value::as_str)
                        .filter(|signature| !signature.is_empty())
                    {
                        events.push(("content_block_delta", json!({"type":"content_block_delta","index":index,"delta":{"type":"signature_delta","signature":signature}})));
                    }
                    events.extend(flags.close_thinking());
                }
                events
            }
            ModelEvent::TextStart => {
                let mut events = flags.close_thinking();
                if !flags.text_started {
                    flags.text_started = true;
                    flags.text_output_index = flags.thinking_block_count;
                    events.push((
                        "content_block_start",
                        json!({"type":"content_block_start","index":flags.text_output_index,"content_block":{"type":"text","text":""}}),
                    ));
                }
                events
            }
            ModelEvent::TextDelta(delta) => vec![(
                "content_block_delta",
                json!({"type":"content_block_delta","index":flags.text_output_index,"delta":{"type":"text_delta","text":delta}}),
            )],
            ModelEvent::TextEnd => {
                if flags.text_started {
                    vec![(
                        "content_block_stop",
                        json!({"type":"content_block_stop","index":flags.text_output_index}),
                    )]
                } else {
                    Vec::new()
                }
            }
            ModelEvent::ToolCallStart {
                index,
                call_id,
                name,
            } => vec![(
                "content_block_start",
                json!({"type":"content_block_start","index":flags.tool_index(output, *index),"content_block":{"type":"tool_use","id":call_id,"name":name,"input":{}}}),
            )],
            ModelEvent::ToolCallArgumentsDelta { index, delta } => vec![(
                "content_block_delta",
                json!({"type":"content_block_delta","index":flags.tool_index(output, *index),"delta":{"type":"input_json_delta","partial_json":delta}}),
            )],
            ModelEvent::ToolCallEnd { index } => vec![(
                "content_block_stop",
                json!({"type":"content_block_stop","index":flags.tool_index(output, *index)}),
            )],
            ModelEvent::Done(reason) => {
                let stop = match reason {
                    FinishReason::Stop => "end_turn",
                    FinishReason::Length => "max_tokens",
                    FinishReason::ToolUse => "tool_use",
                };
                vec![
                    (
                        "message_delta",
                        json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":output.usage_json(protocol)}),
                    ),
                    ("message_stop", json!({"type":"message_stop"})),
                ]
            }
            _ => Vec::new(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cross_protocol_sse_emits_thinking_before_provider_finishes() {
        for protocol in [Protocol::Messages, Protocol::Responses, Protocol::Chat] {
            let provider =
                futures_util::stream::iter([Ok(ModelEvent::ThinkingDelta("live-plan".into()))])
                    .chain(futures_util::stream::pending());
            let response = streamed(
                protocol,
                Box::pin(provider),
                CancellationToken::new(),
                "id".into(),
                "test".into(),
            );
            let mut stream = response.into_body().into_data_stream();
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while let Some(data) = stream.next().await {
                    if String::from_utf8_lossy(&data.unwrap()).contains("live-plan") {
                        return;
                    }
                }
                panic!("missing live thinking delta");
            })
            .await
            .expect("SSE must not buffer until Done");
        }
    }
}
