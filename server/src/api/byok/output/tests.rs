use super::*;
use crate::provider::ModelEvent::*;

fn tool(i: usize) -> ModelEvent {
    ToolCallStart {
        index: i,
        call_id: format!("c{i}"),
        name: format!("t{i}"),
    }
}

async fn capture(protocol: Protocol, events: Vec<ModelEvent>) -> Vec<Value> {
    let response = streamed(
        protocol,
        Box::pin(futures_util::stream::iter(events.into_iter().map(Ok))),
        CancellationToken::new(),
        "case".into(),
        "mock".into(),
    );
    let data = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    std::str::from_utf8(&data)
        .unwrap()
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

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

#[tokio::test]
async fn messages_serialize_parallel_tool_blocks() {
    let values = capture(
        Protocol::Messages,
        vec![
            tool(0),
            tool(1),
            ModelEvent::ToolCallArgumentsDelta {
                index: 0,
                delta: "{}".into(),
            },
            ModelEvent::ToolCallArgumentsDelta {
                index: 1,
                delta: "{}".into(),
            },
            ModelEvent::ToolCallEnd { index: 1 },
            ModelEvent::ToolCallEnd { index: 0 },
            ModelEvent::Done(FinishReason::ToolUse),
        ],
    )
    .await;
    let edges = values
        .iter()
        .filter_map(|value| Some((value["type"].as_str()?, value["index"].as_u64()?)))
        .collect::<Vec<_>>();
    assert_eq!(
        edges,
        [
            ("content_block_start", 0),
            ("content_block_delta", 0),
            ("content_block_stop", 0),
            ("content_block_start", 1),
            ("content_block_delta", 1),
            ("content_block_stop", 1)
        ]
    );
}

#[tokio::test]
async fn messages_keep_continuous_text_blocks_separate() {
    let values = capture(
        Protocol::Messages,
        vec![
            ModelEvent::TextStart,
            ModelEvent::TextDelta("one".into()),
            ModelEvent::TextEnd,
            ModelEvent::TextStart,
            ModelEvent::TextDelta("two".into()),
            ModelEvent::TextEnd,
            ModelEvent::Done(FinishReason::Stop),
        ],
    )
    .await;
    let deltas = values
        .iter()
        .filter(|value| value["type"] == "content_block_delta")
        .map(|value| (value["index"].clone(), value["delta"]["text"].clone()))
        .collect::<Vec<_>>();
    assert_eq!(deltas, [(json!(0), json!("one")), (json!(1), json!("two"))]);
    let stops = values
        .iter()
        .filter(|value| value["type"] == "content_block_stop")
        .map(|value| value["index"].clone())
        .collect::<Vec<_>>();
    assert_eq!(stops, [json!(0), json!(1)]);
}

#[tokio::test]
async fn responses_tool_indices_match_completed_output_when_arriving_out_of_order() {
    let values = capture(
        Protocol::Responses,
        vec![
            tool(1),
            tool(0),
            ModelEvent::ToolCallEnd { index: 0 },
            ModelEvent::ToolCallEnd { index: 1 },
            ModelEvent::Done(FinishReason::ToolUse),
        ],
    )
    .await;
    let completed = values.last().unwrap();
    for value in values.iter().filter(|value| value.get("item").is_some()) {
        let index = value["output_index"].as_u64().unwrap() as usize;
        assert_eq!(
            value["item"]["call_id"],
            completed["response"]["output"][index]["call_id"]
        );
    }
}

#[tokio::test]
async fn responses_keep_each_text_item_lifecycle_and_index() {
    let values = capture(
        Protocol::Responses,
        vec![
            ModelEvent::TextStart,
            ModelEvent::TextDelta("one".into()),
            ModelEvent::TextEnd,
            ModelEvent::TextStart,
            ModelEvent::TextDelta("two".into()),
            ModelEvent::TextEnd,
            ModelEvent::Done(FinishReason::Stop),
        ],
    )
    .await;
    let done = values
        .iter()
        .filter(|value| value["type"] == "response.output_item.done")
        .map(|value| value["item"].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        done,
        values.last().unwrap()["response"]["output"]
            .as_array()
            .unwrap()
            .to_vec()
    );
    assert_eq!(done[0]["content"][0]["text"], "one");
    assert_eq!(done[1]["content"][0]["text"], "two");
}

#[tokio::test]
async fn messages_keep_arguments_arriving_after_interleaved_text() {
    let events = capture(
        Protocol::Messages,
        vec![
            tool(0),
            ToolCallArgumentsDelta {
                index: 0,
                delta: "{".into(),
            },
            TextStart,
            TextDelta("after".into()),
            TextEnd,
            ToolCallArgumentsDelta {
                index: 0,
                delta: "}".into(),
            },
            ToolCallEnd { index: 0 },
            Done(FinishReason::ToolUse),
        ],
    )
    .await;
    let deltas = events
        .iter()
        .filter(|e| e["type"] == "content_block_delta")
        .map(|e| (e["index"].clone(), e["delta"].clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        deltas,
        [
            (
                json!(0),
                json!({"type":"input_json_delta","partial_json":"{"})
            ),
            (
                json!(0),
                json!({"type":"input_json_delta","partial_json":"}"})
            ),
            (json!(1), json!({"type":"text_delta","text":"after"})),
        ]
    );
}

#[tokio::test]
async fn interleaved_arguments_follow_their_content_block() {
    let events = capture(
        Protocol::Messages,
        vec![
            TextStart,
            TextDelta("one".into()),
            TextEnd,
            TextStart,
            TextDelta("two".into()),
            TextEnd,
            tool(5),
            ToolCallArgumentsDelta {
                index: 5,
                delta: "{".into(),
            },
            tool(0),
            ToolCallArgumentsDelta {
                index: 0,
                delta: "{\"b\":2}".into(),
            },
            ToolCallArgumentsDelta {
                index: 5,
                delta: "\"a\":1}".into(),
            },
            ToolCallEnd { index: 0 },
            ToolCallEnd { index: 5 },
            Done(FinishReason::ToolUse),
        ],
    )
    .await;
    let mut active = None;
    let mut count = 0;
    let mut current = String::new();
    let mut args = std::collections::BTreeMap::<String, String>::new();
    for event in &events {
        let index = event["index"].as_u64();
        match event["type"].as_str().unwrap() {
            "content_block_start" => {
                assert_eq!(active, None, "{events:?}");
                assert_eq!(index, Some(count), "{events:?}");
                active = index;
                count += 1;
                current = event["content_block"]["id"]
                    .as_str()
                    .unwrap_or_default()
                    .into();
            }
            "content_block_delta" => {
                assert_eq!(active, index, "{events:?}");
                if let Some(s) = event["delta"]["partial_json"].as_str() {
                    args.entry(current.clone()).or_default().push_str(s);
                }
            }
            "content_block_stop" => {
                assert_eq!(active.take(), index, "{events:?}");
            }
            _ => {}
        }
    }
    assert_eq!(active, None);
    assert_eq!(args["c5"], "{\"a\":1}");
    assert_eq!(args["c0"], "{\"b\":2}");
}

#[tokio::test]
async fn responses_preserve_mixed_and_implicit_text_indices() {
    for input in [
        vec![
            ThinkingStart,
            ThinkingDelta("why".into()),
            ThinkingEnd,
            TextStart,
            TextDelta("one".into()),
            TextEnd,
            tool(1),
            ToolCallEnd { index: 1 },
            TextStart,
            TextDelta("two".into()),
            TextEnd,
            Done(FinishReason::Stop),
        ],
        vec![
            tool(7),
            ToolCallEnd { index: 7 },
            TextDelta("implicit".into()),
            Done(FinishReason::Stop),
        ],
        vec![
            TextStart,
            TextEnd,
            TextStart,
            TextDelta("real".into()),
            TextEnd,
            Done(FinishReason::Stop),
        ],
    ] {
        let events = capture(Protocol::Responses, input).await;
        let items = events.last().unwrap()["response"]["output"]
            .as_array()
            .unwrap();
        let mut seen = std::collections::HashSet::new();
        for event in &events {
            let Some(i) = event["output_index"].as_u64().map(|i| i as usize) else {
                continue;
            };
            assert!(i < items.len(), "{events:?}");
            match event["type"].as_str().unwrap() {
                "response.output_item.added" => {
                    assert_eq!(items[i]["id"], event["item"]["id"], "{events:?}");
                    assert!(seen.insert(i));
                }
                "response.output_item.done" => assert_eq!(items[i], event["item"], "{events:?}"),
                "response.content_part.done" => {
                    assert_eq!(items[i]["content"][0], event["part"], "{events:?}")
                }
                _ => {}
            }
        }
        assert_eq!(seen.len(), items.len(), "{events:?}");
    }
}

#[tokio::test]
async fn responses_keep_opaque_items_before_and_after_text() {
    let replay = |v: Value| {
        ModelEvent::ProviderReplayState(crate::model::ProviderReplayState {
            provider_kind: "openai_responses".into(),
            value: json!({"items":[v]}),
        })
    };
    let encrypted =
        json!({"type":"reasoning","id":"rs_x","encrypted_content":"secret","summary":[]});
    let partial = json!({"type":"reasoning","id":"rs_x","summary":[]});
    for input in [
        vec![
            replay(encrypted.clone()),
            TextStart,
            TextDelta("yes".into()),
            TextEnd,
            replay(partial.clone()),
            Done(FinishReason::Stop),
        ],
        vec![
            ThinkingStart,
            ThinkingDelta("thinking".into()),
            ThinkingEnd,
            replay(partial.clone()),
            TextStart,
            TextDelta("yes".into()),
            TextEnd,
            replay(encrypted.clone()),
            Done(FinishReason::Stop),
        ],
        vec![
            TextStart,
            TextDelta("yes".into()),
            TextEnd,
            replay(encrypted.clone()),
            Done(FinishReason::Stop),
        ],
    ] {
        let events = capture(Protocol::Responses, input).await;
        let items = events.last().unwrap()["response"]["output"]
            .as_array()
            .unwrap();
        assert_eq!(items.len(), 2, "{events:?}");
        assert!(
            items
                .iter()
                .any(|item| item["encrypted_content"] == "secret"),
            "{events:?}"
        );
    }
}
