//! Exercise Cursor parameters through the persisted model and real HTTP router.
#[path = "support/fixtures.rs"]
mod fixtures;

use axum::{routing::post, Json, Router};
use cursor_server::{
    cursor::inference::{
        codec::{
            InferenceModelConfig, InferenceModelParameterValue, InferenceRequestedModel,
            InferenceStreamRequest,
        },
        translate::to_model_invocation,
    },
    model::{
        ModelConfigInput, ModelInvocation, ModelType, OPENAI_CHAT_ENDPOINT,
        OPENAI_RESPONSES_ENDPOINT,
    },
    network::NetworkClients,
    provider::{Provider, ProviderRouter},
};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

fn picker(parameters: &[(&str, &str)]) -> InferenceRequestedModel {
    InferenceRequestedModel {
        parameters: parameters
            .iter()
            .map(|&(id, value)| InferenceModelParameterValue {
                id: id.into(),
                value: value.into(),
            })
            .collect(),
        ..Default::default()
    }
}

async fn capture(
    router: &ProviderRouter,
    invocation: ModelInvocation,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<Value>,
) -> Value {
    let mut events = router.stream(invocation, CancellationToken::new());
    while let Some(event) = events.next().await {
        event.unwrap();
    }
    rx.try_recv().unwrap()
}

#[tokio::test]
async fn partial_invoke_keeps_run_defaults_and_router_forwards_supported_sampling() {
    for endpoint in [
        "/v1/messages",
        OPENAI_CHAT_ENDPOINT,
        OPENAI_RESPONSES_ENDPOINT,
    ] {
        let (_dir, store) = fixtures::temp_store().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}{}", listener.local_addr().unwrap(), endpoint);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sse=match endpoint {
            "/v1/messages"=>"data: {\"type\":\"message_stop\"}\n\n",
            OPENAI_CHAT_ENDPOINT=>"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
            _=>"data: {\"type\":\"response.completed\",\"response\":{}}\n\n",
        };
        let app = Router::new().route(
            endpoint,
            post(move |Json(body): Json<Value>| async move {
                tx.send(body).unwrap();
                ([("content-type", "text/event-stream")], sse)
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let anthropic = endpoint == "/v1/messages";
        let input = ModelConfigInput {
            display_name: "Test".into(),
            model_type: if anthropic {
                ModelType::Anthropic
            } else {
                ModelType::OpenAi
            },
            base_url: url,
            use_full_url: true,
            api_key: "test".into(),
            model_id: "test".into(),
            tooltip_data: "test".into(),
            openai_endpoint: endpoint.into(),
            openai_extra_params_enabled: true,
            openai_extra_params: json!({"temperature":0.9,"include":["file_search_call.results"]}),
            anthropic_extra_params_enabled: true,
            anthropic_extra_params: json!({"temperature":0.9}),
            anthropic_max_tokens: Some(4096),
            thinking_budget_tokens: anthropic.then_some(2048),
            context_window_tokens: Some(128000),
            reasoning_effort: Some("medium".into()),
            sort_order: 0,
            group_name: None,
            custom_headers_enabled: false,
            custom_headers: json!({}),
            max_completion_tokens: None,
            anthropic_thinking_effort: None,
        };
        let model = store.create_model(&input).await.unwrap();
        let router = ProviderRouter::new(
            store.clone(),
            NetworkClients::new(store.clone()),
            Duration::from_secs(5),
            Duration::from_secs(5),
        );
        let run = picker(&[("context", "1m"), ("reasoning", "low"), ("fast", "true")]);
        for (index, fast) in [true, false].into_iter().enumerate() {
            let request = InferenceStreamRequest {
                requested_model: (!fast).then(|| picker(&[("fast", "false")])),
                model_config: Some(InferenceModelConfig {
                    temperature: Some(0.5),
                    top_p: Some(0.75),
                    top_k: Some(33),
                    stop_sequences: vec!["END".into()],
                    max_tokens: Some(4096),
                }),
                ..Default::default()
            };
            let invocation = to_model_invocation(
                "run",
                "conv",
                &format!("call-{index}"),
                index as u64,
                0,
                None,
                &model,
                &request,
                Some(&run),
            );
            assert_eq!(
                invocation.request.model.context_window_tokens,
                Some(1_000_000)
            );
            let body = capture(&router, invocation, &mut rx).await;
            assert_eq!(body["temperature"], 0.5);
            assert_eq!(body["top_p"], 0.75);
            if anthropic {
                assert_eq!(body["output_config"]["effort"], "low");
                assert_eq!(body["speed"] == "fast", fast);
                assert_eq!(
                    body["thinking"],
                    json!({"type":"enabled","budget_tokens":2048})
                );
                assert_eq!(body["top_k"], 33);
                assert_eq!(body["stop_sequences"], json!(["END"]));
            } else {
                assert_eq!(body["service_tier"] == "fast", fast);
                assert!(body.get("top_k").is_none() && body.get("stop_sequences").is_none());
                if endpoint == OPENAI_CHAT_ENDPOINT {
                    assert_eq!(body["reasoning_effort"], "low");
                    assert_eq!(body["stop"], json!(["END"]));
                } else {
                    assert_eq!(body["reasoning"]["effort"], "low");
                    assert!(body.get("stop").is_none());
                    let include = body["include"].as_array().unwrap();
                    assert!(include.contains(&json!("file_search_call.results")));
                    assert!(include.contains(&json!("reasoning.encrypted_content")));
                }
            }
        }
        // Use the real model IDs for provider-specific restrictions. A mock
        // compatible endpoint above must still receive its supported fields.
        let mut known = input.clone();
        known.model_id = if anthropic {
            "claude-sonnet-4-6"
        } else {
            "gpt-5.4"
        }
        .into();
        known.display_name = "Known".into();
        known.anthropic_extra_params = json!({"max_tokens":4096});
        let restricted = store.create_model(&known).await.unwrap();
        let request = InferenceStreamRequest {
            model_config: Some(InferenceModelConfig {
                temperature: Some(0.5),
                top_p: Some(0.75),
                top_k: Some(33),
                stop_sequences: vec!["{{SessionId}}".into()],
                max_tokens: Some(1024),
            }),
            ..Default::default()
        };
        let invocation = to_model_invocation(
            "run",
            "conv",
            "restricted",
            2,
            0,
            None,
            &restricted,
            &request,
            Some(&run),
        );
        let body = capture(&router, invocation, &mut rx).await;
        for key in ["temperature", "top_p", "top_k"] {
            assert!(body.get(key).is_none(), "{body}");
        }
        if anthropic {
            assert_eq!(body["max_tokens"], 4096);
            assert_eq!(body["thinking"]["budget_tokens"], 2048);
            assert_eq!(body["stop_sequences"], json!(["{{SessionId}}"]));
        }
        if endpoint == OPENAI_CHAT_ENDPOINT {
            let mut literal = request.clone();
            literal.model_config.as_mut().unwrap().temperature = None;
            let invocation = to_model_invocation(
                "run",
                "conv",
                "literal",
                3,
                0,
                None,
                &model,
                &literal,
                Some(&run),
            );
            let mut changed = input.clone();
            changed.openai_extra_params_enabled = false;
            let saved = store
                .update_model(&model.model_hash, &changed)
                .await
                .unwrap();
            assert_eq!(saved.model_hash, model.model_hash);
            let body = capture(&router, invocation, &mut rx).await;
            assert!(body.get("temperature").is_none() && body.get("include").is_none());
            assert_eq!(body["stop"], json!(["{{SessionId}}"]));
        }
        server.abort();
    }
}
