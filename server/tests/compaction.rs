//! Verifies explicit and automatic context compaction behavior.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::IntoResponse,
    routing::post,
    Json, Router,
};
use cursor_server::{
    cursor::prompting::{PromptAssets, PromptCompiler},
    cursor::{
        protocol::{
            connect,
            proto::{agent::v1 as pb, aiserver::v1 as ai},
        },
        TransportCommand, TransportRegistry,
    },
    model::{
        ContentPart, ConversationId, MessageContent, ModelConfigInput, ModelType, Origin,
        ProjectedContent, Role, Usage, OPENAI_CHAT_ENDPOINT, OPENAI_RESPONSES_ENDPOINT,
    },
    network::NetworkClients,
    provider::{FinishReason, ModelEvent, ProviderRouter},
};
use prost::Message;

#[tokio::test]
async fn summarize_replaces_model_history_and_preserves_cursor_history() {
    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&ModelConfigInput {
            sort_order: 0,
            display_name: "Test Model".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: "https://example.com/v1/chat/completions".into(),
            use_full_url: true,
            api_key: "test-key".into(),
            tooltip_data: "Test Model".into(),
            model_id: "test-model".into(),
            reasoning_effort: None,
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: None,
            max_completion_tokens: None,
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
        })
        .await
        .unwrap();
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_response("old answer", 4_000, 12));
    provider.push(vec![
        ModelEvent::Start {
            model_call_id: "summary-call".into(),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta("Durable ".into()),
        ModelEvent::TextDelta("summary".into()),
        ModelEvent::TextEnd,
        ModelEvent::Usage(Usage {
            input_tokens: Some(4_012),
            context_input_tokens: Some(4_012),
            output_tokens: Some(9),
            total_tokens: Some(4_021),
            ..Default::default()
        }),
        ModelEvent::Done(FinishReason::Stop),
    ]);
    provider.push(text_response("new answer", 900, 5));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store.clone(),
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let first = run(
        &registry,
        "first",
        user_request(
            "conversation",
            "user-1",
            "remember alpha",
            &model.model_hash,
            None,
        ),
    )
    .await;
    let first_state = first.checkpoints.last().unwrap().clone();
    let old_turns = first_state.turns.clone();
    let old_roots = first_state.root_prompt_messages_json.clone();
    assert!(old_roots.len() >= 3);

    let compacted = run(
        &registry,
        "compact",
        summary_request("conversation", &model.model_hash, first_state),
    )
    .await;
    assert_eq!(compacted.summary_started, 1);
    assert_eq!(compacted.summary, "Durable summary");
    assert_eq!(compacted.summary_completed, 1);
    assert_eq!(compacted.turn_ended, 1);
    assert_eq!(compacted.token_delta, 0);
    assert_eq!(compacted.checkpoints.len(), 3);
    assert!(compacted
        .checkpoints
        .windows(2)
        .all(|pair| pair[0] == pair[1]));

    let compacted_state = compacted.checkpoints.last().unwrap();
    assert_eq!(compacted_state.root_prompt_messages_json.len(), 2);
    assert_eq!(compacted_state.root_prompt_messages_json[0], old_roots[0]);
    let system_blob: serde_json::Value =
        serde_json::from_slice(&first.blobs[&old_roots[0]]).unwrap();
    assert_eq!(system_blob["role"], "system");
    assert!(
        system_blob["content"].is_string(),
        "system root content must be a plain string for Cursor official CoreSystemMessage compatibility"
    );
    assert!(system_blob.get("id").is_none());
    assert!(compacted_state.turns.starts_with(&old_turns));
    assert_eq!(compacted_state.turns.len(), old_turns.len() + 1);
    assert_eq!(compacted_state.self_summary_count, 1);
    let summary_id = compacted_state.summary.as_ref().unwrap();
    let summary = ai::ConversationSummary::decode(compacted.blobs[summary_id].as_slice()).unwrap();
    assert_eq!(summary.summary, "Durable summary");
    let archive_id = compacted_state.summary_archive.as_ref().unwrap();
    let archive =
        pb::ConversationSummaryArchive::decode(compacted.blobs[archive_id].as_slice()).unwrap();
    assert_eq!(archive.summary, "Durable summary");
    assert_eq!(archive.window_tail, 0);
    assert_eq!(archive.summarized_messages, old_roots[1..]);
    assert_eq!(
        archive.summary_message,
        compacted_state.root_prompt_messages_json[1]
    );

    let stored = store
        .load_current_messages(&ConversationId::new("conversation"))
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].origin, Origin::Runtime);
    assert_eq!(stored[0].role, Role::User);
    assert!(matches!(
        &stored[0].content,
        MessageContent::Parts { parts }
            if matches!(parts.as_slice(), [ContentPart::Text { text }]
                if text == "<conversation_summary>\nDurable summary\n</conversation_summary>")
    ));

    let after = run(
        &registry,
        "after",
        user_request(
            "conversation",
            "user-2",
            "what remains?",
            &model.model_hash,
            Some(compacted_state.clone()),
        ),
    )
    .await;
    assert!(after
        .checkpoints
        .last()
        .unwrap()
        .root_prompt_messages_json
        .starts_with(&compacted_state.root_prompt_messages_json));
    let requests = provider.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests[1].prompt, requests[0].prompt,
        "manual compaction must reuse the live prompt instructions and tools to hit provider prefix cache"
    );
    assert_eq!(
        requests[1].model, requests[0].model,
        "manual compaction must preserve model reasoning and output settings"
    );
    assert!(
        requests[1].history.starts_with(&requests[0].history),
        "manual compaction history must be an exact append-only extension of the prior turn"
    );
    assert_eq!(requests[1].history.len(), 3);
    assert_eq!(
        requests[1].history[2].message_id, "compaction:instruction",
        "manual compaction must append the summarize instruction as its user tail"
    );
    assert_eq!(requests[2].history.len(), 2);
    let ProjectedContent::Parts(summary_parts) = &requests[2].history[0].content else {
        panic!("first post-compaction message must be the summary")
    };
    assert!(
        matches!(summary_parts.as_slice(), [ContentPart::Text { text }]
        if text.contains("Durable summary"))
    );
    let ProjectedContent::Parts(new_user_parts) = &requests[2].history[1].content else {
        panic!("second post-compaction message must be the new runtime user")
    };
    assert!(
        matches!(new_user_parts.as_slice(), [ContentPart::Text { text }]
        if text.contains("what remains?") && !text.contains("remember alpha"))
    );
}

#[tokio::test]
async fn automatic_compaction_preflights_provider_input_and_records_rebuilt_tokens() {
    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&ModelConfigInput {
            sort_order: 0,
            display_name: "Auto Compact Model".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: "https://example.com/v1/chat/completions".into(),
            use_full_url: true,
            api_key: "test-key".into(),
            tooltip_data: "Auto Compact Model".into(),
            model_id: "auto-compact-model".into(),
            reasoning_effort: None,
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: Some(100_000),
            max_completion_tokens: None,
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
        })
        .await
        .unwrap();
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_response(&"x".repeat(400_000), 150_000, 1_000));
    provider.push(text_response("automatic durable summary", 120_000, 20));
    provider.push(text_response("continued after compaction", 20_000, 20));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let first = run(
        &registry,
        "auto-first",
        user_request(
            "auto-conversation",
            "auto-user-1",
            "start",
            &model.model_hash,
            None,
        ),
    )
    .await;
    let first_state = first.checkpoints.last().unwrap().clone();
    assert!(first_state.token_details.as_ref().unwrap().used_tokens > 100_000);

    let second = run(
        &registry,
        "auto-second",
        user_request(
            "auto-conversation",
            "auto-user-2",
            "continue",
            &model.model_hash,
            Some(first_state),
        ),
    )
    .await;
    assert_eq!(second.summary_started, 1);
    assert_eq!(second.summary_completed, 1);
    assert_eq!(
        &second.interaction_events[..4],
        &[
            "token_delta:0",
            "summary_started",
            "summary_completed",
            "token_delta:0",
        ],
        "automatic compaction must publish estimated usage before summarizing and zero usage after"
    );
    let compacted_tokens = second
        .checkpoints
        .iter()
        .filter_map(|state| state.token_details.as_ref())
        .map(|details| details.used_tokens)
        .find(|tokens| *tokens > 0 && *tokens < 100_000)
        .expect("compacted checkpoint must record rebuilt context tokens");
    assert!(compacted_tokens < 90_000);

    let requests = provider.requests();
    assert_eq!(requests.len(), 3);
    assert!(!requests[0].prompt.tools.is_empty());
    assert_eq!(
        requests[1].prompt, requests[0].prompt,
        "preflight automatic compaction must keep instructions and tools identical for prefix-cache reuse"
    );
    assert_eq!(requests[1].model, requests[0].model);
    assert!(
        requests[1].history.starts_with(&requests[0].history),
        "preflight automatic compaction must preserve the entire prior message prefix without splicing"
    );
    assert_eq!(
        requests[1].history.last().unwrap().message_id,
        "compaction:instruction"
    );
    assert_eq!(requests[2].prompt, requests[0].prompt);
    assert!(requests[1]
        .history
        .iter()
        .any(|message| match &message.content {
            ProjectedContent::Assistant { text, .. } => text.len() == 400_000,
            _ => false,
        }));
    assert!(requests[2]
        .history
        .iter()
        .all(|message| match &message.content {
            ProjectedContent::Assistant { text, .. } => text.len() != 400_000,
            _ => true,
        }));
}

#[tokio::test]
async fn incremental_preflight_uses_conversation_anchor_across_model_switch() {
    let (_directory, store) = fixtures::temp_store().await;
    let model_a = store
        .create_model(&ModelConfigInput {
            sort_order: 0,
            display_name: "Anchor Model A".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: "https://example.com/v1/chat/completions".into(),
            use_full_url: true,
            api_key: "test-key".into(),
            tooltip_data: "Anchor Model A".into(),
            model_id: "anchor-model-a".into(),
            reasoning_effort: None,
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: None,
            max_completion_tokens: None,
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
        })
        .await
        .unwrap();
    let model_b = store
        .create_model(&ModelConfigInput {
            sort_order: 1,
            display_name: "Anchor Model B".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: "https://example.com/v1/chat/completions".into(),
            use_full_url: true,
            api_key: "test-key".into(),
            tooltip_data: "Anchor Model B".into(),
            model_id: "anchor-model-b".into(),
            reasoning_effort: None,
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: Some(200_000),
            max_completion_tokens: None,
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
        })
        .await
        .unwrap();
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_response("old answer", 103_904, 12));
    provider.push(text_response("new answer", 104_000, 12));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let first = run(
        &registry,
        "anchor-first",
        user_request(
            "anchor-conversation",
            "anchor-user-1",
            &"x".repeat(400_000),
            &model_a.model_hash,
            None,
        ),
    )
    .await;
    let second = run(
        &registry,
        "anchor-second",
        user_request(
            "anchor-conversation",
            "anchor-user-2",
            "short follow-up",
            &model_b.model_hash,
            first.checkpoints.last().cloned(),
        ),
    )
    .await;

    assert_eq!(second.summary_started, 0);
    assert_eq!(second.summary_completed, 0);
    assert_eq!(provider.requests().len(), 2);
}

#[tokio::test]
async fn irreducibly_oversized_current_input_fails_before_provider_dispatch() {
    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&ModelConfigInput {
            sort_order: 0,
            display_name: "Overflow Model".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: "https://example.com/v1/chat/completions".into(),
            use_full_url: true,
            api_key: "test-key".into(),
            tooltip_data: "Overflow Model".into(),
            model_id: "overflow-model".into(),
            reasoning_effort: None,
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: Some(100_000),
            max_completion_tokens: None,
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
        })
        .await
        .unwrap();
    let provider = fake_provider::FakeProvider::default();
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let output = run(
        &registry,
        "overflow-request",
        user_request(
            "overflow-conversation",
            "overflow-user",
            &"x".repeat(400_000),
            &model.model_hash,
            None,
        ),
    )
    .await;

    assert!(provider.requests().is_empty());
    assert_eq!(output.summary_started, 0);
    assert_eq!(output.summary_completed, 0);
}

fn windowed_model(model_id: &str, context_window_tokens: Option<u64>) -> ModelConfigInput {
    ModelConfigInput {
        sort_order: 0,
        display_name: model_id.into(),
        group_name: None,
        model_type: ModelType::OpenAi,
        base_url: "https://example.com/v1/chat/completions".into(),
        use_full_url: true,
        api_key: "test-key".into(),
        tooltip_data: model_id.into(),
        model_id: model_id.into(),
        reasoning_effort: None,
        openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
        openai_extra_params_enabled: false,
        openai_extra_params: serde_json::json!({}),
        custom_headers_enabled: false,
        custom_headers: serde_json::json!({}),
        anthropic_extra_params_enabled: false,
        anthropic_extra_params: serde_json::json!({}),
        context_window_tokens,
        max_completion_tokens: None,
        anthropic_max_tokens: None,
        anthropic_thinking_effort: None,
        thinking_budget_tokens: None,
    }
}

#[tokio::test]
async fn provider_overflow_refusal_compacts_and_retries_once() {
    // The estimate cleared the compaction check, but the provider counted
    // more and refused. The refusal is the trigger the estimate missed.
    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&windowed_model("refusal-model", Some(1_000_000)))
        .await
        .unwrap();
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_response("first answer", 4_000, 12));
    provider.push_error(cursor_server::Error::Provider(
        "Anthropic 400 Bad Request: {\"type\":\"error\",\"error\":{\"type\":\
         \"invalid_request_error\",\"message\":\"prompt is too long: 1002148 tokens > \
         1000000 maximum\"}}"
            .into(),
    ));
    provider.push(text_response("durable summary", 3_000, 20));
    provider.push(text_response("answer after compaction", 500, 20));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let first = run(
        &registry,
        "refusal-first",
        user_request(
            "refusal-conversation",
            "refusal-user-1",
            "start",
            &model.model_hash,
            None,
        ),
    )
    .await;
    let second = run(
        &registry,
        "refusal-second",
        user_request(
            "refusal-conversation",
            "refusal-user-2",
            "continue",
            &model.model_hash,
            first.checkpoints.last().cloned(),
        ),
    )
    .await;

    assert_eq!(second.summary_started, 1);
    assert_eq!(second.summary_completed, 1);
    assert_eq!(second.turn_ended, 1);
    let requests = provider.requests();
    assert_eq!(
        requests.len(),
        4,
        "refused call, summary call, retried call"
    );
    assert!(requests[2].prompt.tools.is_empty());
    assert_eq!(
        requests[2].history.last().unwrap().role,
        Role::User,
        "the summarizer history must end with a user message"
    );
    assert!(!requests[3].prompt.tools.is_empty());
    assert!(requests[3]
        .history
        .iter()
        .any(|message| match &message.content {
            ProjectedContent::Parts(parts) =>
                matches!(parts.as_slice(), [ContentPart::Text { text }]
            if text.contains("durable summary")),
            _ => false,
        }));
}

#[tokio::test]
async fn preflight_compaction_preserves_reasoning_and_full_prefix_including_request_context_and_current_turn(
) {
    let (_directory, store) = fixtures::temp_store().await;
    let mut config = windowed_model("prefix-compact-model", Some(100_000));
    config.reasoning_effort = Some("high".into());
    let model = store.create_model(&config).await.unwrap();
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_response(&"x".repeat(400_000), 95_000, 1_000));
    provider.push(text_response("cached prefix summary", 96_000, 100));
    provider.push(text_response("continued with summary", 5_000, 50));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let first = run(
        &registry,
        "prefix-first",
        user_request_with_context(
            "prefix-conversation",
            "prefix-user-1",
            "original objective",
            &model.model_hash,
            None,
            pb::RequestContext {
                non_file_rules: vec![pb::CursorRule {
                    content: "rule-v1".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    )
    .await;
    let second = run(
        &registry,
        "prefix-second",
        user_request_with_context(
            "prefix-conversation",
            "prefix-user-2",
            "active follow-up goal",
            &model.model_hash,
            first.checkpoints.last().cloned(),
            pb::RequestContext {
                non_file_rules: vec![pb::CursorRule {
                    content: "rule-v2".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    )
    .await;
    assert_eq!(second.summary_started, 1);
    assert_eq!(second.summary_completed, 1);
    let compacted_state = second
        .checkpoints
        .iter()
        .find(|state| state.summary_archive.is_some())
        .expect("automatic compaction must emit a compacted checkpoint");
    let summary_id = compacted_state.summary.as_ref().unwrap();
    let decoded_summary =
        ai::ConversationSummary::decode(second.blobs[summary_id].as_slice()).unwrap();
    assert_eq!(decoded_summary.summary, "cached prefix summary");
    let archive_id = compacted_state.summary_archive.as_ref().unwrap();
    let archive =
        pb::ConversationSummaryArchive::decode(second.blobs[archive_id].as_slice()).unwrap();
    let summary_msg_json: serde_json::Value =
        serde_json::from_slice(&second.blobs[&archive.summary_message]).unwrap();
    assert!(
        summary_msg_json["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("runtime:summary:")),
        "summary_archive.summary_message must point to the summary root, not the trailing user message: {summary_msg_json}"
    );
    assert!(
        summary_msg_json["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("cached prefix summary")),
        "summary_archive.summary_message blob must contain the conversation summary"
    );

    let requests = provider.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].prompt, requests[0].prompt);
    assert_eq!(requests[1].model, requests[0].model);
    assert_eq!(requests[1].model.reasoning.effort.as_deref(), Some("high"));
    assert!(
        requests[1].history.starts_with(&requests[0].history),
        "compaction must not splice request-context or earlier messages out of the cached prefix"
    );
    assert!(
        requests[1]
            .history
            .iter()
            .filter(|message| message.message_id.starts_with("request-context:"))
            .count()
            == 2,
        "compaction input must retain every historical request-context message in place"
    );
    assert!(
        requests[1]
            .history
            .iter()
            .any(|message| match &message.content {
                ProjectedContent::Parts(parts) => parts.iter().any(|part| matches!(
                    part,
                    ContentPart::Text { text } if text.contains("active follow-up goal")
                )),
                _ => false,
            }),
        "compaction input must retain the current turn's user message"
    );
    assert_eq!(
        requests[1].history.last().unwrap().message_id,
        "compaction:instruction",
        "compaction must append the summary directive even when the history already ended with a user message"
    );
    assert_eq!(requests[1].history.last().unwrap().role, Role::User);
    let post_contexts = requests[2]
        .history
        .iter()
        .filter(|message| message.message_id.starts_with("request-context:"))
        .collect::<Vec<_>>();
    assert_eq!(
        post_contexts.len(),
        1,
        "post-compaction turn must retain only the latest request-context"
    );
    assert!(matches!(
        &post_contexts[0].content,
        ProjectedContent::Parts(parts)
            if parts.iter().any(|part| matches!(part, ContentPart::Text { text } if text.contains("rule-v2")))
    ));
}

#[tokio::test]
async fn preflight_compaction_falls_back_to_stripped_prompt_on_overflow() {
    let (_directory, store) = fixtures::temp_store().await;
    let mut config = windowed_model("fallback-overflow-model", Some(100_000));
    config.reasoning_effort = Some("high".into());
    let model = store.create_model(&config).await.unwrap();
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_response(&"x".repeat(400_000), 95_000, 1_000));
    provider.push_error(cursor_server::Error::Provider(
        "Anthropic 400 Bad Request: prompt is too long: 105000 tokens > 100000 maximum".into(),
    ));
    provider.push(text_response("fallback durable summary", 70_000, 40));
    provider.push(text_response("resumed after fallback", 10_000, 30));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let first = run(
        &registry,
        "fallback-overflow-first",
        user_request(
            "fallback-overflow-conv",
            "user-1",
            "start",
            &model.model_hash,
            None,
        ),
    )
    .await;
    let second = run(
        &registry,
        "fallback-overflow-second",
        user_request(
            "fallback-overflow-conv",
            "user-2",
            "continue",
            &model.model_hash,
            first.checkpoints.last().cloned(),
        ),
    )
    .await;
    assert_eq!(second.summary_started, 1);
    assert_eq!(second.summary_completed, 1);
    assert_eq!(second.turn_ended, 1);

    let requests = provider.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[1].prompt, requests[0].prompt);
    assert!(requests[2].prompt.tools.is_empty());
    assert!(!requests[2].model.reasoning.enabled);
    assert_eq!(requests[2].model.reasoning.effort, None);
    assert_eq!(requests[3].prompt, requests[0].prompt);
}

#[tokio::test]
async fn preflight_compaction_falls_back_to_stripped_prompt_on_unexpected_tool_call() {
    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&windowed_model("fallback-tool-model", Some(100_000)))
        .await
        .unwrap();
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_response(&"x".repeat(400_000), 95_000, 1_000));
    provider.push(vec![
        ModelEvent::Start {
            model_call_id: "bad-tool-summary".into(),
        },
        ModelEvent::ToolCallStart {
            index: 0,
            call_id: "call-1".into(),
            name: "Read".into(),
        },
        ModelEvent::ToolCallEnd { index: 0 },
        ModelEvent::Done(FinishReason::ToolUse),
    ]);
    provider.push(text_response("fallback summary without tools", 70_000, 40));
    provider.push(text_response("continued cleanly", 10_000, 30));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let first = run(
        &registry,
        "fallback-tool-first",
        user_request(
            "fallback-tool-conv",
            "user-1",
            "start",
            &model.model_hash,
            None,
        ),
    )
    .await;
    let second = run(
        &registry,
        "fallback-tool-second",
        user_request(
            "fallback-tool-conv",
            "user-2",
            "continue",
            &model.model_hash,
            first.checkpoints.last().cloned(),
        ),
    )
    .await;
    assert_eq!(second.summary_started, 1);
    assert_eq!(second.summary_completed, 1);
    assert_eq!(second.turn_ended, 1);

    let requests = provider.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[1].prompt, requests[0].prompt);
    assert!(requests[2].prompt.tools.is_empty());
    assert_eq!(requests[3].prompt, requests[0].prompt);
}

#[tokio::test]
async fn manual_compaction_falls_back_to_stripped_prompt_on_overflow() {
    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&windowed_model("manual-fallback-model", None))
        .await
        .unwrap();
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_response("old answer", 4_000, 12));
    provider.push_error(cursor_server::Error::Provider(
        "OpenAI Responses 400 Bad Request: context_length_exceeded".into(),
    ));
    provider.push(text_response("manual fallback summary", 3_000, 20));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let first = run(
        &registry,
        "manual-fb-first",
        user_request(
            "manual-fb-conv",
            "user-1",
            "remember beta",
            &model.model_hash,
            None,
        ),
    )
    .await;
    let compacted = run(
        &registry,
        "manual-fb-compact",
        summary_request(
            "manual-fb-conv",
            &model.model_hash,
            first.checkpoints.last().unwrap().clone(),
        ),
    )
    .await;
    assert_eq!(compacted.summary_started, 1);
    assert_eq!(compacted.summary_completed, 1);
    assert_eq!(compacted.summary, "manual fallback summary");

    let requests = provider.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].prompt, requests[0].prompt);
    assert!(requests[2].prompt.tools.is_empty());
}

#[tokio::test]
async fn assistant_terminated_resume_persists_unique_user_tails_and_preserves_provider_prefixes() {
    // A resumed assistant tail needs a committed continuation before dispatch.
    // Otherwise the following turn silently drops a provider-visible message.
    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&windowed_model("tail-model", None))
        .await
        .unwrap();
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_response("first answer", 400, 12));
    provider.push(text_response("resumed answer", 450, 12));
    provider.push(text_response("next answer", 500, 12));
    provider.push(text_response("resumed again", 550, 12));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store.clone(),
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );

    let first = run(
        &registry,
        "tail-first",
        user_request(
            "tail-conversation",
            "tail-user-1",
            "start",
            &model.model_hash,
            None,
        ),
    )
    .await;
    let resumed = run(
        &registry,
        "tail-resume",
        request(
            "tail-conversation",
            &model.model_hash,
            first.checkpoints.last().cloned(),
            pb::conversation_action::Action::ResumeAction(pb::ResumeAction::default()),
        ),
    )
    .await;
    assert_eq!(resumed.turn_ended, 1);
    let after = run(
        &registry,
        "tail-after",
        user_request(
            "tail-conversation",
            "tail-user-2",
            "follow up after resuming",
            &model.model_hash,
            resumed.checkpoints.last().cloned(),
        ),
    )
    .await;
    let resumed_again = run(
        &registry,
        "tail-resume-again",
        request(
            "tail-conversation",
            &model.model_hash,
            after.checkpoints.last().cloned(),
            pb::conversation_action::Action::ResumeAction(pb::ResumeAction::default()),
        ),
    )
    .await;
    assert_eq!(resumed_again.turn_ended, 1);

    let requests = provider.requests();
    assert_eq!(requests.len(), 4);
    for pair in requests.windows(2) {
        assert!(
            pair[1].history.starts_with(&pair[0].history),
            "every provider request, including its continuation, must remain an exact prefix"
        );
    }
    let tail = requests[1].history.last().unwrap();
    let next_tail = requests[3].history.last().unwrap();
    assert_eq!(tail.role, Role::User);
    assert_eq!(next_tail.role, Role::User);
    assert!(tail.message_id.starts_with("runtime:continue:"));
    assert!(next_tail.message_id.starts_with("runtime:continue:"));
    assert_ne!(tail.message_id, next_tail.message_id);
    let stored = store
        .load_current_messages(&ConversationId::new("tail-conversation"))
        .await
        .unwrap();
    for continuation in [tail, next_tail] {
        let message = stored
            .iter()
            .find(|message| message.message_id == continuation.message_id)
            .expect("a provider-visible continuation must be persisted");
        assert_eq!(
            message.runtime_event_id.as_deref(),
            continuation.message_id.strip_prefix("runtime:")
        );
    }
    assert_eq!(
        cursor_server::model::project_messages(&stored[..stored.len() - 1]).unwrap(),
        requests[3].history
    );
}

#[derive(Default)]
struct Output {
    checkpoints: Vec<pb::ConversationStateStructure>,
    blobs: HashMap<Vec<u8>, Vec<u8>>,
    summary: String,
    summary_started: usize,
    summary_completed: usize,
    turn_ended: usize,
    token_delta: usize,
    interaction_events: Vec<String>,
}

async fn run(
    registry: &TransportRegistry,
    request_id: &str,
    request: pb::AgentClientMessage,
) -> Output {
    let handle = registry.get_or_create(request_id).await.unwrap();
    let mut receiver = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(request),
        })
        .await
        .unwrap();
    let mut append_seqno = 1;
    let mut output = Output::default();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            return output;
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                if let Some(pb::kv_server_message::Message::SetBlobArgs(set)) = kv.message {
                    output.blobs.insert(set.blob_id, set.blob_data);
                }
                handle
                    .command(TransportCommand::Append {
                        seqno: append_seqno,
                        message: Box::new(kv_ack(kv.id)),
                    })
                    .await
                    .unwrap();
                append_seqno += 1;
            }
            Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(state)) => {
                output.checkpoints.push(state)
            }
            Some(pb::agent_server_message::Message::InteractionUpdate(update)) => {
                match update.message {
                    Some(pb::interaction_update::Message::SummaryStarted(_)) => {
                        output.summary_started += 1;
                        output.interaction_events.push("summary_started".into());
                    }
                    Some(pb::interaction_update::Message::Summary(delta)) => {
                        output.summary.push_str(&delta.summary)
                    }
                    Some(pb::interaction_update::Message::SummaryCompleted(_)) => {
                        output.summary_completed += 1;
                        output.interaction_events.push("summary_completed".into());
                    }
                    Some(pb::interaction_update::Message::TurnEnded(_)) => output.turn_ended += 1,
                    Some(pb::interaction_update::Message::TokenDelta(delta)) => {
                        output.token_delta += 1;
                        output
                            .interaction_events
                            .push(format!("token_delta:{}", delta.tokens));
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
}

fn text_response(text: &str, input: u64, output: u64) -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: format!("call-{text}"),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta(text.into()),
        ModelEvent::TextEnd,
        ModelEvent::Usage(Usage {
            input_tokens: Some(input),
            context_input_tokens: Some(input),
            output_tokens: Some(output),
            total_tokens: Some(input + output),
            ..Default::default()
        }),
        ModelEvent::Done(FinishReason::Stop),
    ]
}

fn user_request(
    conversation_id: &str,
    message_id: &str,
    text: &str,
    model_id: &str,
    state: Option<pb::ConversationStateStructure>,
) -> pb::AgentClientMessage {
    user_request_with_context(
        conversation_id,
        message_id,
        text,
        model_id,
        state,
        pb::RequestContext::default(),
    )
}

fn user_request_with_context(
    conversation_id: &str,
    message_id: &str,
    text: &str,
    model_id: &str,
    state: Option<pb::ConversationStateStructure>,
    request_context: pb::RequestContext,
) -> pb::AgentClientMessage {
    let user = pb::UserMessage {
        text: text.into(),
        message_id: message_id.into(),
        mode: pb::AgentMode::Agent as i32,
        ..Default::default()
    };
    request(
        conversation_id,
        model_id,
        state,
        pb::conversation_action::Action::UserMessageAction(pb::UserMessageAction {
            user_message: Some(user),
            request_context: Some(request_context),
            ..Default::default()
        }),
    )
}

fn summary_request(
    conversation_id: &str,
    model_id: &str,
    state: pb::ConversationStateStructure,
) -> pb::AgentClientMessage {
    let user = pb::UserMessage {
        text: "/summarize".into(),
        message_id: "summary-command".into(),
        mode: pb::AgentMode::Agent as i32,
        ..Default::default()
    };
    request(
        conversation_id,
        model_id,
        Some(state),
        pb::conversation_action::Action::UserMessageAction(pb::UserMessageAction {
            user_message: Some(user),
            request_context: Some(pb::RequestContext::default()),
            ..Default::default()
        }),
    )
}

fn request(
    conversation_id: &str,
    model_id: &str,
    state: Option<pb::ConversationStateStructure>,
    action: pb::conversation_action::Action,
) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                requested_model: Some(pb::RequestedModel {
                    model_id: model_id.into(),
                    ..Default::default()
                }),
                action: Some(pb::ConversationAction {
                    action: Some(action),
                    ..Default::default()
                }),
                conversation_id: Some(conversation_id.into()),
                conversation_state: state,
                run_id: Some("reusable-wire-run-id".into()),
                ..Default::default()
            },
        )),
    }
}

fn kv_ack(id: u32) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::KvClientMessage(
            pb::KvClientMessage {
                id,
                message: Some(pb::kv_client_message::Message::SetBlobResult(
                    pb::SetBlobResult { error: None },
                )),
            },
        )),
    }
}

type WireMockResponse = (StatusCode, &'static str, String);

#[derive(Clone)]
struct WireMockState {
    captured: Arc<Mutex<Vec<serde_json::Value>>>,
    responses: Arc<Mutex<VecDeque<WireMockResponse>>>,
}

async fn wire_mock_handler(
    State(state): State<WireMockState>,
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    state.captured.lock().unwrap().push(body);
    let (status, content_type, payload) = state
        .responses
        .lock()
        .unwrap()
        .pop_front()
        .expect("wire mock response queued");
    (status, [(header::CONTENT_TYPE, content_type)], payload)
}

async fn spawn_wire_mock(
    responses: Vec<WireMockResponse>,
) -> (String, Arc<Mutex<Vec<serde_json::Value>>>) {
    let captured = Arc::new(Mutex::new(Vec::new()));
    let state = WireMockState {
        captured: captured.clone(),
        responses: Arc::new(Mutex::new(responses.into())),
    };
    let app = Router::new()
        .route("/mock", post(wire_mock_handler))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}/mock"), captured)
}

fn sse_chunk(event: Option<&str>, data: serde_json::Value) -> String {
    match event {
        Some(name) => format!("event: {name}\ndata: {data}\n\n"),
        None => format!("data: {data}\n\n"),
    }
}

fn openai_responses_sse(text: &str, input_tokens: u64, output_tokens: u64) -> String {
    let mut out = String::new();
    out.push_str(&sse_chunk(
        Some("response.created"),
        serde_json::json!({"type": "response.created", "response": {"id": "resp_1"}}),
    ));
    out.push_str(&sse_chunk(
        Some("response.output_text.delta"),
        serde_json::json!({"type": "response.output_text.delta", "delta": text}),
    ));
    out.push_str(&sse_chunk(
        Some("response.completed"),
        serde_json::json!({
            "type": "response.completed",
            "response": {
                "id": "resp_1",
                "status": "completed",
                "usage": {
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                    "total_tokens": input_tokens + output_tokens,
                    "input_tokens_details": {"cached_tokens": 0}
                }
            }
        }),
    ));
    out
}

fn openai_chat_sse(text: &str, input_tokens: u64, output_tokens: u64) -> String {
    let mut out = String::new();
    out.push_str(&sse_chunk(
        None,
        serde_json::json!({
            "id": "chatcmpl_1",
            "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}]
        }),
    ));
    out.push_str(&sse_chunk(
        None,
        serde_json::json!({
            "id": "chatcmpl_1",
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            "usage": {
                "prompt_tokens": input_tokens,
                "completion_tokens": output_tokens,
                "total_tokens": input_tokens + output_tokens
            }
        }),
    ));
    out.push_str("data: [DONE]\n\n");
    out
}

fn anthropic_sse(text: &str, input_tokens: u64, output_tokens: u64) -> String {
    let mut out = String::new();
    out.push_str(&sse_chunk(
        Some("message_start"),
        serde_json::json!({
            "type": "message_start",
            "message": {
                "id": "msg_1",
                "usage": {"input_tokens": input_tokens, "output_tokens": 0}
            }
        }),
    ));
    out.push_str(&sse_chunk(
        Some("content_block_start"),
        serde_json::json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": {"type": "text", "text": ""}
        }),
    ));
    out.push_str(&sse_chunk(
        Some("content_block_delta"),
        serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": text}
        }),
    ));
    out.push_str(&sse_chunk(
        Some("content_block_stop"),
        serde_json::json!({"type": "content_block_stop", "index": 0}),
    ));
    out.push_str(&sse_chunk(
        Some("message_delta"),
        serde_json::json!({
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn"},
            "usage": {"output_tokens": output_tokens}
        }),
    ));
    out.push_str(&sse_chunk(
        Some("message_stop"),
        serde_json::json!({"type": "message_stop"}),
    ));
    out
}

fn strip_cache_control(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut next = serde_json::Map::new();
            for (k, v) in map {
                if k == "cache_control" {
                    continue;
                }
                next.insert(k.clone(), strip_cache_control(v));
            }
            serde_json::Value::Object(next)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(strip_cache_control).collect())
        }
        other => other.clone(),
    }
}

#[tokio::test]
async fn wire_empirical_openai_responses_compaction_preserves_prefix_and_fallback_disables_reasoning(
) {
    let (url, captured) = spawn_wire_mock(vec![
        (
            StatusCode::OK,
            "text/event-stream",
            openai_responses_sse(&"x".repeat(400_000), 95_000, 1_000),
        ),
        (
            StatusCode::BAD_REQUEST,
            "application/json",
            r#"{"error":{"message":"context_length_exceeded","type":"invalid_request_error"}}"#
                .into(),
        ),
        (
            StatusCode::OK,
            "text/event-stream",
            openai_responses_sse("wire fallback summary", 70_000, 40),
        ),
        (
            StatusCode::OK,
            "text/event-stream",
            openai_responses_sse("wire resumed answer", 12_000, 30),
        ),
    ])
    .await;

    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&ModelConfigInput {
            sort_order: 0,
            display_name: "gpt-6.3-astra".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: url,
            use_full_url: true,
            api_key: "test-key".into(),
            tooltip_data: "gpt-6.3-astra".into(),
            model_id: "gpt-6.3-astra".into(),
            reasoning_effort: Some("high".into()),
            openai_endpoint: OPENAI_RESPONSES_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: Some(100_000),
            max_completion_tokens: None,
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
        })
        .await
        .unwrap();
    let router = ProviderRouter::new(
        store.clone(),
        NetworkClients::new(store.clone()),
        Duration::from_secs(30),
        Duration::from_secs(30),
    );
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry =
        TransportRegistry::new(store.clone(), Arc::new(router), PromptCompiler::new(assets));

    let first = run(
        &registry,
        "wire-resp-1",
        user_request_with_context(
            "wire-resp-conv",
            "u1",
            "initial goal",
            &model.model_hash,
            None,
            pb::RequestContext {
                non_file_rules: vec![pb::CursorRule {
                    content: "rule-v1".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    )
    .await;
    let second = run(
        &registry,
        "wire-resp-2",
        user_request_with_context(
            "wire-resp-conv",
            "u2",
            "follow up goal",
            &model.model_hash,
            first.checkpoints.last().cloned(),
            pb::RequestContext {
                non_file_rules: vec![pb::CursorRule {
                    content: "rule-v2".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    )
    .await;
    assert_eq!(second.summary_started, 1);
    assert_eq!(second.summary_completed, 1);
    assert_eq!(second.turn_ended, 1);

    let bodies = captured.lock().unwrap().clone();
    assert_eq!(bodies.len(), 4);

    // 1) SamePrefix compaction wire body vs previous normal turn: byte-identical prefix!
    assert_eq!(bodies[1]["model"], bodies[0]["model"]);
    assert_eq!(bodies[1]["instructions"], bodies[0]["instructions"]);
    assert_eq!(bodies[1]["tools"], bodies[0]["tools"]);
    assert_eq!(bodies[1]["reasoning"], bodies[0]["reasoning"]);
    assert_eq!(
        bodies[1]["reasoning"],
        serde_json::json!({"effort": "high", "summary": "auto"})
    );
    assert_eq!(bodies[1]["prompt_cache_key"], bodies[0]["prompt_cache_key"]);
    assert_eq!(bodies[1]["include"], bodies[0]["include"]);
    assert_eq!(
        bodies[1].get("max_output_tokens"),
        bodies[0].get("max_output_tokens")
    );
    let prev_input = bodies[0]["input"].as_array().unwrap();
    let comp_input = bodies[1]["input"].as_array().unwrap();
    assert!(comp_input.len() > prev_input.len());
    assert_eq!(
        &comp_input[..prev_input.len()],
        prev_input.as_slice(),
        "OpenAI Responses SamePrefix compaction input must be an exact byte-level prefix extension"
    );
    assert_eq!(comp_input.last().unwrap()["role"], "user");

    // 2) StrippedFallback wire body after overflow: tools & reasoning actually stripped on the wire!
    assert!(bodies[2].get("tools").is_none());
    assert!(
        bodies[2].get("reasoning").is_none(),
        "ProviderRouter must not re-enable reasoning on StrippedFallback compaction"
    );
    assert_eq!(bodies[2]["max_output_tokens"], serde_json::json!(4096));

    // 3) Post-compaction normal turn restores identical prompt & reasoning prefix.
    assert_eq!(bodies[3]["instructions"], bodies[0]["instructions"]);
    assert_eq!(bodies[3]["tools"], bodies[0]["tools"]);
    assert_eq!(bodies[3]["reasoning"], bodies[0]["reasoning"]);

    // 4) Recorded llm_calls accurately reflect true wire reasoning_effort & tool_count.
    let calls = store.llm_calls(10).await.unwrap();
    let fallback_call = calls
        .iter()
        .find(|call| call.tool_count == 0)
        .expect("stripped fallback call recorded");
    assert_eq!(fallback_call.reasoning_effort, None);
    let same_prefix_call = calls
        .iter()
        .find(|call| call.tool_count > 0 && call.http_status == Some(400))
        .expect("same-prefix compaction call recorded");
    assert_eq!(same_prefix_call.reasoning_effort.as_deref(), Some("high"));
}

#[tokio::test]
async fn wire_empirical_anthropic_compaction_preserves_prefix_and_fallback_disables_thinking() {
    let (url, captured) = spawn_wire_mock(vec![
        (
            StatusCode::OK,
            "text/event-stream",
            anthropic_sse(&"x".repeat(400_000), 95_000, 1_000),
        ),
        (
            StatusCode::BAD_REQUEST,
            "application/json",
            r#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 105000 tokens > 100000 maximum"}}"#
                .into(),
        ),
        (
            StatusCode::OK,
            "text/event-stream",
            anthropic_sse("anthropic fallback summary", 70_000, 40),
        ),
        (
            StatusCode::OK,
            "text/event-stream",
            anthropic_sse("anthropic resumed answer", 12_000, 30),
        ),
    ])
    .await;

    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&ModelConfigInput {
            sort_order: 0,
            display_name: "claude-sonnet".into(),
            group_name: None,
            model_type: ModelType::Anthropic,
            base_url: url,
            use_full_url: true,
            api_key: "test-key".into(),
            tooltip_data: "claude-sonnet".into(),
            model_id: "claude-sonnet-4-6".into(),
            reasoning_effort: None,
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: Some(100_000),
            max_completion_tokens: None,
            anthropic_max_tokens: Some(16_000),
            anthropic_thinking_effort: Some("xhigh".into()),
            thinking_budget_tokens: None,
        })
        .await
        .unwrap();
    let router = ProviderRouter::new(
        store.clone(),
        NetworkClients::new(store.clone()),
        Duration::from_secs(30),
        Duration::from_secs(30),
    );
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(store, Arc::new(router), PromptCompiler::new(assets));

    let first = run(
        &registry,
        "wire-anth-1",
        user_request_with_context(
            "wire-anth-conv",
            "u1",
            "initial goal",
            &model.model_hash,
            None,
            pb::RequestContext {
                non_file_rules: vec![pb::CursorRule {
                    content: "rule-v1".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    )
    .await;
    let second = run(
        &registry,
        "wire-anth-2",
        user_request_with_context(
            "wire-anth-conv",
            "u2",
            "follow up goal",
            &model.model_hash,
            first.checkpoints.last().cloned(),
            pb::RequestContext {
                non_file_rules: vec![pb::CursorRule {
                    content: "rule-v2".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    )
    .await;
    assert_eq!(second.summary_started, 1);
    assert_eq!(second.summary_completed, 1);
    assert_eq!(second.turn_ended, 1);

    let bodies = captured.lock().unwrap().clone();
    assert_eq!(bodies.len(), 4);

    // 1) Anthropic SamePrefix wire body matches system, tools, thinking, output_config, max_tokens, and message prefix!
    assert_eq!(bodies[1]["model"], bodies[0]["model"]);
    assert_eq!(bodies[1]["system"], bodies[0]["system"]);
    assert_eq!(bodies[1]["tools"], bodies[0]["tools"]);
    assert_eq!(bodies[1]["thinking"], bodies[0]["thinking"]);
    assert_eq!(bodies[1]["output_config"], bodies[0]["output_config"]);
    assert_eq!(bodies[1]["max_tokens"], bodies[0]["max_tokens"]);
    let prev_msgs = bodies[0]["messages"].as_array().unwrap();
    let comp_msgs = bodies[1]["messages"].as_array().unwrap();
    assert!(comp_msgs.len() > prev_msgs.len());
    for i in 0..prev_msgs.len() {
        assert_eq!(
            strip_cache_control(&comp_msgs[i]),
            strip_cache_control(&prev_msgs[i]),
            "Anthropic message[{i}] content must stay byte-identical for prompt cache hit"
        );
    }
    let last_block = comp_msgs.last().unwrap()["content"]
        .as_array()
        .unwrap()
        .last()
        .unwrap();
    assert_eq!(
        last_block["cache_control"],
        serde_json::json!({"type": "ephemeral"})
    );

    // 2) Anthropic StrippedFallback actually disables thinking + output_config so max_tokens=4096 cannot starve text!
    assert!(bodies[2].get("tools").is_none());
    assert!(
        bodies[2].get("thinking").is_none(),
        "ProviderRouter must not re-enable Anthropic adaptive thinking on StrippedFallback"
    );
    assert!(
        bodies[2].get("output_config").is_none(),
        "ProviderRouter must not re-enable Anthropic output_config effort on StrippedFallback"
    );
    assert_eq!(bodies[2]["max_tokens"], serde_json::json!(4096));
}

#[tokio::test]
async fn wire_empirical_openai_chat_compaction_preserves_exact_prefix() {
    let (url, captured) = spawn_wire_mock(vec![
        (
            StatusCode::OK,
            "text/event-stream",
            openai_chat_sse(&"x".repeat(400_000), 95_000, 1_000),
        ),
        (
            StatusCode::OK,
            "text/event-stream",
            openai_chat_sse("chat cached summary", 96_000, 40),
        ),
        (
            StatusCode::OK,
            "text/event-stream",
            openai_chat_sse("chat resumed answer", 12_000, 30),
        ),
    ])
    .await;

    let (_directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&ModelConfigInput {
            sort_order: 0,
            display_name: "gpt-5.4".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: url,
            use_full_url: true,
            api_key: "test-key".into(),
            tooltip_data: "gpt-5.4".into(),
            model_id: "gpt-5.4".into(),
            reasoning_effort: Some("high".into()),
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: Some(100_000),
            max_completion_tokens: None,
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
        })
        .await
        .unwrap();
    let router = ProviderRouter::new(
        store.clone(),
        NetworkClients::new(store.clone()),
        Duration::from_secs(30),
        Duration::from_secs(30),
    );
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(store, Arc::new(router), PromptCompiler::new(assets));

    let first = run(
        &registry,
        "wire-chat-1",
        user_request_with_context(
            "wire-chat-conv",
            "u1",
            "initial goal",
            &model.model_hash,
            None,
            pb::RequestContext {
                non_file_rules: vec![pb::CursorRule {
                    content: "rule-v1".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    )
    .await;
    let second = run(
        &registry,
        "wire-chat-2",
        user_request_with_context(
            "wire-chat-conv",
            "u2",
            "follow up goal",
            &model.model_hash,
            first.checkpoints.last().cloned(),
            pb::RequestContext {
                non_file_rules: vec![pb::CursorRule {
                    content: "rule-v2".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ),
    )
    .await;
    assert_eq!(second.summary_started, 1);
    assert_eq!(second.summary_completed, 1);
    assert_eq!(second.turn_ended, 1);

    let bodies = captured.lock().unwrap().clone();
    assert_eq!(bodies.len(), 3);
    assert_eq!(bodies[1]["model"], bodies[0]["model"]);
    assert_eq!(bodies[1]["tools"], bodies[0]["tools"]);
    assert_eq!(bodies[1]["reasoning_effort"], bodies[0]["reasoning_effort"]);
    assert_eq!(bodies[1]["prompt_cache_key"], bodies[0]["prompt_cache_key"]);
    let prev_msgs = bodies[0]["messages"].as_array().unwrap();
    let comp_msgs = bodies[1]["messages"].as_array().unwrap();
    assert!(comp_msgs.len() > prev_msgs.len());
    assert_eq!(
        &comp_msgs[..prev_msgs.len()],
        prev_msgs.as_slice(),
        "OpenAI Chat SamePrefix compaction messages must be an exact byte-level prefix extension"
    );
    assert_eq!(comp_msgs.last().unwrap()["role"], "user");
}
