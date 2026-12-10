//! Accepts ordered Cursor Bidi append requests and routes them by request_id.
use prost::Message;

use crate::{
    cursor::{
        conversation::TransportCommand,
        protocol::{
            events,
            proto::{agent::v1 as agent, aiserver::v1 as ai},
        },
        transport::{TransportParent, TransportRegistry},
    },
    Error, Result,
};

pub struct DecodedAppend {
    pub request_id: String,
    pub seqno: i64,
    pub message: agent::AgentClientMessage,
}

impl DecodedAppend {
    pub fn model_id(&self) -> Option<&str> {
        let agent::agent_client_message::Message::RunRequest(request) =
            self.message.message.as_ref()?
        else {
            return None;
        };
        request
            .requested_model
            .as_ref()
            .map(|model| model.model_id.as_str())
            .filter(|model| !model.is_empty())
            .or_else(|| {
                request
                    .model_details
                    .as_ref()
                    .map(|model| model.model_id.as_str())
                    .filter(|model| !model.is_empty())
            })
    }

    pub fn conversation_id(&self) -> Option<&str> {
        let agent::agent_client_message::Message::RunRequest(request) =
            self.message.message.as_ref()?
        else {
            return None;
        };
        request.conversation_id.as_deref()
    }

    pub fn is_background_task_completion(&self) -> bool {
        let Some(agent::agent_client_message::Message::RunRequest(request)) =
            self.message.message.as_ref()
        else {
            return false;
        };
        matches!(
            request
                .action
                .as_ref()
                .and_then(|action| action.action.as_ref()),
            Some(agent::conversation_action::Action::BackgroundTaskCompletionAction(_))
        )
    }

    pub fn trace_metadata(&self) -> serde_json::Value {
        let Some(message) = self.message.message.as_ref() else {
            return serde_json::json!({
                "append_seqno": self.seqno,
                "message_type": "empty",
            });
        };
        let agent::agent_client_message::Message::RunRequest(request) = message else {
            return serde_json::json!({
                "append_seqno": self.seqno,
                "message_type": client_message_type(message),
            });
        };
        let (action_type, history_messages, history_images) = request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref())
            .map(|action| match action {
                agent::conversation_action::Action::UserMessageAction(action) => {
                    let history = action.conversation_history.as_ref();
                    (
                        "user_message",
                        history.map_or(0, |history| history.messages.len()),
                        history.map_or(0, history_image_count),
                    )
                }
                agent::conversation_action::Action::BackgroundTaskCompletionAction(_) => {
                    ("background_task_completion", 0, 0)
                }
                agent::conversation_action::Action::ExecutePlanAction(_) => ("execute_plan", 0, 0),
                agent::conversation_action::Action::SummarizeAction(_) => ("summarize", 0, 0),
                _ => ("other", 0, 0),
            })
            .unwrap_or(("none", 0, 0));
        let state = request.conversation_state.as_ref();
        serde_json::json!({
            "append_seqno": self.seqno,
            "message_type": "run_request",
            "conversation_id": request.conversation_id,
            "model_id": self.model_id(),
            "action_type": action_type,
            "conversation_history_messages": history_messages,
            "conversation_history_images": history_images,
            "root_message_count": state.map_or(0, |state| state.root_prompt_messages_json.len()),
            "turn_count": state.map_or(0, |state| state.turns.len()),
            "prefetched_blob_count": request.pre_fetched_blobs.len(),
        })
    }
}

fn client_message_type(message: &agent::agent_client_message::Message) -> &'static str {
    use agent::agent_client_message::Message;
    match message {
        Message::RunRequest(_) => "run_request",
        Message::ExecClientMessage(_) => "exec_client_message",
        Message::ExecClientControlMessage(_) => "exec_client_control_message",
        Message::KvClientMessage(_) => "kv_client_message",
        Message::ConversationAction(_) => "conversation_action",
        Message::InteractionResponse(_) => "interaction_response",
        Message::ClientHeartbeat(_) => "client_heartbeat",
        Message::PrewarmRequest(_) => "prewarm_request",
    }
}

fn history_image_count(history: &agent::ConversationHistory) -> usize {
    use agent::{
        conversation_history_message::Message,
        conversation_history_tool_result_content::Content as ToolContent,
        conversation_history_user_content::Content as UserContent,
    };
    history
        .messages
        .iter()
        .map(|message| match message.message.as_ref() {
            Some(Message::User(user)) => user
                .content
                .iter()
                .filter(|content| matches!(content.content, Some(UserContent::Image(_))))
                .count(),
            Some(Message::Tool(tool)) => tool
                .content
                .iter()
                .filter(|content| matches!(content.content, Some(ToolContent::Image(_))))
                .count(),
            _ => 0,
        })
        .sum()
}

pub fn decode(request: &ai::BidiAppendRequest) -> Result<DecodedAppend> {
    let request_id = request
        .request_id
        .as_ref()
        .map(|id| id.request_id.as_str())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| Error::Protocol("BidiAppend request_id is required".into()))?;
    let message = match (request.data.as_str(), request.data_binary.as_slice()) {
        ("", []) => {
            return Err(Error::Protocol(
                "BidiAppend contains no AgentClientMessage".into(),
            ));
        }
        ("", payload) => decode_agent_message("data_binary", payload)?,
        (data, []) => {
            let payload = hex::decode(data)
                .map_err(|error| Error::Protocol(format!("invalid BidiAppend hex: {error}")))?;
            decode_agent_message("data_hex", payload.as_slice())?
        }
        _ => {
            return Err(Error::Protocol(
                "BidiAppend must use a single payload encoding".into(),
            ));
        }
    };
    Ok(DecodedAppend {
        request_id: request_id.into(),
        seqno: request.append_seqno,
        message,
    })
}

fn decode_agent_message(encoding: &str, payload: &[u8]) -> Result<agent::AgentClientMessage> {
    agent::AgentClientMessage::decode(payload).map_err(|error| {
        #[cfg(not(test))]
        if let Ok(data_dir) = crate::config::managed_data_dir() {
            // Dump failing wire bytes once so schema drift can be diagnosed offline.
            let dump = data_dir.join("logs/last-failed-bidi-agent.bin");
            let _ = std::fs::write(&dump, payload);
            let _ = std::fs::write(
                dump.with_extension("txt"),
                format!(
                    "encoding={encoding}\nlen={}\nerror={error}\nhex={}\n",
                    payload.len(),
                    hex::encode(payload)
                ),
            );
        }
        Error::Protocol(format!(
            "invalid BidiAppend AgentClientMessage (encoding={encoding}, len={}): {error}",
            payload.len()
        ))
    })
}

pub async fn append(
    registry: &TransportRegistry,
    request: DecodedAppend,
    parent: Option<TransportParent>,
) -> Result<ai::BidiAppendResponse> {
    if request.conversation_id().is_some_and(str::is_empty) {
        return Err(Error::Protocol("Cursor conversation id is required".into()));
    }
    if parent
        .as_ref()
        .is_some_and(|parent| parent.request_id.is_empty() || parent.tool_call_id.is_empty())
    {
        return Err(Error::Protocol("Cursor parent ids are required".into()));
    }
    let is_follow_up = request.model_id().is_none();
    let handle = if !is_follow_up {
        registry
            .get_or_create_for_append(&request.request_id, true)
            .await?
    } else if let Some(handle) = registry.local(&request.request_id).await {
        handle
    } else if registry.recently_closed(&request.request_id) {
        return Ok(ai::BidiAppendResponse {});
    } else {
        return Err(Error::RunNotFound(request.request_id));
    };
    let _admission = match handle.admit() {
        Ok(admission) => admission,
        Err(Error::RunNotFound(_)) if is_follow_up && !handle.accepting_appends() => {
            return Ok(ai::BidiAppendResponse {});
        }
        Err(error) => return Err(error),
    };
    if let Some(conversation_id) = request.conversation_id() {
        handle.set_conversation_id(conversation_id)?;
    }
    if let Some(parent) = parent {
        handle.set_parent(parent)?;
    }
    if matches!(
        request.message.message.as_ref(),
        Some(agent::agent_client_message::Message::ClientHeartbeat(_))
    ) {
        match handle.emit(&events::heartbeat()) {
            Ok(()) => {}
            Err(Error::RunNotFound(_)) if is_follow_up && !handle.accepting_appends() => {
                return Ok(ai::BidiAppendResponse {});
            }
            Err(error) => return Err(error),
        }
    }
    match handle
        .command(TransportCommand::Append {
            seqno: request.seqno,
            message: Box::new(request.message),
        })
        .await
    {
        Ok(()) => Ok(ai::BidiAppendResponse {}),
        Err(Error::RunNotFound(_)) if is_follow_up && !handle.accepting_appends() => {
            Ok(ai::BidiAppendResponse {})
        }
        Err(error) => Err(error),
    }
}

pub(super) fn append_response() -> axum::http::Response<axum::body::Body> {
    axum::http::Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/proto")
        .body(axum::body::Body::empty())
        .expect("static append response")
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::decode_agent_message;
    use crate::cursor::protocol::proto::agent::v1 as pb;

    #[test]
    fn decode_failure_describes_the_payload_without_echoing_it() {
        let err = decode_agent_message("data_binary", b"\x06secret").unwrap_err();
        let message = err.to_string();
        assert!(message.contains("encoding=data_binary, len=7"));
        assert!(!message.contains("secret"));
        assert!(!message.contains("06736563726574"));
    }

    #[test]
    fn decodes_run_request_with_current_conversation_state_fields() {
        let payload = pb::AgentClientMessage {
            message: Some(pb::agent_client_message::Message::RunRequest(
                pb::AgentRunRequest {
                    conversation_id: Some("c1".into()),
                    run_id: Some("r1".into()),
                    conversation_state: Some(pb::ConversationStateStructure {
                        user_time_zone: Some("Asia/Shanghai".into()),
                        turns_cleared: Some(true),
                        project_prompt_turn_count: Some(2),
                        ..Default::default()
                    }),
                    client_supports_routed_model_update: Some(true),
                    emit_model_call_usage: Some(true),
                    ..Default::default()
                },
            )),
        }
        .encode_to_vec();

        let decoded = decode_agent_message("data_binary", &payload).unwrap();
        let Some(pb::agent_client_message::Message::RunRequest(request)) = decoded.message else {
            panic!("expected run_request");
        };
        let state = request.conversation_state.unwrap();
        assert_eq!(state.user_time_zone.as_deref(), Some("Asia/Shanghai"));
        assert_eq!(state.turns_cleared, Some(true));
        assert_eq!(request.emit_model_call_usage, Some(true));
    }

    #[tokio::test]
    async fn follow_up_append_during_transport_closing_is_ignored() {
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;

        use crate::{
            cursor::{
                prompting::{PromptAssets, PromptCompiler},
                transport::TransportRegistry,
            },
            model::ModelInvocation,
            provider::{Provider, ProviderStream},
            store::Store,
        };

        struct UnusedProvider;
        impl Provider for UnusedProvider {
            fn stream(&self, _: ModelInvocation, _: CancellationToken) -> ProviderStream {
                panic!("closing append must not start a provider")
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("bidi.db").display()
        ))
        .await
        .unwrap();
        let registry = TransportRegistry::new(
            store,
            Arc::new(UnusedProvider),
            PromptCompiler::new(PromptAssets::embedded().unwrap()),
        );
        let handle = registry.get_or_create("closing-req").await.unwrap();
        handle.begin_close();

        super::append(
            &registry,
            super::DecodedAppend {
                request_id: "closing-req".into(),
                seqno: 1,
                message: pb::AgentClientMessage {
                    message: Some(pb::agent_client_message::Message::ClientHeartbeat(
                        pb::ClientHeartbeat {},
                    )),
                },
            },
            None,
        )
        .await
        .expect("tail BidiAppend during closing window should succeed");
    }
}
