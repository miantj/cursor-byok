//! Compiles an AgentRunRequest into a PreparedRun.
use std::collections::BTreeMap;

use uuid::Uuid;

use crate::{
    cursor::prompting::{Mode, PromptCompiler},
    cursor::{
        checkpoint::messages,
        checkpoint::CheckpointBuilder,
        protocol::proto::agent::v1 as pb,
        services::blob_sync::BlobSynchronizer,
        services::context_sync::RequestContextSynchronizer,
        tools::runtime::{ExecContext, SubagentModel},
        transport::TransportParent,
    },
    model::{
        CanonicalMessage, CheckpointId, ContentPart, ConversationId, MessageContent, Origin,
        PreparedRun, PromptSpec, Role, RunAction, RunId, RunKind,
    },
    store::{BlobId, Store},
    Error, Result,
};

use super::{break_messages, context, insert_messages, model};

struct ActionProjection {
    mode: i32,
    turn_user: Option<pb::UserMessage>,
    action_context: String,
    event_id: Option<String>,
    input_id: Option<String>,
    starts_turn: bool,
    compacting: bool,
    background_completion: bool,
}

pub struct CursorRunContext {
    pub request_id: String,
    pub mode: i32,
    pub runtime_mode: Mode,
    pub turn_user: Option<pb::UserMessage>,
    pub exec: ExecContext,
    pub dynamic_tools: BTreeMap<String, pb::McpToolDefinition>,
    pub checkpoint_prompt: PromptSpec,
    pub compacting: bool,
    pub background_completion: bool,
    pub latest_request_context: Option<CanonicalMessage>,
}

pub(crate) struct PrepareDependencies<'a> {
    pub compiler: &'a PromptCompiler,
    pub store: &'a Store,
    pub checkpoint: &'a CheckpointBuilder,
    pub blob_sync: &'a BlobSynchronizer,
    pub context_sync: &'a RequestContextSynchronizer,
    pub local_rules_dir: Option<&'a std::path::Path>,
    pub parent: Option<&'a TransportParent>,
}

pub(crate) async fn prepare(
    request_id: &str,
    request: &pb::AgentRunRequest,
    dependencies: PrepareDependencies<'_>,
) -> Result<(PreparedRun, CursorRunContext)> {
    let PrepareDependencies {
        compiler,
        store,
        checkpoint,
        blob_sync,
        context_sync,
        local_rules_dir,
        parent,
    } = dependencies;
    let prepare_started = std::time::Instant::now();
    let prefetched_started = std::time::Instant::now();
    checkpoint
        .import_prefetched(&request.pre_fetched_blobs)
        .await?;
    let prefetched_ms = prefetched_started.elapsed().as_millis();
    let conversation_id = ConversationId::new(
        request
            .conversation_id
            .clone()
            .unwrap_or_else(|| request_id.into()),
    );
    let run_id = execution_run_id(request_id);
    let previous_kind = if parent.is_none() {
        match request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref())
        {
            Some(pb::conversation_action::Action::BackgroundTaskCompletionAction(action)) => {
                let mut tool_call_ids = Vec::new();
                let mut agent_or_task_ids = Vec::new();
                for completion in &action.completions {
                    if let Some(tool_call_id) =
                        completion.tool_call_id.as_ref().filter(|id| !id.is_empty())
                    {
                        tool_call_ids.push(tool_call_id.clone());
                    }
                    if let Some(subagent_id) =
                        completion.subagent_id.as_ref().filter(|id| !id.is_empty())
                    {
                        agent_or_task_ids.push(subagent_id.clone());
                    }
                    if !completion.task_id.is_empty() {
                        agent_or_task_ids.push(completion.task_id.clone());
                    }
                }
                store
                    .run_kind_for_background_completion(
                        &conversation_id,
                        &tool_call_ids,
                        &agent_or_task_ids,
                    )
                    .await?
            }
            _ => None,
        }
    } else {
        None
    };
    let kind = if let Some(kind) = previous_kind {
        kind
    } else if request.subagent_type_name.is_some() || parent.is_some() {
        let parent_run_id = match parent {
            Some(parent) => {
                store
                    .subagent_parent_run(&parent.request_id, &parent.tool_call_id)
                    .await?
            }
            None => None,
        };
        RunKind::Subagent {
            parent_run_id,
            parent_tool_call_id: parent.map(|parent| parent.tool_call_id.clone()),
            kind: model::subagent_kind(
                request
                    .subagent_type_name
                    .as_deref()
                    .unwrap_or("generalPurpose"),
            ),
        }
    } else {
        RunKind::Root
    };
    let is_subagent = matches!(&kind, RunKind::Subagent { .. });
    let remote_gets_before = blob_sync.remote_get_count();
    let hydrate_future = async {
        let started = std::time::Instant::now();
        let messages = if request.conversation_state.is_some() {
            Some(
                checkpoint
                    .hydrate_messages(request.conversation_state.as_ref())
                    .await?,
            )
        } else {
            None
        };
        Ok::<_, Error>((messages, started.elapsed().as_millis()))
    };
    let context_future = async {
        let started = std::time::Instant::now();
        let hydrated = context::hydrate(request, context_sync).await?;
        Ok::<_, Error>((hydrated, started.elapsed().as_millis()))
    };
    let ((mut base_messages, hydrate_ms), (mut request_context, context_ms)) =
        tokio::try_join!(hydrate_future, context_future)?;
    let remote_blobs = blob_sync
        .remote_get_count()
        .saturating_sub(remote_gets_before);
    if let Some(trace) = blob_sync.trace() {
        let hydrated_messages = base_messages.as_deref().unwrap_or_default();
        let hydrated_images = hydrated_messages
            .iter()
            .map(|message| match &message.content {
                MessageContent::Parts { parts } => parts
                    .iter()
                    .filter(|part| matches!(part, ContentPart::Image { .. }))
                    .count(),
                _ => 0,
            })
            .sum::<usize>();
        let history = request
            .action
            .as_ref()
            .and_then(|action| action.action.as_ref())
            .and_then(|action| match action {
                pb::conversation_action::Action::UserMessageAction(action) => {
                    action.conversation_history.as_ref()
                }
                _ => None,
            });
        let summary = serde_json::json!({
            "checkpoint_root_count": request.conversation_state.as_ref().map_or(0, |state| state.root_prompt_messages_json.len()),
            "checkpoint_turn_count": request.conversation_state.as_ref().map_or(0, |state| state.turns.len()),
            "conversation_history_message_count": history.map_or(0, |history| history.messages.len()),
            "hydrated_message_count": hydrated_messages.len(),
            "hydrated_image_count": hydrated_images,
            "selected_source": "root_prompt_messages_json",
        });
        let encoded = serde_json::to_vec(&summary)?;
        trace.artifact("history_projection", "byok_server", &encoded, summary);
    }
    let ActionProjection {
        mode: mode_number,
        mut turn_user,
        action_context,
        mut event_id,
        input_id,
        starts_turn,
        compacting,
        background_completion,
    } = action(request_id, request, is_subagent)?;
    let checkpoint_mode = if is_subagent {
        Mode::Subagent
    } else {
        mode_from_proto(mode_number)?
    };
    let mut model = model::requested_model(request)?;
    if let Some(configured_model) = store.model(&model.model_id).await? {
        configured_model.configure(&mut model);
    }
    let dynamic = context::dynamic_mcp(request, &request_context)?;
    let subagent_model_overrides = model::overrides(request)?;
    let subagents_disabled = subagent_model_overrides
        .first()
        .is_some_and(|(_, selection)| {
            matches!(selection, crate::model::SubagentModelOverride::Disabled)
        });
    let mut checkpoint_prompt = compiler.prompt_spec(
        checkpoint_mode,
        &model,
        &dynamic
            .values()
            .map(|(_, definition)| definition.clone())
            .collect::<Vec<_>>(),
        request.suppress_subagent_progress_update_tool == Some(true),
    )?;
    if subagents_disabled {
        checkpoint_prompt.tools.retain(|tool| tool.name != "Task");
    }
    // Preserve the conversation's system prompt and tools for manual compaction
    // so the summary request reuses the warm provider prefix cache.
    let prompt = checkpoint_prompt.clone();
    let checkpoint_started = std::time::Instant::now();
    let proposed_base_checkpoint_id = match base_messages.as_mut() {
        Some(messages) if !messages.is_empty() => {
            validate_prompt_root(messages)?;
            messages.retain(|message| {
                !(message.role == Role::System && message.origin == Origin::Prompt)
            });
            store
                .import_checkpoint_shared(&conversation_id, messages.as_slice().into())
                .await?
        }
        Some(_) | None => store.ensure_conversation(&conversation_id).await?,
    };
    let anchored_checkpoint_id = match input_id.as_deref() {
        Some(input_id) => {
            store
                .anchor_input(&conversation_id, input_id, proposed_base_checkpoint_id)
                .await?
        }
        None => proposed_base_checkpoint_id,
    };
    let checkpoint_ms = checkpoint_started.elapsed().as_millis();
    let total_prepare_ms = prepare_started.elapsed().as_millis();
    if total_prepare_ms >= 500 {
        tracing::info!(
            request_id,
            conversation_id = conversation_id.as_str(),
            prefetched_blobs = request.pre_fetched_blobs.len(),
            prefetched_ms,
            remote_blobs,
            hydrate_ms,
            context_ms,
            checkpoint_ms,
            total_ms = total_prepare_ms,
            "prepared Cursor Run"
        );
    }
    let loaded_history = match &base_messages {
        Some(_) => None,
        None => Some(
            store
                .load_checkpoint_messages_shared(anchored_checkpoint_id)
                .await?,
        ),
    };
    let context_history: &[std::sync::Arc<CanonicalMessage>] = base_messages
        .as_deref()
        .or(loaded_history.as_deref())
        .unwrap_or_default();
    let prior_request_context = context_history
        .iter()
        .rev()
        .map(std::sync::Arc::as_ref)
        .find(|message| message.message_id.starts_with("request-context:"));
    if let Some(rules_dir) = local_rules_dir {
        if prior_request_context.is_none() || context::has_context_content(&request_context) {
            context::merge_local_rules(&mut request_context, rules_dir);
        }
    }
    let request_context = request_context;
    let mut projected_user_context = if input_id.is_some() && !compacting && !background_completion
    {
        break_messages::compile_request_context(
            "identity",
            &request_context,
            prior_request_context,
        )?
    } else {
        None
    };
    if event_id.is_none() {
        if let (Some(input_id), Some(user)) = (input_id.as_deref(), turn_user.as_ref()) {
            event_id = Some(
                break_messages::user_event_id(
                    input_id,
                    checkpoint_mode,
                    user,
                    &request_context,
                    &action_context,
                    projected_user_context
                        .as_ref()
                        .map(|message| &message.content),
                    compiler,
                    blob_sync,
                )
                .await?,
            );
        }
    }
    let existing_runtime = match event_id.as_deref() {
        Some(event_id) => {
            store
                .message(&conversation_id, &format!("runtime:{event_id}"))
                .await?
        }
        _ => None,
    };
    let request_context_message = match event_id.as_deref() {
        Some(event_id) if !compacting && !background_completion => {
            let message_id = format!("request-context:{event_id}");
            match store.message(&conversation_id, &message_id).await? {
                Some(message) => Some(message),
                None if input_id.is_some() => projected_user_context.take().map(|mut message| {
                    message.message_id = message_id;
                    message
                }),
                None => break_messages::compile_request_context(
                    event_id,
                    &request_context,
                    prior_request_context,
                )?,
            }
        }
        _ => None,
    };
    let latest_request_context = request_context_message
        .clone()
        .or_else(|| prior_request_context.cloned());
    let initial_messages = if compacting {
        Vec::new()
    } else {
        match (turn_user.clone(), event_id) {
            (Some(mut user), Some(event_id)) if background_completion => {
                let (message, text) = match existing_runtime {
                    Some(message) => {
                        let text = runtime_message_text(&message)?;
                        (message, text)
                    }
                    None => {
                        break_messages::compile_background(
                            event_id,
                            &user,
                            &request_context,
                            &action_context,
                            blob_sync,
                        )
                        .await?
                    }
                };
                user.text = text;
                turn_user = Some(user);
                vec![message]
            }
            (Some(user), Some(event_id)) => {
                let runtime = match existing_runtime {
                    Some(message) => message,
                    None => {
                        break_messages::compile(
                            event_id,
                            checkpoint_mode,
                            &user,
                            &request_context,
                            &action_context,
                            compiler,
                            blob_sync,
                        )
                        .await?
                    }
                };
                request_context_message
                    .into_iter()
                    .chain(std::iter::once(runtime))
                    .collect()
            }
            (None, Some(_)) => request_context_message.into_iter().collect(),
            (None, None) => Vec::new(),
            _ => {
                return Err(Error::Protocol(
                    "Cursor action has an incomplete runtime event".into(),
                ))
            }
        }
    };
    let (base_checkpoint_id, initial_messages) = resolve_replayed_base_checkpoint(
        request_id,
        &conversation_id,
        store,
        anchored_checkpoint_id,
        proposed_base_checkpoint_id,
        base_messages.as_deref(),
        initial_messages,
    )
    .await?;
    let action = if compacting {
        RunAction::Compact
    } else if starts_turn {
        RunAction::Start
    } else {
        let pending_tool_round = match request
            .conversation_state
            .as_ref()
            .map(|state| state.pending_tool_calls.as_slice())
            .unwrap_or_default()
        {
            [] => None,
            [pending] => Some(messages::decode_pending(pending)?),
            pending => {
                return Err(Error::Protocol(format!(
                    "Cursor resume contains {} pending assistant messages",
                    pending.len()
                )))
            }
        };
        RunAction::Resume { pending_tool_round }
    };
    let exec = exec_context(
        request,
        &request_context,
        &conversation_id,
        &model.model_id,
        subagents_disabled,
        &subagent_model_overrides,
        is_subagent,
    );
    Ok((
        PreparedRun {
            run_id,
            cursor_request_id: Some(request_id.into()),
            conversation_id,
            kind,
            model,
            prompt,
            initial_messages,
            action,
            base_checkpoint_id,
        },
        CursorRunContext {
            request_id: request_id.into(),
            mode: mode_number,
            runtime_mode: checkpoint_mode,
            turn_user,
            exec,
            dynamic_tools: dynamic
                .into_iter()
                .map(|(name, (wire, _))| (name, wire))
                .collect(),
            checkpoint_prompt,
            compacting,
            background_completion,
            latest_request_context,
        },
    ))
}

fn runtime_message_text(message: &CanonicalMessage) -> Result<String> {
    let MessageContent::Parts { parts } = &message.content else {
        return Err(Error::Protocol(
            "stored runtime message does not contain parts".into(),
        ));
    };
    let Some(ContentPart::Text { text }) = parts.first() else {
        return Err(Error::Protocol(
            "stored runtime message does not start with text".into(),
        ));
    };
    Ok(text.clone())
}

fn validate_prompt_root(messages: &[std::sync::Arc<CanonicalMessage>]) -> Result<()> {
    let prompts = messages
        .iter()
        .filter(|message| message.role == Role::System && message.origin == Origin::Prompt)
        .collect::<Vec<_>>();
    let [prompt] = prompts.as_slice() else {
        return Err(Error::Protocol(format!(
            "Cursor history contains {} system prompt roots",
            prompts.len()
        )));
    };
    let MessageContent::Parts { parts } = &prompt.content else {
        return Err(Error::Protocol(
            "Cursor system prompt root is not textual content".into(),
        ));
    };
    let [ContentPart::Text { .. }] = parts.as_slice() else {
        return Err(Error::Protocol(
            "Cursor system prompt root is not one text part".into(),
        ));
    };
    Ok(())
}

fn execution_run_id(request_id: &str) -> RunId {
    let execution_id = Uuid::new_v4().simple().to_string();
    RunId::new(format!("{request_id}:{}", &execution_id[..8]))
}

fn action(
    request_id: &str,
    request: &pb::AgentRunRequest,
    is_subagent: bool,
) -> Result<ActionProjection> {
    let conversation_mode = request
        .conversation_state
        .as_ref()
        .and_then(|state| state.mode);
    let mode = conversation_mode.unwrap_or(pb::AgentMode::Agent as i32);
    let Some(action) = request
        .action
        .as_ref()
        .and_then(|action| action.action.as_ref())
    else {
        return Ok(ActionProjection {
            mode,
            turn_user: None,
            action_context: String::new(),
            event_id: None,
            input_id: None,
            starts_turn: false,
            compacting: false,
            background_completion: false,
        });
    };
    match action {
        pb::conversation_action::Action::UserMessageAction(action) => {
            let mut user = action.user_message.clone().ok_or_else(|| {
                Error::Protocol("Cursor user message action has no UserMessage".into())
            })?;
            // Cursor subagent actions can omit message IDs; keep their identity stable across request retries.
            if user.message_id.is_empty() && is_subagent {
                user.message_id = format!("subagent:{request_id}");
            }
            let mode = if user.mode == pb::AgentMode::Unspecified as i32 {
                conversation_mode.unwrap_or(user.mode)
            } else {
                user.mode
            };
            if user.message_id.is_empty() {
                return Err(Error::Protocol(
                    "Cursor user message action has no message_id".into(),
                ));
            }
            if user.text.trim() == "/summarize" {
                return Ok(ActionProjection {
                    mode,
                    turn_user: Some(user),
                    action_context: String::new(),
                    event_id: None,
                    input_id: None,
                    starts_turn: false,
                    compacting: true,
                    background_completion: false,
                });
            }
            let mut context = action
                .prepend_user_messages
                .iter()
                .map(|message| message.text.trim())
                .filter(|text| !text.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>();
            context.extend(
                user.subagent_system_reminder
                    .iter()
                    .filter(|text| !text.is_empty())
                    .cloned(),
            );
            let input_id = format!("cursor:user:{}", user.message_id);
            Ok(ActionProjection {
                mode,
                turn_user: Some(user),
                action_context: context.join("\n\n"),
                event_id: None,
                input_id: Some(input_id),
                starts_turn: true,
                compacting: false,
                background_completion: false,
            })
        }
        pb::conversation_action::Action::BackgroundTaskCompletionAction(action) => {
            let projection = insert_messages::project(action, mode)?;
            let event_id = projection.turn_user.message_id.clone();
            Ok(ActionProjection {
                mode,
                action_context: projection.context,
                event_id: Some(event_id),
                input_id: None,
                turn_user: Some(projection.turn_user),
                starts_turn: true,
                compacting: false,
                background_completion: true,
            })
        }
        pb::conversation_action::Action::ExecutePlanAction(action) => execute_plan(action),
        pb::conversation_action::Action::SummarizeAction(_) => Ok(ActionProjection {
            mode,
            turn_user: None,
            action_context: String::new(),
            event_id: None,
            input_id: None,
            starts_turn: false,
            compacting: true,
            background_completion: false,
        }),
        pb::conversation_action::Action::ResumeAction(_) => Ok(ActionProjection {
            mode,
            turn_user: None,
            action_context: String::new(),
            event_id: Some(format!("resume:{request_id}")),
            input_id: None,
            starts_turn: false,
            compacting: false,
            background_completion: false,
        }),
        _ => Ok(ActionProjection {
            mode,
            turn_user: None,
            action_context: String::new(),
            event_id: None,
            input_id: None,
            starts_turn: false,
            compacting: false,
            background_completion: false,
        }),
    }
}

fn execute_plan(action: &pb::ExecutePlanAction) -> Result<ActionProjection> {
    let plan = action
        .plan_file_content
        .as_deref()
        .or_else(|| action.plan.as_ref().map(|plan| plan.plan.as_str()))
        .filter(|plan| !plan.trim().is_empty())
        .ok_or_else(|| Error::Protocol("ExecutePlan is missing plan content".into()))?;
    let source = action
        .plan_file_uri
        .as_deref()
        .or(action.plan_file_path.as_deref())
        .filter(|source| !source.is_empty());
    let action_context = match source {
        Some(source) => {
            format!("<approved_plan>\n<plan_file>{source}</plan_file>\n{plan}\n</approved_plan>")
        }
        None => format!("<approved_plan>\n{plan}\n</approved_plan>"),
    };
    let identity = BlobId::digest(
        format!(
            "{}\0{}\0{}\0{}\0{}",
            action.execution_mode,
            action.plan_id.as_deref().unwrap_or_default(),
            action.kickoff_message_id.as_deref().unwrap_or_default(),
            source.unwrap_or_default(),
            plan,
        )
        .as_bytes(),
    )
    .to_base64();
    let event_id = format!("execute-plan:{identity}");
    Ok(ActionProjection {
        mode: action.execution_mode,
        turn_user: Some(pb::UserMessage {
            text: "Execute the approved plan.".into(),
            message_id: event_id.clone(),
            mode: action.execution_mode,
            ..Default::default()
        }),
        action_context,
        event_id: Some(event_id),
        input_id: None,
        starts_turn: true,
        compacting: false,
        background_completion: false,
    })
}

pub(super) fn mode_from_proto(mode: i32) -> Result<Mode> {
    let mode = pb::AgentMode::try_from(mode)
        .map_err(|_| Error::Protocol(format!("unknown Cursor agent mode: {mode}")))?;
    match mode {
        pb::AgentMode::Agent => Ok(Mode::Agent),
        pb::AgentMode::Ask => Ok(Mode::Ask),
        pb::AgentMode::Plan => Ok(Mode::Plan),
        pb::AgentMode::Debug => Ok(Mode::Debug),
        pb::AgentMode::Multitask => Ok(Mode::Multitask),
        mode => Err(Error::Protocol(format!(
            "unsupported Cursor agent mode: {}",
            mode.as_str_name()
        ))),
    }
}

fn exec_context(
    request: &pb::AgentRunRequest,
    request_context: &pb::RequestContext,
    conversation_id: &ConversationId,
    model_id: &str,
    subagents_disabled: bool,
    overrides: &[(
        crate::model::SubagentKind,
        crate::model::SubagentModelOverride,
    )],
    is_subagent: bool,
) -> ExecContext {
    let subagent_model = overrides.first().map(|(_, value)| match value {
        crate::model::SubagentModelOverride::Explicit(model) => {
            SubagentModel::Model(model.model_id.clone())
        }
        crate::model::SubagentModelOverride::Inherit => SubagentModel::Model(model_id.into()),
        crate::model::SubagentModelOverride::Disabled => SubagentModel::Disabled,
    });
    ExecContext {
        conversation_id: conversation_id.to_string(),
        root_conversation_id: request
            .conversation_group_id
            .clone()
            .unwrap_or_else(|| conversation_id.to_string()),
        default_subagent_model: model_id.into(),
        subagent_model,
        allow_subagents: !is_subagent && !subagents_disabled,
        subagents_disabled,
        terminals_folder: request_context
            .env
            .as_ref()
            .map(|env| env.terminals_folder.clone())
            .unwrap_or_default(),
        admin_command_denylist: request_context.admin_command_denylist.clone(),
        mcp_routes: context::meta_mcp_routes(request_context),
    }
}

async fn resolve_replayed_base_checkpoint(
    request_id: &str,
    conversation_id: &ConversationId,
    store: &Store,
    anchored_checkpoint_id: CheckpointId,
    proposed_base_checkpoint_id: CheckpointId,
    hydrated_base_messages: Option<&[std::sync::Arc<CanonicalMessage>]>,
    initial_messages: Vec<CanonicalMessage>,
) -> Result<(CheckpointId, Vec<CanonicalMessage>)> {
    let (matched_checkpoint_id, reused) = store
        .match_checkpoint_prefix(conversation_id, anchored_checkpoint_id, &initial_messages)
        .await?;
    let remaining_after_match = initial_messages[reused..].to_vec();
    if proposed_base_checkpoint_id == anchored_checkpoint_id {
        return Ok((matched_checkpoint_id, remaining_after_match));
    }

    let proposed_messages = match hydrated_base_messages {
        Some(messages) => messages.to_vec(),
        None => store
            .load_checkpoint_messages_shared(proposed_base_checkpoint_id)
            .await?
            .to_vec(),
    };
    let matched_messages = store
        .load_checkpoint_messages_shared(matched_checkpoint_id)
        .await?;

    let proposed_canonical: Vec<CanonicalMessage> = proposed_messages
        .iter()
        .map(|message| message.as_ref().clone())
        .collect();
    let proposed_projected = crate::model::project_messages(&proposed_canonical)?.len();

    let mut matched_combined: Vec<CanonicalMessage> = matched_messages
        .iter()
        .map(|message| message.as_ref().clone())
        .collect();
    matched_combined.extend(remaining_after_match.iter().cloned());
    let matched_projected = crate::model::project_messages(&matched_combined)?.len();

    let runtime_already_committed = initial_messages.iter().any(|message| {
        message.runtime_event_id.is_some() && message_present_in(&proposed_messages, message)
    });

    if proposed_projected > matched_projected
        || (hydrated_base_messages.is_some() && runtime_already_committed)
    {
        let remaining = if runtime_already_committed {
            Vec::new()
        } else {
            initial_messages
                .into_iter()
                .filter(|message| !message_present_in(&proposed_messages, message))
                .collect()
        };
        tracing::info!(
            request_id,
            conversation_id = conversation_id.as_str(),
            anchored_checkpoint_id = anchored_checkpoint_id.0,
            matched_checkpoint_id = matched_checkpoint_id.0,
            proposed_checkpoint_id = proposed_base_checkpoint_id.0,
            matched_projected,
            proposed_projected,
            remaining_initial = remaining.len(),
            "keeping newer proposed checkpoint instead of rolling back to stale input anchor"
        );
        return Ok((proposed_base_checkpoint_id, remaining));
    }

    Ok((matched_checkpoint_id, remaining_after_match))
}

fn message_present_in(
    messages: &[std::sync::Arc<CanonicalMessage>],
    target: &CanonicalMessage,
) -> bool {
    messages.iter().any(|existing| {
        existing.message_id == target.message_id
            || (target.runtime_event_id.is_some()
                && existing.runtime_event_id == target.runtime_event_id)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user_request(message_id: &str, subagent: bool) -> pb::AgentRunRequest {
        pb::AgentRunRequest {
            subagent_type_name: subagent.then(|| "explore".into()),
            action: Some(pb::ConversationAction {
                action: Some(pb::conversation_action::Action::UserMessageAction(
                    pb::UserMessageAction {
                        user_message: Some(pb::UserMessage {
                            text: "inspect the code".into(),
                            message_id: message_id.into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn missing_subagent_message_id_is_stable_per_request() {
        let request = user_request("", true);
        let first = action("child-request", &request, true).unwrap();
        let retry = action("child-request", &request, true).unwrap();
        let continuation = action("next-child-request", &request, true).unwrap();
        let user = first.turn_user.unwrap();
        assert!(!user.message_id.is_empty());
        assert_eq!(user.message_id, retry.turn_user.unwrap().message_id);
        assert_eq!(first.input_id, retry.input_id);
        assert_ne!(first.input_id, continuation.input_id);
        assert_ne!(user.message_id, continuation.turn_user.unwrap().message_id);
    }

    #[test]
    fn regular_user_message_still_requires_message_id() {
        assert!(matches!(
            action("root-request", &user_request("", false), false),
            Err(Error::Protocol(message)) if message == "Cursor user message action has no message_id"
        ));
    }

    #[test]
    fn supplied_subagent_message_id_is_preserved() {
        let projection = action("child-request", &user_request("client-id", true), true).unwrap();
        assert_eq!(projection.turn_user.unwrap().message_id, "client-id");
        assert_eq!(
            projection.input_id.as_deref(),
            Some("cursor:user:client-id")
        );
    }

    #[tokio::test]
    async fn resume_with_empty_context_does_not_project_local_rules_over_existing_request_context()
    {
        let dir = tempfile::tempdir().unwrap();
        let rules_dir = dir.path().join("rules");
        std::fs::create_dir_all(&rules_dir).unwrap();
        std::fs::write(rules_dir.join("local.md"), "local workspace rule").unwrap();

        let store = Store::connect(&format!(
            "sqlite://{}",
            dir.path().join("store.db").display()
        ))
        .await
        .unwrap();
        let assets = crate::cursor::prompting::PromptAssets::load(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("prompt/cursor")
                .as_path(),
        )
        .unwrap();
        let compiler = PromptCompiler::new(assets);
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let registry_trace =
            crate::cursor::services::observability::CursorTraceService::new(store.clone())
                .recorder("resume-empty-ctx");
        let handle = crate::cursor::transport::TransportHandle::new(
            "resume-empty-ctx".into(),
            tx,
            std::sync::Arc::new(crate::cursor::transport::OutputHub::default()),
            registry_trace,
        );
        let blob_sync =
            BlobSynchronizer::new("resume-empty-ctx".into(), store.clone(), handle.clone());
        let context_sync = RequestContextSynchronizer::new(
            handle,
            store.clone(),
            crate::cursor::tools::runtime::CursorToolRuntime::default(),
        );
        let checkpoint = CheckpointBuilder::new(store.clone(), blob_sync.clone(), None);
        let deps = PrepareDependencies {
            compiler: &compiler,
            store: &store,
            checkpoint: &checkpoint,
            blob_sync: &blob_sync,
            context_sync: &context_sync,
            local_rules_dir: Some(&rules_dir),
            parent: None,
        };

        // 1. Seed a conversation that already has a full request-context in history.
        let conv_id = ConversationId::new("conv-resume-ctx");
        let empty = store.ensure_conversation(&conv_id).await.unwrap();
        let existing_rc = CanonicalMessage::text(
            "request-context:turn-1",
            Role::User,
            Origin::Prompt,
            "<user_info>\nOS Version: macOS\n</user_info>\n\n<rules>\nlocal workspace rule\n</rules>",
        );
        let seeded_run = PreparedRun {
            run_id: RunId::new("seed-run"),
            cursor_request_id: None,
            conversation_id: conv_id.clone(),
            kind: RunKind::Root,
            model: crate::model::ModelSpec::new("test-model"),
            prompt: crate::model::PromptSpec {
                instructions: String::new(),
                tools: Vec::new(),
            },
            initial_messages: Vec::new(),
            action: RunAction::Start,
            base_checkpoint_id: empty,
        };
        store.claim_run(&seeded_run).await.unwrap();
        store
            .append_checkpoint(&conv_id, &seeded_run.run_id, empty, &[existing_rc])
            .await
            .unwrap();

        // 2. ResumeAction with empty RequestContext must NOT project a truncated rules-only message.
        let resume_req = pb::AgentRunRequest {
            conversation_id: Some(conv_id.to_string()),
            requested_model: Some(pb::RequestedModel {
                model_id: "test-model".into(),
                ..Default::default()
            }),
            action: Some(pb::ConversationAction {
                action: Some(pb::conversation_action::Action::ResumeAction(
                    pb::ResumeAction::default(),
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        let (prepared, _ctx) = prepare("req-resume", &resume_req, deps).await.unwrap();
        assert!(
            prepared.initial_messages.is_empty(),
            "ResumeAction with empty Cursor context must not append a truncated local-rules-only request-context"
        );
    }
}
